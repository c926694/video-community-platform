package social

import (
	"context"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const (
	dynamicColumns             = "id, user_id, dynamic_type, video_id, COALESCE(content,'') AS content, image_urls, created_at"
	notificationColumns        = "id, sender_id, notify_type, target_type, target_id, content, is_read, created_at"
	privateConversationColumns = "id,lower_user_id,upper_user_id,lower_read_id,upper_read_id,last_message_id"
	privateMessageColumns      = "id,conversation_id,sender_id,content,created_at"
)

// Repository 定义社交模块对 MySQL 单表存取的全部数据操作接口（不含 Redis 与业务错误映射）。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// InsertFollow 幂等插入一条关注关系记录，返回实际新增行数（0 或 1）。
	InsertFollow(ctx context.Context, id, viewer, target int64, createdAt time.Time) (int, error)
	// DeleteFollow 删除指定关注关系，返回实际删除行数（0 或 1）。
	DeleteFollow(ctx context.Context, viewer, target int64) (int, error)
	// FindFollowRelations 批量查询查看者与一组目标用户之间的双向关注记录。
	FindFollowRelations(ctx context.Context, viewer int64, ids []int64) ([]followRow, error)
	// FindFollowerBatch 按游标分批扫描指定作者的粉丝列表，供写扩散动态分发使用。
	FindFollowerBatch(ctx context.Context, target int64, after *position, size int) ([]followRow, error)
	// ListFollows 游标分页查询指定用户的关注列表或粉丝列表及总数。
	ListFollows(ctx context.Context, target int64, followers bool, p cursorPage) ([]followRow, int64, error)
	// FindFollowingIDs 查询指定用户关注的全部作者 ID 列表。
	FindFollowingIDs(ctx context.Context, viewer int64) ([]int64, error)
	// DeleteDynamic 按主键删除一条动态记录，返回是否删除成功。
	DeleteDynamic(ctx context.Context, id int64) (bool, error)
	// DeleteInboxEntries 删除所有收件箱中指向指定动态的索引记录。
	DeleteInboxEntries(ctx context.Context, id int64) error
	// CountTextPosts 统计指定用户发布的图文动态总数。
	CountTextPosts(ctx context.Context, owner int64) (int64, error)
	// FindPostedVideoIDs 查询指定用户发布的全部视频投稿动态关联的视频 ID。
	FindPostedVideoIDs(ctx context.Context, owner int64) ([]int64, error)
	// RecordVideoPublication 幂等写入视频首发动态生成记录，返回是否为首次记录。
	RecordVideoPublication(ctx context.Context, videoID int64) (bool, error)
	// FindDynamicIDByVideo 查询指定视频对应的投稿动态 ID，不存在时返回 sql.ErrNoRows。
	FindDynamicIDByVideo(ctx context.Context, videoID int64) (int64, error)
	// InsertDynamic 插入一条新的视频或图文动态记录。
	InsertDynamic(ctx context.Context, row dynamicRow) error
	// FindDynamicByID 按主键查询单条动态记录，不存在时返回 sql.ErrNoRows。
	FindDynamicByID(ctx context.Context, id int64) (dynamicRow, error)
	// InsertInboxBatch 批量幂等写入收件箱动态索引记录。
	InsertInboxBatch(ctx context.Context, row dynamicRow, receivers []int64) error
	// FindPostBatch 按作者集合、类型与游标分批读取原始动态表（大 V 读扩散与个人空间共用）。
	FindPostBatch(ctx context.Context, authors []int64, kind uint8, after *position) ([]dynamicRow, error)
	// FindInboxBatch 按接收者、可选作者/类型与游标分批读取收件箱索引记录。
	FindInboxBatch(ctx context.Context, viewer, author int64, kind uint8, after *position) ([]inboxRow, error)
	// FindDynamicsByIDs 按主键批量查询动态正文记录。
	FindDynamicsByIDs(ctx context.Context, ids []int64) ([]dynamicRow, error)
	// InsertNotification 幂等写入一条站内通知记录，返回是否首次插入成功。
	InsertNotification(ctx context.Context, event mq.NotificationEvent) (bool, error)
	// MarkNotificationsRead 按单条、按分类或全量将指定接收者的未读通知标记为已读。
	MarkNotificationsRead(ctx context.Context, receiver int64, id *int64, kind *uint8) error
	// CountUnreadByType 按通知分类聚合统计指定用户的未读通知条数。
	CountUnreadByType(ctx context.Context, userID int64) ([]unreadRow, error)
	// FindNotifications 按可选分类与游标分页查询站内通知列表及总数。
	FindNotifications(ctx context.Context, receiver int64, kind uint8, p cursorPage) ([]notificationRow, int64, error)
	// OpenPrivateConversation 幂等创建或读取一对用户之间的私信会话。
	OpenPrivateConversation(ctx context.Context, id, lower, upper int64, now time.Time) (privateConversation, error)
	// FindPrivateConversationByID 按主键查询单个私信会话，不存在时返回 sql.ErrNoRows。
	FindPrivateConversationByID(ctx context.Context, id int64) (privateConversation, error)
	// InsertPrivateMessage 按客户端消息 ID 幂等写入一条私信记录，返回是否首次插入成功。
	InsertPrivateMessage(ctx context.Context, row PrivateMessage, clientID string) (bool, error)
	// FindPrivateMessageByClientID 按会话、发送者与客户端幂等标识回查已发送私信。
	FindPrivateMessageByClientID(ctx context.Context, conversationID, senderID int64, clientID string) (PrivateMessage, error)
	// UpdatePrivateLastMessage 更新私信会话的最新消息 ID 与更新时间。
	UpdatePrivateLastMessage(ctx context.Context, row PrivateMessage) error
	// FindPrivateConversations 按最新消息 ID 游标分页查询用户参与的非空私信会话列表。
	FindPrivateConversations(ctx context.Context, userID, cursor int64, limit int) ([]privateConversation, error)
	// FindPrivateMessagesByIDs 按主键批量查询私信消息记录。
	FindPrivateMessagesByIDs(ctx context.Context, ids []int64) ([]PrivateMessage, error)
	// CountPrivateUnread 批量统计当前用户在多个私信会话中的未读消息数。
	CountPrivateUnread(ctx context.Context, userID int64, positions []privateReadPosition) (map[int64]int64, error)
	// FindPrivateMessages 按消息 ID 倒序游标分页查询指定会话的历史私信。
	FindPrivateMessages(ctx context.Context, conversationID, cursor int64, limit int) ([]PrivateMessage, error)
	// ContainsPrivateMessage 检查指定私信消息是否归属给定会话。
	ContainsPrivateMessage(ctx context.Context, conversationID, messageID int64) (bool, error)
	// AdvancePrivateRead 单调推进指定用户在私信会话中的最后已读消息水位线。
	AdvancePrivateRead(ctx context.Context, conversationID, messageID int64, lower bool) error
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的社交模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// exec 在当前事务或连接池上执行写 SQL。
func (r *sqlRepository) exec(ctx context.Context, query string, args ...any) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query, args...)
	return err
}

// seek 为基于 (stamp, id) 降序游标的分页查询追加条件子句。
func seek(where, stamp, id string, args []any, after *position) (string, []any) {
	if after == nil {
		return where, args
	}
	return where + " AND (" + stamp + " < ? OR (" + stamp + " = ? AND " + id + " < ?))",
		append(args, after.CreatedAt, after.CreatedAt, after.ID)
}

// InsertFollow 幂等插入一条关注关系记录，返回实际新增行数（0 或 1）。
func (r *sqlRepository) InsertFollow(ctx context.Context, id, viewer, target int64, createdAt time.Time) (int, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"INSERT IGNORE INTO user_follow (id,follower_id,followee_id,created_at) VALUES (?,?,?,?)", id, viewer, target, createdAt)
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	return int(n), err
}

// DeleteFollow 删除指定关注关系，返回实际删除行数（0 或 1）。
func (r *sqlRepository) DeleteFollow(ctx context.Context, viewer, target int64) (int, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM user_follow WHERE follower_id = ? AND followee_id = ?", viewer, target)
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	return int(n), err
}

// FindFollowRelations 批量查询查看者与一组目标用户之间的双向关注记录。
func (r *sqlRepository) FindFollowRelations(ctx context.Context, viewer int64, ids []int64) ([]followRow, error) {
	query, args, err := sqlx.In("SELECT follower_id, followee_id FROM user_follow WHERE (follower_id = ? AND followee_id IN (?)) OR (followee_id = ? AND follower_id IN (?))",
		viewer, ids, viewer, ids)
	if err != nil {
		return nil, err
	}
	var rows []followRow
	err = sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...)
	return rows, err
}

// FindFollowerBatch 按游标分批扫描指定作者的粉丝列表，供写扩散动态分发使用。
func (r *sqlRepository) FindFollowerBatch(ctx context.Context, target int64, after *position, size int) ([]followRow, error) {
	where, args := seek(" WHERE followee_id = ?", "created_at", "id", []any{target}, after)
	var rows []followRow
	err := r.db.SelectContext(ctx, &rows, "SELECT id, follower_id, created_at FROM user_follow"+
		where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, size)...)
	return rows, err
}

// ListFollows 游标分页查询指定用户的关注列表或粉丝列表及总数。
func (r *sqlRepository) ListFollows(ctx context.Context, target int64, followers bool, p cursorPage) ([]followRow, int64, error) {
	column, index := "follower_id", "idx_user_follow_following"
	if followers {
		column, index = "followee_id", "idx_user_follow_followers"
	}
	var total int64
	if err := r.db.GetContext(ctx, &total, "SELECT COUNT(*) FROM user_follow WHERE "+column+" = ?", target); err != nil {
		return nil, 0, err
	}
	where, args := seek(" WHERE "+column+" = ?", "created_at", "id", []any{target}, p.After)
	var rows []followRow
	err := r.db.SelectContext(ctx, &rows, "SELECT id, follower_id, followee_id, created_at FROM user_follow FORCE INDEX ("+index+")"+
		where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, p.Size+1)...)
	return rows, total, err
}

// FindFollowingIDs 查询指定用户关注的全部作者 ID 列表。
func (r *sqlRepository) FindFollowingIDs(ctx context.Context, viewer int64) ([]int64, error) {
	var ids []int64
	err := r.db.SelectContext(ctx, &ids, "SELECT followee_id FROM user_follow WHERE follower_id = ?", viewer)
	return ids, err
}

// DeleteDynamic 按主键删除一条动态记录，返回是否删除成功。
func (r *sqlRepository) DeleteDynamic(ctx context.Context, id int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM dynamic_post WHERE id = ?", id)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// DeleteInboxEntries 删除所有收件箱中指向指定动态的索引记录。
func (r *sqlRepository) DeleteInboxEntries(ctx context.Context, id int64) error {
	return r.exec(ctx, "DELETE FROM dynamic_inbox WHERE dynamic_id = ?", id)
}

// CountTextPosts 统计指定用户发布的图文动态总数。
func (r *sqlRepository) CountTextPosts(ctx context.Context, owner int64) (int64, error) {
	var total int64
	err := r.db.GetContext(ctx, &total, "SELECT COUNT(*) FROM dynamic_post WHERE user_id = ? AND dynamic_type = 2", owner)
	return total, err
}

// FindPostedVideoIDs 查询指定用户发布的全部视频投稿动态关联的视频 ID。
func (r *sqlRepository) FindPostedVideoIDs(ctx context.Context, owner int64) ([]int64, error) {
	var ids []int64
	err := r.db.SelectContext(ctx, &ids, "SELECT video_id FROM dynamic_post WHERE user_id = ? AND dynamic_type = 1 AND video_id IS NOT NULL", owner)
	return ids, err
}

// RecordVideoPublication 幂等写入视频首发动态生成记录，返回是否为首次记录。
func (r *sqlRepository) RecordVideoPublication(ctx context.Context, videoID int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT IGNORE INTO social_video_publication (video_id) VALUES (?)", videoID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// FindDynamicIDByVideo 查询指定视频对应的投稿动态 ID，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindDynamicIDByVideo(ctx context.Context, videoID int64) (int64, error) {
	var id int64
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &id, "SELECT id FROM dynamic_post WHERE video_id = ?", videoID)
	return id, err
}

// InsertDynamic 插入一条新的视频或图文动态记录。
func (r *sqlRepository) InsertDynamic(ctx context.Context, row dynamicRow) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO dynamic_post (id,user_id,dynamic_type,video_id,content,image_urls,created_at)
 VALUES (?,?,?,?,?,?,?)`, row.ID, row.UserID, row.Kind, row.VideoID, row.Content, row.Images, row.CreatedAt)
	return err
}

// FindDynamicByID 按主键查询单条动态记录，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindDynamicByID(ctx context.Context, id int64) (dynamicRow, error) {
	var row dynamicRow
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+dynamicColumns+" FROM dynamic_post WHERE id = ?", id)
	return row, err
}

// InsertInboxBatch 批量幂等写入收件箱动态索引记录。
func (r *sqlRepository) InsertInboxBatch(ctx context.Context, row dynamicRow, receivers []int64) error {
	if len(receivers) == 0 {
		return nil
	}
	query := "INSERT IGNORE INTO dynamic_inbox (receiver_id,dynamic_id,author_id,dynamic_type,video_id,published_at) VALUES " +
		strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?),", len(receivers)), ",")
	args := make([]any, 0, len(receivers)*6)
	for _, id := range receivers {
		args = append(args, id, row.ID, row.UserID, row.Kind, row.VideoID, row.CreatedAt)
	}
	return r.exec(ctx, query, args...)
}

// FindPostBatch 按作者集合、类型与游标分批读取原始动态表（大 V 读扩散与个人空间共用）。
func (r *sqlRepository) FindPostBatch(ctx context.Context, authors []int64, kind uint8, after *position) ([]dynamicRow, error) {
	if len(authors) == 0 {
		return nil, nil
	}
	where, args := seek(" WHERE user_id IN (?)", "created_at", "id", []any{authors}, after)
	if kind != 0 {
		where += " AND dynamic_type = ?"
		args = append(args, kind)
	}
	query, args, err := sqlx.In("SELECT "+dynamicColumns+" FROM dynamic_post FORCE INDEX (idx_dynamic_post_user_time)"+
		where+" ORDER BY created_at DESC, id DESC LIMIT 64", args...)
	if err != nil {
		return nil, err
	}
	var rows []dynamicRow
	err = r.db.SelectContext(ctx, &rows, r.db.Rebind(query), args...)
	return rows, err
}

// FindInboxBatch 按接收者、可选作者/类型与游标分批读取收件箱索引记录。
func (r *sqlRepository) FindInboxBatch(ctx context.Context, viewer, author int64, kind uint8, after *position) ([]inboxRow, error) {
	where, args := seek(" WHERE receiver_id = ?", "published_at", "dynamic_id", []any{viewer}, after)
	if author != 0 {
		where += " AND author_id = ?"
		args = append(args, author)
	}
	if kind != 0 {
		where += " AND dynamic_type = ?"
		args = append(args, kind)
	}
	var entries []inboxRow
	err := r.db.SelectContext(ctx, &entries,
		"SELECT dynamic_id AS id, published_at AS created_at, author_id, dynamic_type, video_id FROM dynamic_inbox"+
			where+" ORDER BY published_at DESC, dynamic_id DESC LIMIT 64", args...)
	return entries, err
}

// FindDynamicsByIDs 按主键批量查询动态正文记录。
func (r *sqlRepository) FindDynamicsByIDs(ctx context.Context, ids []int64) ([]dynamicRow, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In("SELECT "+dynamicColumns+" FROM dynamic_post WHERE id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	var rows []dynamicRow
	err = sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...)
	return rows, err
}

// InsertNotification 幂等写入一条站内通知记录，返回是否首次插入成功。
func (r *sqlRepository) InsertNotification(ctx context.Context, event mq.NotificationEvent) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT IGNORE INTO notification
  (id,receiver_id,sender_id,notify_type,target_type,target_id,content,created_at) VALUES (?,?,?,?,?,?,?,?)`,
		event.ID, event.ReceiverID, event.SenderID, event.NotifyType, event.TargetType, event.TargetID, event.Content, event.CreatedAt)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// MarkNotificationsRead 按单条、按分类或全量将指定接收者的未读通知标记为已读。
func (r *sqlRepository) MarkNotificationsRead(ctx context.Context, receiver int64, id *int64, kind *uint8) error {
	where := " WHERE receiver_id = ? AND is_read = 0"
	args := []any{receiver}
	if id != nil {
		where += " AND id = ?"
		args = append(args, *id)
	}
	if kind != nil {
		where += " AND notify_type = ?"
		args = append(args, *kind)
	}
	return r.exec(ctx, "UPDATE notification SET is_read = 1"+where, args...)
}

// CountUnreadByType 按通知分类聚合统计指定用户的未读通知条数。
func (r *sqlRepository) CountUnreadByType(ctx context.Context, userID int64) ([]unreadRow, error) {
	var rows []unreadRow
	err := r.db.SelectContext(ctx, &rows,
		"SELECT notify_type, COUNT(*) AS n FROM notification FORCE INDEX (idx_notification_receiver_unread) WHERE receiver_id = ? AND is_read = 0 GROUP BY notify_type",
		userID)
	return rows, err
}

// FindNotifications 按可选分类与游标分页查询站内通知列表及总数。
func (r *sqlRepository) FindNotifications(ctx context.Context, receiver int64, kind uint8, p cursorPage) ([]notificationRow, int64, error) {
	where := " WHERE receiver_id = ?"
	args := []any{receiver}
	index := "idx_notification_receiver_time"
	if kind != 0 {
		where += " AND notify_type = ?"
		args = append(args, kind)
		index = "idx_notification_receiver_type_time"
	}
	var total int64
	if err := r.db.GetContext(ctx, &total, "SELECT COUNT(*) FROM notification"+where, args...); err != nil {
		return nil, 0, err
	}
	where, args = seek(where, "created_at", "id", args, p.After)
	var rows []notificationRow
	err := r.db.SelectContext(ctx, &rows, "SELECT "+notificationColumns+" FROM notification FORCE INDEX ("+index+")"+
		where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, p.Size+1)...)
	return rows, total, err
}

// OpenPrivateConversation 幂等创建或读取一对用户之间的私信会话。
func (r *sqlRepository) OpenPrivateConversation(ctx context.Context, id, lower, upper int64, now time.Time) (privateConversation, error) {
	conn := tx.Executor(ctx, r.db)
	// 会话行的写入顺序使同一会话的消息按提交顺序生成 ID。
	_, err := conn.ExecContext(ctx, `INSERT INTO private_conversation (id,lower_user_id,upper_user_id,updated_at)
		VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE id = id`, id, lower, upper, now)
	if err != nil {
		return privateConversation{}, err
	}
	var row privateConversation
	err = sqlx.GetContext(ctx, conn, &row, "SELECT "+privateConversationColumns+
		" FROM private_conversation WHERE lower_user_id = ? AND upper_user_id = ?", lower, upper)
	return row, err
}

// FindPrivateConversationByID 按主键查询单个私信会话，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindPrivateConversationByID(ctx context.Context, id int64) (privateConversation, error) {
	var row privateConversation
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+privateConversationColumns+" FROM private_conversation WHERE id = ?", id)
	return row, err
}

// InsertPrivateMessage 按客户端消息 ID 幂等写入一条私信记录，返回是否首次插入成功。
func (r *sqlRepository) InsertPrivateMessage(ctx context.Context, row PrivateMessage, clientID string) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT IGNORE INTO private_message
		(id,conversation_id,sender_id,client_message_id,content,created_at) VALUES (?,?,?,?,?,?)`,
		row.ID, row.ConversationID, row.SenderID, clientID, row.Content, row.CreatedAt)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// FindPrivateMessageByClientID 按会话、发送者与客户端幂等标识回查已发送私信。
func (r *sqlRepository) FindPrivateMessageByClientID(ctx context.Context, conversationID, senderID int64, clientID string) (PrivateMessage, error) {
	var row PrivateMessage
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+privateMessageColumns+
		" FROM private_message WHERE conversation_id = ? AND sender_id = ? AND client_message_id = ?", conversationID, senderID, clientID)
	return row, err
}

// UpdatePrivateLastMessage 更新私信会话的最新消息 ID 与更新时间。
func (r *sqlRepository) UpdatePrivateLastMessage(ctx context.Context, row PrivateMessage) error {
	return r.exec(ctx, "UPDATE private_conversation SET last_message_id = ?, updated_at = ? WHERE id = ?",
		row.ID, row.CreatedAt, row.ConversationID)
}

// FindPrivateConversations 按最新消息 ID 游标分页查询用户参与的非空私信会话列表。
func (r *sqlRepository) FindPrivateConversations(ctx context.Context, userID, cursor int64, limit int) ([]privateConversation, error) {
	query := "SELECT " + privateConversationColumns +
		" FROM private_conversation WHERE (lower_user_id = ? OR upper_user_id = ?) AND last_message_id > 0"
	args := []any{userID, userID}
	if cursor != 0 {
		query += " AND last_message_id < ?"
		args = append(args, cursor)
	}
	var rows []privateConversation
	err := r.db.SelectContext(ctx, &rows, query+" ORDER BY last_message_id DESC LIMIT ?", append(args, limit)...)
	return rows, err
}

// FindPrivateMessagesByIDs 按主键批量查询私信消息记录。
func (r *sqlRepository) FindPrivateMessagesByIDs(ctx context.Context, ids []int64) ([]PrivateMessage, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In("SELECT "+privateMessageColumns+" FROM private_message WHERE id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	var rows []PrivateMessage
	err = r.db.SelectContext(ctx, &rows, r.db.Rebind(query), args...)
	return rows, err
}

// CountPrivateUnread 批量统计当前用户在多个私信会话中的未读消息数。
func (r *sqlRepository) CountPrivateUnread(ctx context.Context, userID int64, positions []privateReadPosition) (map[int64]int64, error) {
	counts := make(map[int64]int64, len(positions))
	if len(positions) == 0 {
		return counts, nil
	}
	args := []any{userID}
	conditions := make([]string, 0, len(positions))
	for _, p := range positions {
		conditions = append(conditions, "(conversation_id = ? AND id > ?)")
		args = append(args, p.conversationID, p.messageID)
	}
	var rows []struct {
		ConversationID int64 `db:"conversation_id"`
		Count          int64
	}
	err := r.db.SelectContext(ctx, &rows, "SELECT conversation_id, COUNT(*) AS count FROM private_message"+
		" WHERE sender_id <> ? AND ("+strings.Join(conditions, " OR ")+") GROUP BY conversation_id", args...)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		counts[row.ConversationID] = row.Count
	}
	return counts, nil
}

// FindPrivateMessages 按消息 ID 倒序游标分页查询指定会话的历史私信。
func (r *sqlRepository) FindPrivateMessages(ctx context.Context, conversationID, cursor int64, limit int) ([]PrivateMessage, error) {
	query := "SELECT " + privateMessageColumns + " FROM private_message WHERE conversation_id = ?"
	args := []any{conversationID}
	if cursor != 0 {
		query += " AND id < ?"
		args = append(args, cursor)
	}
	var rows []PrivateMessage
	err := r.db.SelectContext(ctx, &rows, query+" ORDER BY id DESC LIMIT ?", append(args, limit)...)
	return rows, err
}

// ContainsPrivateMessage 检查指定私信消息是否归属给定会话。
func (r *sqlRepository) ContainsPrivateMessage(ctx context.Context, conversationID, messageID int64) (bool, error) {
	var exists bool
	err := r.db.GetContext(ctx, &exists, "SELECT EXISTS(SELECT 1 FROM private_message WHERE conversation_id = ? AND id = ?)", conversationID, messageID)
	return exists, err
}

// AdvancePrivateRead 单调推进指定用户在私信会话中的最后已读消息水位线。
func (r *sqlRepository) AdvancePrivateRead(ctx context.Context, conversationID, messageID int64, lower bool) error {
	column := "upper_read_id"
	if lower {
		column = "lower_read_id"
	}
	return r.exec(ctx, "UPDATE private_conversation SET "+column+" = GREATEST("+column+", ?) WHERE id = ?", messageID, conversationID)
}
