package message

import (
	"context"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

const (
	privateConversationColumns = "id,lower_user_id,upper_user_id,lower_read_id,upper_read_id,last_message_id"
	privateMessageColumns      = "id,conversation_id,sender_id,content,created_at"
)

// Repository 定义私信模块对独占表 private_conversation 与 private_message 的全部 MySQL 单表数据存取接口。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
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

// NewRepository 创建基于 MySQL 的私信模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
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
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE private_conversation SET last_message_id = ?, updated_at = ? WHERE id = ?",
		row.ID, row.CreatedAt, row.ConversationID)
	return err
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
		ConversationID int64 `db:"conversation_id"` // 会话主键 ID
		Count          int64 // 未读私信条数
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
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE private_conversation SET "+column+" = GREATEST("+column+", ?) WHERE id = ?", messageID, conversationID)
	return err
}
