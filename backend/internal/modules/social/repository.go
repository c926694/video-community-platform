package social

import (
	"context"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

const dynamicColumns = "id, user_id, dynamic_type, video_id, COALESCE(content,'') AS content, image_urls, created_at"

// Repository 定义社交关系与动态模块对 MySQL 单表存取的全部数据操作接口（不含 Redis 与业务错误映射）。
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
