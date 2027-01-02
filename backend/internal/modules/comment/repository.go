package comment

import (
	"context"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const commentColumns = "id, video_id, user_id, root_id, parent_id, reply_to_user_id, content, like_count, reply_count, is_pinned, is_up_liked, created_at"

// Repository 定义评论模块对 MySQL comment、comment_reaction 与 comment_stat_outbox 表的全部单表存取接口。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// FindCommentVideos 按评论 ID 批量查询所属视频 ID。
	FindCommentVideos(ctx context.Context, ids []int64) ([]commentVideo, error)
	// FindActiveByID 查询单条未删除评论记录（可选加排他锁），不存在时返回 sql.ErrNoRows。
	FindActiveByID(ctx context.Context, id int64, lock bool) (row, error)
	// FindRoots 按最热或最新排序分页查询指定视频的有效根评论。
	FindRoots(ctx context.Context, videoID int64, hot bool, p pagination) ([]row, error)
	// CountTotals 统计指定视频下的有效根评论数与全部有效评论总数。
	CountTotals(ctx context.Context, videoID int64) (rootsTotal, allTotal int64, err error)
	// FindReplies 按发表时间正序分页查询指定根评论下的有效子回复及总数。
	FindReplies(ctx context.Context, rootID int64, p pagination) ([]row, int64, error)
	// FindPreviews 批量查询每条根评论下按时间排序的前 3 条子回复预览。
	FindPreviews(ctx context.Context, rootIDs []int64) ([]row, error)
	// FindReactionsByUser 批量查询指定用户对一组评论的当前表态记录。
	FindReactionsByUser(ctx context.Context, userID int64, ids []int64) (map[int64]uint8, error)
	// Insert 插入一条新的根评论或子回复记录。
	Insert(ctx context.Context, r row) error
	// IncrementReplyCount 原子递增指定有效根评论的子回复数，返回受影响行数。
	IncrementReplyCount(ctx context.Context, id int64) (int64, error)
	// DecrementReplyCount 原子递减指定有效根评论的子回复数（下限为 0）。
	DecrementReplyCount(ctx context.Context, rootID int64) error
	// SoftDeleteComment 逻辑删除指定有效评论并取消置顶，返回是否删除成功。
	SoftDeleteComment(ctx context.Context, id int64) (bool, error)
	// SoftDeleteReplies 逻辑删除指定根评论下的全部有效子回复，返回实际删除条数。
	SoftDeleteReplies(ctx context.Context, rootID int64) (int64, error)
	// DeleteReaction 删除指定用户对单条评论的表态记录。
	DeleteReaction(ctx context.Context, userID, commentID int64) error
	// UpsertReaction 插入或更新指定用户对单条评论的表态类型。
	UpsertReaction(ctx context.Context, id, userID, commentID int64, kind uint8) error
	// SetUPLiked 更新单条评论的 UP 主点赞标记。
	SetUPLiked(ctx context.Context, id int64, upLiked bool) error
	// ApplyLikeDelta 对单条评论的派生点赞数执行原子增减（下限截断为 0）。
	ApplyLikeDelta(ctx context.Context, id, delta int64) error
	// FindAuthorsByIDs 批量查询一组评论的作者用户 ID 映射。
	FindAuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error)
	// ClearOtherPins 清除指定视频下除目标评论外的其他置顶根评论标记。
	ClearOtherPins(ctx context.Context, videoID, id int64) error
	// SetPinned 设置或取消指定评论的置顶标记。
	SetPinned(ctx context.Context, id int64, wanted bool) error
	// InsertStatOutbox 在事务内写入评论数变化的待投递统计增量记录。
	InsertStatOutbox(ctx context.Context, id, videoID, delta int64) error
	// FindPendingStatOutbox 按主键顺序分批读取待投递的评论统计增量记录。
	FindPendingStatOutbox(ctx context.Context) ([]mq.VideoStatDelta, error)
	// DeleteStatOutbox 删除已确认投递至 RocketMQ 的评论统计待发记录。
	DeleteStatOutbox(ctx context.Context, id int64) error
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的评论模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// FindCommentVideos 按评论 ID 批量查询所属视频 ID。
func (r *sqlRepository) FindCommentVideos(ctx context.Context, ids []int64) ([]commentVideo, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In("SELECT id, video_id FROM comment WHERE id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	var rows []commentVideo
	err = sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...)
	return rows, err
}

// FindActiveByID 查询单条未删除评论记录（可选加排他锁），不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindActiveByID(ctx context.Context, id int64, lock bool) (row, error) {
	query := "SELECT " + commentColumns + " FROM comment WHERE id = ? AND status = 1"
	if lock {
		query += " FOR UPDATE"
	}
	var item row
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &item, query, id)
	return item, err
}

// FindRoots 按最热或最新排序分页查询指定视频的有效根评论。
func (r *sqlRepository) FindRoots(ctx context.Context, videoID int64, hot bool, p pagination) ([]row, error) {
	order := "is_pinned DESC, created_at DESC, id DESC"
	if hot {
		order = "is_pinned DESC, like_count DESC, reply_count DESC, created_at DESC, id DESC"
	}
	rows := []row{}
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, "SELECT "+commentColumns+
		" FROM comment WHERE video_id = ? AND root_id = 0 AND status = 1 ORDER BY "+order+" LIMIT ? OFFSET ?",
		videoID, p.PageSize, p.offset())
	return rows, err
}

// CountTotals 统计指定视频下的有效根评论数与全部有效评论总数。
func (r *sqlRepository) CountTotals(ctx context.Context, videoID int64) (int64, int64, error) {
	var total, all int64
	err := tx.Executor(ctx, r.db).QueryRowxContext(ctx,
		"SELECT COALESCE(SUM(root_id = 0),0), COUNT(*) FROM comment WHERE video_id = ? AND status = 1",
		videoID).Scan(&total, &all)
	return total, all, err
}

// FindReplies 按发表时间正序分页查询指定根评论下的有效子回复及总数。
func (r *sqlRepository) FindReplies(ctx context.Context, rootID int64, p pagination) ([]row, int64, error) {
	conn := tx.Executor(ctx, r.db)
	var total int64
	if err := sqlx.GetContext(ctx, conn, &total, "SELECT COUNT(*) FROM comment WHERE root_id = ? AND status = 1", rootID); err != nil {
		return nil, 0, err
	}
	rows := []row{}
	err := sqlx.SelectContext(ctx, conn, &rows,
		"SELECT "+commentColumns+" FROM comment WHERE root_id = ? AND status = 1 ORDER BY created_at, id LIMIT ? OFFSET ?",
		rootID, p.PageSize, p.offset())
	return rows, total, err
}

// FindPreviews 批量查询每条根评论下按时间排序的前 3 条子回复预览。
func (r *sqlRepository) FindPreviews(ctx context.Context, rootIDs []int64) ([]row, error) {
	rows := []row{}
	if len(rootIDs) == 0 {
		return rows, nil
	}
	query, args, err := sqlx.In("SELECT "+commentColumns+" FROM (SELECT "+commentColumns+
		", ROW_NUMBER() OVER (PARTITION BY root_id ORDER BY created_at, id) AS preview_rank FROM comment"+
		" WHERE root_id IN (?) AND status = 1) AS ranked WHERE preview_rank <= 3 ORDER BY root_id, created_at, id", rootIDs)
	if err != nil {
		return nil, err
	}
	err = sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...)
	return rows, err
}

// FindReactionsByUser 批量查询指定用户对一组评论的当前表态记录。
func (r *sqlRepository) FindReactionsByUser(ctx context.Context, userID int64, ids []int64) (map[int64]uint8, error) {
	result := make(map[int64]uint8, len(ids))
	if userID == 0 || len(ids) == 0 {
		return result, nil
	}
	var rows []struct {
		ID   int64 `db:"comment_id"`
		Kind uint8 `db:"reaction_type"`
	}
	query, args, err := sqlx.In("SELECT comment_id, reaction_type FROM comment_reaction WHERE user_id = ? AND comment_id IN (?)", userID, ids)
	if err != nil {
		return nil, err
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row.Kind
	}
	return result, nil
}

// Insert 插入一条新的根评论或子回复记录。
func (r *sqlRepository) Insert(ctx context.Context, item row) error {
	return r.exec(ctx, `INSERT INTO comment (id,video_id,user_id,root_id,parent_id,reply_to_user_id,content,created_at)
		VALUES (?,?,?,?,?,?,?,?)`,
		item.ID, item.VideoID, item.UserID, item.RootID, item.ParentID, item.ReplyToUserID, item.Content, item.CreatedAt)
}

// IncrementReplyCount 原子递增指定有效根评论的子回复数，返回受影响行数。
func (r *sqlRepository) IncrementReplyCount(ctx context.Context, id int64) (int64, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE comment SET reply_count = reply_count + 1 WHERE id = ? AND status = 1", id)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// DecrementReplyCount 原子递减指定有效根评论的子回复数（下限为 0）。
func (r *sqlRepository) DecrementReplyCount(ctx context.Context, rootID int64) error {
	return r.exec(ctx, "UPDATE comment SET reply_count = GREATEST(reply_count - 1, 0) WHERE id = ? AND status = 1", rootID)
}

// SoftDeleteComment 逻辑删除指定有效评论并取消置顶，返回是否删除成功。
func (r *sqlRepository) SoftDeleteComment(ctx context.Context, id int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE comment SET status = 2, is_pinned = 0 WHERE id = ? AND status = 1", id)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// SoftDeleteReplies 逻辑删除指定根评论下的全部有效子回复，返回实际删除条数。
func (r *sqlRepository) SoftDeleteReplies(ctx context.Context, rootID int64) (int64, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE comment SET status = 2, is_pinned = 0 WHERE root_id = ? AND status = 1", rootID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// DeleteReaction 删除指定用户对单条评论的表态记录。
func (r *sqlRepository) DeleteReaction(ctx context.Context, userID, commentID int64) error {
	return r.exec(ctx, "DELETE FROM comment_reaction WHERE comment_id = ? AND user_id = ?", commentID, userID)
}

// UpsertReaction 插入或更新指定用户对单条评论的表态类型。
func (r *sqlRepository) UpsertReaction(ctx context.Context, id, userID, commentID int64, kind uint8) error {
	return r.exec(ctx, `INSERT INTO comment_reaction (id,comment_id,user_id,reaction_type) VALUES (?,?,?,?) AS incoming
		ON DUPLICATE KEY UPDATE reaction_type = incoming.reaction_type`, id, commentID, userID, kind)
}

// SetUPLiked 更新单条评论的 UP 主点赞标记。
func (r *sqlRepository) SetUPLiked(ctx context.Context, id int64, upLiked bool) error {
	return r.exec(ctx, "UPDATE comment SET is_up_liked = ? WHERE id = ?", upLiked, id)
}

// ApplyLikeDelta 对单条评论的派生点赞数执行原子增减（下限截断为 0）。
func (r *sqlRepository) ApplyLikeDelta(ctx context.Context, id, delta int64) error {
	return r.exec(ctx, "UPDATE comment SET like_count = GREATEST(like_count + ?, 0) WHERE id = ?", delta, id)
}

// FindAuthorsByIDs 批量查询一组评论的作者用户 ID 映射。
func (r *sqlRepository) FindAuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	query, args, err := sqlx.In("SELECT id, user_id FROM comment WHERE id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ID     int64 `db:"id"`
		UserID int64 `db:"user_id"`
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row.UserID
	}
	return result, nil
}

// ClearOtherPins 清除指定视频下除目标评论外的其他置顶根评论标记。
func (r *sqlRepository) ClearOtherPins(ctx context.Context, videoID, id int64) error {
	return r.exec(ctx, "UPDATE comment SET is_pinned = 0 WHERE video_id = ? AND root_id = 0 AND status = 1 AND is_pinned = 1 AND id <> ?", videoID, id)
}

// SetPinned 设置或取消指定评论的置顶标记。
func (r *sqlRepository) SetPinned(ctx context.Context, id int64, wanted bool) error {
	return r.exec(ctx, "UPDATE comment SET is_pinned = ? WHERE id = ?", wanted, id)
}

// InsertStatOutbox 在事务内写入评论数变化的待投递统计增量记录。
func (r *sqlRepository) InsertStatOutbox(ctx context.Context, id, videoID, delta int64) error {
	return r.exec(ctx, "INSERT INTO comment_stat_outbox (id,video_id,comment_delta) VALUES (?,?,?)", id, videoID, delta)
}

// FindPendingStatOutbox 按主键顺序分批读取待投递的评论统计增量记录。
func (r *sqlRepository) FindPendingStatOutbox(ctx context.Context) ([]mq.VideoStatDelta, error) {
	var events []mq.VideoStatDelta
	err := r.db.SelectContext(ctx, &events, "SELECT id, video_id, comment_delta FROM comment_stat_outbox ORDER BY id LIMIT 100")
	return events, err
}

// DeleteStatOutbox 删除已确认投递至 RocketMQ 的评论统计待发记录。
func (r *sqlRepository) DeleteStatOutbox(ctx context.Context, id int64) error {
	return r.exec(ctx, "DELETE FROM comment_stat_outbox WHERE id = ?", id)
}

// exec 在当前事务或连接池上执行不返回结果集的写 SQL。
func (r *sqlRepository) exec(ctx context.Context, query string, args ...any) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query, args...)
	return err
}
