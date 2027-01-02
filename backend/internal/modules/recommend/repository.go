package recommend

import (
	"context"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const videoInfoColumns = "id, author_id, category_id"

// Repository 定义推荐模块全部 MySQL 数据访问接口。
type Repository interface {
	// InTransaction 在单个数据库事务中执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// VideosByIDs 批量查询视频的作者与分区元数据，可选仅保留已发布稿件。
	VideosByIDs(ctx context.Context, ids []int64, publishedOnly bool) (map[int64]videoInfo, error)
	// TagsByVideoIDs 批量查询多个视频关联的标签 ID 列表。
	TagsByVideoIDs(ctx context.Context, ids []int64) (map[int64][]int64, error)
	// RecentVideoIDsByTags 按标签列表倒序召回近期视频 ID。
	RecentVideoIDsByTags(ctx context.Context, tagIDs []int64, limit int) ([]int64, error)
	// LatestVideoIDs 按分区或作者条件倒序召回最新已发布视频 ID。
	LatestVideoIDs(ctx context.Context, categoryID int32, authorID int64, limit int) ([]int64, error)
	// RecentWatchedVideoIDs 查询用户在指定时间窗口内已观看过的候选视频集合。
	RecentWatchedVideoIDs(ctx context.Context, userID int64, ids []int64, since time.Time) (map[int64]bool, error)
	// HotScoresByVideoIDs 批量查询候选视频当前记录的热度得分。
	HotScoresByVideoIDs(ctx context.Context, ids []int64) (map[int64]float64, error)
	// InsertBehaviors 幂等写入一批用户行为事件，仅返回本次实际新增的事件切片。
	InsertBehaviors(ctx context.Context, batch []mq.UserBehaviorEvent) ([]mq.UserBehaviorEvent, error)
	// ListActiveBanners 查询当前生效时段内的启用首页轮播图列表。
	ListActiveBanners(ctx context.Context) ([]BannerRecord, error)
}

var _ Repository = (*sqlRepository)(nil)

// sqlRepository 是推荐模块的 MySQL 仓储实现。
type sqlRepository struct {
	db *sqlx.DB // MySQL 数据库连接池
}

// NewRepository 创建基于 MySQL 的推荐模块仓储实例。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务中执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// selectIn 展开 IN 查询参数并执行批量查询。
func (r *sqlRepository) selectIn(ctx context.Context, result any, query string, params ...any) error {
	query, args, err := sqlx.In(query, params...)
	if err != nil {
		return err
	}
	return r.db.SelectContext(ctx, result, r.db.Rebind(query), args...)
}

// VideosByIDs 批量查询视频的作者与分区元数据，可选仅保留已发布稿件。
func (r *sqlRepository) VideosByIDs(ctx context.Context, ids []int64, publishedOnly bool) (map[int64]videoInfo, error) {
	result := make(map[int64]videoInfo, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	query := "SELECT " + videoInfoColumns + " FROM video WHERE id IN (?)"
	if publishedOnly {
		query += " AND status = 3"
	}
	var rows []videoInfo
	if err := r.selectIn(ctx, &rows, query, ids); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row
	}
	return result, nil
}

// TagsByVideoIDs 批量查询多个视频关联的标签 ID 列表。
func (r *sqlRepository) TagsByVideoIDs(ctx context.Context, ids []int64) (map[int64][]int64, error) {
	result := make(map[int64][]int64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	var rows []struct {
		VideoID int64 `db:"video_id"` // 视频主键 ID
		TagID   int64 `db:"tag_id"`   // 标签主键 ID
	}
	if err := r.selectIn(ctx, &rows, "SELECT video_id, tag_id FROM video_tag WHERE video_id IN (?)", ids); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.VideoID] = append(result[row.VideoID], row.TagID)
	}
	return result, nil
}

// RecentVideoIDsByTags 按标签列表倒序召回近期视频 ID。
func (r *sqlRepository) RecentVideoIDsByTags(ctx context.Context, tagIDs []int64, limit int) ([]int64, error) {
	if len(tagIDs) == 0 {
		return nil, nil
	}
	var ids []int64
	err := r.selectIn(ctx, &ids, `SELECT DISTINCT video_id FROM video_tag FORCE INDEX (idx_video_tag_reverse)
		WHERE tag_id IN (?) ORDER BY video_id DESC LIMIT ?`, tagIDs, limit)
	return ids, err
}

// LatestVideoIDs 按分区或作者条件倒序召回最新已发布视频 ID。
func (r *sqlRepository) LatestVideoIDs(ctx context.Context, categoryID int32, authorID int64, limit int) ([]int64, error) {
	index := "idx_video_status_published"
	where := " WHERE status = 3"
	var args []any
	if categoryID != 0 {
		index = "idx_video_category_status_published"
		where += " AND category_id = ?"
		args = append(args, categoryID)
	}
	if authorID != 0 {
		index = "idx_video_author_status_published"
		where += " AND author_id = ?"
		args = append(args, authorID)
	}
	var ids []int64
	query := "SELECT id FROM video FORCE INDEX (" + index + ")" + where + " ORDER BY published_at DESC, id DESC LIMIT ?"
	err := r.db.SelectContext(ctx, &ids, query, append(args, limit)...)
	return ids, err
}

// RecentWatchedVideoIDs 查询用户在指定时间窗口内已观看过的候选视频集合。
func (r *sqlRepository) RecentWatchedVideoIDs(ctx context.Context, userID int64, ids []int64, since time.Time) (map[int64]bool, error) {
	result := make(map[int64]bool)
	if len(ids) == 0 {
		return result, nil
	}
	var rows []int64
	err := r.selectIn(ctx, &rows, "SELECT video_id FROM watch_history WHERE user_id = ? AND video_id IN (?) AND watched_at >= ?", userID, ids, since)
	if err != nil {
		return nil, err
	}
	for _, id := range rows {
		result[id] = true
	}
	return result, nil
}

// HotScoresByVideoIDs 批量查询候选视频当前记录的热度得分。
func (r *sqlRepository) HotScoresByVideoIDs(ctx context.Context, ids []int64) (map[int64]float64, error) {
	result := make(map[int64]float64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	var rows []rankedVideo
	if err := r.selectIn(ctx, &rows, "SELECT video_id, hot_score FROM video_stat WHERE video_id IN (?)", ids); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row.Score
	}
	return result, nil
}

// InsertBehaviors 幂等写入一批用户行为事件，仅返回本次实际新增的事件切片。
func (r *sqlRepository) InsertBehaviors(ctx context.Context, batch []mq.UserBehaviorEvent) ([]mq.UserBehaviorEvent, error) {
	added := make([]mq.UserBehaviorEvent, 0, len(batch))
	conn := tx.Executor(ctx, r.db)
	for _, event := range batch {
		// MySQL 的批量受影响行数无法指出哪些行为重复，需要逐条读取结果。
		result, err := conn.ExecContext(ctx, `INSERT IGNORE INTO user_video_behavior
			(id, user_id, video_id, behavior_type, weight, created_at) VALUES (?,?,?,?,?,?)`,
			event.ID, event.UserID, event.VideoID, event.BehaviorType, event.Weight, event.CreatedAt)
		if err != nil {
			return nil, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			added = append(added, event)
		}
	}
	return added, nil
}

// ListActiveBanners 查询当前生效时段内的启用首页轮播图列表。
func (r *sqlRepository) ListActiveBanners(ctx context.Context) ([]BannerRecord, error) {
	rows := []BannerRecord{}
	err := r.db.SelectContext(ctx, &rows, `SELECT id, title, image_url, link_url, sort_order FROM home_banner
		WHERE status = 1 AND (starts_at IS NULL OR starts_at <= NOW()) AND (ends_at IS NULL OR ends_at >= NOW())
		ORDER BY sort_order, id`)
	return rows, err
}
