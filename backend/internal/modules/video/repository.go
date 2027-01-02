package video

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/pagination"
	"simple_bilibili/backend/internal/pkg/search"
	"simple_bilibili/backend/internal/pkg/tx"
)

const (
	videoColumns = "id, bv_id, author_id, category_id, title, COALESCE(description, '') AS description, cover_url, cover_thumb_url, duration_sec, status, published_at, scheduled_publish_at, created_at"
	statColumns  = "video_id, play_count, danmaku_count, like_count, coin_count, favorite_count, share_count, comment_count, hot_score"
	partColumns  = "id, video_id, part_index, title, duration_sec, raw_object_key, hls_master_url, hls_1080p_url, hls_720p_url, hls_480p_url, hls_360p_url, transcode_status, transcode_job_id, transcode_attempt, transcode_dispatch_at, transcode_lease_until"
)

// Repository 定义视频模块全部 MySQL 数据访问接口（仅限数据库读写，不含 Redis 与业务状态判定）。
type Repository interface {
	// InTransaction 在单个数据库事务中执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// VideosBriefByIDs 按主键批量查询视频的作者、标题与状态等简要字段。
	VideosBriefByIDs(ctx context.Context, ids []int64) ([]video, error)
	// Categories 查询全部启用状态的视频分区列表。
	Categories(ctx context.Context) ([]categoryListing, error)
	// CategoryEnabled 检查指定分区是否存在且处于启用状态。
	CategoryEnabled(ctx context.Context, id int32) (bool, error)
	// ByCode 按 BV 号查询完整视频记录，可选加排他行锁。
	ByCode(ctx context.Context, code string, lock bool) (video, error)
	// ByID 按主键 ID 查询完整视频记录，可选加排他行锁。
	ByID(ctx context.Context, id int64, lock bool) (video, error)
	// CountVideos 统计满足筛选条件的视频总数。
	CountVideos(ctx context.Context, f listFilter) (int64, error)
	// Latest 按最新时间倒序游标分页查询视频列表并返回总数。
	Latest(ctx context.Context, f listFilter) ([]video, int64, error)
	// MatchingIDs 查询满足筛选条件的全部视频主键 ID。
	MatchingIDs(ctx context.Context, f listFilter) ([]int64, error)
	// ListByIDs 按主键批量查询完整视频记录。
	ListByIDs(ctx context.Context, ids []int64) ([]video, error)
	// VideoCodesByIDs 按主键批量查询视频的 ID 与 BV 号。
	VideoCodesByIDs(ctx context.Context, ids []int64) ([]video, error)
	// CategoriesByIDs 按主键批量查询分区名称信息。
	CategoriesByIDs(ctx context.Context, ids []int64) ([]Category, error)
	// StatsByIDs 按视频主键批量查询统计表记录。
	StatsByIDs(ctx context.Context, ids []int64) ([]statistic, error)
	// PartsByVideoIDs 按视频主键批量查询分 P 列表并按分 P 序号排序。
	PartsByVideoIDs(ctx context.Context, ids []int64) ([]part, error)
	// PartSummariesByIDs 按分 P 主键批量查询分 P 摘要信息。
	PartSummariesByIDs(ctx context.Context, ids []int64) ([]PartSummary, error)
	// NotificationVideosByIDs 按主键批量查询通知展示所需的视频卡片字段。
	NotificationVideosByIDs(ctx context.Context, ids []int64) ([]NotificationVideo, error)
	// TagLinksByVideoIDs 按视频主键批量查询视频与标签的关联记录。
	TagLinksByVideoIDs(ctx context.Context, videoIDs []int64) ([]videoTagLink, error)
	// TagsByIDs 按标签主键批量查询标签字典记录。
	TagsByIDs(ctx context.Context, ids []int64) ([]tagRow, error)
	// RankBatch 按指定统计指标索引顺序扫描一批视频统计记录。
	RankBatch(ctx context.Context, order string, position *pagination.VideoCursor) ([]statistic, error)
	// HotRankVideo 查询单个视频用于同步热榜可见性的最小字段。
	HotRankVideo(ctx context.Context, id int64) (video, error)
	// ListCodesAfterForShare 分页带共享锁扫描大于指定游标的视频 ID 与 BV 号供布隆重建。
	ListCodesAfterForShare(ctx context.Context, lastID int64, limit int) ([]bloomCodeRow, error)
	// InsertVideo 插入一条新的视频主表记录。
	InsertVideo(ctx context.Context, row video) error
	// UpdateVideo 更新视频的元数据、封面、时长与发布状态字段。
	UpdateVideo(ctx context.Context, row video) error
	// UpdateVideoState 仅更新视频的总时长与发布状态字段。
	UpdateVideoState(ctx context.Context, row video) error
	// PublishScheduled 按预期预约时间条件原子地将定时稿件切换为已发布。
	PublishScheduled(ctx context.Context, id int64, expected, now time.Time) (bool, error)
	// InsertStat 为新投稿初始化视频统计表记录。
	InsertStat(ctx context.Context, id int64) error
	// InsertPart 插入单个视频分 P 记录。
	InsertPart(ctx context.Context, p part) error
	// ReusablePart 按原始对象键查询可复用的已转码成功分 P 记录。
	ReusablePart(ctx context.Context, key string) (part, error)
	// PartByID 按视频 ID 与分 P ID 查询指定分 P 记录。
	PartByID(ctx context.Context, videoID, partID int64) (part, error)
	// MovePartIndexes 将稿件现有分 P 序号临时移至负区间以避免重排唯一索引冲突。
	MovePartIndexes(ctx context.Context, id int64) error
	// UpdatePartPosition 更新保留分 P 的新序号与标题。
	UpdatePartPosition(ctx context.Context, p part) error
	// RemoveUnusedParts 删除编辑后不再保留的负序号分 P 记录。
	RemoveUnusedParts(ctx context.Context, id int64) error
	// ClearTags 清除视频当前的全部标签关联。
	ClearTags(ctx context.Context, id int64) error
	// EnsureTag 确保标签名称存在并返回其唯一标签 ID。
	EnsureTag(ctx context.Context, id int64, name string) (int64, error)
	// LinkTag 建立视频与标签的关联记录。
	LinkTag(ctx context.Context, linkID, videoID, tagID int64) error
	// SchedulePart 重置分 P 为待转码状态并更新任务编号与计划投递时间。
	SchedulePart(ctx context.Context, p part) error
	// AbandonDispatch 清空下架稿件下所有分 P 的待投递时间与执行租约。
	AbandonDispatch(ctx context.Context, id int64) error
	// SetAutomaticCover 在视频尚未配置封面且未下架时条件回写自动截取的封面与缩略图。
	SetAutomaticCover(ctx context.Context, id int64, url, thumbURL string) error
	// SetCoverThumb 在封面地址未变更且未下架时条件回写封面缩略图地址。
	SetCoverThumb(ctx context.Context, id int64, expectedCoverURL, thumbURL string) error
	// CountCoverRefs 统计引用指定封面地址的稿件数量。
	CountCoverRefs(ctx context.Context, coverURL string) (int64, error)
	// ReferencedRawKeys 批量检查一组原始上传对象键中仍被分 P 引用的集合。
	ReferencedRawKeys(ctx context.Context, keys []string) (map[string]bool, error)
	// DueParts 查询已到投递时间或执行租约过期的待恢复分 P 列表。
	DueParts(ctx context.Context, now time.Time) ([]part, error)
	// StartPart 原子将待转码分 P 切换为运行中并设置执行租约。
	StartPart(ctx context.Context, p part, lease time.Time) error
	// MarkDispatched 在消息投递成功后清除分 P 的待投递时间戳。
	MarkDispatched(ctx context.Context, p part) error
	// FinishPart 写入分 P 转码产物地址、时长与最终状态。
	FinishPart(ctx context.Context, p part) error
	// ExtendPartLease 为长视频转码延长分 P 执行租约截止时间。
	ExtendPartLease(ctx context.Context, p part, lease time.Time) error
	// HotRankingCutover 读取衰减热榜迁移脚本的应用毫秒时间戳。
	HotRankingCutover(ctx context.Context) (int64, error)
	// HotScore 查询单个视频当前持久化的热度排序分。
	HotScore(ctx context.Context, videoID int64) (float64, error)
	// SetHotScore 更新单个视频的热度排序分。
	SetHotScore(ctx context.Context, videoID int64, score float64) error
	// VideoCodeByID 按主键查询单个视频的公开 BV 号。
	VideoCodeByID(ctx context.Context, id int64) (string, error)
	// InsertStatEvent 幂等写入视频统计增量去重记录，返回本次是否首次插入。
	InsertStatEvent(ctx context.Context, id, videoID int64) (bool, error)
	// UpdateStat 按事件中的非零增量字段原子累加视频统计计数。
	UpdateStat(ctx context.Context, event mq.VideoStatDelta) (bool, error)
	// TopHotVideoIDs 按热度排序分倒序查询前 N 个视频 ID。
	TopHotVideoIDs(ctx context.Context, limit int) ([]int64, error)
	// ListActiveBanners 查询当前生效时段内的启用首页轮播图列表。
	ListActiveBanners(ctx context.Context) ([]BannerRecord, error)
	// RecallMetaByIDs 批量查询候选视频的作者与分区元数据，可选仅保留已发布稿件。
	RecallMetaByIDs(ctx context.Context, ids []int64, publishedOnly bool) (map[int64]RecallMeta, error)
	// TagIDsByVideoIDs 批量查询多个视频关联的标签 ID 列表。
	TagIDsByVideoIDs(ctx context.Context, ids []int64) (map[int64][]int64, error)
	// RecentVideoIDsByTags 按标签列表倒序召回近期视频 ID。
	RecentVideoIDsByTags(ctx context.Context, tagIDs []int64, limit int) ([]int64, error)
	// LatestPublishedIDs 按分区或作者条件倒序召回最新已发布视频 ID。
	LatestPublishedIDs(ctx context.Context, categoryID int32, authorID int64, limit int) ([]int64, error)
	// HotScoresByVideoIDs 批量查询候选视频当前记录的热度得分。
	HotScoresByVideoIDs(ctx context.Context, ids []int64) (map[int64]float64, error)
}

var _ Repository = (*sqlRepository)(nil)

// sqlRepository 是视频模块的 MySQL 仓储实现。
type sqlRepository struct {
	db *sqlx.DB // MySQL 数据库连接池
}

// NewRepository 创建基于 MySQL 的视频模块仓储实例。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务中执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// selectByIDs 展开 IN 参数并执行批量主键查询。
func (r *sqlRepository) selectByIDs(ctx context.Context, dst any, query string, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	query, args, err := sqlx.In(query, ids)
	if err != nil {
		return fmt.Errorf("构造视频模块批量查询: %w", err)
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), dst, r.db.Rebind(query), args...); err != nil {
		return fmt.Errorf("执行视频模块批量查询: %w", err)
	}
	return nil
}

// filterSQL 按查询筛选条件构造 WHERE 子句与绑定参数。
func filterSQL(f listFilter) (string, []any) {
	where := " FROM video WHERE "
	var args []any
	switch {
	case !f.Mine:
		where += "status = ?"
		args = append(args, statusPublished)
	case f.Status != nil:
		where += "status = ?"
		args = append(args, *f.Status)
	default:
		where += "status <> ?"
		args = append(args, statusWithdrawn)
	}
	if f.AuthorID != 0 {
		where += " AND author_id = ?"
		args = append(args, f.AuthorID)
	}
	if f.CategoryID != 0 {
		where += " AND category_id = ?"
		args = append(args, f.CategoryID)
	}
	if f.Keyword != "" {
		where += " AND title LIKE ? ESCAPE '!'"
		args = append(args, search.ContainsPattern(f.Keyword))
	}
	return where, args
}

// VideosBriefByIDs 按主键批量查询视频的作者、标题与状态等简要字段。
func (r *sqlRepository) VideosBriefByIDs(ctx context.Context, ids []int64) ([]video, error) {
	rows := []video{}
	if len(ids) == 0 {
		return rows, nil
	}
	query, args, err := sqlx.In("SELECT id, author_id, title, status FROM video WHERE id IN (?)", ids)
	if err != nil {
		return nil, fmt.Errorf("构造视频批量查询: %w", err)
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("批量查询视频: %w", err)
	}
	return rows, nil
}

// Categories 查询全部启用状态的视频分区列表。
func (r *sqlRepository) Categories(ctx context.Context) ([]categoryListing, error) {
	rows := []categoryListing{}
	err := r.db.SelectContext(ctx, &rows, "SELECT id, name, sort_order FROM category WHERE status = 1 ORDER BY sort_order, id")
	return rows, err
}

// CategoryEnabled 检查指定分区是否存在且处于启用状态。
func (r *sqlRepository) CategoryEnabled(ctx context.Context, id int32) (bool, error) {
	var enabled bool
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &enabled, "SELECT EXISTS(SELECT 1 FROM category WHERE id = ? AND status = 1)", id)
	return enabled, err
}

// ByCode 按 BV 号查询完整视频记录，可选加排他行锁。
func (r *sqlRepository) ByCode(ctx context.Context, code string, lock bool) (video, error) {
	query := "SELECT " + videoColumns + " FROM video WHERE bv_id = ?"
	if lock {
		query += " FOR UPDATE"
	}
	var row video
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, query, code)
	return row, err
}

// ByID 按主键 ID 查询完整视频记录，可选加排他行锁。
func (r *sqlRepository) ByID(ctx context.Context, id int64, lock bool) (video, error) {
	query := "SELECT " + videoColumns + " FROM video WHERE id = ?"
	if lock {
		query += " FOR UPDATE"
	}
	var row video
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, query, id)
	return row, err
}

// CountVideos 统计满足筛选条件的视频总数。
func (r *sqlRepository) CountVideos(ctx context.Context, f listFilter) (int64, error) {
	where, args := filterSQL(f)
	var total int64
	if err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &total, "SELECT COUNT(*)"+where, args...); err != nil {
		return 0, fmt.Errorf("统计视频列表: %w", err)
	}
	return total, nil
}

// Latest 按最新时间倒序游标分页查询视频列表并返回总数。
func (r *sqlRepository) Latest(ctx context.Context, f listFilter) ([]video, int64, error) {
	where, args := filterSQL(f)
	var total int64
	if err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &total, "SELECT COUNT(*)"+where, args...); err != nil {
		return nil, 0, fmt.Errorf("统计视频列表: %w", err)
	}
	column := "published_at"
	if f.Mine {
		column = "created_at"
	}
	if cursor := f.Cursor; cursor != nil {
		if !f.Mine && *cursor.TimeNS == unpublishedTimeNS {
			where += " AND published_at IS NULL AND id < ?"
			args = append(args, cursor.ID)
		} else {
			at := time.Unix(0, *cursor.TimeNS).UTC()
			where += " AND (" + column + " < ? OR (" + column + " = ? AND id < ?)"
			if !f.Mine {
				where += " OR published_at IS NULL"
			}
			where += ")"
			args = append(args, at, at, cursor.ID)
		}
	}
	rows := []video{}
	query := "SELECT " + videoColumns + where + " ORDER BY " + column + " DESC, id DESC LIMIT ?"
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, query, append(args, f.Size+1)...); err != nil {
		return nil, 0, fmt.Errorf("读取视频列表: %w", err)
	}
	return rows, total, nil
}

// MatchingIDs 查询满足筛选条件的全部视频主键 ID。
func (r *sqlRepository) MatchingIDs(ctx context.Context, f listFilter) ([]int64, error) {
	where, args := filterSQL(f)
	var ids []int64
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &ids, "SELECT id"+where, args...)
	return ids, err
}

// ListByIDs 按主键批量查询完整视频记录。
func (r *sqlRepository) ListByIDs(ctx context.Context, ids []int64) ([]video, error) {
	rows := []video{}
	err := r.selectByIDs(ctx, &rows, "SELECT "+videoColumns+" FROM video WHERE id IN (?)", ids)
	return rows, err
}

// VideoCodesByIDs 按主键批量查询视频的 ID 与 BV 号。
func (r *sqlRepository) VideoCodesByIDs(ctx context.Context, ids []int64) ([]video, error) {
	var rows []video
	err := r.selectByIDs(ctx, &rows, "SELECT id,bv_id FROM video WHERE id IN (?)", ids)
	return rows, err
}

// CategoriesByIDs 按主键批量查询分区名称信息。
func (r *sqlRepository) CategoriesByIDs(ctx context.Context, ids []int64) ([]Category, error) {
	rows := []Category{}
	err := r.selectByIDs(ctx, &rows, "SELECT id, name FROM category WHERE id IN (?)", ids)
	return rows, err
}

// StatsByIDs 按视频主键批量查询统计表记录。
func (r *sqlRepository) StatsByIDs(ctx context.Context, ids []int64) ([]statistic, error) {
	rows := []statistic{}
	err := r.selectByIDs(ctx, &rows, "SELECT "+statColumns+" FROM video_stat WHERE video_id IN (?)", ids)
	return rows, err
}

// PartsByVideoIDs 按视频主键批量查询分 P 列表并按分 P 序号排序。
func (r *sqlRepository) PartsByVideoIDs(ctx context.Context, ids []int64) ([]part, error) {
	rows := []part{}
	err := r.selectByIDs(ctx, &rows, "SELECT "+partColumns+" FROM video_part WHERE video_id IN (?) ORDER BY video_id, part_index", ids)
	return rows, err
}

// PartSummariesByIDs 按分 P 主键批量查询分 P 摘要信息。
func (r *sqlRepository) PartSummariesByIDs(ctx context.Context, ids []int64) ([]PartSummary, error) {
	var rows []PartSummary
	err := r.selectByIDs(ctx, &rows, "SELECT id, video_id, part_index, title, duration_sec FROM video_part WHERE id IN (?)", ids)
	return rows, err
}

// NotificationVideosByIDs 按主键批量查询通知展示所需的视频卡片字段。
func (r *sqlRepository) NotificationVideosByIDs(ctx context.Context, ids []int64) ([]NotificationVideo, error) {
	var rows []NotificationVideo
	err := r.selectByIDs(ctx, &rows, "SELECT id, bv_id, title, cover_url FROM video WHERE id IN (?)", ids)
	return rows, err
}

// TagLinksByVideoIDs 按视频主键批量查询视频与标签的关联记录。
func (r *sqlRepository) TagLinksByVideoIDs(ctx context.Context, videoIDs []int64) ([]videoTagLink, error) {
	var links []videoTagLink
	err := r.selectByIDs(ctx, &links, "SELECT video_id, tag_id FROM video_tag WHERE video_id IN (?) ORDER BY video_id, id", videoIDs)
	return links, err
}

// TagsByIDs 按标签主键批量查询标签字典记录。
func (r *sqlRepository) TagsByIDs(ctx context.Context, ids []int64) ([]tagRow, error) {
	var rows []tagRow
	err := r.selectByIDs(ctx, &rows, "SELECT id, name FROM tag WHERE id IN (?)", ids)
	return rows, err
}

// RankBatch 按指定统计指标索引顺序扫描一批视频统计记录。
func (r *sqlRepository) RankBatch(ctx context.Context, order string, position *pagination.VideoCursor) ([]statistic, error) {
	var metric, index string
	switch order {
	case pagination.Play:
		metric, index = "play_count", "idx_video_stat_play"
	case pagination.Danmaku:
		metric, index = "danmaku_count", "idx_video_stat_danmaku"
	case pagination.Hot:
		metric, index = "hot_score", "idx_video_stat_hot"
	default:
		return nil, fmt.Errorf("无效的视频统计排序 %q", order)
	}
	query := "SELECT video_id, " + metric + " FROM video_stat FORCE INDEX (" + index + ")"
	var args []any
	if position != nil {
		var value any
		if order == pagination.Hot {
			value = *position.Score
		} else {
			value = *position.Count
		}
		query += " WHERE (" + metric + " < ? OR (" + metric + " = ? AND video_id < ?))"
		args = append(args, value, value, position.ID)
	}
	query += " ORDER BY " + metric + " DESC, video_id DESC LIMIT ?"
	var rows []statistic
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, query, append(args, rankBatchSize)...); err != nil {
		return nil, fmt.Errorf("读取视频统计索引: %w", err)
	}
	return rows, nil
}

// HotRankVideo 查询单个视频用于同步热榜可见性的最小字段。
func (r *sqlRepository) HotRankVideo(ctx context.Context, id int64) (video, error) {
	var row video
	err := r.db.GetContext(ctx, &row, "SELECT id, category_id, status FROM video WHERE id = ?", id)
	return row, err
}

// ListCodesAfterForShare 分页带共享锁扫描大于指定游标的视频 ID 与 BV 号供布隆重建。
func (r *sqlRepository) ListCodesAfterForShare(ctx context.Context, lastID int64, limit int) ([]bloomCodeRow, error) {
	var rows []bloomCodeRow
	// FOR SHARE 等待在开始双写前已登记、扫描时尚未提交的事务，
	// 后续新建则由双写覆盖。每页独立提交，不能用长事务快照或 SKIP LOCKED。
	err := r.db.SelectContext(ctx, &rows, "SELECT id,bv_id FROM video WHERE id > ? ORDER BY id LIMIT ? FOR SHARE", lastID, limit)
	return rows, err
}

// InsertVideo 插入一条新的视频主表记录。
func (r *sqlRepository) InsertVideo(ctx context.Context, row video) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO video
		(id,bv_id,author_id,category_id,title,description,cover_url,cover_thumb_url,duration_sec,status,published_at,scheduled_publish_at,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`, row.ID, row.BVID, row.AuthorID, row.CategoryID, row.Title, row.Description, row.CoverURL, row.CoverThumbURL,
		row.DurationSec, row.Status, row.PublishedAt, row.ScheduledPublishAt, row.CreatedAt)
	return err
}

// UpdateVideo 更新视频的元数据、封面、时长与发布状态字段。
func (r *sqlRepository) UpdateVideo(ctx context.Context, row video) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `UPDATE video SET category_id = ?, title = ?, description = ?,
		cover_url = ?, cover_thumb_url = ?, duration_sec = ?, status = ?, published_at = ?, scheduled_publish_at = ? WHERE id = ?`, row.CategoryID, row.Title, row.Description,
		row.CoverURL, row.CoverThumbURL, row.DurationSec, row.Status, row.PublishedAt, row.ScheduledPublishAt, row.ID)
	return err
}

// UpdateVideoState 仅更新视频的总时长与发布状态字段。
func (r *sqlRepository) UpdateVideoState(ctx context.Context, row video) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video SET duration_sec = ?, status = ?, published_at = ?, scheduled_publish_at = ? WHERE id = ?",
		row.DurationSec, row.Status, row.PublishedAt, row.ScheduledPublishAt, row.ID)
	return err
}

// PublishScheduled 按预期预约时间条件原子地将定时稿件切换为已发布。
func (r *sqlRepository) PublishScheduled(ctx context.Context, id int64, expected, now time.Time) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, `UPDATE video
		SET status = ?, published_at = ?, scheduled_publish_at = NULL
		WHERE id = ? AND status = ? AND scheduled_publish_at = ?`,
		statusPublished, now.Truncate(time.Second), id, statusScheduled, expected)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// InsertStat 为新投稿初始化视频统计表记录。
func (r *sqlRepository) InsertStat(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT INTO video_stat (video_id) VALUES (?)", id)
	return err
}

// InsertPart 插入单个视频分 P 记录。
func (r *sqlRepository) InsertPart(ctx context.Context, p part) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO video_part
		(id,video_id,part_index,title,duration_sec,raw_object_key,hls_master_url,hls_1080p_url,hls_720p_url,hls_480p_url,hls_360p_url,
		 transcode_status,transcode_job_id,transcode_attempt,transcode_dispatch_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, p.ID, p.VideoID, p.Index, p.Title, p.Duration, p.RawKey,
		p.HLSMaster, p.HLS1080, p.HLS720, p.HLS480, p.HLS360, p.Status, p.JobID, p.Attempt, p.DispatchAt)
	return err
}

// ReusablePart 按原始对象键查询可复用的已转码成功分 P 记录。
func (r *sqlRepository) ReusablePart(ctx context.Context, key string) (part, error) {
	var row part
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row,
		"SELECT "+partColumns+" FROM video_part WHERE raw_object_key = ? AND transcode_status = ? ORDER BY id LIMIT 1", key, partSucceeded)
	return row, err
}

// PartByID 按视频 ID 与分 P ID 查询指定分 P 记录。
func (r *sqlRepository) PartByID(ctx context.Context, videoID, partID int64) (part, error) {
	var row part
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+partColumns+" FROM video_part WHERE video_id = ? AND id = ?", videoID, partID)
	return row, err
}

// MovePartIndexes 将稿件现有分 P 序号临时移至负区间以避免重排唯一索引冲突。
func (r *sqlRepository) MovePartIndexes(ctx context.Context, id int64) error {
	// 先移入负数区间，避免调换两个选集时触发序号唯一约束。
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video_part SET part_index = -part_index WHERE video_id = ?", id)
	return err
}

// UpdatePartPosition 更新保留分 P 的新序号与标题。
func (r *sqlRepository) UpdatePartPosition(ctx context.Context, p part) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video_part SET part_index = ?, title = ? WHERE id = ?", p.Index, p.Title, p.ID)
	return err
}

// RemoveUnusedParts 删除编辑后不再保留的负序号分 P 记录。
func (r *sqlRepository) RemoveUnusedParts(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM video_part WHERE video_id = ? AND part_index < 0", id)
	return err
}

// ClearTags 清除视频当前的全部标签关联。
func (r *sqlRepository) ClearTags(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM video_tag WHERE video_id = ?", id)
	return err
}

// EnsureTag 确保标签名称存在并返回其唯一标签 ID。
func (r *sqlRepository) EnsureTag(ctx context.Context, id int64, name string) (int64, error) {
	conn := tx.Executor(ctx, r.db)
	_, err := conn.ExecContext(ctx, "INSERT INTO tag (id, name) VALUES (?, ?) ON DUPLICATE KEY UPDATE name = tag.name", id, name)
	if err != nil {
		return 0, err
	}
	if err := sqlx.GetContext(ctx, conn, &id, "SELECT id FROM tag WHERE name = ?", name); err != nil {
		return 0, err
	}
	return id, nil
}

// LinkTag 建立视频与标签的关联记录。
func (r *sqlRepository) LinkTag(ctx context.Context, linkID, videoID, tagID int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT INTO video_tag (id, video_id, tag_id) VALUES (?, ?, ?)", linkID, videoID, tagID)
	return err
}

// SchedulePart 重置分 P 为待转码状态并更新任务编号与计划投递时间。
func (r *sqlRepository) SchedulePart(ctx context.Context, p part) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `UPDATE video_part SET transcode_status = ?, transcode_job_id = ?,
		transcode_attempt = ?, transcode_dispatch_at = ?, transcode_lease_until = NULL WHERE id = ?`,
		partWaiting, p.JobID, p.Attempt, p.DispatchAt, p.ID)
	return err
}

// AbandonDispatch 清空下架稿件下所有分 P 的待投递时间与执行租约。
func (r *sqlRepository) AbandonDispatch(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video_part SET transcode_dispatch_at = NULL, transcode_lease_until = NULL WHERE video_id = ?", id)
	return err
}

// SetAutomaticCover 在视频尚未配置封面且未下架时条件回写自动截取的封面与缩略图。
func (r *sqlRepository) SetAutomaticCover(ctx context.Context, id int64, url, thumbURL string) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"UPDATE video SET cover_url = ?, cover_thumb_url = ? WHERE id = ? AND cover_url = '' AND status <> ?",
		url, thumbURL, id, statusWithdrawn)
	if err != nil {
		return fmt.Errorf("回写默认封面: %w", err)
	}
	return nil
}

// SetCoverThumb 在封面地址未变更且未下架时条件回写封面缩略图地址。
func (r *sqlRepository) SetCoverThumb(ctx context.Context, id int64, expectedCoverURL, thumbURL string) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"UPDATE video SET cover_thumb_url = ? WHERE id = ? AND cover_url = ? AND status <> ?",
		thumbURL, id, expectedCoverURL, statusWithdrawn)
	if err != nil {
		return fmt.Errorf("回写封面缩略图: %w", err)
	}
	return nil
}

// CountCoverRefs 统计引用指定封面地址的稿件数量。
func (r *sqlRepository) CountCoverRefs(ctx context.Context, coverURL string) (int64, error) {
	var count int64
	if err := r.db.GetContext(ctx, &count, "SELECT COUNT(*) FROM video WHERE cover_url = ?", coverURL); err != nil {
		return 0, fmt.Errorf("统计封面引用数: %w", err)
	}
	return count, nil
}

// ReferencedRawKeys 批量检查一组原始上传对象键中仍被分 P 引用的集合。
func (r *sqlRepository) ReferencedRawKeys(ctx context.Context, keys []string) (map[string]bool, error) {
	referenced := make(map[string]bool)
	if len(keys) == 0 {
		return referenced, nil
	}
	query, args, err := sqlx.In("SELECT DISTINCT raw_object_key FROM video_part WHERE raw_object_key IN (?)", keys)
	if err != nil {
		return nil, fmt.Errorf("构造分 P 原始对象批量查询: %w", err)
	}
	var found []string
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &found, r.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("批量查询分 P 引用的原始对象: %w", err)
	}
	for _, key := range found {
		referenced[key] = true
	}
	return referenced, nil
}

// DueParts 查询已到投递时间或执行租约过期的待恢复分 P 列表。
func (r *sqlRepository) DueParts(ctx context.Context, now time.Time) ([]part, error) {
	var rows []part
	err := r.db.SelectContext(ctx, &rows, "SELECT "+partColumns+` FROM video_part
		WHERE (transcode_status = ? AND transcode_dispatch_at <= ?)
		   OR (transcode_status = ? AND transcode_lease_until <= ?)
		ORDER BY id LIMIT 32`, partWaiting, now, partRunning, now)
	return rows, err
}

// StartPart 原子将待转码分 P 切换为运行中并设置执行租约。
func (r *sqlRepository) StartPart(ctx context.Context, p part, lease time.Time) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `UPDATE video_part SET transcode_status = ?, transcode_dispatch_at = NULL,
		transcode_lease_until = ? WHERE id = ? AND transcode_job_id = ? AND transcode_status = ?`,
		partRunning, lease, p.ID, p.JobID, partWaiting)
	return err
}

// MarkDispatched 在消息投递成功后清除分 P 的待投递时间戳。
func (r *sqlRepository) MarkDispatched(ctx context.Context, p part) error {
	_, err := r.db.ExecContext(ctx, `UPDATE video_part SET transcode_dispatch_at = NULL WHERE id = ?
		AND transcode_job_id = ? AND transcode_status = ? AND transcode_dispatch_at IS NOT NULL`, p.ID, p.JobID, partWaiting)
	return err
}

// FinishPart 写入分 P 转码产物地址、时长与最终状态。
func (r *sqlRepository) FinishPart(ctx context.Context, p part) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `UPDATE video_part SET duration_sec = ?, hls_master_url = ?, hls_1080p_url = ?,
		hls_720p_url = ?, hls_480p_url = ?, hls_360p_url = ?, transcode_status = ?, transcode_dispatch_at = NULL, transcode_lease_until = NULL
		WHERE id = ? AND transcode_job_id = ?`, p.Duration, p.HLSMaster, p.HLS1080, p.HLS720, p.HLS480, p.HLS360, p.Status, p.ID, p.JobID)
	return err
}

// ExtendPartLease 为长视频转码延长分 P 执行租约截止时间。
func (r *sqlRepository) ExtendPartLease(ctx context.Context, p part, lease time.Time) error {
	_, err := r.db.ExecContext(ctx, `UPDATE video_part SET transcode_lease_until = ?
		WHERE id = ? AND transcode_job_id = ? AND transcode_status = ?`,
		lease, p.ID, p.JobID, partRunning)
	return err
}

// HotRankingCutover 读取衰减热榜迁移脚本的应用毫秒时间戳。
func (r *sqlRepository) HotRankingCutover(ctx context.Context) (int64, error) {
	var seconds int64
	err := r.db.GetContext(ctx, &seconds, "SELECT UNIX_TIMESTAMP(applied_at) FROM schema_migrations WHERE version = ?", "0012_decayed_hot_ranking.up.sql")
	return seconds * 1000, err
}

// HotScore 查询单个视频当前持久化的热度排序分。
func (r *sqlRepository) HotScore(ctx context.Context, videoID int64) (float64, error) {
	var score float64
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &score, "SELECT hot_score FROM video_stat WHERE video_id = ?", videoID)
	return score, err
}

// SetHotScore 更新单个视频的热度排序分。
func (r *sqlRepository) SetHotScore(ctx context.Context, videoID int64, score float64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video_stat SET hot_score = ? WHERE video_id = ?", score, videoID)
	return err
}

// VideoCodeByID 按主键查询单个视频的公开 BV 号。
func (r *sqlRepository) VideoCodeByID(ctx context.Context, id int64) (string, error) {
	var bvid string
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &bvid, "SELECT bv_id FROM video WHERE id = ?", id)
	return bvid, err
}

// InsertStatEvent 幂等写入视频统计增量去重记录，返回本次是否首次插入。
func (r *sqlRepository) InsertStatEvent(ctx context.Context, id, videoID int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT IGNORE INTO video_stat_event (id, video_id) VALUES (?, ?)", id, videoID)
	if err != nil {
		return false, fmt.Errorf("写入视频统计处理记录: %w", err)
	}
	inserted, err := result.RowsAffected()
	return inserted > 0, err
}

// UpdateStat 按事件中的非零增量字段原子累加视频统计计数。
func (r *sqlRepository) UpdateStat(ctx context.Context, event mq.VideoStatDelta) (bool, error) {
	fields := []struct {
		column string // 统计表字段名
		delta  int64  // 对应增量值
	}{
		{"play_count", event.PlayDelta}, {"danmaku_count", event.DanmakuDelta}, {"like_count", event.LikeDelta},
		{"coin_count", event.CoinDelta}, {"favorite_count", event.FavoriteDelta}, {"share_count", event.ShareDelta}, {"comment_count", event.CommentDelta},
	}
	updates := make([]string, 0, len(fields))
	args := make([]any, 0, len(fields)+1)
	for _, field := range fields {
		if field.delta == 0 {
			continue
		}
		if field.column == "like_count" {
			updates = append(updates, "like_count = GREATEST(like_count + ?, 0)")
		} else {
			updates = append(updates, field.column+" = "+field.column+" + ?")
		}
		args = append(args, field.delta)
	}
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE video_stat SET "+strings.Join(updates, ", ")+" WHERE video_id = ?", append(args, event.VideoID)...)
	if err != nil {
		return false, fmt.Errorf("更新视频统计: %w", err)
	}
	changed, err := result.RowsAffected()
	return changed == 1, err
}

// TopHotVideoIDs 按热度排序分倒序查询前 N 个视频 ID。
func (r *sqlRepository) TopHotVideoIDs(ctx context.Context, limit int) ([]int64, error) {
	if limit <= 0 {
		return nil, nil
	}
	var ids []int64
	err := r.db.SelectContext(ctx, &ids, "SELECT video_id FROM video_stat ORDER BY hot_score DESC, video_id DESC LIMIT ?", limit)
	return ids, err
}

// ListActiveBanners 查询当前生效时段内的启用首页轮播图列表。
func (r *sqlRepository) ListActiveBanners(ctx context.Context) ([]BannerRecord, error) {
	rows := []BannerRecord{}
	err := r.db.SelectContext(ctx, &rows, `SELECT id, title, image_url, link_url, sort_order FROM home_banner
		WHERE status = 1 AND (starts_at IS NULL OR starts_at <= NOW()) AND (ends_at IS NULL OR ends_at >= NOW())
		ORDER BY sort_order, id`)
	return rows, err
}

// RecallMetaByIDs 批量查询候选视频的作者与分区元数据，可选仅保留已发布稿件。
func (r *sqlRepository) RecallMetaByIDs(ctx context.Context, ids []int64, publishedOnly bool) (map[int64]RecallMeta, error) {
	result := make(map[int64]RecallMeta, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	query := "SELECT id, author_id, category_id FROM video WHERE id IN (?)"
	if publishedOnly {
		query += " AND status = 3"
	}
	var rows []RecallMeta
	if err := r.selectByIDs(ctx, &rows, query, ids); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row
	}
	return result, nil
}

// TagIDsByVideoIDs 批量查询多个视频关联的标签 ID 列表。
func (r *sqlRepository) TagIDsByVideoIDs(ctx context.Context, ids []int64) (map[int64][]int64, error) {
	result := make(map[int64][]int64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	var rows []videoTagLink
	if err := r.selectByIDs(ctx, &rows, "SELECT video_id, tag_id FROM video_tag WHERE video_id IN (?)", ids); err != nil {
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
	query, args, err := sqlx.In(`SELECT DISTINCT video_id FROM video_tag FORCE INDEX (idx_video_tag_reverse)
		WHERE tag_id IN (?) ORDER BY video_id DESC LIMIT ?`, tagIDs, limit)
	if err != nil {
		return nil, err
	}
	var ids []int64
	err = r.db.SelectContext(ctx, &ids, r.db.Rebind(query), args...)
	return ids, err
}

// LatestPublishedIDs 按分区或作者条件倒序召回最新已发布视频 ID。
func (r *sqlRepository) LatestPublishedIDs(ctx context.Context, categoryID int32, authorID int64, limit int) ([]int64, error) {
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

// HotScoresByVideoIDs 批量查询候选视频当前记录的热度得分。
func (r *sqlRepository) HotScoresByVideoIDs(ctx context.Context, ids []int64) (map[int64]float64, error) {
	result := make(map[int64]float64, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	var rows []rankedScoreRow
	if err := r.selectByIDs(ctx, &rows, "SELECT video_id, hot_score FROM video_stat WHERE video_id IN (?)", ids); err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row.Score
	}
	return result, nil
}
