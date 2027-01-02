package danmaku

import (
	"context"
	"fmt"
	"strings"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const (
	danmakuColumns = "id, video_id, part_id, user_id, content, time_offset_ms, mode, font_size, color, created_at"
	deltaBatchSize = 100
)

// Repository 定义弹幕模块对 MySQL danmaku 与 danmaku_stat_outbox 表的全部单表存取接口。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// FindSegment 按视频、分 P 与时间分段查询历史弹幕列表。
	FindSegment(ctx context.Context, videoID, partID, segment int64) ([]Message, error)
	// BatchInsert 批量幂等插入弹幕记录，返回本次实际新增的行数。
	BatchInsert(ctx context.Context, items []Message) (int64, error)
	// InsertStatOutbox 在事务内写入本批实际新增弹幕数的待投递统计增量记录。
	InsertStatOutbox(ctx context.Context, id, videoID, count int64) error
	// FindPendingDeltas 按事件主键顺序分批读取待投递的弹幕统计增量。
	FindPendingDeltas(ctx context.Context) ([]mq.VideoStatDelta, error)
	// DeleteStatOutbox 删除已确认投递至 RocketMQ 的弹幕统计待发记录。
	DeleteStatOutbox(ctx context.Context, id int64) error
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的弹幕模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// FindSegment 按视频、分 P 与时间分段查询历史弹幕列表。
func (r *sqlRepository) FindSegment(ctx context.Context, videoID, partID, segment int64) ([]Message, error) {
	items := []Message{}
	start := segment * segmentDurationMS
	err := r.db.SelectContext(ctx, &items, "SELECT "+danmakuColumns+
		" FROM danmaku WHERE video_id = ? AND part_id = ? AND time_offset_ms >= ? AND time_offset_ms < ? ORDER BY time_offset_ms, id",
		videoID, partID, start, start+segmentDurationMS)
	return items, err
}

// BatchInsert 批量幂等插入弹幕记录，返回本次实际新增的行数。
func (r *sqlRepository) BatchInsert(ctx context.Context, items []Message) (int64, error) {
	var query strings.Builder
	query.WriteString("INSERT IGNORE INTO danmaku (" + danmakuColumns + ") VALUES ")
	args := make([]any, 0, len(items)*10)
	for i, item := range items {
		if i != 0 {
			query.WriteString(",")
		}
		query.WriteString("(?,?,?,?,?,?,?,?,?,?)")
		args = append(args, item.ID, item.VideoID, item.PartID, item.UserID, item.Content, item.TimeOffsetMS, item.Mode, item.FontSize, item.Color, item.CreatedAt)
	}
	res, err := tx.Executor(ctx, r.db).ExecContext(ctx, query.String(), args...)
	if err != nil {
		return 0, fmt.Errorf("批量写入弹幕: %w", err)
	}
	return res.RowsAffected()
}

// InsertStatOutbox 在事务内写入本批实际新增弹幕数的待投递统计增量记录。
func (r *sqlRepository) InsertStatOutbox(ctx context.Context, id, videoID, count int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT INTO danmaku_stat_outbox (id, video_id, danmaku_delta) VALUES (?,?,?)", id, videoID, count)
	return err
}

// FindPendingDeltas 按事件主键顺序分批读取待投递的弹幕统计增量。
func (r *sqlRepository) FindPendingDeltas(ctx context.Context) ([]mq.VideoStatDelta, error) {
	var rows []mq.VideoStatDelta
	err := r.db.SelectContext(ctx, &rows, "SELECT id, video_id, danmaku_delta FROM danmaku_stat_outbox ORDER BY id LIMIT ?", deltaBatchSize)
	return rows, err
}

// DeleteStatOutbox 删除已确认投递至 RocketMQ 的弹幕统计待发记录。
func (r *sqlRepository) DeleteStatOutbox(ctx context.Context, id int64) error {
	_, err := r.db.ExecContext(ctx, "DELETE FROM danmaku_stat_outbox WHERE id = ?", id)
	return err
}
