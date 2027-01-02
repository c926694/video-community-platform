package recommend

import (
	"context"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

// Repository 定义推荐模块对独占表 user_video_behavior 的全部 MySQL 数据访问接口。
type Repository interface {
	// InTransaction 在单个数据库事务中执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// InsertBehaviors 幂等写入一批用户行为事件，仅返回本次实际新增的事件切片。
	InsertBehaviors(ctx context.Context, batch []mq.UserBehaviorEvent) ([]mq.UserBehaviorEvent, error)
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
