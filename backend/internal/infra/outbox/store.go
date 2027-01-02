package outbox

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

// Entry 映射 social_outbox 表中的单条事务发件箱待投递事件记录。
type Entry struct {
	ID        int64      // 发件箱记录主键 ID（Snowflake）
	Topic     string     // 目标 RocketMQ Topic 名称
	Payload   []byte     // JSON 序列化后的业务事件载荷
	DeliverAt *time.Time `db:"deliver_at"` // 期望定时投递时间（空表示立即投递）
}

// Store 提供基于 MySQL 的事务发件箱入队、拉取与删除操作。
type Store struct {
	db *sqlx.DB // MySQL 数据库连接池
}

// NewStore 创建事务发件箱存储实例。
func NewStore(db *sqlx.DB) *Store { return &Store{db: db} }

// Enqueue 在当前事务或连接上写入一条立即投递的发件箱事件。
func (s *Store) Enqueue(ctx context.Context, id int64, topic string, event any) error {
	return s.enqueue(ctx, id, topic, event, nil)
}

// EnqueueAt 在当前事务或连接上写入一条指定时间点延迟投递的发件箱事件。
func (s *Store) EnqueueAt(ctx context.Context, id int64, topic string, event any, at time.Time) error {
	return s.enqueue(ctx, id, topic, event, &at)
}

// enqueue 将事件序列化为 JSON 并插入 social_outbox 表。
func (s *Store) enqueue(ctx context.Context, id int64, topic string, event any, at *time.Time) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Executor(ctx, s.db).ExecContext(ctx, "INSERT INTO social_outbox (id,topic,payload,deliver_at) VALUES (?,?,?,?)", id, topic, payload, at)
	return err
}

// Pending 按主键升序拉取一批待转发的发件箱记录。
func (s *Store) Pending(ctx context.Context, limit int) ([]Entry, error) {
	var rows []Entry
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, s.db), &rows, "SELECT id,topic,payload,deliver_at FROM social_outbox ORDER BY id LIMIT ?", limit)
	return rows, err
}

// Delete 在消息成功投递到 RocketMQ 后删除对应发件箱记录。
func (s *Store) Delete(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, s.db).ExecContext(ctx, "DELETE FROM social_outbox WHERE id = ?", id)
	return err
}
