package notification

import (
	"context"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const notificationColumns = "id, sender_id, notify_type, target_type, target_id, content, is_read, created_at"

// Repository 定义站内通知模块对独占表 notification 的全部 MySQL 单表数据存取接口。
type Repository interface {
	// InsertNotification 幂等写入一条站内通知记录，返回是否首次插入成功。
	InsertNotification(ctx context.Context, event mq.NotificationEvent) (bool, error)
	// MarkNotificationsRead 按单条、按分类或全量将指定接收者的未读通知标记为已读。
	MarkNotificationsRead(ctx context.Context, receiver int64, id *int64, kind *uint8) error
	// CountUnreadByType 按通知分类聚合统计指定用户的未读通知条数。
	CountUnreadByType(ctx context.Context, userID int64) ([]unreadRow, error)
	// FindNotifications 按可选分类与游标分页查询站内通知列表及总数。
	FindNotifications(ctx context.Context, receiver int64, kind uint8, p cursorPage) ([]notificationRow, int64, error)
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的站内通知模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// seek 为基于 (created_at, id) 降序游标的分页查询追加条件子句。
func seek(where string, args []any, after *position) (string, []any) {
	if after == nil {
		return where, args
	}
	return where + " AND (created_at < ? OR (created_at = ? AND id < ?))",
		append(args, after.CreatedAt, after.CreatedAt, after.ID)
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
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE notification SET is_read = 1"+where, args...)
	return err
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
	where, args = seek(where, args, p.After)
	var rows []notificationRow
	err := r.db.SelectContext(ctx, &rows, "SELECT "+notificationColumns+" FROM notification FORCE INDEX ("+index+")"+
		where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, p.Size+1)...)
	return rows, total, err
}
