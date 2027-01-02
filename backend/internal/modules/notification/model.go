package notification

import "time"

// position 表示基于 (created_at, id) 复合排序键的通知游标位置。
type position struct {
	ID        int64     `db:"id"`         // 通知主键 ID
	CreatedAt time.Time `db:"created_at"` // 通知创建时间
}

// notificationRow 对应 MySQL notification 表的站内消息记录模型。
type notificationRow struct {
	position
	SenderID   int64  `db:"sender_id"`   // 触发者用户 ID，系统通知为 0
	Kind       uint8  `db:"notify_type"` // 通知类型（1 评论回复，2 点赞，3 关注，4 系统）
	TargetKind uint8  `db:"target_type"` // 关联对象类型（0 无，1 视频，2 评论）
	TargetID   *int64 `db:"target_id"`   // 关联业务对象 ID
	Content    string `db:"content"`     // 通知摘要内容
	Read       bool   `db:"is_read"`     // 是否已读
}

// unreadRow 表示按通知类型聚合的未读统计投影。
type unreadRow struct {
	Kind  uint8 `db:"notify_type"` // 通知类型（1~4）
	Count int64 `db:"n"`           // 该类型未读条数
}
