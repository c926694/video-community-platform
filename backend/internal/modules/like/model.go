package like

import "time"

const (
	// BizVideo 表示视频点赞业务类型。
	BizVideo uint8 = 1
	// BizComment 表示评论点赞业务类型。
	BizComment uint8 = 2
	// BizDynamic 表示动态点赞业务类型。
	BizDynamic uint8 = 3
)

// allBizTypes 列出所有参与后台聚合刷盘的业务类型。
var allBizTypes = []uint8{BizVideo, BizComment, BizDynamic}

// Record 映射 like_record 统一点赞关系表中的单条有效点赞记录。
type Record struct {
	// ID 是点赞记录主键 ID（Snowflake）。
	ID int64 `db:"id"`
	// BizType 是业务类型（1 视频，2 评论，3 动态）。
	BizType uint8 `db:"biz_type"`
	// TargetID 是点赞目标实体 ID。
	TargetID int64 `db:"target_id"`
	// UserID 是点赞用户 ID。
	UserID int64 `db:"user_id"`
	// CreatedAt 是点赞发生时间（精确到毫秒）。
	CreatedAt time.Time `db:"created_at"`
}

// Stat 映射 like_stat 统一点赞计数表中的单个目标统计记录。
type Stat struct {
	// BizType 是业务类型（1 视频，2 评论，3 动态）。
	BizType uint8 `db:"biz_type"`
	// TargetID 是点赞目标实体 ID。
	TargetID int64 `db:"target_id"`
	// LikeCount 是累计有效点赞数。
	LikeCount int64 `db:"like_count"`
	// UpdatedAt 是最近一次统计更新时间。
	UpdatedAt time.Time `db:"updated_at"`
}

// RecordKey 唯一标识同一业务下某用户对某目标的点赞关系。
type RecordKey struct {
	// UserID 是点赞用户 ID。
	UserID int64
	// TargetID 是点赞目标实体 ID。
	TargetID int64
}

// PendingDelta 表示 Redis 计数聚合待发送批次中的单目标净增量。
type PendingDelta struct {
	// EventID 是固化在 Redis 中的幂等事件 ID（Snowflake）。
	EventID int64
	// BizType 是业务类型。
	BizType uint8
	// TargetID 是目标实体 ID。
	TargetID int64
	// Delta 是聚合窗口内的点赞净增量。
	Delta int64
}

// PendingRecord 表示 Redis 关系变更待发送批次中的单条最终状态。
type PendingRecord struct {
	// Field 是 Redis Hash 中的原始字段名（"{uid}:{target_id}"），用于发送确认后精确删除。
	Field string
	// BizType 是业务类型。
	BizType uint8
	// UserID 是操作点赞的用户 ID。
	UserID int64
	// TargetID 是点赞目标实体 ID。
	TargetID int64
	// Liked 表示目标状态（true 新增有效点赞，false 取消并删除点赞）。
	Liked bool
	// TimestampMs 是变更发生的毫秒时间戳。
	TimestampMs int64
}
