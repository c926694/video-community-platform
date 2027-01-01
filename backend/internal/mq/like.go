package mq

// LikeCountDeltaEvent 表示单业务目标在聚合窗口内的点赞净增量事件。
type LikeCountDeltaEvent struct {
	// EventID 是本次聚合写入的幂等事件 ID（Snowflake）。
	EventID int64 `json:"event_id,string"`
	// BizType 是业务类型（1 视频，2 评论，3 动态）。
	BizType uint8 `json:"biz_type"`
	// TargetID 是点赞目标实体 ID。
	TargetID int64 `json:"target_id,string"`
	// Delta 是聚合窗口内的点赞净增量，可正可负。
	Delta int64 `json:"delta"`
}

// LikeRecordChange 表示单个用户在聚合窗口内对某一目标的最终点赞变更。
type LikeRecordChange struct {
	// EventID 是本次点赞关系记录的主键 ID（新增时作为 like_record.id）。
	EventID int64 `json:"event_id,string"`
	// BizType 是业务类型（1 视频，2 评论，3 动态）。
	BizType uint8 `json:"biz_type"`
	// TargetID 是点赞目标实体 ID。
	TargetID int64 `json:"target_id,string"`
	// UserID 是操作点赞的用户 ID。
	UserID int64 `json:"user_id,string"`
	// Liked 表示目标状态（true 新增有效点赞，false 取消并删除点赞）。
	Liked bool `json:"liked"`
	// TimestampMs 是点赞发生的毫秒时间戳。
	TimestampMs int64 `json:"timestamp_ms"`
}
