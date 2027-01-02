package danmaku

// sendRequest 表示前端提交发送弹幕时的原始 JSON 请求体。
type sendRequest struct {
	PartID       int64   `json:"part_id,string"` // 目标分 P ID
	Content      string  `json:"content"`        // 弹幕正文
	TimeOffsetMS *int64  `json:"time_offset_ms"` // 播放时间偏移，单位：毫秒
	Mode         *uint8  `json:"mode"`           // 展示模式，缺省为 1（滚动）
	FontSize     *uint8  `json:"font_size"`      // 字号，缺省为 25
	Color        *string `json:"color"`          // 十六进制颜色，缺省为 #FFFFFF
}

// sendInput 表示入口层校验规整后的发送弹幕确定类型参数。
type sendInput struct {
	PartID       int64  // 目标分 P ID
	Content      string // 经过脱敏与去空白处理的弹幕内容
	TimeOffsetMS int64  // 播放时间偏移，单位：毫秒
	Mode         uint8  // 展示模式（1~3）
	FontSize     uint8  // 字号（18/25/36）
	Color        string // 标准化大写十六进制颜色
}

// historyResponse 表示按时间分段查询历史弹幕及当前房间在线人数的响应。
type historyResponse struct {
	Segment           int64     `json:"segment"`             // 分段编号（从 0 开始）
	SegmentDurationMS int       `json:"segment_duration_ms"` // 单分段时长，单位：毫秒
	OnlineCount       int       `json:"online_count"`        // 当前视频房间实时在线人数
	Items             []Message `json:"items"`               // 按播放位置与 ID 升序排列的弹幕列表
}
