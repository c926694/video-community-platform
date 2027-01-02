package danmaku

import "time"

const (
	segmentDurationMS = 300000          // 历史弹幕时间分段长度：5 分钟（300,000 毫秒）
	hotRetention      = 5 * time.Minute // 刚发送弹幕在 Redis 热区的保留时长
)

// Message 对应 MySQL danmaku 表及实时广播/历史查询共用的弹幕实体模型。
type Message struct {
	ID           int64     `db:"id" json:"id,string"`                  // 弹幕主键 ID（Snowflake）
	VideoID      int64     `db:"video_id" json:"video_id,string"`      // 所属视频 ID，逻辑外键关联 video 表
	PartID       int64     `db:"part_id" json:"part_id,string"`        // 所属分 P ID，逻辑外键关联 video_part 表
	UserID       int64     `db:"user_id" json:"user_id,string"`        // 发送者用户 ID，逻辑外键关联 user 表
	Content      string    `db:"content" json:"content"`               // 弹幕正文内容
	TimeOffsetMS int64     `db:"time_offset_ms" json:"time_offset_ms"` // 弹幕出现的视频播放位置，单位：毫秒
	Mode         uint8     `db:"mode" json:"mode"`                     // 展示模式（1 滚动，2 顶部固定，3 底部固定）
	FontSize     uint8     `db:"font_size" json:"font_size"`           // 弹幕字号（18、25 或 36 像素）
	Color        string    `db:"color" json:"color"`                   // 十六进制颜色值（如 #FFFFFF）
	CreatedAt    time.Time `db:"created_at" json:"created_at"`         // 弹幕发送时间
}
