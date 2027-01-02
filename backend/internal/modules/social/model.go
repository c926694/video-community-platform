package social

import "time"

// position 表示基于 (created_at, id) 复合排序键的游标位置。
type position struct {
	ID        int64     `db:"id"`         // 主键 ID
	CreatedAt time.Time `db:"created_at"` // 创建或发布时间
}

// followRow 对应 MySQL user_follow 表的用户关注关系记录模型。
type followRow struct {
	position
	Follower int64 `db:"follower_id"` // 关注发起者用户 ID
	Followee int64 `db:"followee_id"` // 被关注者用户 ID
}

// dynamicRow 对应 MySQL dynamic_post 表的动态内容记录模型。
type dynamicRow struct {
	position
	UserID  int64  `db:"user_id"`      // 动态发布者用户 ID
	Kind    uint8  `db:"dynamic_type"` // 动态类型（1 视频投稿，2 图文动态）
	VideoID *int64 `db:"video_id"`     // 关联的视频 ID，图文动态为空
	Content string `db:"content"`      // 动态文案
	Images  []byte `db:"image_urls"`   // 配图地址 JSON 数组字节流
}

// inboxRow 对应 MySQL dynamic_inbox 表的关注流收件箱索引记录模型。
type inboxRow struct {
	position
	AuthorID int64  `db:"author_id"`    // 动态发布者用户 ID
	Kind     uint8  `db:"dynamic_type"` // 动态类型（1 视频投稿，2 图文动态）
	VideoID  *int64 `db:"video_id"`     // 投稿动态关联的视频 ID
}
