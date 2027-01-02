package comment

import "time"

// row 对应 MySQL comment 表的单条评论记录模型。
type row struct {
	ID            int64     `db:"id"`               // 评论主键 ID（Snowflake）
	VideoID       int64     `db:"video_id"`         // 所属视频 ID，逻辑外键关联 video 表
	UserID        int64     `db:"user_id"`          // 评论作者用户 ID，逻辑外键关联 user 表
	RootID        int64     `db:"root_id"`          // 所属根评论 ID，根评论自身为 0
	ParentID      int64     `db:"parent_id"`        // 直接回复的评论 ID，根评论为 0
	ReplyToUserID int64     `db:"reply_to_user_id"` // 被回复用户 ID，根评论为 0
	Content       string    `db:"content"`          // 评论正文内容
	LikeCount     int       `db:"like_count"`       // 派生点赞数（供热评排序索引）
	ReplyCount    int       `db:"reply_count"`      // 根评论下的子回复总数
	IsPinned      bool      `db:"is_pinned"`        // UP 主置顶标记
	IsUPLiked     bool      `db:"is_up_liked"`      // UP 主点赞标记
	CreatedAt     time.Time `db:"created_at"`       // 发表时间
}

// commentVideo 表示评论 ID 与其所属视频 ID 的精简投影。
type commentVideo struct {
	ID      int64 `db:"id"`       // 评论主键 ID
	VideoID int64 `db:"video_id"` // 所属视频 ID
}
