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

// privateConversation 对应 MySQL private_conversation 表的一对一私信会话模型。
type privateConversation struct {
	ID            int64 `db:"id"`              // 会话主键 ID
	LowerUserID   int64 `db:"lower_user_id"`   // 双方中较小的用户 ID
	UpperUserID   int64 `db:"upper_user_id"`   // 双方中较大的用户 ID
	LowerReadID   int64 `db:"lower_read_id"`   // 较小用户 ID 的最后已读消息 ID
	UpperReadID   int64 `db:"upper_read_id"`   // 较大用户 ID 的最后已读消息 ID
	LastMessageID int64 `db:"last_message_id"` // 会话最新一条消息 ID
}

// privateReadPosition 表示单个会话与当前用户的已读水位线，用于批量统计未读数。
type privateReadPosition struct {
	conversationID int64 // 会话主键 ID
	messageID      int64 // 当前用户的最后已读消息 ID
}

// participant 判断指定用户是否属于该私信会话，并返回对方用户 ID 与己方最后已读消息 ID。
func (row privateConversation) participant(userID int64) (peer, readID int64, ok bool) {
	switch userID {
	case row.LowerUserID:
		return row.UpperUserID, row.LowerReadID, true
	case row.UpperUserID:
		return row.LowerUserID, row.UpperReadID, true
	default:
		return 0, 0, false
	}
}
