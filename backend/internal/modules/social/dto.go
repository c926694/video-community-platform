package social

import (
	"time"

	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
)

// FollowState 表示查看者与目标用户之间的单向/互关状态。
type FollowState struct {
	Following  bool `json:"is_following"`   // 查看者是否已关注目标用户
	FollowedBy bool `json:"is_followed_by"` // 目标用户是否关注了查看者
	Mutual     bool `json:"is_mutual"`      // 双方是否互相关注
}

// followResult 表示关注或取关操作返回的关系状态及双方实时计数。
type followResult struct {
	Following      bool  `json:"is_following"`    // 操作后的关注状态
	Mutual         bool  `json:"is_mutual"`       // 操作后的互关状态
	Followers      int64 `json:"follower_count"`  // 目标用户当前粉丝数
	FollowingCount int64 `json:"following_count"` // 当前操作者的关注总数
}

// followItem 表示关注列表或粉丝列表中的单个用户条目。
type followItem struct {
	User user.PublicProfile `json:"user"` // 用户公开资料
	FollowState
	FollowedAt time.Time `json:"followed_at"` // 建立关注的时间
}

// pageResult 表示带游标的通用分页列表响应。
type pageResult[T any] struct {
	Items      []T    `json:"items"`           // 当前页数据列表
	Total      *int64 `json:"total,omitempty"` // 总条数，关注流等不统计总数的接口省略
	PageSize   int    `json:"page_size"`       // 请求的每页条数
	NextCursor string `json:"next_cursor"`     // 下一页游标，无更多数据时为空
	HasMore    bool   `json:"has_more"`        // 是否存在下一页
}

// dynamicInput 表示发表图文动态的请求体参数。
type dynamicInput struct {
	Content   string   `json:"content"`    // 动态文本内容
	ImageURLs []string `json:"image_urls"` // 配图地址列表（最多 9 张）
}

// videoCard 表示嵌入在视频投稿动态中的精简视频卡片。
type videoCard struct {
	ID          int64       `json:"id,string"`    // 视频主键 ID
	BVID        string      `json:"bv_id"`        // 视频 BV 编号
	Title       string      `json:"title"`        // 视频标题
	Description string      `json:"description"`  // 视频简介
	CoverURL    string      `json:"cover_url"`    // 封面地址
	DurationSec int64       `json:"duration_sec"` // 总时长（秒）
	PublishedAt *time.Time  `json:"published_at"` // 发布时间
	Stat        video.Stats `json:"stat"`         // 视频统计数据
}

// DynamicItem 表示关注流与个人动态页中的单条动态响应。
type DynamicItem struct {
	ID        int64              `json:"id,string"`    // 动态主键 ID
	Type      uint8              `json:"dynamic_type"` // 动态类型（1 视频投稿，2 图文动态）
	Content   string             `json:"content"`      // 动态文案
	ImageURLs []string           `json:"image_urls"`   // 配图地址列表
	CreatedAt time.Time          `json:"created_at"`   // 发布时间
	Author    user.PublicSummary `json:"author"`       // 发布者资料摘要
	Video     *videoCard         `json:"video"`        // 关联视频卡片，图文动态为空
}

// notificationVideo 表示站内通知关联的视频跳转卡片。
type notificationVideo struct {
	BVID     string `json:"bv_id"`     // 视频 BV 编号
	Title    string `json:"title"`     // 视频标题
	CoverURL string `json:"cover_url"` // 视频封面地址
}

// NotificationItem 表示站内消息列表中的单条通知响应。
type NotificationItem struct {
	ID         int64               `json:"id,string"`        // 通知主键 ID
	Type       uint8               `json:"notify_type"`      // 通知分类（1~4）
	TargetType uint8               `json:"target_type"`      // 关联对象类型（0~2）
	TargetID   *int64              `json:"target_id,string"` // 关联对象 ID
	Content    string              `json:"content"`          // 通知摘要
	Read       bool                `json:"is_read"`          // 是否已读
	CreatedAt  time.Time           `json:"created_at"`       // 创建时间
	Sender     *user.PublicSummary `json:"sender"`           // 触发者摘要，系统通知为空
	Video      *notificationVideo  `json:"video"`            // 关联视频摘要，无视频关联时为空
}

// unreadCount 表示各分类站内通知未读数汇总响应。
type unreadCount struct {
	Total  int64 `json:"total"`  // 全部未读总数
	Reply  int64 `json:"reply"`  // 评论回复未读数
	Like   int64 `json:"like"`   // 收到点赞未读数
	Follow int64 `json:"follow"` // 新增粉丝未读数
	System int64 `json:"system"` // 系统通知未读数
}

// readInput 表示标记站内通知已读的请求体（单条、按分类或全部已读三选一）。
type readInput struct {
	ID   *int64 `json:"id,string"`   // 指定单条通知 ID
	Kind *uint8 `json:"notify_type"` // 指定通知分类（1~4）
	All  *bool  `json:"all"`         // 是否全部标为已读
}

// PrivateMessage 表示一对一文字私信消息对象（兼作数据库映射与接口/WebSocket 载荷）。
type PrivateMessage struct {
	ID             int64     `db:"id" json:"id,string"`                           // 私信主键 ID
	ConversationID int64     `db:"conversation_id" json:"conversation_id,string"` // 所属会话 ID
	SenderID       int64     `db:"sender_id" json:"sender_id,string"`             // 发送者用户 ID
	Content        string    `db:"content" json:"content"`                        // 私信文本内容
	CreatedAt      time.Time `db:"created_at" json:"created_at"`                  // 发送时间
}

// privateSend 表示发送一对一文字私信的请求参数。
type privateSend struct {
	RecipientID int64  `json:"recipient_id,string"` // 接收者用户 ID
	ClientID    string `json:"client_message_id"`   // 客户端生成的幂等消息标识
	Content     string `json:"content"`             // 私信文本内容
}

// privateConversationItem 表示私信会话列表中的单条会话摘要响应。
type privateConversationItem struct {
	ID                int64              `json:"id,string"`                   // 会话主键 ID
	Peer              user.PublicSummary `json:"peer"`                        // 对方用户资料摘要
	LastMessage       PrivateMessage     `json:"last_message"`                // 会话最后一条消息
	LastReadMessageID int64              `json:"last_read_message_id,string"` // 己方最后已读消息 ID
	UnreadCount       int64              `json:"unread_count"`                // 当前会话未读消息数
}

// privatePage 表示私信会话或历史消息的游标分页响应。
type privatePage[T any] struct {
	Items      []T    `json:"items"`       // 当前页列表
	NextCursor string `json:"next_cursor"` // 下一页游标
}

// privateRead 表示更新私信已读水位线后的响应。
type privateRead struct {
	ConversationID    int64 `json:"conversation_id,string"`      // 会话主键 ID
	LastReadMessageID int64 `json:"last_read_message_id,string"` // 生效后的最新已读消息 ID
}

// toVideoCard 将视频摘要 DTO 转换为动态卡片内嵌视频视图。
func toVideoCard(s video.Summary) *videoCard {
	return &videoCard{
		ID:          s.ID,
		BVID:        s.BVID,
		Title:       s.Title,
		Description: s.Description,
		CoverURL:    s.CoverURL,
		DurationSec: s.DurationSec,
		PublishedAt: s.PublishedAt,
		Stat:        s.Stat,
	}
}
