package notification

import (
	"time"

	"simple_bilibili/backend/internal/modules/user"
)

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

// pageResult 表示带游标的通知分页列表响应。
type pageResult struct {
	Items      []NotificationItem `json:"items"`           // 当前页通知列表
	Total      *int64             `json:"total,omitempty"` // 符合条件的通知总数
	PageSize   int                `json:"page_size"`       // 请求的每页条数
	NextCursor string             `json:"next_cursor"`     // 下一页游标，无更多数据时为空
	HasMore    bool               `json:"has_more"`        // 是否存在下一页
}
