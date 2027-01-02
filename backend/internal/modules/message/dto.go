package message

import "simple_bilibili/backend/internal/modules/user"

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
