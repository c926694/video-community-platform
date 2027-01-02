package message

import "time"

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

// PrivateMessage 表示一对一文字私信消息对象（兼作数据库映射与接口/WebSocket 载荷）。
type PrivateMessage struct {
	ID             int64     `db:"id" json:"id,string"`                           // 私信主键 ID
	ConversationID int64     `db:"conversation_id" json:"conversation_id,string"` // 所属会话 ID
	SenderID       int64     `db:"sender_id" json:"sender_id,string"`             // 发送者用户 ID
	Content        string    `db:"content" json:"content"`                        // 私信文本内容
	CreatedAt      time.Time `db:"created_at" json:"created_at"`                  // 发送时间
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
