package message

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
	ws "simple_bilibili/backend/internal/transport/websocket"
)

// MutualFollowChecker 定义私信模块校验互相关注关系所需的窄接口（由 social 模块实现）。
type MutualFollowChecker interface {
	// AreMutualFriends 检查两个用户是否已建立互相关注关系。
	AreMutualFriends(ctx context.Context, viewer, target int64) (bool, error)
}

// Service 编排互关一对一私信会话、消息幂等发送、历史分页、已读水位线与在线实时推送。
type Service struct {
	repo    Repository           // MySQL 私信单表仓储接口
	users   *user.Service        // 下层用户服务（查询会话对方资料摘要）
	follows MutualFollowChecker  // 互关校验窄接口（由 social 模块提供）
	ids     *snowflake.Generator // Snowflake 主键生成器
	logger  *slog.Logger         // 结构化日志器
	hub     *ws.Hub              // WebSocket 连接中心，用于私信实时推送
}

// NewService 创建私信模块业务服务实例。
func NewService(users *user.Service, follows MutualFollowChecker, repo Repository, ids *snowflake.Generator, logger *slog.Logger, hub *ws.Hub) *Service {
	return &Service{
		repo:    repo,
		users:   users,
		follows: follows,
		ids:     ids,
		logger:  logger,
		hub:     hub,
	}
}

// Send 校验互关权限、幂等落库文字私信并向双方在线设备实时推送。
func (s *Service) Send(ctx context.Context, sender int64, input privateSend) (PrivateMessage, error) {
	// 1. 校验收发方不同且双方互相关注。
	if sender == input.RecipientID {
		return PrivateMessage{}, httptransport.ErrInvalidParams
	}
	mutual, err := s.follows.AreMutualFriends(ctx, sender, input.RecipientID)
	if err != nil {
		return PrivateMessage{}, err
	}
	if !mutual {
		return PrivateMessage{}, httptransport.ErrForbidden
	}

	// 2. 在事务内打开会话、按客户端消息 ID 幂等写入私信并推进最新消息指针。
	var message PrivateMessage
	var inserted bool
	err = s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		conversation, err := s.repo.OpenPrivateConversation(txCtx, s.ids.Next(),
			min(sender, input.RecipientID), max(sender, input.RecipientID), time.Now().UTC().Truncate(time.Millisecond))
		if err != nil {
			return err
		}
		message = PrivateMessage{
			ID:             s.ids.Next(),
			ConversationID: conversation.ID,
			SenderID:       sender,
			Content:        input.Content,
			CreatedAt:      time.Now().UTC().Truncate(time.Millisecond),
		}
		inserted, err = s.repo.InsertPrivateMessage(txCtx, message, input.ClientID)
		if err != nil {
			return err
		}
		if !inserted {
			message, err = s.repo.FindPrivateMessageByClientID(txCtx, conversation.ID, sender, input.ClientID)
			return err
		}
		return s.repo.UpdatePrivateLastMessage(txCtx, message)
	})
	if err != nil {
		return PrivateMessage{}, err
	}

	// 3. 事务提交后向双方在线 WebSocket 连接推送新消息事件。
	if inserted {
		s.push(ctx, input.RecipientID, "message_created", message)
		s.push(ctx, sender, "message_created", message)
	}
	return message, nil
}

// Conversations 游标分页查询私信会话列表，批量组装对方资料、最后一条消息与未读数。
func (s *Service) Conversations(ctx context.Context, userID, cursor int64, size int) (privatePage[privateConversationItem], error) {
	// 1. 按最新消息 ID 倒序查询当前页私信会话并生成下一页游标。
	rows, err := s.repo.FindPrivateConversations(ctx, userID, cursor, size+1)
	if err != nil {
		return privatePage[privateConversationItem]{}, err
	}
	page := privatePage[privateConversationItem]{Items: []privateConversationItem{}}
	if len(rows) > size {
		rows = rows[:size]
		page.NextCursor = strconv.FormatInt(rows[size-1].LastMessageID, 10)
	}

	// 2. 批量查询对方用户资料、会话最新消息体与各会话未读数。
	peerIDs := make([]int64, 0, len(rows))
	messageIDs := make([]int64, 0, len(rows))
	positions := make([]privateReadPosition, 0, len(rows))
	for _, row := range rows {
		peer, readID, _ := row.participant(userID)
		peerIDs = append(peerIDs, peer)
		messageIDs = append(messageIDs, row.LastMessageID)
		positions = append(positions, privateReadPosition{conversationID: row.ID, messageID: readID})
	}
	people, err := s.summaries(ctx, peerIDs)
	if err != nil {
		return privatePage[privateConversationItem]{}, err
	}
	messages, err := s.repo.FindPrivateMessagesByIDs(ctx, messageIDs)
	if err != nil {
		return privatePage[privateConversationItem]{}, err
	}
	byID := make(map[int64]PrivateMessage, len(messages))
	for _, row := range messages {
		byID[row.ID] = row
	}
	unread, err := s.repo.CountPrivateUnread(ctx, userID, positions)
	if err != nil {
		return privatePage[privateConversationItem]{}, err
	}

	// 3. 在内存中组装会话列表返回。
	for i, row := range rows {
		page.Items = append(page.Items, privateConversationItem{
			ID:                row.ID,
			Peer:              people[peerIDs[i]],
			LastMessage:       byID[row.LastMessageID],
			LastReadMessageID: positions[i].messageID,
			UnreadCount:       unread[row.ID],
		})
	}
	return page, nil
}

// History 游标分页查询指定私信会话的历史消息记录。
func (s *Service) History(ctx context.Context, userID, id, cursor int64, size int) (privatePage[PrivateMessage], error) {
	if _, err := s.conversationForUser(ctx, userID, id); err != nil {
		return privatePage[PrivateMessage]{}, err
	}
	rows, err := s.repo.FindPrivateMessages(ctx, id, cursor, size+1)
	if err != nil {
		return privatePage[PrivateMessage]{}, err
	}
	page := privatePage[PrivateMessage]{Items: append([]PrivateMessage{}, rows[:min(size, len(rows))]...)}
	if len(rows) > size {
		page.NextCursor = strconv.FormatInt(rows[size-1].ID, 10)
	}
	return page, nil
}

// MarkRead 单调推进当前用户在指定会话的已读水位线，并同步推送至该用户其他在线设备。
func (s *Service) MarkRead(ctx context.Context, userID, id, messageID int64) (privateRead, error) {
	conversation, err := s.conversationForUser(ctx, userID, id)
	if err != nil {
		return privateRead{}, err
	}
	exists, err := s.repo.ContainsPrivateMessage(ctx, id, messageID)
	if err != nil {
		return privateRead{}, err
	}
	if !exists {
		return privateRead{}, httptransport.ErrInvalidParams
	}
	if err := s.repo.AdvancePrivateRead(ctx, id, messageID, userID == conversation.LowerUserID); err != nil {
		return privateRead{}, err
	}
	conversation, err = s.repo.FindPrivateConversationByID(ctx, id)
	if err != nil {
		return privateRead{}, err
	}
	_, lastRead, _ := conversation.participant(userID)
	result := privateRead{ConversationID: id, LastReadMessageID: lastRead}
	s.push(ctx, userID, "conversation_read", result)
	return result, nil
}

// conversationForUser 查询私信会话并校验当前用户为会话参与者。
func (s *Service) conversationForUser(ctx context.Context, userID, id int64) (privateConversation, error) {
	row, err := s.repo.FindPrivateConversationByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return row, httptransport.ErrNotFound
	}
	if err != nil {
		return row, err
	}
	if _, _, ok := row.participant(userID); !ok {
		return row, httptransport.ErrForbidden
	}
	return row, nil
}

// push 通过 WebSocket Hub 向指定用户的所有在线连接下发私信事件。
func (s *Service) push(ctx context.Context, userID int64, kind string, data any) {
	if err := s.hub.SendUser(userID, kind, data); err != nil {
		s.logger.WarnContext(ctx, "推送私信状态", "user_id", userID, "error", err)
	}
}

// summaries 分批向用户模块查询对方用户的公开摘要映射。
func (s *Service) summaries(ctx context.Context, ids []int64) (map[int64]user.PublicSummary, error) {
	result := make(map[int64]user.PublicSummary, len(ids))
	for i := 0; i < len(ids); i += 500 {
		rows, err := s.users.PublicSummariesByIDs(ctx, ids[i:min(i+500, len(ids))])
		if err != nil {
			return nil, err
		}
		for id, item := range rows {
			result[id] = item
		}
	}
	return result, nil
}
