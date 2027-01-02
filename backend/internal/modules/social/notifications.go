package social

import (
	"context"

	"simple_bilibili/backend/internal/infra/mq"
)

// Unread 查询指定用户四类站内通知的未读数汇总，未命中缓存时回源 MySQL 并回填 Hash。
func (s *Service) Unread(ctx context.Context, userID int64) (unreadCount, error) {
	counts, complete, err := s.unread.GetUnread(ctx, userID)
	if err != nil {
		return unreadCount{}, err
	}
	if !complete {
		counts = [4]int64{}
		rows, err := s.repo.CountUnreadByType(ctx, userID)
		if err != nil {
			return unreadCount{}, err
		}
		for _, row := range rows {
			if row.Kind >= 1 && row.Kind <= 4 {
				counts[row.Kind-1] = row.Count
			}
		}
		if err := s.unread.SetUnread(ctx, userID, counts); err != nil {
			return unreadCount{}, err
		}
	}
	return unreadCount{
		Total:  counts[0] + counts[1] + counts[2] + counts[3],
		Reply:  counts[0],
		Like:   counts[1],
		Follow: counts[2],
		System: counts[3],
	}, nil
}

// SaveNotification 幂等落库单条站内通知，仅首次插入且未读缓存存在时递增未读计数。
func (s *Service) SaveNotification(ctx context.Context, event mq.NotificationEvent) error {
	if event.ReceiverID == event.SenderID {
		return nil
	}
	inserted, err := s.repo.InsertNotification(ctx, event)
	if err != nil || !inserted {
		return err
	}
	return s.unread.IncrUnreadIfExists(ctx, event.ReceiverID, event.NotifyType)
}

// ReadNotifications 标记单条、按分类或全部站内通知为已读，失效未读缓存并返回最新未读统计。
func (s *Service) ReadNotifications(ctx context.Context, receiver int64, input readInput) (unreadCount, error) {
	if err := s.repo.MarkNotificationsRead(ctx, receiver, input.ID, input.Kind); err != nil {
		return unreadCount{}, err
	}
	if err := s.unread.DeleteUnread(ctx, receiver); err != nil {
		return unreadCount{}, err
	}
	return s.Unread(ctx, receiver)
}

// NotificationList 游标分页查询站内通知列表并批量拼装触发者与关联视频卡片。
func (s *Service) NotificationList(ctx context.Context, receiver int64, kind uint8, p cursorPage) (pageResult[NotificationItem], error) {
	// 1. 按可选分类与游标查询本页通知及总数。
	rows, total, err := s.repo.FindNotifications(ctx, receiver, kind, p)
	if err != nil {
		return pageResult[NotificationItem]{}, err
	}
	more := p.more(len(rows))
	rows = rows[:min(p.Size, len(rows))]

	// 2. 收集触发者、视频与评论 ID 并分步批量查询关联摘要。
	senders := make([]int64, 0, len(rows))
	videos := make([]int64, 0, len(rows))
	comments := make([]int64, 0, len(rows))
	for _, row := range rows {
		if row.SenderID != 0 {
			senders = append(senders, row.SenderID)
		}
		if row.TargetID != nil {
			if row.TargetKind == 1 {
				videos = append(videos, *row.TargetID)
			}
			if row.TargetKind == 2 {
				comments = append(comments, *row.TargetID)
			}
		}
	}
	people, err := s.summaries(ctx, senders)
	if err != nil {
		return pageResult[NotificationItem]{}, err
	}
	byComment, err := s.comments.VideoIDsByCommentIDs(ctx, comments)
	if err != nil {
		return pageResult[NotificationItem]{}, err
	}
	for _, id := range byComment {
		videos = append(videos, id)
	}
	cards, err := s.videos.NotificationVideosByIDs(ctx, videos)
	if err != nil {
		return pageResult[NotificationItem]{}, err
	}

	// 3. 在内存中拼装通知展示列表与下一页游标。
	result := pageResult[NotificationItem]{Items: make([]NotificationItem, 0, len(rows)), Total: &total, PageSize: p.Size, HasMore: more}
	for _, row := range rows {
		item := NotificationItem{
			ID:         row.ID,
			Type:       row.Kind,
			TargetType: row.TargetKind,
			TargetID:   row.TargetID,
			Content:    row.Content,
			Read:       row.Read,
			CreatedAt:  row.CreatedAt,
		}
		if sender, ok := people[row.SenderID]; ok {
			item.Sender = &sender
		}
		if row.TargetID != nil {
			id := *row.TargetID
			if row.TargetKind == 2 {
				id = byComment[id]
			}
			if card, ok := cards[id]; ok {
				item.Video = &notificationVideo{BVID: card.BVID, Title: card.Title, CoverURL: card.CoverURL}
			}
		}
		result.Items = append(result.Items, item)
	}
	if more {
		result.NextCursor = nextCursor(p, rows[len(rows)-1].position, true)
	}
	return result, nil
}
