package comment

import (
	"context"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
)

// notify 非阻塞唤醒评论统计 Outbox 投递循环。
func (s *Service) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run 周期扫描 comment_stat_outbox 并可靠投递评论统计增量至 RocketMQ，停机前执行一次排空。
func (s *Service) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := s.flush(ctx); err != nil && ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "发送评论统计待投递记录", "error", err)
		}
		select {
		case <-ctx.Done():
			finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			return s.flush(finish)
		case <-s.wake:
		case <-ticker.C:
		}
	}
}

// flush 分批读取待发送的评论统计增量，待 Broker 确认后删除对应 Outbox 记录。
func (s *Service) flush(ctx context.Context) error {
	for {
		events, err := s.repo.FindPendingStatOutbox(ctx)
		if err != nil {
			return err
		}
		for _, event := range events {
			// Broker 确认后才删除记录，重投沿用同一事件 ID。
			if _, err := s.publisher.PublishJSON(ctx, mq.VideoStatSyncTopic, event,
				mq.WithKeys(strconv.FormatInt(event.EventID, 10))); err != nil {
				return err
			}
			if err := s.repo.DeleteStatOutbox(ctx, event.EventID); err != nil {
				return err
			}
		}
		if len(events) < 100 {
			return nil
		}
	}
}
