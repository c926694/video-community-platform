package notification

import (
	"context"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
)

// Run 启动站内通知拉取消费者，持续消费全站通知事件并落库更新未读缓存。
func (s *Service) Run(ctx context.Context, cfg config.RocketMQ, recorder *metrics.Recorder) error {
	client, err := mq.NewPullConsumer(ctx, cfg, mq.NotificationConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(recorder))
	if err != nil {
		return err
	}
	return client.RunBatch(ctx, mq.NotificationTopic, "*", mq.PullBatchConfig{
		BatchSize: 64, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
	}, s.notificationBatch)
}

// notificationBatch 批量校验站内通知消息并幂等写入数据库及未读缓存。
func (s *Service) notificationBatch(ctx context.Context, messages []mq.Message) error {
	for _, msg := range messages {
		var event mq.NotificationEvent
		if err := msg.DecodeJSON(&event); err != nil || event.ID <= 0 || event.ReceiverID <= 0 ||
			event.NotifyType < 1 || event.NotifyType > 4 || event.TargetType > 2 || event.CreatedAt.IsZero() {
			s.logger.WarnContext(ctx, "跳过无效的站内消息", "msg_id", msg.MsgID, "error", err)
			continue
		}
		if err := s.SaveNotification(ctx, event); err != nil {
			return err
		}
	}
	return nil
}
