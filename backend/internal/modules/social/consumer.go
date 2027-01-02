package social

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Run 启动动态写扩散消费者、站内通知消费者以及社交 Outbox 定时扫描投递协程。
func (s *Service) Run(ctx context.Context, cfg config.RocketMQ, recorder *metrics.Recorder) error {
	group, ctx := errgroup.WithContext(ctx)
	for _, stream := range []struct {
		topic, group string
		handle       mq.PullBatchHandler
	}{
		{mq.DynamicFanoutTopic, mq.DynamicFanoutConsumerGroup, s.fanoutBatch},
		{mq.NotificationTopic, mq.NotificationConsumerGroup, s.notificationBatch},
	} {
		client, err := mq.NewPullConsumer(ctx, cfg, stream.group,
			mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(recorder))
		if err != nil {
			return err
		}
		group.Go(func() error {
			return client.RunBatch(ctx, stream.topic, "*", mq.PullBatchConfig{
				BatchSize: 64, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
			}, stream.handle)
		})
	}
	group.Go(func() error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			if err := s.flushOutbox(ctx); err != nil && ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "发送社交待投递事件", "error", err)
			}
			select {
			case <-ctx.Done():
				final, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				return s.flushOutbox(final)
			case <-ticker.C:
			case <-s.wake:
			}
		}
	})
	return group.Wait()
}

// flushOutbox 扫描社交 Outbox 表，执行配图回收或向 RocketMQ 投递定时/即时事件并在确认后删除记录。
func (s *Service) flushOutbox(ctx context.Context) error {
	const batchSize = 100
	for {
		rows, err := s.outbox.Pending(ctx, batchSize)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.Topic == cleanupTopic {
				var images []string
				if err := json.Unmarshal(row.Payload, &images); err != nil {
					return err
				}
				if err := s.removeImages(ctx, images); err != nil {
					return err
				}
			} else {
				opts := []mq.SendOption{mq.WithKeys(strconv.FormatInt(row.ID, 10))}
				if row.DeliverAt != nil && row.DeliverAt.After(time.Now()) {
					opts = append(opts, mq.WithDeliverAt(*row.DeliverAt))
				}
				if _, err := s.producer.PublishJSON(ctx, row.Topic, json.RawMessage(row.Payload), opts...); err != nil {
					return err
				}
			}
			if err := s.outbox.Delete(ctx, row.ID); err != nil {
				return err
			}
		}
		if len(rows) < batchSize {
			return nil
		}
	}
}

// fanoutBatch 批量消费动态分发事件，对视频首发先幂等创建投稿动态再推送至粉丝收件箱。
func (s *Service) fanoutBatch(ctx context.Context, messages []mq.Message) error {
	for _, msg := range messages {
		var event mq.DynamicFanoutEvent
		if err := msg.DecodeJSON(&event); err != nil || event.AuthorID <= 0 || (event.DynamicID <= 0 && (event.VideoID <= 0 || event.PublishedAt.IsZero())) {
			s.logger.WarnContext(ctx, "跳过无效的动态分发消息", "msg_id", msg.MsgID, "error", err)
			continue
		}
		id := event.DynamicID
		if id == 0 {
			var err error
			id, err = s.ensureVideoDynamic(ctx, event)
			if err != nil {
				return err
			}
			if id == 0 {
				continue
			}
		}
		if err := s.fanout(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

// fanout 对粉丝数低于阈值的普通作者按 250 人分批写入粉丝收件箱，大 V 跳过写扩散。
func (s *Service) fanout(ctx context.Context, id int64) error {
	row, err := s.findDynamic(ctx, id)
	if errors.Is(err, httptransport.ErrDynamicNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	author, err := s.users.SocialAccount(ctx, row.UserID)
	if errors.Is(err, httptransport.ErrUserNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if author.Followers >= int64(s.threshold) {
		return nil
	}
	var cursor *position
	const batchSize = 250
	for {
		follows, err := s.repo.FindFollowerBatch(ctx, row.UserID, cursor, batchSize)
		if err != nil {
			return err
		}
		if len(follows) == 0 {
			return nil
		}
		ids := make([]int64, 0, len(follows))
		for _, follow := range follows {
			ids = append(ids, follow.Follower)
		}
		if err := s.repo.InsertInboxBatch(ctx, row, ids); err != nil {
			return err
		}
		last := follows[len(follows)-1].position
		cursor = &last
		if len(follows) < batchSize {
			return nil
		}
	}
}

// notificationBatch 批量消费站内通知消息并幂等写入数据库及未读缓存。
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
