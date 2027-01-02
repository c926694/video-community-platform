package danmaku

import (
	"context"
	"math"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"

	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
)

// RunPersistence 启动弹幕批量拉取落库消费者与独立的统计 Outbox 投递协程。
func (s *Service) RunPersistence(ctx context.Context, cfg config.RocketMQ, recorder *metrics.Recorder) error {
	client, err := mq.NewPullConsumer(ctx, cfg, mq.DanmakuPersistConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(recorder))
	if err != nil {
		return err
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return client.RunBatch(ctx, mq.DanmakuPersistTopic, "*", mq.PullBatchConfig{
			BatchSize: 128, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
		}, s.persistBatch)
	})
	group.Go(func() error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for ctx.Err() == nil {
			if err := s.flushDeltas(ctx); err != nil && ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "投递待发送的弹幕统计", "error", err)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			case <-s.wake:
			}
		}
		return nil
	})
	return group.Wait()
}

// persistBatch 按视频分组批量幂等写入弹幕，并在同一事务中记录实际新增条数的统计 Outbox。
func (s *Service) persistBatch(ctx context.Context, batch []mq.Message) error {
	// 1. 解析并过滤无效消息，按视频 ID 分组并按 ID 升序避免死锁。
	groups := make(map[int64][]Message)
	for _, msg := range batch {
		var item Message
		if err := msg.DecodeJSON(&item); err != nil || !validEvent(item) {
			s.logger.WarnContext(ctx, "跳过无效的弹幕事件", "msg_id", msg.MsgID, "error", err)
			continue
		}
		groups[item.VideoID] = append(groups[item.VideoID], item)
	}
	ids := make([]int64, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	// 2. 在单事务内按组批量插入弹幕并写入实际新增条数到统计 Outbox 表。
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		for _, id := range ids {
			items := groups[id]
			sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
			count, err := s.repo.BatchInsert(txCtx, items)
			if err != nil {
				return err
			}
			if count > 0 {
				if err := s.repo.InsertStatOutbox(txCtx, s.ids.Next(), id, count); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// 3. 事务提交后非阻塞唤醒统计投递协程，崩溃由定时扫描恢复。
	s.wakeDelivery()
	return nil
}

// wakeDelivery 非阻塞合并投递唤醒信号。
func (s *Service) wakeDelivery() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// flushDeltas 扫描弹幕统计 Outbox 表并投递至视频统计 Topic，Broker 确认后再删除记录。
func (s *Service) flushDeltas(ctx context.Context) error {
	events, err := s.repo.FindPendingDeltas(ctx)
	if err != nil {
		return err
	}
	for _, event := range events {
		key := strconv.FormatInt(event.EventID, 10)
		if _, err := s.publisher.PublishJSON(ctx, mq.VideoStatSyncTopic, event, mq.WithKeys(key)); err != nil {
			return err
		}
		if err := s.repo.DeleteStatOutbox(ctx, event.EventID); err != nil {
			return err
		}
	}
	if len(events) == deltaBatchSize {
		s.wakeDelivery()
	}
	return nil
}

// validEvent 校验消费到的弹幕事件字段合法性，拦截损坏或非法消息。
func validEvent(item Message) bool {
	return item.ID > 0 && item.VideoID > 0 && item.PartID > 0 && item.UserID > 0 && !item.CreatedAt.IsZero() &&
		item.TimeOffsetMS >= 0 && item.TimeOffsetMS <= math.MaxInt32 && item.Content != "" && utf8.RuneCountInString(item.Content) <= 100 &&
		item.Mode >= 1 && item.Mode <= 3 && allowedFontSize(item.FontSize) && colorPattern.MatchString(item.Color)
}
