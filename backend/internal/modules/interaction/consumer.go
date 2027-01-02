package interaction

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
)

// Run 启动观看历史批量落库消费者、播放缓冲定时刷盘与互动统计 Outbox 投递循环。
func (s *Service) Run(ctx context.Context, cfg config.RocketMQ, recorder *metrics.Recorder) error {
	history, err := mq.NewPullConsumer(ctx, cfg, mq.WatchHistorySyncConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(recorder))
	if err != nil {
		return err
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return history.RunBatch(ctx, mq.WatchHistorySyncTopic, "*", mq.PullBatchConfig{
			BatchSize: 128, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
		}, s.persistHistory)
	})
	group.Go(func() error {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				final, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				// 清完待确认批次后再读取本轮尚未取出的播放增量。
				if err := s.flushPlays(final); err != nil {
					return err
				}
				return s.flushPlays(final)
			case <-ticker.C:
				if err := s.flushPlays(ctx); err != nil && ctx.Err() == nil {
					s.logger.ErrorContext(ctx, "刷新播放统计", "error", err)
				}
			}
		}
	})
	group.Go(func() error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			if err := s.flushOutbox(ctx); err != nil && ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "发送互动统计待投递记录", "error", err)
			}
			select {
			case <-ctx.Done():
				final, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				return s.flushOutbox(final)
			case <-s.wake:
			case <-ticker.C:
			}
		}
	})
	return group.Wait()
}

// flushOutbox 分批扫描 interaction_stat_outbox 并投递至 RocketMQ，确认后再删除待发记录。
func (s *Service) flushOutbox(ctx context.Context) error {
	for {
		events, err := s.repo.FindPendingStatOutbox(ctx)
		if err != nil {
			return err
		}
		for _, event := range events {
			if err := s.publishDelta(ctx, event); err != nil {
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
