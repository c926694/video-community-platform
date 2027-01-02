package video

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// normalizeSchedule 规整预约发布时间到 UTC 毫秒精度，并校验其位于未来 72 小时窗口内。
func normalizeSchedule(at *time.Time) bool {
	now := time.Now()
	*at = at.UTC().Truncate(time.Millisecond)
	return at.After(now) && at.Sub(now) <= 72*time.Hour
}

// summarize 根据分 P 时长与转码状态重算稿件总时长与当前应处发布状态。
func summarize(row *video, parts []part, now time.Time) {
	var failed, pending bool
	row.DurationSec = 0
	for _, p := range parts {
		row.DurationSec += int64(p.Duration)
		failed = failed || p.Status == partFailed
		pending = pending || p.Status == partRunning || p.Status == partWaiting
	}
	switch {
	case row.Status == statusDraft:
		// 已取消预约的稿件仍可完成转码，公开发布由作者重新发起。
	case failed:
		row.Status = statusFailed
	case pending:
		row.Status = statusTranscoding
	case row.ScheduledPublishAt != nil && row.ScheduledPublishAt.After(now):
		row.Status = statusScheduled
	default:
		row.Status = statusPublished
		row.ScheduledPublishAt = nil
		if row.PublishedAt == nil {
			published := now.Truncate(time.Second)
			row.PublishedAt = &published
		}
	}
}

// updatePublication 更新未发布稿件的预约发布计划、取消预约转草稿或立即发布状态。
func (s *Service) updatePublication(ctx context.Context, authorID int64, code string, input publicationInput) (videoDetail, error) {
	var previous, row video
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		var err error
		row, err = s.ownedVideo(ctx, authorID, code)
		if err != nil {
			return err
		}
		if row.PublishedAt != nil || row.Status == statusWithdrawn {
			return httptransport.ErrInvalidVideoState
		}
		previous = row
		row.ScheduledPublishAt = input.At
		if input.Action == "cancel" {
			row.Status = statusDraft
		} else {
			// 从草稿继续时，以已保存的分 P 转码结果决定下一状态。
			parts, err := s.repo.PartsByVideoIDs(ctx, []int64{row.ID})
			if err != nil {
				return err
			}
			if len(parts) == 0 {
				return httptransport.ErrInvalidVideoState
			}
			row.Status = statusTranscoding
			summarize(&row, parts, time.Now().UTC())
		}
		if err := s.repo.UpdateVideoState(ctx, row); err != nil {
			return err
		}
		return s.recordPublicationChange(ctx, row, previous)
	})
	if err != nil {
		return videoDetail{}, err
	}
	return s.finishWrite(ctx, previous, row, nil)
}

// recordPublicationChange 在事务发件箱中记录预约定时发布事件或发布/转码失败社交通知事件。
func (s *Service) recordPublicationChange(ctx context.Context, row, previous video) error {
	if row.Status == statusScheduled {
		at := *row.ScheduledPublishAt
		if previous.Status != statusScheduled || !at.Equal(*previous.ScheduledPublishAt) {
			return s.outbox.EnqueueAt(ctx, s.ids.Next(), mq.VideoPublishTopic, publicationEvent{VideoID: row.ID, At: at}, at)
		}
		return nil
	}
	return s.recordSocialState(ctx, row, previous)
}

// RunPublication 启动预约发布事件消费者，按预约时间自动发布到点稿件。
func (s *Service) RunPublication(ctx context.Context, cfg config.RocketMQ) error {
	client, err := mq.NewPullConsumer(ctx, cfg, mq.VideoPublishConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(s.metrics))
	if err != nil {
		return err
	}
	return client.RunBatch(ctx, mq.VideoPublishTopic, "*", mq.PullBatchConfig{
		BatchSize: 32, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
	}, func(ctx context.Context, messages []mq.Message) error {
		for _, msg := range messages {
			var event publicationEvent
			if err := msg.DecodeJSON(&event); err != nil || event.VideoID <= 0 || event.At.IsZero() {
				s.logger.WarnContext(ctx, "跳过无效的预约发布消息", "msg_id", msg.MsgID, "error", err)
				continue
			}
			if err := s.publishScheduled(ctx, event); err != nil {
				return err
			}
		}
		return nil
	})
}

// publishScheduled 在短事务内核对预约时间与状态，条件发布稿件并失效公开列表与详情缓存。
func (s *Service) publishScheduled(ctx context.Context, event publicationEvent) error {
	var previous, row video
	var changed bool
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		var err error
		row, err = s.repo.ByID(ctx, event.VideoID, false)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if row.Status != statusScheduled || !event.At.Equal(*row.ScheduledPublishAt) {
			return nil
		}
		now := time.Now().UTC()
		if event.At.After(now) {
			return fmt.Errorf("预约发布时间尚未到达，视频 %d", event.VideoID)
		}
		previous = row
		changed, err = s.repo.PublishScheduled(ctx, row.ID, event.At, now)
		if err != nil || !changed {
			return err
		}
		published := now.Truncate(time.Second)
		row.Status, row.PublishedAt, row.ScheduledPublishAt = statusPublished, &published, nil
		return s.recordSocialState(ctx, row, previous)
	})
	if err != nil || !changed {
		return err
	}
	s.invalidatePublicLists(ctx, previous, row)
	return s.invalidate(ctx, row.BVID, row.ID)
}
