package recommend

import (
	"context"
	"fmt"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
)

// RunBehavior 启动用户行为事件批量拉取消费者，持续落库并累加 Redis 用户画像。
func (s *Service) RunBehavior(ctx context.Context, cfg config.RocketMQ) error {
	consumer, err := mq.NewPullConsumer(ctx, cfg, mq.UserBehaviorConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(s.metrics))
	if err != nil {
		return err
	}
	return consumer.RunBatch(ctx, mq.UserBehaviorTopic, "*", mq.PullBatchConfig{
		BatchSize: 128, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
	}, s.consumeBehaviors)
}

// consumeBehaviors 校验一批用户行为消息、幂等写入行为流水表并刷新 Redis 兴趣画像。
func (s *Service) consumeBehaviors(ctx context.Context, messages []mq.Message) error {
	// 1. 解析并校验合法的用户行为消息，收集涉及的视频 ID。
	batch := make([]mq.UserBehaviorEvent, 0, len(messages))
	videoIDs := make(map[int64]struct{}, len(messages))
	for _, message := range messages {
		var event mq.UserBehaviorEvent
		if err := message.DecodeJSON(&event); err != nil || event.ID <= 0 || event.UserID <= 0 || event.VideoID <= 0 ||
			event.CreatedAt.IsZero() || event.Weight == 0 || event.Weight != mq.BehaviorWeight(event.BehaviorType) {
			s.logger.WarnContext(ctx, "跳过无效的推荐行为", "msg_id", message.MsgID, "error", err)
			continue
		}
		batch = append(batch, event)
		videoIDs[event.VideoID] = struct{}{}
	}
	if len(batch) == 0 {
		return nil
	}

	// 2. 通过视频模块分别批量查询视频分区与标签特征，避免在事务内持锁执行外部 IO。
	ids := make([]int64, 0, len(videoIDs))
	for id := range videoIDs {
		ids = append(ids, id)
	}
	videos, err := s.videos.RecallVideosByIDs(ctx, ids, false)
	if err != nil {
		return err
	}
	tags, err := s.videos.TagIDsByVideoIDs(ctx, ids)
	if err != nil {
		return err
	}

	// 3. 在短事务内幂等写入行为明细表，只保留本次实际新增的事件集合。
	var added []mq.UserBehaviorEvent
	err = s.repo.InTransaction(ctx, func(ctx context.Context) error {
		var err error
		added, err = s.repo.InsertBehaviors(ctx, batch)
		return err
	})
	if err != nil || len(added) == 0 {
		return err
	}

	// 4. 数据库提交后再批量累加 Redis 用户画像与屏蔽集合。
	if err := s.profiles.ApplyBehaviorUpdates(ctx, added, videos, tags); err != nil {
		s.logger.WarnContext(ctx, "推荐行为已保存，更新 Redis 画像失败", "count", len(added), "error", err)
		return fmt.Errorf("累加推荐画像: %w", err)
	}
	return nil
}
