package like

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/rocketmq"
	"simple_bilibili/backend/internal/mq"
)

// Run 启动点赞聚合刷盘定时协程以及计数与关系两个 RocketMQ 拉模式消费者。
func (s *Service) Run(ctx context.Context, cfg config.RocketMQ, recorder *metrics.Recorder) error {
	// 1. 初始化计数与关系两个拉模式消费者，确保批失败原地重试不跳过位点。
	countConsumer, err := rocketmq.NewPullConsumer(ctx, cfg, mq.LikeCountSyncConsumerGroup,
		rocketmq.WithPullConsumeFromWhere(rocketmq.ConsumeFromFirstOffset), rocketmq.WithPullMetrics(recorder))
	if err != nil {
		return err
	}
	recordConsumer, err := rocketmq.NewPullConsumer(ctx, cfg, mq.LikeRecordSyncConsumerGroup,
		rocketmq.WithPullConsumeFromWhere(rocketmq.ConsumeFromFirstOffset), rocketmq.WithPullMetrics(recorder))
	if err != nil {
		return err
	}

	group, ctx := errgroup.WithContext(ctx)
	// 2. 启动 Redis 聚合缓冲定时刷盘循环，停机前执行两轮全量排空。
	group.Go(func() error {
		ticker := time.NewTicker(s.flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				if err := s.FlushAll(finalCtx); err != nil {
					return err
				}
				return s.FlushAll(finalCtx)
			case <-ticker.C:
				if err := s.FlushAll(ctx); err != nil && ctx.Err() == nil {
					s.logger.ErrorContext(ctx, "刷盘点赞聚合缓冲失败", "error", err)
				}
			}
		}
	})

	// 3. 启动点赞计数聚合消费者。
	group.Go(func() error {
		return countConsumer.RunBatch(ctx, mq.LikeCountSyncTopic, "*", rocketmq.PullBatchConfig{
			BatchSize: 64, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
		}, s.consumeCountBatch)
	})

	// 4. 启动点赞关系顺序批量落库消费者。
	group.Go(func() error {
		return recordConsumer.RunBatch(ctx, mq.LikeRecordSyncTopic, "*", rocketmq.PullBatchConfig{
			BatchSize: 128, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
		}, s.consumeRecordBatch)
	})
	return group.Wait()
}

// FlushAll 对所有业务类型执行一次计数聚合与关系变更缓冲刷盘。
func (s *Service) FlushAll(ctx context.Context) error {
	for _, bizType := range allBizTypes {
		if err := s.flushDeltas(ctx, bizType); err != nil {
			return err
		}
		if err := s.flushRecords(ctx, bizType); err != nil {
			return err
		}
	}
	return nil
}

// flushDeltas 原子摘取指定业务的计数净增量并逐目标投递至 RocketMQ。
func (s *Service) flushDeltas(ctx context.Context, bizType uint8) error {
	deltas, err := s.store.TakePendingDeltas(ctx, bizType, s.ids.Next)
	if err != nil {
		return err
	}
	for _, item := range deltas {
		event := mq.LikeCountDeltaEvent{
			EventID:  item.EventID,
			BizType:  item.BizType,
			TargetID: item.TargetID,
			Delta:    item.Delta,
		}
		if _, err := s.publisher.PublishJSON(ctx, mq.LikeCountSyncTopic, event,
			rocketmq.WithKeys(strconv.FormatInt(event.EventID, 10)),
		); err != nil {
			return err
		}
		if err := s.store.AckPendingDelta(ctx, bizType, item.TargetID); err != nil {
			return err
		}
	}
	return nil
}

// flushRecords 原子摘取指定业务的关系变更并按 user_id 哈希路由发往 RocketMQ 保序消费。
func (s *Service) flushRecords(ctx context.Context, bizType uint8) error {
	records, err := s.store.TakePendingRecords(ctx, bizType)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	// 按 (user_id, target_id) 排序后逐用户路由发送，保证单用户跨批次严格有序。
	sort.Slice(records, func(i, j int) bool {
		if records[i].UserID == records[j].UserID {
			return records[i].TargetID < records[j].TargetID
		}
		return records[i].UserID < records[j].UserID
	})
	for _, item := range records {
		change := mq.LikeRecordChange{
			EventID:     s.ids.Next(),
			BizType:     item.BizType,
			TargetID:    item.TargetID,
			UserID:      item.UserID,
			Liked:       item.Liked,
			TimestampMs: item.TimestampMs,
		}
		if _, err := s.publisher.PublishJSON(ctx, mq.LikeRecordSyncTopic, change,
			rocketmq.WithKeys(strconv.FormatInt(change.EventID, 10)),
			rocketmq.WithShardingKey(strconv.FormatInt(change.UserID, 10)),
		); err != nil {
			return err
		}
		if err := s.store.AckPendingRecords(ctx, bizType, []string{item.Field}); err != nil {
			return err
		}
	}
	return nil
}

// consumeCountBatch 消费一批点赞计数净增量事件，幂等更新 like_stat 并同步下游派生统计。
func (s *Service) consumeCountBatch(ctx context.Context, batch []rocketmq.Message) error {
	// 1. 解析本批消息并按目标整理待应用事件。
	events := make([]mq.LikeCountDeltaEvent, 0, len(batch))
	for _, msg := range batch {
		var event mq.LikeCountDeltaEvent
		if err := msg.DecodeJSON(&event); err != nil || event.EventID <= 0 || event.BizType == 0 || event.TargetID <= 0 {
			s.logger.WarnContext(ctx, "跳过无效的点赞计数增量事件", "msg_id", msg.MsgID, "error", err)
			continue
		}
		if event.Delta == 0 {
			continue
		}
		events = append(events, event)
	}
	if len(events) == 0 {
		return nil
	}

	// 2. 在单事务内按事件 ID 幂等去重、累加同目标净增量，更新 like_stat 并同事务同步评论派生计数。
	videoEvents := make([]mq.LikeCountDeltaEvent, 0)
	for _, event := range events {
		if event.BizType == BizVideo {
			videoEvents = append(videoEvents, event)
		}
	}
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		appliedDeltas := make(map[[2]int64]int64)
		commentDeltas := make(map[int64]int64)
		for _, event := range events {
			inserted, err := s.repo.InsertStatEvent(ctx, event.EventID, event.BizType, event.TargetID)
			if err != nil {
				return err
			}
			if !inserted {
				continue
			}
			key := [2]int64{int64(event.BizType), event.TargetID}
			appliedDeltas[key] += event.Delta
			if event.BizType == BizComment {
				commentDeltas[event.TargetID] += event.Delta
			}
		}
		// 按 (biz_type, target_id) 顺序更新，避免并发批写产生行锁死锁。
		keys := make([][2]int64, 0, len(appliedDeltas))
		for key := range appliedDeltas {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i][0] == keys[j][0] {
				return keys[i][1] < keys[j][1]
			}
			return keys[i][0] < keys[j][0]
		})
		for _, key := range keys {
			delta := appliedDeltas[key]
			if delta == 0 {
				continue
			}
			if err := s.repo.ApplyStatDelta(ctx, uint8(key[0]), key[1], delta); err != nil {
				return err
			}
		}
		if len(commentDeltas) > 0 && s.hooks.ApplyCommentDeltas != nil {
			if err := s.hooks.ApplyCommentDeltas(ctx, commentDeltas); err != nil {
				return fmt.Errorf("同步评论点赞统计: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	// 3. 将本批视频点赞聚合增量转发至 VideoStatSyncTopic（下游 video_stat_event 按 EventID 幂等去重，重投安全）。
	for _, event := range videoEvents {
		videoDelta := mq.VideoStatDelta{
			EventID:   event.EventID,
			VideoID:   event.TargetID,
			LikeDelta: event.Delta,
		}
		if _, err := s.publisher.PublishJSON(ctx, mq.VideoStatSyncTopic, videoDelta,
			rocketmq.WithKeys(strconv.FormatInt(videoDelta.EventID, 10)),
		); err != nil {
			return fmt.Errorf("转发视频点赞聚合增量: %w", err)
		}
	}
	return nil
}

// consumeRecordBatch 顺序消费一批点赞关系变更，批内折叠后分别批量插入与批量删除 like_record。
func (s *Service) consumeRecordBatch(ctx context.Context, batch []rocketmq.Message) error {
	// 1. 按消息到达顺序在内存中折叠同一 (biz_type, user_id, target_id) 的多次变更，只保留最终态。
	type compositeKey struct {
		bizType  uint8
		userID   int64
		targetID int64
	}
	folded := make(map[compositeKey]mq.LikeRecordChange, len(batch))
	for _, msg := range batch {
		var change mq.LikeRecordChange
		if err := msg.DecodeJSON(&change); err != nil || change.EventID <= 0 || change.BizType == 0 || change.UserID <= 0 || change.TargetID <= 0 {
			s.logger.WarnContext(ctx, "跳过无效的点赞关系变更事件", "msg_id", msg.MsgID, "error", err)
			continue
		}
		folded[compositeKey{bizType: change.BizType, userID: change.UserID, targetID: change.TargetID}] = change
	}
	if len(folded) == 0 {
		return nil
	}

	// 2. 拆分为新增列表与删除列表，并按 (biz_type, user_id, target_id) 排序避免并发死锁。
	ordered := make([]mq.LikeRecordChange, 0, len(folded))
	for _, change := range folded {
		ordered = append(ordered, change)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].BizType != ordered[j].BizType {
			return ordered[i].BizType < ordered[j].BizType
		}
		if ordered[i].UserID != ordered[j].UserID {
			return ordered[i].UserID < ordered[j].UserID
		}
		return ordered[i].TargetID < ordered[j].TargetID
	})

	inserts := make([]Record, 0, len(ordered))
	insertedChanges := make([]mq.LikeRecordChange, 0, len(ordered))
	deletesByBiz := make(map[uint8][]RecordKey)
	for _, change := range ordered {
		if change.Liked {
			createdAt := time.UnixMilli(change.TimestampMs).UTC()
			if change.TimestampMs <= 0 {
				createdAt = time.Now().UTC()
			}
			inserts = append(inserts, Record{
				ID:        change.EventID,
				BizType:   change.BizType,
				TargetID:  change.TargetID,
				UserID:    change.UserID,
				CreatedAt: createdAt,
			})
			insertedChanges = append(insertedChanges, change)
		} else {
			deletesByBiz[change.BizType] = append(deletesByBiz[change.BizType], RecordKey{
				UserID:   change.UserID,
				TargetID: change.TargetID,
			})
		}
	}

	// 3. 在单事务内批量插入有效点赞、批量删除取消点赞。
	if err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		if err := s.repo.BatchInsertRecords(ctx, inserts); err != nil {
			return err
		}
		for _, bizType := range allBizTypes {
			if err := s.repo.BatchDeleteRecords(ctx, bizType, deletesByBiz[bizType]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	// 4. 仅对新增有效点赞异步触发站内通知等下游旁路（复用 EventID 保证幂等）。
	if len(insertedChanges) > 0 && s.hooks.OnRecordsPersisted != nil {
		if err := s.hooks.OnRecordsPersisted(ctx, insertedChanges); err != nil {
			return fmt.Errorf("触发点赞落库后置通知: %w", err)
		}
	}
	return nil
}
