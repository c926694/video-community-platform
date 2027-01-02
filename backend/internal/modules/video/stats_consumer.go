package video

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/hotrank"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

// RunStatSync 启动视频统计增量同步消费者，幂等更新计数、衰减热度分、热榜 ZSet 与视频缓存。
func (s *Service) RunStatSync(ctx context.Context, cfg config.RocketMQ) error {
	cutover, err := s.repo.HotRankingCutover(ctx)
	if err != nil {
		return fmt.Errorf("读取热榜切换时间: %w", err)
	}
	client, err := mq.NewPullConsumer(ctx, cfg, mq.VideoStatSyncConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(s.metrics))
	if err != nil {
		return err
	}
	return client.RunBatch(ctx, mq.VideoStatSyncTopic, "*", mq.PullBatchConfig{
		BatchSize: 64, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
	}, func(ctx context.Context, batch []mq.Message) error {
		return s.consumeStatBatch(ctx, batch, cutover)
	})
}

// consumeStatBatch 逐条处理视频统计增量消息，落库后同步热榜 ZSet 并按需失效详情缓存。
func (s *Service) consumeStatBatch(ctx context.Context, batch []mq.Message, cutover int64) error {
	for _, msg := range batch {
		// 1. 解析并校验统计增量消息，计算热度加权值。
		var event mq.VideoStatDelta
		if err := msg.DecodeJSON(&event); err != nil || event.EventID <= 0 || event.VideoID <= 0 {
			s.logger.WarnContext(ctx, "跳过无效的视频统计增量", "msg_id", msg.MsgID, "error", err)
			continue
		}
		at := snowflake.UnixMilli(event.EventID)
		var weight float64
		if at >= cutover {
			weight = float64(event.PlayDelta) + float64(event.DanmakuDelta)*2 + float64(event.LikeDelta)*4 +
				float64(event.CoinDelta)*6 + float64(event.FavoriteDelta)*5 + float64(event.ShareDelta)*4 + float64(event.CommentDelta)*3
		}

		// 2. 在短事务内幂等累加统计计数与热度排序分。
		bvid, score, err := s.applyStatDelta(ctx, event, weight, time.UnixMilli(at))
		if errors.Is(err, sql.ErrNoRows) {
			s.logger.WarnContext(ctx, "跳过不存在的视频统计增量", "video_id", event.VideoID)
			continue
		}
		if err != nil {
			return err
		}

		// 3. 重投使用已提交的绝对热度分刷新 Redis 热榜 ZSet，避免遗漏更新。
		if weight != 0 {
			row, err := s.repo.HotRankVideo(ctx, event.VideoID)
			if err != nil {
				return err
			}
			if err := s.hotRank.Project(ctx, row, nil, score, false); err != nil {
				return err
			}
		}

		// 4. 纯点赞增量由统一点赞计数缓存实时叠加，不再删除视频详情主缓存，避免高并发点赞引发缓存抖动。
		if event.PlayDelta != 0 || event.DanmakuDelta != 0 || event.CoinDelta != 0 ||
			event.FavoriteDelta != 0 || event.ShareDelta != 0 || event.CommentDelta != 0 {
			if err := s.invalidate(ctx, bvid, event.VideoID); err != nil {
				return err
			}
		}
	}
	return nil
}

// applyStatDelta 在单事务内通过 video_stat_event 去重并原子更新视频统计计数与衰减热度分。
func (s *Service) applyStatDelta(ctx context.Context, event mq.VideoStatDelta, weight float64, at time.Time) (string, float64, error) {
	var bvid string
	var score float64
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		var err error
		bvid, err = s.repo.VideoCodeByID(ctx, event.VideoID)
		if err != nil {
			return err
		}
		if event.PlayDelta == 0 && event.DanmakuDelta == 0 && event.LikeDelta == 0 && event.CoinDelta == 0 &&
			event.FavoriteDelta == 0 && event.ShareDelta == 0 && event.CommentDelta == 0 {
			return nil
		}
		// 增量与处理记录同一事务提交，重复事件不会再次增加计数。
		inserted, err := s.repo.InsertStatEvent(ctx, event.EventID, event.VideoID)
		if err != nil {
			return err
		}
		if inserted {
			updated, err := s.repo.UpdateStat(ctx, event)
			if err != nil {
				return err
			}
			if !updated {
				return fmt.Errorf("视频 %d 没有统计记录", event.VideoID)
			}
		}
		if weight == 0 {
			return nil
		}
		// 先更新计数再读取排序分，沿用计数更新已取得的行锁。
		score, err = s.repo.HotScore(ctx, event.VideoID)
		if err != nil || !inserted {
			return err
		}
		score = hotrank.Apply(score, weight, at)
		return s.repo.SetHotScore(ctx, event.VideoID, score)
	})
	return bvid, score, err
}
