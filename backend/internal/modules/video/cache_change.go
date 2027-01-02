package video

import (
	"context"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
)

// videoCacheChange 映射 Canal 投递的 MySQL Binlog 变更事件载荷。
type videoCacheChange struct {
	Table string `json:"table"` // 发生变更的数据表名
	Type  string `json:"type"`  // 变更操作类型（INSERT / UPDATE / DELETE）
	Data  []struct {
		ID      string `json:"id"`       // 记录主键 ID 字符串
		BVID    string `json:"bv_id"`    // 视频表记录中的公开 BV 号
		VideoID string `json:"video_id"` // 分 P 表记录中的关联视频 ID 字符串
	} `json:"data"` // 变更行数据列表
}

// RunCacheChanges 启动 Canal 视频缓存变更消费者，按 Binlog 事件精确删除详情与摘要缓存。
func (s *Service) RunCacheChanges(ctx context.Context, cfg config.RocketMQ) error {
	client, err := mq.NewPullConsumer(ctx, cfg, mq.VideoCacheChangeConsumerGroup,
		mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset), mq.WithPullMetrics(s.metrics))
	if err != nil {
		return err
	}
	return client.RunBatch(ctx, mq.VideoCacheChangeTopic, "*", mq.PullBatchConfig{
		BatchSize: 64, PollTimeout: 500 * time.Millisecond, RetryBackoff: time.Second,
	}, s.invalidateVideoChanges)
}

// invalidateVideoChanges 聚合一批 Canal 变更事件涉及的视频 ID 与 BV 号，并批量删除对应缓存键。
func (s *Service) invalidateVideoChanges(ctx context.Context, messages []mq.Message) error {
	// 1. 提取 video 与 video_part 表变更涉及的视频 ID 及已知 BV 号。
	codes := make(map[int64]string)
	for _, msg := range messages {
		var event videoCacheChange
		if err := msg.DecodeJSON(&event); err != nil {
			s.logger.WarnContext(ctx, "跳过无效的视频变更消息", "msg_id", msg.MsgID, "error", err)
			continue
		}
		if event.Type != "INSERT" && event.Type != "UPDATE" && event.Type != "DELETE" {
			continue
		}
		for _, row := range event.Data {
			switch event.Table {
			case "video":
				if id, err := strconv.ParseInt(row.ID, 10, 64); err == nil && id > 0 {
					codes[id] = row.BVID
				}
			case "video_part":
				if id, err := strconv.ParseInt(row.VideoID, 10, 64); err == nil && id > 0 {
					if _, found := codes[id]; !found {
						codes[id] = ""
					}
				}
			}
		}
	}
	if len(codes) == 0 {
		return nil
	}

	// 2. 分 P 变更缺少 BV 号，批量回查视频主表补齐详情缓存键所需的 BV 号。
	missing := make([]int64, 0, len(codes))
	for id, code := range codes {
		if code == "" {
			missing = append(missing, id)
		}
	}
	rows, err := s.repo.VideoCodesByIDs(ctx, missing)
	if err != nil {
		return err
	}
	for _, row := range rows {
		codes[row.ID] = row.BVID
	}

	// 3. 一次性批量删除受影响视频的摘要与详情缓存。
	keys := make([]string, 0, len(codes)*2)
	for id, code := range codes {
		keys = append(keys, summaryCacheKey(id))
		if code != "" {
			keys = append(keys, detailCacheKey(code))
		}
	}
	return redisinfra.Delete(ctx, s.cache, keys...)
}
