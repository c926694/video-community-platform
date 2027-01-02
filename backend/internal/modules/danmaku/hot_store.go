package danmaku

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// HotStore 定义刚发送弹幕在 Redis 热区 ZSet 中的读写接口，用于补齐异步落库期间的历史查询。
type HotStore interface {
	// AddHot 将刚发送的弹幕写入对应分段的热区 ZSet 并清理过期成员。
	AddHot(ctx context.Context, item Message, payload string) error
	// ListHot 读取指定分段热区中仍在保留时间窗口内的弹幕 JSON 列表。
	ListHot(ctx context.Context, partID, segment int64, since time.Time) ([]string, error)
}

type redisHotStore struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ HotStore = (*redisHotStore)(nil)

// NewHotStore 创建基于 Redis ZSet 的弹幕热区存储实现。
func NewHotStore(client *redis.Client) HotStore {
	return &redisHotStore{redis: client}
}

// segmentKeys 构造同一分 P 分段的历史缓存键与热区 ZSet 键。
func segmentKeys(partID, segment int64) (historyKey, hotKey string) {
	bucket := fmt.Sprintf("danmaku:{%d:%d}", partID, segment)
	return bucket + ":history", bucket + ":hot"
}

// AddHot 将刚发送的弹幕写入对应分段的热区 ZSet 并清理过期成员。
func (s *redisHotStore) AddHot(ctx context.Context, item Message, payload string) error {
	_, key := segmentKeys(item.PartID, item.TimeOffsetMS/segmentDurationMS)
	expire := item.CreatedAt.Add(-hotRetention).UnixMilli()
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.ZRemRangeByScore(ctx, key, "-inf", fmt.Sprint(expire))
		pipe.ZAdd(ctx, key, redis.Z{Score: float64(item.CreatedAt.UnixMilli()), Member: payload})
		pipe.Expire(ctx, key, hotRetention)
		return nil
	})
	return err
}

// ListHot 读取指定分段热区中仍在保留时间窗口内的弹幕 JSON 列表。
func (s *redisHotStore) ListHot(ctx context.Context, partID, segment int64, since time.Time) ([]string, error) {
	_, hotKey := segmentKeys(partID, segment)
	return s.redis.ZRangeByScore(ctx, hotKey, &redis.ZRangeBy{
		Min: fmt.Sprint(since.UnixMilli()),
		Max: "+inf",
	}).Result()
}
