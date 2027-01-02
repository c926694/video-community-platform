package video

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// HotRankStore 定义视频全站与分区衰减热榜 ZSet 的 Redis 存储接口。
type HotRankStore interface {
	// Entries 按热度分倒序分页读取指定全站或分区热榜条目。
	Entries(ctx context.Context, categoryID int32, offset, size int64) ([]redis.Z, error)
	// Project 同步更新视频在全站榜与分区榜中的热度分或移除下架条目，并按需删除排行榜响应缓存。
	Project(ctx context.Context, row video, previousCategory *int32, score float64, invalidate bool) error
}

var _ HotRankStore = (*redisHotRankStore)(nil)

// redisHotRankStore 是视频热度排行榜 ZSet 的 Redis 实现。
type redisHotRankStore struct {
	client *redis.Client // Redis 客户端连接
}

// NewHotRankStore 创建基于 Redis 的视频热榜存储实例。
func NewHotRankStore(client *redis.Client) HotRankStore {
	return &redisHotRankStore{client: client}
}

// hotRankKey 生成全站（0）或指定分区衰减热榜 ZSet 的 Redis 键名。
func hotRankKey(categoryID int32) string {
	return "video:hot:decay:" + strconv.FormatInt(int64(categoryID), 10)
}

// HotRankingResponseKey 生成排行榜响应 JSON 缓存的 Redis 键名。
func HotRankingResponseKey(categoryID int32) string {
	return "recommend:rankings:decay:{" + strconv.FormatInt(int64(categoryID), 10) + "}"
}

// Entries 按热度分倒序分页读取指定全站或分区热榜条目。
func (s *redisHotRankStore) Entries(ctx context.Context, categoryID int32, offset, size int64) ([]redis.Z, error) {
	return s.client.ZRevRangeWithScores(ctx, hotRankKey(categoryID), offset, offset+size-1).Result()
}

// Project 同步更新视频在全站榜与分区榜中的热度分或移除下架条目，并按需删除排行榜响应缓存。
func (s *redisHotRankStore) Project(ctx context.Context, row video, previousCategory *int32, score float64, invalidate bool) error {
	// 同分时 Redis 按成员字符串降序排列，补齐位数后符合 ID 数值降序。
	member := fmt.Sprintf("%019d", row.ID)
	_, err := s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		write := func(categoryID int32) {
			if row.Status == statusPublished && score > 0 {
				pipe.ZAdd(ctx, hotRankKey(categoryID), redis.Z{Score: score, Member: member})
			} else {
				pipe.ZRem(ctx, hotRankKey(categoryID), member)
			}
		}
		write(0)
		responseKeys := []string{HotRankingResponseKey(0)}
		if row.CategoryID != nil {
			write(*row.CategoryID)
			responseKeys = append(responseKeys, HotRankingResponseKey(*row.CategoryID))
		}
		if previousCategory != nil && (row.CategoryID == nil || *previousCategory != *row.CategoryID) {
			pipe.ZRem(ctx, hotRankKey(*previousCategory), member)
			responseKeys = append(responseKeys, HotRankingResponseKey(*previousCategory))
		}
		if invalidate {
			pipe.Del(ctx, responseKeys...)
		}
		return nil
	})
	return err
}
