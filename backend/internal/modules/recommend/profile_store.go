package recommend

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/video"
)

const (
	profileTTL = 30 * 24 * time.Hour
	dislikeTTL = 7 * 24 * time.Hour
)

// ProfileStore 定义推荐用户画像 ZSet 与不感兴趣屏蔽集合 Set 的 Redis 存储接口。
type ProfileStore interface {
	// AddDislike 将指定视频加入用户不感兴趣屏蔽集合并刷新过期时间。
	AddDislike(ctx context.Context, userID, videoID int64) error
	// TopInterests 查询用户权重最高的前 N 个分区或标签兴趣项并归一化权重。
	TopInterests(ctx context.Context, kind string, userID int64, limit int64) ([]interest, error)
	// FilterDisliked 从候选视频 ID 列表中剔除用户已标记不感兴趣的视频。
	FilterDisliked(ctx context.Context, userID int64, ids []int64) ([]int64, error)
	// ApplyBehaviorUpdates 批量把新增行为事件的分区、标签兴趣增量与屏蔽项写入 Redis 画像。
	ApplyBehaviorUpdates(ctx context.Context, events []mq.UserBehaviorEvent, videos map[int64]video.RecallMeta, tags map[int64][]int64) error
}

var _ ProfileStore = (*redisProfileStore)(nil)

// redisProfileStore 是推荐画像与屏蔽集合的 Redis 实现。
type redisProfileStore struct {
	client *redis.Client // Redis 客户端连接
}

// NewProfileStore 创建基于 Redis 的推荐画像存储实例。
func NewProfileStore(client *redis.Client) ProfileStore {
	return &redisProfileStore{client: client}
}

// AddDislike 将指定视频加入用户不感兴趣屏蔽集合并刷新过期时间。
func (s *redisProfileStore) AddDislike(ctx context.Context, userID, videoID int64) error {
	_, err := s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		setDislike(ctx, pipe, userID, videoID)
		return nil
	})
	return err
}

// TopInterests 查询用户权重最高的前 N 个分区或标签兴趣项并归一化权重。
func (s *redisProfileStore) TopInterests(ctx context.Context, kind string, userID int64, limit int64) ([]interest, error) {
	rows, err := s.client.ZRevRangeWithScores(ctx, profileKey(kind, userID), 0, limit-1).Result()
	if err != nil {
		return nil, err
	}
	result := make([]interest, 0, len(rows))
	for _, row := range rows {
		if row.Score <= 0 {
			break
		}
		id, err := strconv.ParseInt(row.Member.(string), 10, 64)
		if err != nil {
			return nil, err
		}
		result = append(result, interest{ID: id, Weight: row.Score / rows[0].Score})
	}
	return result, nil
}

// FilterDisliked 从候选视频 ID 列表中剔除用户已标记不感兴趣的视频。
func (s *redisProfileStore) FilterDisliked(ctx context.Context, userID int64, ids []int64) ([]int64, error) {
	if len(ids) == 0 {
		return ids, nil
	}
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id
	}
	blocked, err := s.client.SMIsMember(ctx, dislikeKey(userID), members...).Result()
	if err != nil {
		return nil, err
	}
	allowed := ids[:0]
	for i, id := range ids {
		if !blocked[i] {
			allowed = append(allowed, id)
		}
	}
	return allowed, nil
}

// ApplyBehaviorUpdates 批量把新增行为事件的分区、标签兴趣增量与屏蔽项写入 Redis 画像。
func (s *redisProfileStore) ApplyBehaviorUpdates(ctx context.Context, events []mq.UserBehaviorEvent, videos map[int64]video.RecallMeta, tags map[int64][]int64) error {
	_, err := s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		refreshTTL := make(map[string]struct{})
		for _, event := range events {
			if category := videos[event.VideoID].CategoryID; category != nil {
				key := profileKey("cat", event.UserID)
				pipe.ZIncrBy(ctx, key, float64(event.Weight), strconv.FormatInt(int64(*category), 10))
				refreshTTL[key] = struct{}{}
			}
			if videoTags := tags[event.VideoID]; len(videoTags) > 0 {
				key := profileKey("tag", event.UserID)
				for _, tag := range videoTags {
					pipe.ZIncrBy(ctx, key, float64(event.Weight), strconv.FormatInt(tag, 10))
				}
				refreshTTL[key] = struct{}{}
			}
			if event.BehaviorType == mq.BehaviorDislike {
				setDislike(ctx, pipe, event.UserID, event.VideoID)
			}
		}
		for key := range refreshTTL {
			pipe.Expire(ctx, key, profileTTL)
		}
		return nil
	})
	return err
}

// profileKey 生成用户分区或标签兴趣画像 ZSet 的 Redis 键名。
func profileKey(kind string, userID int64) string {
	return "recommend:profile:" + kind + ":{" + strconv.FormatInt(userID, 10) + "}"
}

// dislikeKey 生成用户不感兴趣屏蔽集合 Set 的 Redis 键名。
func dislikeKey(userID int64) string {
	return "recommend:dislike:{" + strconv.FormatInt(userID, 10) + "}"
}

// setDislike 在 Redis 管道中写入屏蔽视频并刷新屏蔽集合 TTL。
func setDislike(ctx context.Context, pipe redis.Pipeliner, userID, videoID int64) {
	key := dislikeKey(userID)
	pipe.SAdd(ctx, key, videoID)
	pipe.Expire(ctx, key, dislikeTTL)
}
