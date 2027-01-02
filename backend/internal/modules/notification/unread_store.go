package notification

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const unreadTTL = 300 * time.Second

// UnreadStore 定义用户四类站内通知未读计数 Hash 的专属 Redis 存储接口。
type UnreadStore interface {
	// GetUnread 读取指定用户四类站内通知未读计数，任意字段缺失时返回 complete=false。
	GetUnread(ctx context.Context, userID int64) (counts [4]int64, complete bool, err error)
	// SetUnread 写入指定用户四类站内通知未读计数并设置过期时间。
	SetUnread(ctx context.Context, userID int64, counts [4]int64) error
	// IncrUnreadIfExists 仅在未读缓存已存在时递增指定通知分类的计数并续期。
	IncrUnreadIfExists(ctx context.Context, userID int64, notifyType uint8) error
	// DeleteUnread 失效指定用户的站内通知未读计数缓存。
	DeleteUnread(ctx context.Context, userID int64) error
}

type redisUnreadStore struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ UnreadStore = (*redisUnreadStore)(nil)

// NewUnreadStore 创建基于 Redis Hash 的未读通知计数存储实现。
func NewUnreadStore(client *redis.Client) UnreadStore {
	return &redisUnreadStore{redis: client}
}

// unreadKey 构造用户未读站内通知 Hash 的 Redis 键名。
func unreadKey(userID int64) string {
	return fmt.Sprintf("social:unread:{%d}", userID)
}

// GetUnread 读取指定用户四类站内通知未读计数，任意字段缺失时返回 complete=false。
func (s *redisUnreadStore) GetUnread(ctx context.Context, userID int64) ([4]int64, bool, error) {
	var counts [4]int64
	values, err := s.redis.HMGet(ctx, unreadKey(userID), "1", "2", "3", "4").Result()
	if err != nil {
		return counts, false, err
	}
	for i, value := range values {
		field, ok := value.(string)
		if !ok {
			return [4]int64{}, false, nil
		}
		n, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return [4]int64{}, false, err
		}
		counts[i] = n
	}
	return counts, true, nil
}

// SetUnread 写入指定用户四类站内通知未读计数并设置过期时间。
func (s *redisUnreadStore) SetUnread(ctx context.Context, userID int64, counts [4]int64) error {
	key := unreadKey(userID)
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, key, "1", counts[0], "2", counts[1], "3", counts[2], "4", counts[3])
		pipe.Expire(ctx, key, unreadTTL)
		return nil
	})
	return err
}

// IncrUnreadIfExists 仅在未读缓存已存在时递增指定通知分类的计数并续期。
func (s *redisUnreadStore) IncrUnreadIfExists(ctx context.Context, userID int64, notifyType uint8) error {
	key := unreadKey(userID)
	exists, err := s.redis.Exists(ctx, key).Result()
	if err != nil || exists == 0 {
		return err
	}
	_, err = s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HIncrBy(ctx, key, strconv.Itoa(int(notifyType)), 1)
		pipe.Expire(ctx, key, unreadTTL)
		return nil
	})
	return err
}

// DeleteUnread 失效指定用户的站内通知未读计数缓存。
func (s *redisUnreadStore) DeleteUnread(ctx context.Context, userID int64) error {
	return s.redis.Del(ctx, unreadKey(userID)).Err()
}
