package interaction

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const bitmapTTL = 93 * 24 * time.Hour

// CheckinStore 定义用户月度签到 Redis Bitmap 的专属存储接口。
type CheckinStore interface {
	// GetMonthBitmap 读取用户指定月份的 4 字节签到 Bitmap，键不存在时返回 found=false。
	GetMonthBitmap(ctx context.Context, userID int64, month time.Time) (payload []byte, found bool, err error)
	// InitMonthBitmap 原子初始化缺失的月度签到 Bitmap，若并发已被其他实例写入则返回最新值。
	InitMonthBitmap(ctx context.Context, userID int64, month time.Time, payload []byte) ([]byte, error)
	// MarkDayCheckedIn 确保月度 Bitmap 存在并将指定日期位原子置 1 并续期。
	MarkDayCheckedIn(ctx context.Context, userID int64, month time.Time, fallback []byte, dayOffset int64) error
}

type redisCheckinStore struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ CheckinStore = (*redisCheckinStore)(nil)

// NewCheckinStore 创建基于 Redis Bitmap 的月度签到存储实现。
func NewCheckinStore(client *redis.Client) CheckinStore {
	return &redisCheckinStore{redis: client}
}

// bitmapKey 构造指定用户与自然月的签到 Bitmap 键名。
func bitmapKey(userID int64, month time.Time) string {
	return fmt.Sprintf("checkin:{%d}:%s", userID, month.Format("200601"))
}

// GetMonthBitmap 读取用户指定月份的 4 字节签到 Bitmap，键不存在时返回 found=false。
func (s *redisCheckinStore) GetMonthBitmap(ctx context.Context, userID int64, month time.Time) ([]byte, bool, error) {
	data, err := s.redis.Get(ctx, bitmapKey(userID, month)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// InitMonthBitmap 原子初始化缺失的月度签到 Bitmap，若并发已被其他实例写入则返回最新值。
func (s *redisCheckinStore) InitMonthBitmap(ctx context.Context, userID int64, month time.Time, payload []byte) ([]byte, error) {
	key := bitmapKey(userID, month)
	stored, err := s.redis.SetNX(ctx, key, payload, bitmapTTL).Result()
	if err != nil {
		return nil, err
	}
	if !stored {
		return s.redis.Get(ctx, key).Bytes()
	}
	return payload, nil
}

// MarkDayCheckedIn 确保月度 Bitmap 存在并将指定日期位原子置 1 并续期。
func (s *redisCheckinStore) MarkDayCheckedIn(ctx context.Context, userID int64, month time.Time, fallback []byte, dayOffset int64) error {
	key := bitmapKey(userID, month)
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SetNX(ctx, key, fallback, bitmapTTL)
		pipe.SetBit(ctx, key, dayOffset, 1)
		pipe.Expire(ctx, key, bitmapTTL)
		return nil
	})
	return err
}
