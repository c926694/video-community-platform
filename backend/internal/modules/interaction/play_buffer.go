package interaction

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	playBuffer  = "interaction:{play}:buffer"  // 当前播放量聚合缓冲 Hash 键
	playPending = "interaction:{play}:pending" // 待投递播放量批次 Hash 键
)

// PlayBufferStore 定义播放量去重缓冲 Hash 与分享去重防刷的专属 Redis 存储接口。
type PlayBufferStore interface {
	// RecordPlay 按视频与访问者执行窗口去重，首次命中时累加播放缓冲并返回 true。
	RecordPlay(ctx context.Context, videoID int64, viewer string, ttlSec int64) (bool, error)
	// TryAcquireShare 对分享去重键执行原子抢占，返回是否首次计入分享。
	TryAcquireShare(ctx context.Context, videoID int64, viewer string, token int64) (bool, error)
	// ReleaseShare 当分享待发记录写库失败时，按令牌安全释放分享去重键。
	ReleaseShare(ctx context.Context, videoID int64, viewer string, token int64) error
	// TakePendingPlays 原子将当前播放缓冲切换至待发送批次并返回全部待投递增量映射。
	TakePendingPlays(ctx context.Context) (map[int64]int64, error)
	// AckPendingPlay 删除已成功投递至 RocketMQ 的单个视频播放待发字段。
	AckPendingPlay(ctx context.Context, videoID int64) error
}

type redisPlayBuffer struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ PlayBufferStore = (*redisPlayBuffer)(nil)

// NewPlayBufferStore 创建基于 Redis Hash 与 Lua 的播放量与分享缓冲存储实现。
func NewPlayBufferStore(client *redis.Client) PlayBufferStore {
	return &redisPlayBuffer{redis: client}
}

var countPlayScript = redis.NewScript(`
if not redis.call('SET',KEYS[1],'1','NX','EX',ARGV[1]) then return 0 end
redis.call('HINCRBY',KEYS[2],ARGV[2],1)
return 1
`)

var releaseShareScript = redis.NewScript(`
if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end
return 0
`)

var takePlaysScript = redis.NewScript(`
if redis.call('EXISTS',KEYS[2]) == 0 and redis.call('EXISTS',KEYS[1]) == 1 then
	redis.call('RENAME',KEYS[1],KEYS[2])
end
return 0
`)

// shareKey 构造视频分享去重键名。
func shareKey(videoID int64, viewer string) string {
	return fmt.Sprintf("interaction:share:%d:%s", videoID, viewer)
}

// RecordPlay 按视频与访问者执行窗口去重，首次命中时累加播放缓冲并返回 true。
func (s *redisPlayBuffer) RecordPlay(ctx context.Context, videoID int64, viewer string, ttlSec int64) (bool, error) {
	id := strconv.FormatInt(videoID, 10)
	key := "interaction:{play}:seen:" + id + ":" + viewer
	counted, err := countPlayScript.Run(ctx, s.redis, []string{key, playBuffer}, ttlSec, id).Int()
	if err != nil {
		return false, err
	}
	return counted == 1, nil
}

// TryAcquireShare 对分享去重键执行原子抢占，返回是否首次计入分享。
func (s *redisPlayBuffer) TryAcquireShare(ctx context.Context, videoID int64, viewer string, token int64) (bool, error) {
	return s.redis.SetNX(ctx, shareKey(videoID, viewer), token, time.Minute).Result()
}

// ReleaseShare 当分享待发记录写库失败时，按令牌安全释放分享去重键。
func (s *redisPlayBuffer) ReleaseShare(ctx context.Context, videoID int64, viewer string, token int64) error {
	return releaseShareScript.Run(ctx, s.redis, []string{shareKey(videoID, viewer)}, token).Err()
}

// TakePendingPlays 原子将当前播放缓冲切换至待发送批次并返回全部待投递增量映射。
func (s *redisPlayBuffer) TakePendingPlays(ctx context.Context) (map[int64]int64, error) {
	if err := takePlaysScript.Run(ctx, s.redis, []string{playBuffer, playPending}).Err(); err != nil {
		return nil, err
	}
	batch, err := s.redis.HGetAll(ctx, playPending).Result()
	if err != nil {
		return nil, err
	}
	result := make(map[int64]int64, len(batch))
	for videoKey, value := range batch {
		videoID, err := strconv.ParseInt(videoKey, 10, 64)
		if err != nil {
			return nil, err
		}
		delta, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, err
		}
		result[videoID] = delta
	}
	return result, nil
}

// AckPendingPlay 删除已成功投递至 RocketMQ 的单个视频播放待发字段。
func (s *redisPlayBuffer) AckPendingPlay(ctx context.Context, videoID int64) error {
	return s.redis.HDel(ctx, playPending, strconv.FormatInt(videoID, 10)).Err()
}
