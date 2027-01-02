package redis

import (
	"context"
	"crypto/rand"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// slidingWindowScript 使用 Redis 服务端时间实现精确滑动窗口限流。
var slidingWindowScript = goredis.NewScript(`
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local window = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[2]) then
    return 0
end
redis.call('ZADD', KEYS[1], now, ARGV[3])
redis.call('PEXPIRE', KEYS[1], window)
return 1
`)

// AllowSlidingWindow 在给定时间窗口内对指定键执行滑动窗口限流检查。
func AllowSlidingWindow(ctx context.Context, client *goredis.Client, key string, limit int, window time.Duration) (bool, error) {
	allowed, err := slidingWindowScript.Run(ctx, client, []string{key}, window.Milliseconds(), limit, rand.Text()).Int()
	if err != nil {
		return false, err
	}
	return allowed == 1, nil
}
