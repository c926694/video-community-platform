package redis

import (
	"context"
	"crypto/rand"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// releaseLockScript 仅在锁值与当前持有者令牌一致时删除锁键，避免误删其他实例持有的锁。
var releaseLockScript = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

// AcquireLock 尝试获取指定键的分布式互斥锁，成功时返回归属令牌与 acquired=true。
func AcquireLock(ctx context.Context, client *goredis.Client, key string, ttl time.Duration) (token string, acquired bool, err error) {
	token = rand.Text()
	acquired, err = client.SetNX(ctx, key, token, ttl).Result()
	if err != nil || !acquired {
		return "", false, err
	}
	return token, true, nil
}

// ReleaseLock 仅在令牌匹配时释放分布式互斥锁。
func ReleaseLock(ctx context.Context, client *goredis.Client, key, token string) error {
	if token == "" {
		return nil
	}
	return releaseLockScript.Run(ctx, client, []string{key}, token).Err()
}
