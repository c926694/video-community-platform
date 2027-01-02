package redis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Get 读取单个缓存值并按 JSON 反序列化到 dst（需传入指针），未命中时返回 found=false。
func Get(ctx context.Context, client *goredis.Client, key string, dst any) (bool, error) {
	raw, err := client.Get(ctx, key).Bytes()
	if errors.Is(err, goredis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, err
	}
	return true, nil
}

// Set 将任意值按 JSON 序列化写入缓存并设置过期时间。
func Set(ctx context.Context, client *goredis.Client, key string, val any, ttl time.Duration) error {
	raw, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return client.Set(ctx, key, raw, ttl).Err()
}

// MGet 批量读取多个键的原始字节流，仅返回命中的键，由业务 service 按需反序列化。
func MGet(ctx context.Context, client *goredis.Client, keys []string) (map[string][]byte, error) {
	result := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return result, nil
	}
	values, err := client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	for i, key := range keys {
		if raw, ok := values[i].(string); ok {
			result[key] = []byte(raw)
		}
	}
	return result, nil
}

// Delete 批量删除指定缓存键。
func Delete(ctx context.Context, client *goredis.Client, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	return client.Del(ctx, keys...).Err()
}
