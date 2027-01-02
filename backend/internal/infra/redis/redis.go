package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/config"
)

// Connect 初始化 Redis 连接池并校验连通性。
func Connect(ctx context.Context, cfg config.Redis) (*goredis.Client, error) {
	client := goredis.NewClient(&goredis.Options{
		Addr:            cfg.Addr,
		Username:        cfg.Username,
		Password:        cfg.Password,
		DB:              cfg.DB,
		PoolSize:        64,
		MinIdleConns:    16,
		ConnMaxIdleTime: 5 * time.Minute,
	})
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, errors.Join(fmt.Errorf("连接 Redis %s: %w", cfg.Addr, err), client.Close())
	}
	return client, nil
}
