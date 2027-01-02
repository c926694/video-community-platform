package user

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/pkg/jwt"
)

// SessionStore 定义用户刷新会话 ZSet 与访问凭证吊销黑名单的专属 Redis 存储接口。
type SessionStore interface {
	// SaveSession 新增或原子轮换用户的刷新令牌会话，返回旧凭证是否轮换成功。
	SaveSession(ctx context.Context, userID int64, previousJTI string, next jwt.Token) (bool, error)
	// IsAccessRevoked 检查指定 Access Token JTI 是否已进入吊销黑名单。
	IsAccessRevoked(ctx context.Context, jti string) (bool, error)
	// RevokeSessions 吊销当前访问凭证，并按需移除单个或全部刷新会话。
	RevokeSessions(ctx context.Context, access accessSession, refreshJTI string, all bool) error
}

type redisSessionStore struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ SessionStore = (*redisSessionStore)(nil)

// NewSessionStore 创建基于 Redis 的用户会话存储实现。
func NewSessionStore(client *redis.Client) SessionStore {
	return &redisSessionStore{redis: client}
}

// rotateRefreshSession 原子清理过期刷新令牌、校验并移除旧令牌、写入新令牌并更新集合过期时间。
var rotateRefreshSession = redis.NewScript(`
local now = tonumber(redis.call('TIME')[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if ARGV[1] ~= '' and redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then
    return 0
end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[2])
local latest = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
redis.call('EXPIREAT', KEYS[1], latest[2])
return 1
`)

// refreshKey 构造用户刷新令牌集合的 Redis 键名。
func refreshKey(userID int64) string {
	return "user:refresh:" + strconv.FormatInt(userID, 10)
}

// revokedKey 构造已吊销 Access Token 黑名单的 Redis 键名。
func revokedKey(jti string) string {
	return "user:access:revoked:" + jti
}

// SaveSession 新增或原子轮换用户的刷新令牌会话，返回旧凭证是否轮换成功。
func (s *redisSessionStore) SaveSession(ctx context.Context, userID int64, previousJTI string, next jwt.Token) (bool, error) {
	// 旧凭证只允许轮换一次，集合有效期保留到其中最晚的凭证到期时间。
	result, err := rotateRefreshSession.Run(ctx, s.redis, []string{refreshKey(userID)}, previousJTI, next.ID, next.ExpiresAt.Unix()).Int()
	if err != nil {
		return false, fmt.Errorf("保存或轮换刷新会话: %w", err)
	}
	return result == 1, nil
}

// IsAccessRevoked 检查指定 Access Token JTI 是否已进入吊销黑名单。
func (s *redisSessionStore) IsAccessRevoked(ctx context.Context, jti string) (bool, error) {
	count, err := s.redis.Exists(ctx, revokedKey(jti)).Result()
	if err != nil {
		return false, fmt.Errorf("读取访问凭证撤销状态: %w", err)
	}
	return count > 0, nil
}

// RevokeSessions 吊销当前访问凭证，并按需移除单个或全部刷新会话。
func (s *redisSessionStore) RevokeSessions(ctx context.Context, access accessSession, refreshJTI string, all bool) error {
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		// 已过期的访问凭证会由 JWT 校验拒绝，只为仍有效的凭证保存撤销标记。
		if ttl := time.Until(access.ExpiresAt); ttl > 0 {
			pipe.Set(ctx, revokedKey(access.JTI), 1, ttl)
		}
		if all {
			pipe.Del(ctx, refreshKey(access.UserID))
		} else if refreshJTI != "" {
			pipe.ZRem(ctx, refreshKey(access.UserID), refreshJTI)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("撤销用户会话: %w", err)
	}
	return nil
}
