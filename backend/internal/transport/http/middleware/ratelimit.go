package middleware

import (
	"log/slog"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"

	redisinfra "simple_bilibili/backend/internal/infra/redis"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// RateLimit 返回按客户端 IP 维度限流的滑动窗口中间件。
func RateLimit(client *goredis.Client, logger *slog.Logger, scope string, limit int, window time.Duration) gin.HandlerFunc {
	return rateLimit(client, logger, limit, window, func(c *gin.Context) string {
		return "rate:auth:" + scope + ":" + c.ClientIP()
	})
}

// RateLimitByUser 返回按已登录用户 ID 维度限流的滑动窗口中间件。
func RateLimitByUser(client *goredis.Client, logger *slog.Logger, scope string, limit int, window time.Duration) gin.HandlerFunc {
	return rateLimit(client, logger, limit, window, func(c *gin.Context) string {
		return "rate:user:" + scope + ":" + strconv.FormatInt(c.GetInt64(UserIDKey), 10)
	})
}

// rateLimit 调用底层 Redis 滑动窗口限流器，超限时返回请求过于频繁业务码。
func rateLimit(client *goredis.Client, logger *slog.Logger, limit int, window time.Duration, keyFor func(*gin.Context) string) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		allowed, err := redisinfra.AllowSlidingWindow(ctx, client, keyFor(c), limit, window)
		if err != nil {
			logger.ErrorContext(ctx, "检查请求限流", "error", err)
			httptransport.Fail(c, httptransport.CodeInternalError, "")
			return
		}
		if !allowed {
			httptransport.Fail(c, httptransport.CodeTooManyReq, "")
			return
		}
		c.Next()
	}
}
