package middleware

import (
	"context"
	"log/slog"
	"strings"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/pkg/jwt"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Gin 上下文中保存当前登录态信息的键名常量。
const (
	UserIDKey = "user_id" // 当前登录用户主键 ID
	JTIKey    = "jti"     // 当前 Access Token 的唯一标识
	ExpiryKey = "exp"     // 当前 Access Token 的过期时间
)

// Authenticate 返回强制 JWT 鉴权中间件，凭证缺失、无效或已吊销时返回未登录业务码。
func Authenticate(tokens *jwt.Manager, revoked func(context.Context, string) (bool, error), logger *slog.Logger) gin.HandlerFunc {
	return authenticate(tokens, revoked, logger, false)
}

// AuthenticateOptional 返回可选 JWT 鉴权中间件，凭证有效时写入用户身份，无效时按匿名放行。
func AuthenticateOptional(tokens *jwt.Manager, revoked func(context.Context, string) (bool, error), logger *slog.Logger) gin.HandlerFunc {
	return authenticate(tokens, revoked, logger, true)
}

// authenticate 解析 Bearer Access Token、校验吊销状态并将用户声明写入上下文。
func authenticate(tokens *jwt.Manager, revoked func(context.Context, string) (bool, error), logger *slog.Logger, optional bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		parts := strings.Fields(c.GetHeader("Authorization"))
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			unauthenticated(c, optional)
			return
		}
		claims, err := tokens.Parse(parts[1], jwt.Access)
		if err != nil {
			unauthenticated(c, optional)
			return
		}
		blocked, err := revoked(c.Request.Context(), claims.ID)
		if err != nil {
			logger.ErrorContext(c.Request.Context(), "读取访问凭证撤销状态", "error", err)
		}
		if err != nil || blocked {
			unauthenticated(c, optional)
			return
		}
		c.Set(UserIDKey, claims.UserID)
		c.Set(JTIKey, claims.ID)
		c.Set(ExpiryKey, claims.ExpiresAt.Time)
		c.Next()
	}
}

// unauthenticated 按是否可选鉴权决定继续放行或输出未登录响应。
func unauthenticated(c *gin.Context, optional bool) {
	if optional {
		c.Next()
		return
	}
	httptransport.Fail(c, httptransport.CodeUnauthorized, "")
}
