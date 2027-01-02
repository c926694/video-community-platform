package middleware

import (
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// AccessLog 记录 HTTP 访问日志，包含路由模板、业务状态码、耗时与客户端 IP，跳过健康检查与指标端点。
func AccessLog(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		path := c.Request.URL.Path
		if path == "/metrics" || path == "/healthz" {
			c.Next()
			return
		}
		start := time.Now()
		defer func() {
			logger.InfoContext(c.Request.Context(), "HTTP 请求",
				"method", c.Request.Method,
				"route", requestRoute(c),
				"code", requestCode(c),
				"latency_ms", float64(time.Since(start))/float64(time.Millisecond),
				"client_ip", c.ClientIP(),
			)
		}()
		c.Next()
	}
}

// requestRoute 返回 Gin 匹配到的路由模板，未匹配时返回固定标签防止指标基数爆炸。
func requestRoute(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}
	return "unmatched"
}

// requestCode 优先读取上下文中的业务响应码，未写入时回退为原生 HTTP 状态码。
func requestCode(c *gin.Context) int {
	if value, exists := c.Get(httptransport.BizCodeKey); exists {
		if code, ok := value.(int); ok {
			return code
		}
	}
	return c.Writer.Status()
}
