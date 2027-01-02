package middleware

import (
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/infra/metrics"
)

// HTTPMetrics 统计 HTTP 路由 QPS、在途并发数、耗时分位与业务状态码分布，跳过监控与 WebSocket 端点。
func HTTPMetrics(recorder *metrics.Recorder) gin.HandlerFunc {
	return func(c *gin.Context) {
		path := c.Request.URL.Path
		if recorder == nil || path == "/metrics" || path == "/healthz" || strings.HasPrefix(path, "/ws/") {
			c.Next()
			return
		}
		start := time.Now()
		recorder.HTTPStarted()
		defer func() {
			recorder.HTTPFinished(c.Request.Method, requestRoute(c), strconv.Itoa(requestCode(c)), time.Since(start))
		}()
		c.Next()
	}
}
