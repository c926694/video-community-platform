package middleware

import (
	"crypto/rand"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/infra/mq"
)

const requestIDHeader = "X-Request-ID"

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// TraceID 校验入站或自动生成 X-Request-ID，写入请求上下文与响应头供日志和 MQ 透传。
func TraceID(c *gin.Context) {
	id := strings.TrimSpace(c.GetHeader(requestIDHeader))
	if !requestIDPattern.MatchString(id) {
		id = rand.Text()
	}
	c.Request = c.Request.WithContext(mq.WithTraceID(c.Request.Context(), id))
	c.Header(requestIDHeader, id)
	c.Next()
}
