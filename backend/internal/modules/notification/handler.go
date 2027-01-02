package notification

import (
	"fmt"
	"log/slog"
	"strconv"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

// Handler 处理站内通知未读统计、列表分页与已读标记 HTTP 请求。
type Handler struct {
	service *Service     // 站内通知业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建站内通知模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// viewer 从 Gin 上下文读取当前登录用户 ID。
func viewer(c *gin.Context) int64 { return c.GetInt64(middleware.UserIDKey) }

// respond 统一输出成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}

// unread 查询当前用户各分类站内通知未读数接口。
func (h *Handler) unread(c *gin.Context) {
	data, err := h.service.Unread(c.Request.Context(), viewer(c))
	h.respond(c, data, err)
}

// notifications 游标分页查询当前用户站内通知列表接口。
func (h *Handler) notifications(c *gin.Context) {
	var kind uint64
	if raw := c.Query("type"); raw != "" {
		var err error
		kind, err = strconv.ParseUint(raw, 10, 8)
		if err != nil || kind > 4 {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
	}
	id := viewer(c)
	scope := fmt.Sprintf("notifications:%d:%d", id, kind)
	size, err := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	after, cursorErr := readCursor(c.Query("cursor"), scope)
	if err != nil || size < 1 || size > 50 || cursorErr != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.NotificationList(c.Request.Context(), id, uint8(kind), cursorPage{Size: size, Scope: scope, After: after})
	h.respond(c, data, err)
}

// read 标记站内通知为已读接口：支持单条、按分类或全部已读三选一。
func (h *Handler) read(c *gin.Context) {
	var input readInput
	if c.ShouldBindJSON(&input) != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	count := 0
	if input.ID != nil && *input.ID > 0 {
		count++
	}
	if input.Kind != nil && *input.Kind >= 1 && *input.Kind <= 4 {
		count++
	}
	if input.All != nil && *input.All {
		count++
	}
	if count != 1 || (input.ID != nil && *input.ID <= 0) ||
		(input.Kind != nil && (*input.Kind < 1 || *input.Kind > 4)) || (input.All != nil && !*input.All) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.ReadNotifications(c.Request.Context(), viewer(c), input)
	h.respond(c, data, err)
}
