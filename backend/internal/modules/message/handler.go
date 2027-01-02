package message

import (
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

// Handler 处理互关私信 REST 与 WebSocket 请求。
type Handler struct {
	service *Service     // 私信业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建私信模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// viewer 从 Gin 上下文读取当前登录用户 ID。
func viewer(c *gin.Context) int64 { return c.GetInt64(middleware.UserIDKey) }

// pathID 解析并校验路径参数中的正整型会话 ID。
func pathID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return id, true
}

// pageInput 解析私信会话与消息历史接口的游标与每页条数参数。
func pageInput(c *gin.Context) (int64, int, bool) {
	size, err := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	if err != nil || size < 1 || size > 50 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, 0, false
	}
	raw := c.Query("cursor")
	if raw == "" {
		return 0, size, true
	}
	cursor, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || cursor <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, 0, false
	}
	return cursor, size, true
}

// respond 统一输出成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}

// connect 升级互关私信实时推送 WebSocket 长连接并绑定到当前登录用户。
func (h *Handler) connect(c *gin.Context) {
	h.service.hub.Serve(c.Writer, c.Request, 0, viewer(c))
}

// conversations 游标分页查询当前用户的私信会话列表接口。
func (h *Handler) conversations(c *gin.Context) {
	if cursor, size, ok := pageInput(c); ok {
		data, err := h.service.Conversations(c.Request.Context(), viewer(c), cursor, size)
		h.respond(c, data, err)
	}
}

// send 发送一对一文字私信接口：校验正文与幂等消息标识并校验互关关系。
func (h *Handler) send(c *gin.Context) {
	var input privateSend
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	input.Content = strings.TrimSpace(input.Content)
	input.ClientID = strings.TrimSpace(input.ClientID)
	if input.RecipientID <= 0 || input.Content == "" || utf8.RuneCountInString(input.Content) > 1000 ||
		input.ClientID == "" || utf8.RuneCountInString(input.ClientID) > 64 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.Send(c.Request.Context(), viewer(c), input)
	h.respond(c, data, err)
}

// history 游标分页查询指定私信会话的历史消息接口。
func (h *Handler) history(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if cursor, size, ok := pageInput(c); ok {
		data, err := h.service.History(c.Request.Context(), viewer(c), id, cursor, size)
		h.respond(c, data, err)
	}
}

// read 上报指定私信会话的最后已读消息水位线接口。
func (h *Handler) read(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var input struct {
		MessageID int64 `json:"last_read_message_id,string"` // 已读到的最新消息 ID
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.MessageID <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.MarkRead(c.Request.Context(), viewer(c), id, input.MessageID)
	h.respond(c, data, err)
}
