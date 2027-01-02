package social

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// connectPrivate 升级互关私信实时推送 WebSocket 长连接并绑定到当前登录用户。
func (h *Handler) connectPrivate(c *gin.Context) {
	h.service.hub.Serve(c.Writer, c.Request, 0, viewer(c))
}

// privatePageInput 解析私信会话与消息历史接口的游标与每页条数参数。
func privatePageInput(c *gin.Context) (int64, int, bool) {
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

// privateConversations 游标分页查询当前用户的私信会话列表接口。
func (h *Handler) privateConversations(c *gin.Context) {
	if cursor, size, ok := privatePageInput(c); ok {
		data, err := h.service.privateConversations(c.Request.Context(), viewer(c), cursor, size)
		h.respond(c, data, err)
	}
}

// sendPrivate 发送一对一文字私信接口：校验正文与幂等消息标识并校验互关关系。
func (h *Handler) sendPrivate(c *gin.Context) {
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
	data, err := h.service.sendPrivate(c.Request.Context(), viewer(c), input)
	h.respond(c, data, err)
}

// privateHistory 游标分页查询指定私信会话的历史消息接口。
func (h *Handler) privateHistory(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if cursor, size, ok := privatePageInput(c); ok {
		data, err := h.service.privateHistory(c.Request.Context(), viewer(c), id, cursor, size)
		h.respond(c, data, err)
	}
}

// readPrivate 上报指定私信会话的最后已读消息水位线接口。
func (h *Handler) readPrivate(c *gin.Context) {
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
	data, err := h.service.readPrivate(c.Request.Context(), viewer(c), id, input.MessageID)
	h.respond(c, data, err)
}
