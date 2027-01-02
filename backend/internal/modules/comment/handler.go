package comment

import (
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/infra/sensitive"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

type Handler struct {
	service *Service
	logger  *slog.Logger
}

func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

func viewer(c *gin.Context) int64 { return c.GetInt64(middleware.UserIDKey) }

func (h *Handler) list(c *gin.Context) {
	p, ok := readPage(c, "20")
	if !ok {
		return
	}
	sort := c.DefaultQuery("sort", "hot")
	if sort != "hot" && sort != "latest" {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.List(c.Request.Context(), c.Param("bvid"), viewer(c), sort == "hot", p)
	h.respond(c, data, err)
}

func (h *Handler) replies(c *gin.Context) {
	id, ok := commentID(c)
	if !ok {
		return
	}
	p, ok := readPage(c, "10")
	if !ok {
		return
	}
	data, err := h.service.Replies(c.Request.Context(), id, viewer(c), p)
	h.respond(c, data, err)
}

func (h *Handler) create(c *gin.Context) {
	var input struct {
		Content  string `json:"content"`
		ParentID string `json:"parent_id"`
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	content := strings.TrimSpace(input.Content)
	if content == "" || utf8.RuneCountInString(content) > 1000 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	var parentID int64
	if input.ParentID != "" && input.ParentID != "0" {
		var err error
		parentID, err = strconv.ParseInt(input.ParentID, 10, 64)
		if err != nil || parentID <= 0 {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
	}
	data, err := h.service.Create(c.Request.Context(), c.Param("bvid"), viewer(c), parentID, sensitive.Mask(content))
	h.respond(c, data, err)
}

func (h *Handler) remove(c *gin.Context) {
	id, ok := commentID(c)
	if !ok {
		return
	}
	count, err := h.service.Delete(c.Request.Context(), id, viewer(c))
	h.respond(c, gin.H{"deleted_count": count}, err)
}

func (h *Handler) react(c *gin.Context) {
	id, ok := commentID(c)
	if !ok {
		return
	}
	var input struct {
		Type *uint8 `json:"type"`
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Type == nil || *input.Type > 2 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.React(c.Request.Context(), id, viewer(c), *input.Type)
	h.respond(c, data, err)
}

func (h *Handler) pin(wanted bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, ok := commentID(c)
		if !ok {
			return
		}
		err := h.service.Pin(c.Request.Context(), id, viewer(c), wanted)
		h.respond(c, gin.H{"is_pinned": wanted}, err)
	}
}

func commentID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return id, true
}

func readPage(c *gin.Context, defaultSize string) (pagination, bool) {
	page, err := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 32)
	size, sizeErr := strconv.ParseInt(c.DefaultQuery("page_size", defaultSize), 10, 32)
	if err != nil || sizeErr != nil || page < 1 || size < 1 || size > 50 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return pagination{}, false
	}
	return pagination{Page: int(page), PageSize: int(size)}, true
}

func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}
