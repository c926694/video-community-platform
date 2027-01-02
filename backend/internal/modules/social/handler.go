package social

import (
	"fmt"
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

func pathID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return id, true
}

func pageInput(c *gin.Context, scope string) (cursorPage, bool) {
	size, err := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	after, cursorErr := readCursor(c.Query("cursor"), scope)
	if err != nil || size < 1 || size > 50 || cursorErr != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return cursorPage{}, false
	}
	return cursorPage{Size: size, Scope: scope, After: after}, true
}

func dynamicType(c *gin.Context) (uint8, bool) {
	switch c.DefaultQuery("type", "all") {
	case "all":
		return 0, true
	case "video":
		return 1, true
	case "text":
		return 2, true
	default:
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
}

func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}

func (h *Handler) follow(wanted bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if id, ok := pathID(c); ok {
			data, err := h.service.Follow(c.Request.Context(), viewer(c), id, wanted)
			h.respond(c, data, err)
		}
	}
}

func (h *Handler) followStatus(c *gin.Context) {
	if id, ok := pathID(c); ok {
		data, err := h.service.FollowStatus(c.Request.Context(), viewer(c), id)
		h.respond(c, data, err)
	}
}

func (h *Handler) followList(followers bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, ok := pathID(c)
		if !ok {
			return
		}
		p, ok := pageInput(c, fmt.Sprintf("follow:%t:%d", followers, id))
		if !ok {
			return
		}
		data, err := h.service.FollowList(c.Request.Context(), viewer(c), id, followers, p)
		h.respond(c, data, err)
	}
}

func (h *Handler) createDynamic(c *gin.Context) {
	var input dynamicInput
	if c.ShouldBindJSON(&input) != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	input.Content = strings.TrimSpace(input.Content)
	if utf8.RuneCountInString(input.Content) > 2000 || len(input.ImageURLs) > 9 ||
		(input.Content == "" && len(input.ImageURLs) == 0) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	seen := make(map[string]bool, len(input.ImageURLs))
	for _, value := range input.ImageURLs {
		if value == "" || seen[value] {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
		seen[value] = true
	}
	input.Content = sensitive.Mask(input.Content)
	data, err := h.service.CreateDynamic(c.Request.Context(), viewer(c), input)
	h.respond(c, data, err)
}

func (h *Handler) deleteDynamic(c *gin.Context) {
	if id, ok := pathID(c); ok {
		h.respond(c, nil, h.service.DeleteDynamic(c.Request.Context(), viewer(c), id))
	}
}

func (h *Handler) feed(c *gin.Context) {
	kind, ok := dynamicType(c)
	if !ok {
		return
	}
	var author int64
	if raw, exists := c.GetQuery("author_id"); exists {
		var err error
		author, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || author <= 0 {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
	}
	id := viewer(c)
	p, ok := pageInput(c, fmt.Sprintf("feed:%d:%d:%d", id, author, kind))
	if !ok {
		return
	}
	data, err := h.service.Feed(c.Request.Context(), id, author, kind, p)
	h.respond(c, data, err)
}

func (h *Handler) userDynamics(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	kind, ok := dynamicType(c)
	if !ok {
		return
	}
	p, ok := pageInput(c, fmt.Sprintf("user-dynamics:%d:%d", id, kind))
	if !ok {
		return
	}
	data, err := h.service.UserDynamics(c.Request.Context(), id, kind, p)
	h.respond(c, data, err)
}

func (h *Handler) unread(c *gin.Context) {
	data, err := h.service.Unread(c.Request.Context(), viewer(c))
	h.respond(c, data, err)
}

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
	p, ok := pageInput(c, fmt.Sprintf("notifications:%d:%d", id, kind))
	if !ok {
		return
	}
	data, err := h.service.NotificationList(c.Request.Context(), id, uint8(kind), p)
	h.respond(c, data, err)
}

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
