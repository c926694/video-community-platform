package recommend

import (
	"log/slog"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

const (
	maxFeedSize    = 30
	maxExcludedIDs = 100
)

// Handler 处理推荐流、排行榜、轮播图与负反馈 HTTP 请求。
type Handler struct {
	service *Service     // 推荐领域业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建推荐模块 HTTP 处理器。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// rankings 处理全站或分区热度排行榜查询请求。
func (h *Handler) rankings(c *gin.Context) {
	limit, ok := readSize(c, "limit", "20", 100)
	if !ok {
		return
	}
	categoryID, err := strconv.ParseInt(c.DefaultQuery("category_id", "0"), 10, 32)
	if err != nil || categoryID < 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	items, err := h.service.Rankings(c.Request.Context(), int32(categoryID), limit)
	h.respond(c, items, err)
}

// feed 处理首页个性化推荐信息流请求。
func (h *Handler) feed(c *gin.Context) {
	size, ok := readSize(c, "page_size", "12", maxFeedSize)
	if !ok {
		return
	}
	excluded, err := readExclusions(c.Query("exclude_ids"))
	if err != nil {
		h.respond(c, nil, err)
		return
	}
	items, err := h.service.Feed(c.Request.Context(), c.GetInt64(middleware.UserIDKey), size, excluded)
	h.respond(c, items, err)
}

// related 处理视频详情页相关推荐查询请求。
func (h *Handler) related(c *gin.Context) {
	limit, ok := readSize(c, "limit", "8", 20)
	if !ok {
		return
	}
	items, err := h.service.Related(c.Request.Context(), c.Param("bvid"), c.GetInt64(middleware.UserIDKey), limit)
	h.respond(c, gin.H{"items": items}, err)
}

// dislike 处理用户标记视频不感兴趣的负反馈请求。
func (h *Handler) dislike(c *gin.Context) {
	err := h.service.Dislike(c.Request.Context(), c.GetInt64(middleware.UserIDKey), c.Param("bvid"))
	h.respond(c, gin.H{"disliked": true}, err)
}

// banners 处理首页轮播图查询请求。
func (h *Handler) banners(c *gin.Context) {
	items, err := h.service.Banners(c.Request.Context())
	h.respond(c, items, err)
}

// readSize 读取并校验查询参数中的条目数量上限。
func readSize(c *gin.Context, key, defaultSize string, maxSize int) (int, bool) {
	value, err := strconv.Atoi(c.DefaultQuery(key, defaultSize))
	if err != nil || value < 1 || value > maxSize {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return value, true
}

// readExclusions 解析逗号分隔的排除视频 ID 列表并校验上限与合法性。
func readExclusions(raw string) (map[int64]bool, error) {
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) > maxExcludedIDs {
		return nil, httptransport.ErrInvalidParams
	}
	ids := make(map[int64]bool, len(parts))
	for _, part := range parts {
		id, err := strconv.ParseInt(part, 10, 64)
		if err != nil || id <= 0 {
			return nil, httptransport.ErrInvalidParams
		}
		ids[id] = true
	}
	return ids, nil
}

// respond 统一写出推荐模块 JSON 响应与错误日志。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}
