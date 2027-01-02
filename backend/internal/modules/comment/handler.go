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

// Handler 处理视频评论与楼中楼回复相关的 HTTP 请求。
type Handler struct {
	service *Service     // 评论业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建评论模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// viewer 从 Gin 上下文读取当前登录用户 ID，未登录返回 0。
func viewer(c *gin.Context) int64 { return c.GetInt64(middleware.UserIDKey) }

// list 查询视频根评论列表接口：支持最热/最新排序并附带前 3 条子回复预览。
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

// replies 查询单条根评论下的楼中楼子回复分页列表接口。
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

// create 发表评论或回复接口：校验正文长度与父评论 ID、执行敏感词脱敏并写入评论。
func (h *Handler) create(c *gin.Context) {
	var input struct {
		Content  string `json:"content"`   // 评论正文
		ParentID string `json:"parent_id"` // 被回复评论 ID，发表根评论时为空或 "0"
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

// remove 删除评论接口：支持评论作者或视频 UP 主删除评论及其子回复。
func (h *Handler) remove(c *gin.Context) {
	id, ok := commentID(c)
	if !ok {
		return
	}
	count, err := h.service.Delete(c.Request.Context(), id, viewer(c))
	h.respond(c, gin.H{"deleted_count": count}, err)
}

// react 评论点赞/点踩/取消表态接口。
func (h *Handler) react(c *gin.Context) {
	id, ok := commentID(c)
	if !ok {
		return
	}
	var input struct {
		Type *uint8 `json:"type"` // 表态类型（0 取消，1 点赞，2 点踩）
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Type == nil || *input.Type > 2 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.React(c.Request.Context(), id, viewer(c), *input.Type)
	h.respond(c, data, err)
}

// pin 返回置顶或取消置顶根评论的处理器函数，仅视频 UP 主可操作。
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

// commentID 解析并校验路径中的正整型评论 ID。
func commentID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return id, true
}

// readPage 解析并校验分页查询参数（page >= 1，1 <= page_size <= 50）。
func readPage(c *gin.Context, defaultSize string) (pagination, bool) {
	page, err := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 32)
	size, sizeErr := strconv.ParseInt(c.DefaultQuery("page_size", defaultSize), 10, 32)
	if err != nil || sizeErr != nil || page < 1 || size < 1 || size > 50 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return pagination{}, false
	}
	return pagination{Page: int(page), PageSize: int(size)}, true
}

// respond 统一输出成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}
