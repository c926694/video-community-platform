package video

import (
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/infra/sensitive"
	"simple_bilibili/backend/internal/pkg/pagination"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

var videoCodePattern = regexp.MustCompile(`^BV[0-9A-Za-z]{1,30}$`)

// Handler 处理视频分区、列表检索、详情查询与稿件创作管理 HTTP 请求。
type Handler struct {
	service *Service     // 视频领域业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建视频模块 HTTP 处理器。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// categories 处理启用分区列表查询请求。
func (h *Handler) categories(c *gin.Context) {
	data, err := h.service.Categories(c.Request.Context())
	h.respond(c, data, err)
}

// banners 处理首页轮播图配置列表查询请求。
func (h *Handler) banners(c *gin.Context) {
	data, err := h.service.Banners(c.Request.Context())
	h.respond(c, data, err)
}

// list 处理公开视频列表查询请求。
func (h *Handler) list(c *gin.Context) {
	filter, ok := listQuery(c, pagination.Latest, false)
	if !ok {
		return
	}
	data, err := h.service.List(c.Request.Context(), filter)
	h.respond(c, data, err)
}

// search 处理视频与用户的综合关键词搜索请求。
func (h *Handler) search(c *gin.Context) {
	filter, ok := listQuery(c, pagination.Hot, false)
	if !ok {
		return
	}
	filter.Keyword = strings.TrimSpace(c.Query("keyword"))
	if filter.Keyword == "" || utf8.RuneCountInString(filter.Keyword) > 64 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.Search(c.Request.Context(), filter)
	h.respond(c, data, err)
}

// byAuthor 处理指定作者的公开投稿列表查询请求。
func (h *Handler) byAuthor(c *gin.Context) {
	filter, ok := listQuery(c, pagination.Latest, false)
	if !ok {
		return
	}
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	filter.AuthorID = id
	data, err := h.service.List(c.Request.Context(), filter)
	h.respond(c, data, err)
}

// mine 处理当前登录作者的个人稿件管理列表查询请求。
func (h *Handler) mine(c *gin.Context) {
	filter, ok := listQuery(c, pagination.Latest, true)
	if !ok {
		return
	}
	filter.AuthorID = c.GetInt64(middleware.UserIDKey)
	if value, present := c.GetQuery("status"); present {
		status, err := strconv.ParseUint(value, 10, 8)
		if err != nil || status > statusScheduled {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
		n := uint8(status)
		filter.Status = &n
	}
	data, err := h.service.List(c.Request.Context(), filter)
	h.respond(c, data, err)
}

// detail 处理按 BV 号查询视频详情请求（支持作者预览未发布稿件）。
func (h *Handler) detail(c *gin.Context) {
	code, ok := codeParam(c)
	if !ok {
		return
	}
	data, err := h.service.DetailByCode(c.Request.Context(), code, c.GetInt64(middleware.UserIDKey))
	h.respond(c, data, err)
}

// create 处理新建视频投稿请求。
func (h *Handler) create(c *gin.Context) {
	input, ok := draftRequest(c, true)
	if !ok {
		return
	}
	data, err := h.service.Create(c.Request.Context(), c.GetInt64(middleware.UserIDKey), input)
	h.respond(c, data, err)
}

// edit 处理编辑已有视频稿件信息与分 P 编排的请求。
func (h *Handler) edit(c *gin.Context) {
	code, ok := codeParam(c)
	if !ok {
		return
	}
	input, ok := draftRequest(c, false)
	if !ok {
		return
	}
	data, err := h.service.Edit(c.Request.Context(), c.GetInt64(middleware.UserIDKey), code, input)
	h.respond(c, data, err)
}

// publication 处理更新稿件预约发布、取消预约或立即发布的请求。
func (h *Handler) publication(c *gin.Context) {
	code, ok := codeParam(c)
	if !ok {
		return
	}
	var input publicationInput
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	switch input.Action {
	case "schedule":
		ok = input.At != nil && normalizeSchedule(input.At)
	case "cancel", "publish":
		ok = input.At == nil
	default:
		ok = false
	}
	if !ok {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.updatePublication(c.Request.Context(), c.GetInt64(middleware.UserIDKey), code, input)
	h.respond(c, data, err)
}

// withdraw 处理作者下架视频稿件请求。
func (h *Handler) withdraw(c *gin.Context) {
	code, ok := codeParam(c)
	if !ok {
		return
	}
	h.respond(c, nil, h.service.Withdraw(c.Request.Context(), c.GetInt64(middleware.UserIDKey), code))
}

// retry 处理作者重试失败分 P 转码的请求。
func (h *Handler) retry(c *gin.Context) {
	code, ok := codeParam(c)
	if !ok {
		return
	}
	partID, err := strconv.ParseInt(c.Param("part_id"), 10, 64)
	if err != nil || partID <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.Retry(c.Request.Context(), c.GetInt64(middleware.UserIDKey), code, partID)
	h.respond(c, data, err)
}

// respond 统一写出视频模块 JSON 响应与服务端错误日志。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}

// codeParam 提取并校验路径参数中的 BV 编号格式。
func codeParam(c *gin.Context) (string, bool) {
	code := c.Param("bvid")
	if !videoCodePattern.MatchString(code) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return "", false
	}
	return code, true
}

// listQuery 解析并校验视频列表接口的分页大小、排序方式、游标与分区参数。
func listQuery(c *gin.Context, defaultSort string, mine bool) (listFilter, bool) {
	size, sizeErr := strconv.ParseInt(c.DefaultQuery("page_size", "20"), 10, 32)
	sort := c.DefaultQuery("sort", defaultSort)
	if sizeErr != nil || size < 1 || size > 50 ||
		(sort != pagination.Latest && sort != pagination.Play && sort != pagination.Danmaku && sort != pagination.Hot) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return listFilter{}, false
	}
	f := listFilter{Size: int(size), Sort: sort, Mine: mine}
	cursor, err := pagination.DecodeVideoCursor(c.Query("cursor"), sort, f.scope())
	if err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return listFilter{}, false
	}
	f.Cursor = cursor
	if value, present := c.GetQuery("category_id"); present {
		id, err := strconv.ParseInt(value, 10, 32)
		if err != nil || id <= 0 {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return listFilter{}, false
		}
		f.CategoryID = int32(id)
	}
	return f, true
}

// draftRequest 绑定并校验投稿或编辑请求的 JSON 入参。
func draftRequest(c *gin.Context, create bool) (draftInput, bool) {
	var input draftInput
	if err := c.ShouldBindJSON(&input); err != nil || !validateDraft(&input, create) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return draftInput{}, false
	}
	if input.ScheduledPublishAt != nil && (!create || !normalizeSchedule(input.ScheduledPublishAt)) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return draftInput{}, false
	}
	return input, true
}

// validateDraft 校验稿件标题、简介、封面、标签与分 P 编排并执行敏感词脱敏。
func validateDraft(input *draftInput, create bool) bool {
	if create && (input.Title == nil || input.CategoryID == nil) {
		return false
	}
	if input.Title != nil {
		*input.Title = strings.TrimSpace(*input.Title)
		if *input.Title == "" || utf8.RuneCountInString(*input.Title) > 128 {
			return false
		}
		*input.Title = sensitive.Mask(*input.Title)
	}
	if input.UploadTaskID != nil {
		if !create || *input.UploadTaskID <= 0 || input.Parts != nil {
			return false
		}
		parts := []partInput{{UploadTaskID: *input.UploadTaskID, Title: *input.Title}}
		input.Parts = &parts
	}
	if create && input.Parts == nil {
		return false
	}
	if (input.CategoryID != nil && *input.CategoryID <= 0) ||
		(input.Description != nil && utf8.RuneCountInString(*input.Description) > 2000) ||
		(input.CoverURL != nil && utf8.RuneCountInString(*input.CoverURL) > 512) {
		return false
	}
	if input.Description != nil {
		*input.Description = sensitive.Mask(*input.Description)
	}
	if input.Tags != nil {
		if len(*input.Tags) > 10 {
			return false
		}
		for i, tag := range *input.Tags {
			tag = strings.TrimSpace(tag)
			if tag == "" || utf8.RuneCountInString(tag) > 32 {
				return false
			}
			(*input.Tags)[i] = tag
		}
	}
	if input.Parts != nil {
		if len(*input.Parts) < 1 || len(*input.Parts) > 20 {
			return false
		}
		seen := make(map[int64]bool)
		for i := range *input.Parts {
			p := &(*input.Parts)[i]
			if p.PartID != 0 {
				if p.ID != 0 && p.ID != p.PartID {
					return false
				}
				p.ID = p.PartID
			}
			p.Title = strings.TrimSpace(p.Title)
			if p.Title == "" || utf8.RuneCountInString(p.Title) > 128 || p.ID < 0 || p.UploadTaskID < 0 ||
				(p.ID == 0) == (p.UploadTaskID == 0) || create && p.ID != 0 {
				return false
			}
			if p.ID != 0 {
				if seen[p.ID] {
					return false
				}
				seen[p.ID] = true
			}
		}
	}
	return true
}
