package interaction

import (
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

// Handler 处理视频互动、收藏夹、观看历史与每日签到相关的 HTTP 请求。
type Handler struct {
	service *Service     // 互动业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建互动模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// identity 从 Gin 上下文读取当前登录用户 ID，未登录返回 0。
func identity(c *gin.Context) int64 { return c.GetInt64(middleware.UserIDKey) }

// invalid 统一输出参数错误响应。
func invalid(c *gin.Context) { httptransport.Fail(c, httptransport.CodeInvalidParams, "") }

// state 查询登录用户对单个视频的点赞、投币、收藏、余额与续播进度状态接口。
func (h *Handler) state(c *gin.Context) {
	result, err := h.service.State(c.Request.Context(), identity(c), c.Param("bvid"))
	h.respond(c, result, err)
}

// like 返回视频点赞或取消点赞接口处理器。
func (h *Handler) like(wanted bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		result, err := h.service.Like(c.Request.Context(), identity(c), c.Param("bvid"), wanted)
		h.respond(c, result, err)
	}
}

// likedVideos 查询当前用户“我赞过的视频”分页列表接口。
func (h *Handler) likedVideos(c *gin.Context) {
	p, ok := parsePage(c)
	if !ok {
		return
	}
	result, err := h.service.LikedVideos(c.Request.Context(), identity(c), p)
	h.respond(c, result, err)
}

// coin 视频投币接口：校验投币枚数与幂等请求 ID 并扣减代币。
func (h *Handler) coin(c *gin.Context) {
	var input coinInput
	if err := c.ShouldBindJSON(&input); err != nil || strings.TrimSpace(input.RequestID) == "" {
		invalid(c)
		return
	}
	result, err := h.service.Coin(c.Request.Context(), identity(c), c.Param("bvid"), input.Count, input.RequestID)
	h.respond(c, result, err)
}

// triple 视频一键三连接口：编排投币、收藏与统一点赞操作。
func (h *Handler) triple(c *gin.Context) {
	var input tripleInput
	if err := c.ShouldBindJSON(&input); err != nil || strings.TrimSpace(input.RequestID) == "" {
		invalid(c)
		return
	}
	result, err := h.service.Triple(c.Request.Context(), identity(c), c.Param("bvid"), input.RequestID)
	h.respond(c, result, err)
}

// play 上报视频播放量接口：执行窗口去重并累加 Redis 播放缓冲。
func (h *Handler) play(c *gin.Context) {
	result, err := h.service.Play(c.Request.Context(), identity(c), c.ClientIP(), c.Param("bvid"))
	h.respond(c, result, err)
}

// share 上报视频分享次数接口：执行去重后写入互动统计 Outbox。
func (h *Handler) share(c *gin.Context) {
	result, err := h.service.Share(c.Request.Context(), identity(c), c.ClientIP(), c.Param("bvid"))
	h.respond(c, result, err)
}

// folders 查询本人或指定用户的公开收藏夹列表接口。
func (h *Handler) folders(c *gin.Context) {
	var owner int64
	if value, present := c.GetQuery("user_id"); present {
		var ok bool
		owner, ok = parseID(c, value)
		if !ok {
			return
		}
	}
	result, err := h.service.Folders(c.Request.Context(), identity(c), owner)
	h.respond(c, result, err)
}

// createFolder 创建新收藏夹接口。
func (h *Handler) createFolder(c *gin.Context) {
	input, ok := parseFolder(c)
	if !ok {
		return
	}
	result, err := h.service.CreateFolder(c.Request.Context(), identity(c), input)
	h.respond(c, result, err)
}

// editFolder 编辑收藏夹名称与公开属性接口。
func (h *Handler) editFolder(c *gin.Context) {
	id, ok := parseID(c, c.Param("id"))
	if !ok {
		return
	}
	input, ok := parseFolder(c)
	if !ok {
		return
	}
	result, err := h.service.EditFolder(c.Request.Context(), identity(c), id, input)
	h.respond(c, result, err)
}

// deleteFolder 删除非默认收藏夹接口。
func (h *Handler) deleteFolder(c *gin.Context) {
	id, ok := parseID(c, c.Param("id"))
	if !ok {
		return
	}
	h.respond(c, nil, h.service.DeleteFolder(c.Request.Context(), identity(c), id))
}

// folderVideos 分页查询指定收藏夹内已公开发布的视频列表接口。
func (h *Handler) folderVideos(c *gin.Context) {
	id, ok := parseID(c, c.Param("id"))
	if !ok {
		return
	}
	p, ok := parsePage(c)
	if !ok {
		return
	}
	result, err := h.service.FolderVideos(c.Request.Context(), identity(c), id, p)
	h.respond(c, result, err)
}

// setFavorites 覆盖设置视频所属收藏夹集合接口。
func (h *Handler) setFavorites(c *gin.Context) {
	var input struct {
		IDs []string `json:"folder_ids"` // 目标收藏夹 ID 字符串列表
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.IDs == nil {
		invalid(c)
		return
	}
	ids := make([]int64, 0, len(input.IDs))
	for _, value := range input.IDs {
		id, ok := parseID(c, value)
		if !ok {
			return
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	result, err := h.service.SetFavorites(c.Request.Context(), identity(c), c.Param("bvid"), slices.Compact(ids))
	h.respond(c, result, err)
}

// progress 上报视频分 P 播放进度接口。
func (h *Handler) progress(c *gin.Context) {
	var input struct {
		PartID   int64 `json:"part_id,string"` // 目标分 P ID
		Progress *int  `json:"progress_sec"`   // 当前播放秒数
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.PartID <= 0 || input.Progress == nil || *input.Progress < 0 {
		invalid(c)
		return
	}
	result, err := h.service.Progress(c.Request.Context(), identity(c), c.Param("bvid"), input.PartID, *input.Progress)
	h.respond(c, result, err)
}

// history 分页查询用户观看历史接口，支持标题关键词筛选。
func (h *Handler) history(c *gin.Context) {
	p, ok := parsePage(c)
	if !ok {
		return
	}
	result, err := h.service.History(c.Request.Context(), identity(c), strings.TrimSpace(c.Query("keyword")), p)
	h.respond(c, result, err)
}

// deleteHistory 删除单条或清空全部观看历史接口。
func (h *Handler) deleteHistory(c *gin.Context) {
	h.respond(c, nil, h.service.DeleteHistory(c.Request.Context(), identity(c), c.Param("bvid")))
}

// checkinStatus 查询或显式触发当日惰性签到并返回月度签到日历与连续天数接口。
func (h *Handler) checkinStatus(c *gin.Context) {
	ctx := c.Request.Context()
	userID := identity(c)
	justCheckedIn, _, err := h.service.EnsureDailyCheckin(ctx, userID)
	if err != nil {
		h.respond(c, nil, err)
		return
	}
	result, err := h.service.CheckinStatus(ctx, userID)
	result.JustCheckedIn = justCheckedIn
	if result.JustCheckedIn && c.Request.Method == http.MethodPost {
		result.RewardCoins = 1
	}
	h.respond(c, result, err)
}

// parseFolder 解析并校验收藏夹创建/编辑请求参数。
func parseFolder(c *gin.Context) (folderInput, bool) {
	var input struct {
		Title    string `json:"title"`     // 收藏夹名称
		IsPublic *bool  `json:"is_public"` // 是否公开可见
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.IsPublic == nil {
		invalid(c)
		return folderInput{}, false
	}
	title := strings.TrimSpace(input.Title)
	if title == "" || utf8.RuneCountInString(title) > 64 {
		invalid(c)
		return folderInput{}, false
	}
	return folderInput{Title: title, IsPublic: *input.IsPublic}, true
}

// parseID 解析正整型 ID 字符串，非法时直接输出参数错误响应。
func parseID(c *gin.Context, value string) (int64, bool) {
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id <= 0 {
		invalid(c)
		return 0, false
	}
	return id, true
}

// parsePage 解析并校验分页查询参数（page >= 1，1 <= page_size <= 50）。
func parsePage(c *gin.Context) (page, bool) {
	current, err := strconv.ParseInt(c.DefaultQuery("page", "1"), 10, 32)
	size, sizeErr := strconv.ParseInt(c.DefaultQuery("page_size", "20"), 10, 32)
	if err != nil || sizeErr != nil || current < 1 || size < 1 || size > 50 {
		invalid(c)
		return page{}, false
	}
	return page{Page: int(current), PageSize: int(size)}, true
}

// respond 统一输出成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}
