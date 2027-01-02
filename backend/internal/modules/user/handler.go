package user

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/mail"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

const (
	maxUsernameLength = 64
	maxNicknameLength = 64
)

var phonePattern = regexp.MustCompile(`^[0-9]{7,15}$`)

// Handler 处理用户认证、资料、每日签到与公开主页相关的 HTTP 请求。
type Handler struct {
	service *Service     // 用户业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建用户模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// register 注册新用户接口：校验注册参数、创建账号并签发双令牌。
func (h *Handler) register(c *gin.Context) {
	var input registerInput
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	input.Username = strings.TrimSpace(input.Username)
	if input.Username == "" || utf8.RuneCountInString(input.Username) > maxUsernameLength ||
		input.Password == "" || utf8.RuneCountInString(input.Nickname) > maxNicknameLength ||
		!validContact(input.Email, input.Phone) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	if input.Nickname == "" {
		input.Nickname = input.Username
	}
	input.Email, input.Phone = emptyAsNull(input.Email), emptyAsNull(input.Phone)
	result, err := h.service.Register(c.Request.Context(), input)
	h.respond(c, result, err)
}

// login 用户登录接口：验证账号密码、触发当日惰性签到并返回双令牌与资料。
func (h *Handler) login(c *gin.Context) {
	var input loginInput
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	input.Account = strings.TrimSpace(input.Account)
	if input.Account == "" || input.Password == "" {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	result, err := h.service.Login(c.Request.Context(), input)
	if err != nil {
		h.respond(c, nil, err)
		return
	}
	ctx := c.Request.Context()
	justCheckedIn, balance, err := h.service.EnsureDailyCheckin(ctx, result.User.ID)
	if err == nil && !justCheckedIn {
		// 另一条请求可能在登录读取资料后已经发放硬币。
		balance, err = h.service.CoinBalance(ctx, result.User.ID)
	}
	if err != nil {
		h.respond(c, nil, err)
		return
	}
	result.User.CoinBalance = balance
	result.JustCheckedIn = &justCheckedIn
	h.respond(c, result, nil)
}

// refresh 刷新令牌接口：轮换 Refresh Token 并返回新双令牌。
func (h *Handler) refresh(c *gin.Context) {
	var input refreshInput
	if err := c.ShouldBindJSON(&input); err != nil {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	result, err := h.service.Refresh(c.Request.Context(), input.RefreshToken)
	h.respond(c, result, err)
}

// logout 退出登录接口：吊销当前访问凭证并移除对应刷新会话。
func (h *Handler) logout(c *gin.Context) {
	var input refreshInput
	if err := c.ShouldBindJSON(&input); err != nil && !errors.Is(err, io.EOF) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	err := h.service.Logout(c.Request.Context(), currentAccess(c), input.RefreshToken)
	h.respond(c, nil, err)
}

// me 查询本人资料接口：触发当日惰性签到并返回当前登录用户完整资料。
func (h *Handler) me(c *gin.Context) {
	ctx := c.Request.Context()
	userID := c.GetInt64(middleware.UserIDKey)
	if _, _, err := h.service.EnsureDailyCheckin(ctx, userID); err != nil {
		h.respond(c, nil, err)
		return
	}
	result, err := h.service.Me(ctx, userID)
	h.respond(c, result, err)
}

// checkinStatus 查询或显式触发当日惰性签到并返回月度签到日历与连续天数接口。
func (h *Handler) checkinStatus(c *gin.Context) {
	ctx := c.Request.Context()
	userID := c.GetInt64(middleware.UserIDKey)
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

// updateProfile 更新本人资料接口：校验昵称、简介、头像与联系方式并保存修改。
func (h *Handler) updateProfile(c *gin.Context) {
	var input profileInput
	if err := c.ShouldBindJSON(&input); err != nil || input.Nickname == "" ||
		utf8.RuneCountInString(input.Nickname) > maxNicknameLength || utf8.RuneCountInString(input.Bio) > 200 ||
		!validAvatar(input.AvatarURL) || !validContact(input.Email, input.Phone) {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	if input.AvatarURL == "" {
		input.AvatarURL = defaultAvatarURL
	}
	input.Email, input.Phone = emptyAsNull(input.Email), emptyAsNull(input.Phone)
	result, err := h.service.UpdateProfile(c.Request.Context(), c.GetInt64(middleware.UserIDKey), input)
	h.respond(c, result, err)
}

// changePassword 修改登录密码接口：校验新旧密码并撤销该用户全部已有会话。
func (h *Handler) changePassword(c *gin.Context) {
	var input passwordInput
	if err := c.ShouldBindJSON(&input); err != nil || input.OldPassword == "" ||
		input.NewPassword == "" || input.OldPassword == input.NewPassword {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	err := h.service.ChangePassword(c.Request.Context(), currentAccess(c), input)
	h.respond(c, nil, err)
}

// publicProfile 查询指定用户公开主页资料接口。
func (h *Handler) publicProfile(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	result, err := h.service.PublicProfile(c.Request.Context(), id)
	h.respond(c, result, err)
}

// respond 统一输出接口成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, result any, err error) {
	if err == nil {
		httptransport.OK(c, result)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}

// currentAccess 从 Gin 上下文提取当前访问令牌会话信息。
func currentAccess(c *gin.Context) accessSession {
	return accessSession{
		UserID:    c.GetInt64(middleware.UserIDKey),
		JTI:       c.GetString(middleware.JTIKey),
		ExpiresAt: c.GetTime(middleware.ExpiryKey),
	}
}

// validContact 校验可选的邮箱地址格式与手机号长度格式。
func validContact(email, phone *string) bool {
	if email != nil && *email != "" {
		address, err := mail.ParseAddress(*email)
		if err != nil || address.Address != *email || utf8.RuneCountInString(*email) > 128 {
			return false
		}
	}
	return phone == nil || *phone == "" || phonePattern.MatchString(*phone)
}

// validAvatar 校验头像 URL 长度与合法前缀。
func validAvatar(value string) bool {
	return utf8.RuneCountInString(value) <= 512 && (value == "" ||
		strings.HasPrefix(value, "http://") || strings.HasPrefix(value, "https://") || strings.HasPrefix(value, "/"))
}

// emptyAsNull 将空字符串指针规整为 nil，便于唯一索引忽略未绑定联系方式。
func emptyAsNull(value *string) *string {
	if value != nil && *value == "" {
		return nil
	}
	return value
}
