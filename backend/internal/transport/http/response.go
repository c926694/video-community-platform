package http

import (
	"errors"
	"log/slog"
	nethttp "net/http"

	"github.com/gin-gonic/gin"
)

// BizCodeKey 是 Gin 上下文中保存业务响应码的键名，供访问日志与监控指标读取。
const BizCodeKey = "biz_code"

// 5 位分段业务错误码：0 成功，10xxx 通用系统，11xxx 用户，20xxx 上传与视频，30xxx 弹幕与评论，40xxx 互动，50xxx 社交。
const (
	CodeOK            = 0     // 请求成功
	CodeInvalidParams = 10001 // 参数错误
	CodeUnauthorized  = 10002 // 未登录或凭证无效
	CodeForbidden     = 10003 // 无操作权限
	CodeNotFound      = 10004 // 资源或接口不存在
	CodeTooManyReq    = 10005 // 请求过于频繁
	CodeInternalError = 10500 // 服务内部错误

	CodeUsernameExists = 11001 // 用户名已存在
	CodeEmailExists    = 11002 // 邮箱已被绑定
	CodePhoneExists    = 11003 // 手机号已被绑定
	CodeInvalidLogin   = 11004 // 账号或密码错误
	CodeAccountBanned  = 11005 // 账号已被封禁
	CodeUserNotFound   = 11006 // 用户不存在
	CodeWrongPassword  = 11007 // 原密码错误
	CodeInvalidRefresh = 11008 // 刷新凭证无效或已过期

	CodeUploadNotFound         = 20001 // 上传任务不存在
	CodeInvalidUploadState     = 20002 // 上传任务状态无效或已结束
	CodeInvalidUploadParts     = 20003 // 分片不完整或文件大小校验失败
	CodeUnsupportedVideoFormat = 20004 // 不支持的视频文件格式
	CodeVideoNotFound          = 20005 // 视频不存在
	CodeCategoryNotFound       = 20006 // 分区不存在或未启用
	CodeVideoPartNotFound      = 20007 // 视频分 P 不存在
	CodeInvalidVideoState      = 20008 // 视频或分 P 状态无效
	CodeInvalidVideoCover      = 20009 // 封面图片无效

	CodeCommentNotFound = 30001 // 评论不存在

	CodeInsufficientCoins      = 40001 // 硬币余额不足
	CodeCannotCoinOwnVideo     = 40002 // 不能给自己的视频投币
	CodeCoinLimitReached       = 40003 // 该视频投币数量已达上限
	CodeFavoriteFolderNotFound = 40004 // 收藏夹不存在
	CodeDefaultFolderProtected = 40005 // 默认收藏夹不可删除
	CodeAlreadyCheckedIn       = 40006 // 今日已签到

	CodeCannotFollowSelf = 50001 // 不能关注自己
	CodeDynamicNotFound  = 50002 // 动态不存在
)

var defaultMessages = map[int]string{
	CodeOK:                     "ok",
	CodeInvalidParams:          "参数错误",
	CodeUnauthorized:           "未登录或凭证无效",
	CodeForbidden:              "无操作权限",
	CodeNotFound:               "资源或接口不存在",
	CodeTooManyReq:             "请求过于频繁",
	CodeInternalError:          "服务内部错误",
	CodeUsernameExists:         "用户名已存在",
	CodeEmailExists:            "邮箱已被绑定",
	CodePhoneExists:            "手机号已被绑定",
	CodeInvalidLogin:           "账号或密码错误",
	CodeAccountBanned:          "账号已被封禁",
	CodeUserNotFound:           "用户不存在",
	CodeWrongPassword:          "原密码错误",
	CodeInvalidRefresh:         "刷新凭证无效或已过期",
	CodeUploadNotFound:         "上传任务不存在",
	CodeInvalidUploadState:     "上传任务状态无效或已结束",
	CodeInvalidUploadParts:     "分片不完整或文件大小校验失败",
	CodeUnsupportedVideoFormat: "不支持的视频文件格式",
	CodeVideoNotFound:          "视频不存在",
	CodeCategoryNotFound:       "分区不存在或未启用",
	CodeVideoPartNotFound:      "视频分 P 不存在",
	CodeInvalidVideoState:      "视频或分 P 状态无效",
	CodeInvalidVideoCover:      "封面图片无效",
	CodeCommentNotFound:        "评论不存在",
	CodeInsufficientCoins:      "硬币余额不足",
	CodeCannotCoinOwnVideo:     "不能给自己的视频投币",
	CodeCoinLimitReached:       "该视频投币数量已达上限",
	CodeFavoriteFolderNotFound: "收藏夹不存在",
	CodeDefaultFolderProtected: "默认收藏夹不可删除",
	CodeAlreadyCheckedIn:       "今日已签到",
	CodeCannotFollowSelf:       "不能关注自己",
	CodeDynamicNotFound:        "动态不存在",
}

// 预定义业务错误实例，供各业务模块 service 返回并通过 errors.Is 判定。
var (
	ErrInvalidParams          = NewBizError(CodeInvalidParams, "")
	ErrUnauthorized           = NewBizError(CodeUnauthorized, "")
	ErrForbidden              = NewBizError(CodeForbidden, "")
	ErrNotFound               = NewBizError(CodeNotFound, "")
	ErrTooManyRequests        = NewBizError(CodeTooManyReq, "")
	ErrInternalError          = NewBizError(CodeInternalError, "")
	ErrUsernameExists         = NewBizError(CodeUsernameExists, "")
	ErrEmailExists            = NewBizError(CodeEmailExists, "")
	ErrPhoneExists            = NewBizError(CodePhoneExists, "")
	ErrInvalidLogin           = NewBizError(CodeInvalidLogin, "")
	ErrAccountBanned          = NewBizError(CodeAccountBanned, "")
	ErrUserNotFound           = NewBizError(CodeUserNotFound, "")
	ErrWrongPassword          = NewBizError(CodeWrongPassword, "")
	ErrInvalidRefresh         = NewBizError(CodeInvalidRefresh, "")
	ErrUploadNotFound         = NewBizError(CodeUploadNotFound, "")
	ErrInvalidUploadState     = NewBizError(CodeInvalidUploadState, "")
	ErrInvalidUploadParts     = NewBizError(CodeInvalidUploadParts, "")
	ErrUnsupportedVideoFormat = NewBizError(CodeUnsupportedVideoFormat, "")
	ErrVideoNotFound          = NewBizError(CodeVideoNotFound, "")
	ErrCategoryNotFound       = NewBizError(CodeCategoryNotFound, "")
	ErrVideoPartNotFound      = NewBizError(CodeVideoPartNotFound, "")
	ErrInvalidVideoState      = NewBizError(CodeInvalidVideoState, "")
	ErrInvalidVideoCover      = NewBizError(CodeInvalidVideoCover, "")
	ErrCommentNotFound        = NewBizError(CodeCommentNotFound, "")
	ErrInsufficientCoins      = NewBizError(CodeInsufficientCoins, "")
	ErrCannotCoinOwnVideo     = NewBizError(CodeCannotCoinOwnVideo, "")
	ErrCoinLimitReached       = NewBizError(CodeCoinLimitReached, "")
	ErrFavoriteFolderNotFound = NewBizError(CodeFavoriteFolderNotFound, "")
	ErrDefaultFolderProtected = NewBizError(CodeDefaultFolderProtected, "")
	ErrAlreadyCheckedIn       = NewBizError(CodeAlreadyCheckedIn, "")
	ErrCannotFollowSelf       = NewBizError(CodeCannotFollowSelf, "")
	ErrDynamicNotFound        = NewBizError(CodeDynamicNotFound, "")
)

// Response 定义全站常规 HTTP JSON 接口的统一响应信封。
type Response struct {
	Code int    `json:"code"` // 业务错误码，0 表示成功
	Data any    `json:"data"` // 业务数据，无数据时输出 null
	Msg  string `json:"msg"`  // 中文提示信息
}

// BizError 表示可透传给前端的业务错误，支持在非成功 code 下附带业务数据。
type BizError struct {
	Code int    // 业务错误码
	Msg  string // 自定义错误提示，为空时使用默认文案
	Data any    // 附带返回的业务数据或提醒明细
}

// Error 返回当前业务错误对应的中文提示信息。
func (e *BizError) Error() string {
	return resolveMsg(e.Code, e.Msg)
}

// Is 支持按相同业务错误码匹配不同的 BizError 实例。
func (e *BizError) Is(target error) bool {
	var other *BizError
	if errors.As(target, &other) {
		return e.Code == other.Code
	}
	return false
}

// NewBizError 构造不附带额外数据的业务错误。
func NewBizError(code int, msg string) *BizError {
	return &BizError{Code: code, Msg: msg}
}

// NewBizErrorWithData 构造附带业务数据或提醒明细的业务错误。
func NewBizErrorWithData(code int, msg string, data any) *BizError {
	return &BizError{Code: code, Msg: msg, Data: data}
}

// OK 输出成功响应，固定返回 HTTP 200 与 code=0。
func OK(c *gin.Context, data any) {
	c.Set(BizCodeKey, CodeOK)
	c.JSON(nethttp.StatusOK, Response{
		Code: CodeOK,
		Data: data,
		Msg:  resolveMsg(CodeOK, ""),
	})
}

// Fail 输出业务失败响应并终止后续处理链，固定返回 HTTP 200。
func Fail(c *gin.Context, code int, msg string) {
	FailWithData(c, code, msg, nil)
}

// FailWithData 输出携带额外数据的业务失败响应并终止后续处理链，固定返回 HTTP 200。
func FailWithData(c *gin.Context, code int, msg string, data any) {
	c.Set(BizCodeKey, code)
	c.AbortWithStatusJSON(nethttp.StatusOK, Response{
		Code: code,
		Data: data,
		Msg:  resolveMsg(code, msg),
	})
}

// Error 统一处理 service 返回的错误：业务错误透传 code/msg/data，未预期错误记日志并脱敏返回 10500。
func Error(c *gin.Context, err error) {
	ErrorWithLogger(c, slog.Default(), err)
}

// ErrorWithLogger 使用指定结构化日志器记录内部错误并输出统一业务响应。
func ErrorWithLogger(c *gin.Context, logger *slog.Logger, err error) {
	var biz *BizError
	if errors.As(err, &biz) {
		FailWithData(c, biz.Code, biz.Msg, biz.Data)
		return
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.ErrorContext(c.Request.Context(), "服务内部错误", "error", err)
	Fail(c, CodeInternalError, "")
}

// resolveMsg 解析业务错误码对应的中文提示文案，优先使用自定义消息。
func resolveMsg(code int, custom string) string {
	if custom != "" {
		return custom
	}
	if msg, ok := defaultMessages[code]; ok {
		return msg
	}
	return "未知错误"
}
