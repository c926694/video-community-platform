package upload

import (
	"errors"
	"io"
	"log/slog"
	"mime"
	"path"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/pkg/media"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

var hashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

var imagePrefixes = map[string]string{"avatar": "avatars", "cover": "covers", "dynamic": "dynamics"}
var videoMediaTypes = map[string]string{
	".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime", ".mkv": "video/x-matroska",
}

// Handler 处理图片直传预签名与视频分片上传相关的 HTTP 请求。
type Handler struct {
	service *Service     // 上传业务服务
	logger  *slog.Logger // 结构化日志器
}

// NewHandler 创建上传模块 HTTP 处理器实例。
func NewHandler(service *Service, logger *slog.Logger) *Handler {
	return &Handler{service: service, logger: logger}
}

// imagePresign 图片预签名直传接口：校验业务目录、图片类型和体积并签发临时上传地址。
func (h *Handler) imagePresign(c *gin.Context) {
	var input imageInput
	if err := c.ShouldBindJSON(&input); err != nil || input.FileSize <= 0 || input.FileSize > media.MaxImageSize {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	prefix := imagePrefixes[input.BizType]
	extension := media.ImageExtension(input.ContentType)
	if prefix == "" || extension == "" {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	data, err := h.service.ImagePresign(c.Request.Context(), c.GetInt64(middleware.UserIDKey), prefix, extension, input.ContentType)
	h.respond(c, data, err)
}

// initVideo 初始化视频分片上传接口：支持哈希秒传、断点续传与新建 MinIO 分片会话。
func (h *Handler) initVideo(c *gin.Context) {
	var input videoInput
	if err := c.ShouldBindJSON(&input); err != nil || !hashPattern.MatchString(input.FileHash) ||
		input.FileSize <= 0 || input.FileSize > maxVideoSize || utf8.RuneCountInString(input.FileName) > 255 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	input.extension = strings.ToLower(path.Ext(input.FileName))
	contentType := videoMediaTypes[input.extension]
	if contentType == "" {
		httptransport.Fail(c, httptransport.CodeUnsupportedVideoFormat, "")
		return
	}
	if input.ContentType == "" {
		input.ContentType = contentType
	} else {
		value, _, err := mime.ParseMediaType(input.ContentType)
		if err != nil {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
		input.ContentType = value
	}
	data, err := h.service.InitVideo(c.Request.Context(), c.GetInt64(middleware.UserIDKey), input)
	h.respond(c, data, err)
}

// partURLs 签发分片直传地址接口：校验分片号集合并为指定上传任务批量签发 PUT 预签名 URL。
func (h *Handler) partURLs(c *gin.Context) {
	id, ok := taskID(c)
	if !ok {
		return
	}
	var input partURLInput
	if err := c.ShouldBindJSON(&input); err != nil || len(input.PartNumbers) == 0 || len(input.PartNumbers) > 20 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	seen := make(map[int]bool, len(input.PartNumbers))
	for _, number := range input.PartNumbers {
		if number < 1 || number > maxVideoParts || seen[number] {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
		seen[number] = true
	}
	data, err := h.service.PartURLs(c.Request.Context(), c.GetInt64(middleware.UserIDKey), id, input.PartNumbers)
	h.respond(c, data, err)
}

// complete 合并视频分片接口：校验分片完整性并触发或核实 MinIO 最终对象合并。
func (h *Handler) complete(c *gin.Context) {
	id, ok := taskID(c)
	if !ok {
		return
	}
	var input completeInput
	if err := c.ShouldBindJSON(&input); (err != nil && !errors.Is(err, io.EOF)) || len(input.Parts) > maxVideoParts {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return
	}
	seen := make(map[int]bool, len(input.Parts))
	for _, part := range input.Parts {
		if part.PartNumber < 1 || part.PartNumber > maxVideoParts || part.ETag == "" || seen[part.PartNumber] {
			httptransport.Fail(c, httptransport.CodeInvalidParams, "")
			return
		}
		seen[part.PartNumber] = true
	}
	data, err := h.service.Complete(c.Request.Context(), c.GetInt64(middleware.UserIDKey), id, input.Parts)
	h.respond(c, data, err)
}

// abort 取消上传任务接口：终止 MinIO 分片会话并将任务标记为已取消。
func (h *Handler) abort(c *gin.Context) {
	id, ok := taskID(c)
	if !ok {
		return
	}
	err := h.service.Abort(c.Request.Context(), c.GetInt64(middleware.UserIDKey), id)
	h.respond(c, nil, err)
}

// detail 查询上传进度接口：返回任务状态及 MinIO 已接收的分片清单。
func (h *Handler) detail(c *gin.Context) {
	id, ok := taskID(c)
	if !ok {
		return
	}
	data, err := h.service.Detail(c.Request.Context(), c.GetInt64(middleware.UserIDKey), id)
	h.respond(c, data, err)
}

// taskID 解析并校验路径中的正整型上传任务 ID。
func taskID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("task_id"), 10, 64)
	if err != nil || id <= 0 {
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
		return 0, false
	}
	return id, true
}

// respond 统一输出成功结果或映射业务/内部错误。
func (h *Handler) respond(c *gin.Context, data any, err error) {
	if err == nil {
		httptransport.OK(c, data)
		return
	}
	httptransport.ErrorWithLogger(c, h.logger, err)
}
