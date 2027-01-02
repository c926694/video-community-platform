package upload

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

const (
	imageExpiry = 5 * time.Minute  // 图片直传预签名有效期
	partExpiry  = 15 * time.Minute // 视频分片直传预签名有效期
)

// CleanupConfig 配置过期上传任务定时巡检的周期、过期阈值与单批数量。
type CleanupConfig struct {
	Interval  time.Duration // 定时巡检周期
	ExpireAge time.Duration // 未完成与未引用上传任务的过期时长
	BatchSize int           // 每批扫描的任务条数
}

// Service 编排图片直传预签名、视频秒传/断点续传、分片合并及后台过期任务清理。
type Service struct {
	repo    Repository           // MySQL 上传任务仓储接口
	objects *minio.Client        // 对象存储客户端
	redis   *redis.Client        // Redis 客户端，用于后台清理任务的分布式互斥锁
	ids     *snowflake.Generator // 任务主键 Snowflake 生成器
	logger  *slog.Logger         // 结构化日志器
	cleanup CleanupConfig        // 过期上传任务清理配置
}

// NewService 创建上传模块业务服务实例。
func NewService(repo Repository, objects *minio.Client, redisClient *redis.Client, ids *snowflake.Generator, logger *slog.Logger, cleanup CleanupConfig) *Service {
	if cleanup.Interval <= 0 {
		cleanup.Interval = time.Hour
	}
	if cleanup.ExpireAge <= 0 {
		cleanup.ExpireAge = 24 * time.Hour
	}
	if cleanup.BatchSize <= 0 {
		cleanup.BatchSize = 100
	}
	return &Service{
		repo:    repo,
		objects: objects,
		redis:   redisClient,
		ids:     ids,
		logger:  logger,
		cleanup: cleanup,
	}
}

// ImagePresign 为图片直传生成临时对象键与 MinIO 预签名 PUT 地址。
func (s *Service) ImagePresign(ctx context.Context, userID int64, prefix, extension, contentType string) (imageResponse, error) {
	key := fmt.Sprintf("tmp/%s/%d/%d.%s", prefix, userID, s.ids.Next(), extension)
	url, err := s.objects.PresignPutObject(ctx, key, contentType, imageExpiry)
	if err != nil {
		return imageResponse{}, err
	}
	return imageResponse{
		UploadURL: url,
		ObjectKey: key,
		PublicURL: "/storage/" + key,
		Headers:   map[string]string{"Content-Type": contentType},
		ExpiresIn: int(imageExpiry.Seconds()),
	}, nil
}

// InitVideo 初始化视频上传：依次检查全站哈希秒传、本人可续传任务，未命中时新建分片上传会话。
func (s *Service) InitVideo(ctx context.Context, userID int64, input videoInput) (initResponse, error) {
	// 1. 优先查找同哈希同体积的已完成对象实现秒传，并为当前用户生成独立任务记录。
	key, err := s.reusableKey(ctx, input)
	if err != nil {
		return initResponse{}, err
	}
	record := task{
		ID:       s.ids.Next(),
		UserID:   userID,
		FileHash: input.FileHash,
		FileName: input.FileName,
		FileSize: input.FileSize,
	}
	if key != "" {
		record.ObjectKey, record.Status = key, statusCompleted
		if err := s.repo.Insert(ctx, record); err != nil {
			return initResponse{}, err
		}
		result := toInitResponse(record, []minio.UploadedPart{})
		result.Instant = true
		return result, nil
	}

	// 2. 尝试恢复当前用户同一文件的在途分片或待核实合并任务。
	if result, found, err := s.resumeVideo(ctx, userID, input); found || err != nil {
		return result, err
	}

	// 3. 新建 MinIO 分片上传会话并持久化上传任务记录。
	return s.newVideoUpload(ctx, record, input)
}

// reusableKey 在已完成上传任务中查找仍存在且体积一致的 MinIO 对象键。
func (s *Service) reusableKey(ctx context.Context, input videoInput) (string, error) {
	keys, err := s.repo.FindCompletedKeys(ctx, input.FileHash, input.FileSize)
	if err != nil {
		return "", err
	}
	for _, key := range keys {
		info, err := s.objects.StatObject(ctx, key)
		if errors.Is(err, minio.ErrObjectNotFound) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info.Size == input.FileSize {
			return key, nil
		}
	}
	return "", nil
}

// resumeVideo 复用在途分片会话，并核对上次合并或取消是否已生效。
func (s *Service) resumeVideo(ctx context.Context, userID int64, input videoInput) (initResponse, bool, error) {
	record, err := s.repo.FindActiveTask(ctx, userID, input.FileHash, input.FileSize)
	if errors.Is(err, sql.ErrNoRows) {
		return initResponse{}, false, nil
	}
	if err != nil {
		return initResponse{}, false, err
	}
	// 1. 客户端重新选择文件时，先恢复已有未决任务，不能重复发起合并。
	if record.Status != statusUploading {
		if err := s.reconcile(ctx, &record); err != nil {
			return initResponse{}, false, err
		}
		if record.Status == statusCanceled {
			return initResponse{}, false, nil
		}
		result := toInitResponse(record, []minio.UploadedPart{})
		result.Instant = record.Status == statusCompleted
		if result.Instant {
			result.ChunkSize, result.TotalChunks = 0, 0
		}
		return result, true, nil
	}
	// 2. 兼容合并成功后未能写回状态的上传任务。
	parts, err := s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		info, statErr := s.objects.StatObject(ctx, record.ObjectKey)
		if statErr == nil && info.Size == record.FileSize {
			if err := s.move(ctx, &record, statusCompleted, time.Time{}); err != nil {
				return initResponse{}, false, err
			}
			result := toInitResponse(record, []minio.UploadedPart{})
			result.Instant = true
			result.ChunkSize, result.TotalChunks = 0, 0
			return result, true, nil
		}
		if statErr != nil && !errors.Is(statErr, minio.ErrObjectNotFound) {
			return initResponse{}, false, statErr
		}
		return initResponse{}, false, s.abortTask(ctx, record, time.Time{})
	}
	if err != nil {
		return initResponse{}, false, err
	}
	result := toInitResponse(record, parts)
	result.Resumed = true
	return result, true, nil
}

// newVideoUpload 向 MinIO 申请新的分片上传会话并写入数据库，落库失败时回滚中止会话。
func (s *Service) newVideoUpload(ctx context.Context, record task, input videoInput) (initResponse, error) {
	record.ChunkSize = chunkSize
	record.TotalChunks = int((record.FileSize + chunkSize - 1) / chunkSize)
	record.ObjectKey = fmt.Sprintf("raw/%d/%d%s", record.UserID, record.ID, input.extension)
	uploadID, err := s.objects.NewMultipartUpload(ctx, record.ObjectKey, input.ContentType)
	if err != nil {
		return initResponse{}, err
	}
	record.UploadID = &uploadID
	if err := s.repo.Insert(ctx, record); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return initResponse{}, errors.Join(err, s.objects.AbortMultipartUpload(cleanup, record.ObjectKey, uploadID))
	}
	return toInitResponse(record, []minio.UploadedPart{}), nil
}

// PartURLs 校验任务归属与上传中状态，为指定分片号列表批量签发直传预签名 URL。
func (s *Service) PartURLs(ctx context.Context, userID, taskID int64, numbers []int) (partURLResponse, error) {
	record, err := s.ownedTask(ctx, userID, taskID)
	if err != nil {
		return partURLResponse{}, err
	}
	if record.Status != statusUploading {
		return partURLResponse{}, httptransport.ErrInvalidUploadState
	}
	result := partURLResponse{URLs: make([]partURL, 0, len(numbers)), ExpiresIn: int(partExpiry.Seconds())}
	for _, number := range numbers {
		if number > record.TotalChunks {
			return partURLResponse{}, httptransport.ErrInvalidParams
		}
		url, err := s.objects.PresignUploadPart(ctx, record.ObjectKey, *record.UploadID, number, partExpiry)
		if err != nil {
			return partURLResponse{}, err
		}
		result.URLs = append(result.URLs, partURL{PartNumber: number, UploadURL: url})
	}
	return result, nil
}

// Complete 触发或核实分片合并结果，重复请求安全幂等且不会重复发起合并指令。
func (s *Service) Complete(ctx context.Context, userID, taskID int64, submitted []submittedPart) (completeResponse, error) {
	// 1. 校验任务归属，仅上传中状态才允许进入合并流程。
	record, err := s.ownedTask(ctx, userID, taskID)
	if err != nil {
		return completeResponse{}, err
	}
	if record.Status == statusUploading {
		if err := s.startMerge(ctx, &record, submitted); err != nil {
			return completeResponse{}, err
		}
	}

	// 2. 以最终对象状态为准核实结果，确认前不得向调用方报告完成。
	if record.Status == statusMerging {
		if err := s.reconcile(ctx, &record); err != nil {
			return completeResponse{}, err
		}
	}
	if record.Status != statusCompleted && record.Status != statusMerging {
		return completeResponse{}, httptransport.ErrInvalidUploadState
	}
	return toCompleteResponse(record), nil
}

// move 执行带原状态的条件更新，并发核实者读取已提交的相同终态时放行。
func (s *Service) move(ctx context.Context, record *task, to int, cutoff time.Time) error {
	changed, err := s.repo.Transition(ctx, record.ID, record.Status, to, cutoff)
	if err != nil {
		return err
	}
	if !changed {
		current, err := s.repo.FindByID(ctx, record.ID)
		if err != nil {
			return err
		}
		*record = current
		if current.Status != to || to == statusMerging || to == statusCanceling {
			return httptransport.ErrInvalidUploadState
		}
	}
	record.Status = to
	return nil
}

// startMerge 在事务外校验 MinIO 实际分片、条件抢占合并状态并提交合并请求。
func (s *Service) startMerge(ctx context.Context, record *task, submitted []submittedPart) error {
	// 1. 分片校验失败时保持上传中，允许客户端补传缺失分片。
	actual, err := s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		latest, readErr := s.repo.FindByID(ctx, record.ID)
		if readErr != nil {
			return readErr
		}
		*record = latest
		if record.Status != statusUploading {
			return nil
		}
		info, statErr := s.objects.StatObject(ctx, record.ObjectKey)
		if errors.Is(statErr, minio.ErrObjectNotFound) {
			return httptransport.ErrInvalidUploadState
		}
		if statErr != nil {
			return statErr
		}
		if info.Size != record.FileSize {
			return httptransport.ErrInvalidUploadParts
		}
		return s.move(ctx, record, statusCompleted, time.Time{})
	}
	if err != nil {
		return err
	}
	parts, err := validatedParts(*record, actual, submitted)
	if err != nil {
		return err
	}

	// 2. 条件抢占状态，保证合并、取消与过期清理只有一方能从上传中转出。
	if err := s.move(ctx, record, statusMerging, time.Time{}); err != nil {
		if errors.Is(err, httptransport.ErrInvalidUploadState) && (record.Status == statusMerging || record.Status == statusCompleted) {
			return nil
		}
		return err
	}

	// 3. 向 MinIO 提交合并；网络中断时保留合并待确认状态，供详情与后台巡检核实。
	err = s.objects.CompleteMultipartUpload(ctx, record.ObjectKey, *record.UploadID, parts)
	if errors.Is(err, minio.ErrInvalidParts) {
		if resetErr := s.move(ctx, record, statusUploading, time.Time{}); resetErr != nil {
			return resetErr
		}
		return httptransport.ErrInvalidUploadParts
	}
	if err != nil {
		s.logger.WarnContext(ctx, "合并结果待核实", "task_id", record.ID, "error", err)
	}
	return nil
}

// validatedParts 核对对象存储中的分片编号、每片字节大小与客户端提交的 ETag。
func validatedParts(record task, actual []minio.UploadedPart, submitted []submittedPart) ([]minio.CompletePart, error) {
	if len(actual) != record.TotalChunks {
		return nil, httptransport.ErrInvalidUploadParts
	}
	slices.SortFunc(actual, func(a, b minio.UploadedPart) int { return a.PartNumber - b.PartNumber })
	parts := make([]minio.CompletePart, len(actual))
	for i, part := range actual {
		expectedSize := min(int64(record.ChunkSize), record.FileSize-int64(i)*int64(record.ChunkSize))
		if part.PartNumber != i+1 || part.Size != expectedSize {
			return nil, httptransport.ErrInvalidUploadParts
		}
		parts[i] = minio.CompletePart{PartNumber: part.PartNumber, ETag: part.ETag}
	}
	for _, part := range submitted {
		if part.PartNumber > len(parts) || strings.Trim(part.ETag, "\"") != strings.Trim(parts[part.PartNumber-1].ETag, "\"") {
			return nil, httptransport.ErrInvalidUploadParts
		}
	}
	return parts, nil
}

// Abort 取消当前用户的分片上传任务并清理对应的 MinIO 分片会话。
func (s *Service) Abort(ctx context.Context, userID, taskID int64) error {
	record, err := s.ownedTask(ctx, userID, taskID)
	if err != nil {
		return err
	}
	if record.Status == statusCanceling {
		if err := s.reconcile(ctx, &record); err != nil {
			return err
		}
		if record.Status == statusCanceled {
			return nil
		}
		if record.Status == statusCanceling {
			return s.finishAbort(ctx, &record)
		}
	}
	return s.abortTask(ctx, record, time.Time{})
}

// abortTask 在外部调用之前通过条件更新排除合并中的任务，清理与用户取消遵循同一规则。
func (s *Service) abortTask(ctx context.Context, record task, cutoff time.Time) error {
	if record.Status != statusUploading {
		return httptransport.ErrInvalidUploadState
	}
	if err := s.move(ctx, &record, statusCanceling, cutoff); err != nil {
		return err
	}
	return s.finishAbort(ctx, &record)
}

// finishAbort 终止本任务对应的 MinIO 分片会话并更新为已取消状态，不删除已合并成品。
func (s *Service) finishAbort(ctx context.Context, record *task) error {
	if record.UploadID != nil {
		err := s.objects.AbortMultipartUpload(ctx, record.ObjectKey, *record.UploadID)
		if errors.Is(err, minio.ErrUploadNotFound) {
			if err := s.reconcile(ctx, record); err != nil {
				return err
			}
			if record.Status != statusCanceled {
				return httptransport.ErrInvalidUploadState
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
	return s.move(ctx, record, statusCanceled, time.Time{})
}

// reconcile 核对任务独有的目标对象和分片会话，结果不明时保留原状态禁止重复发起合并。
func (s *Service) reconcile(ctx context.Context, record *task) error {
	// 1. 成品已存在且体积一致即可恢复丢失的成功回执。
	info, err := s.objects.StatObject(ctx, record.ObjectKey)
	if err == nil {
		if info.Size != record.FileSize {
			if err := s.objects.RemoveObject(ctx, record.ObjectKey); err != nil && !errors.Is(err, minio.ErrObjectNotFound) {
				return err
			}
			if err := s.move(ctx, record, statusCanceled, time.Time{}); err != nil {
				return err
			}
			return httptransport.ErrInvalidUploadParts
		}
		return s.move(ctx, record, statusCompleted, time.Time{})
	}
	if !errors.Is(err, minio.ErrObjectNotFound) {
		return err
	}

	// 2. 分片仍存在不代表合并已结束，缺少成品也不是接管依据；取消中且会话已消失则推进为已取消。
	_, err = s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		if record.Status == statusCanceling {
			return s.move(ctx, record, statusCanceled, time.Time{})
		}
		return nil
	}
	return err
}

// Detail 查询指定上传任务的最新状态及 MinIO 中已接收的分片清单。
func (s *Service) Detail(ctx context.Context, userID, taskID int64) (detailResponse, error) {
	record, err := s.ownedTask(ctx, userID, taskID)
	if err != nil {
		return detailResponse{}, err
	}
	if record.Status == statusMerging || record.Status == statusCanceling {
		if err := s.reconcile(ctx, &record); err != nil {
			return detailResponse{}, err
		}
	}
	parts := []minio.UploadedPart{}
	if record.Status == statusUploading {
		actual, err := s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
		if err == nil {
			parts = actual
		} else if !errors.Is(err, minio.ErrUploadNotFound) {
			return detailResponse{}, err
		}
	}
	return toDetailResponse(record, parts), nil
}

// ownedTask 按主键查询任务并校验当前用户拥有操作权限。
func (s *Service) ownedTask(ctx context.Context, userID, taskID int64) (task, error) {
	record, err := s.repo.FindByID(ctx, taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return task{}, httptransport.ErrUploadNotFound
	}
	if err != nil {
		return task{}, err
	}
	if record.UserID != userID {
		return task{}, httptransport.ErrForbidden
	}
	return record, nil
}
