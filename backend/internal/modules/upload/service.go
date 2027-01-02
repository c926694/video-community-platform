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
	imageExpiry = 5 * time.Minute
	partExpiry  = 15 * time.Minute
)

type CleanupConfig struct {
	Interval  time.Duration
	ExpireAge time.Duration
	BatchSize int
}

type Service struct {
	store   *Store
	objects *minio.Client
	redis   *redis.Client
	ids     *snowflake.Generator
	logger  *slog.Logger
	cleanup CleanupConfig
}

func NewService(store *Store, objects *minio.Client, redisClient *redis.Client, ids *snowflake.Generator, logger *slog.Logger, cleanup CleanupConfig) *Service {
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
		store: store, objects: objects, redis: redisClient,
		ids: ids, logger: logger, cleanup: cleanup,
	}
}

func (s *Service) ImagePresign(ctx context.Context, userID int64, prefix, extension, contentType string) (imageResponse, error) {
	key := fmt.Sprintf("tmp/%s/%d/%d.%s", prefix, userID, s.ids.Next(), extension)
	url, err := s.objects.PresignPutObject(ctx, key, contentType, imageExpiry)
	if err != nil {
		return imageResponse{}, err
	}
	return imageResponse{
		UploadURL: url, ObjectKey: key, PublicURL: "/storage/" + key,
		Headers: map[string]string{"Content-Type": contentType}, ExpiresIn: int(imageExpiry.Seconds()),
	}, nil
}

func (s *Service) InitVideo(ctx context.Context, userID int64, input videoInput) (initResponse, error) {
	// 先找仍可读取的已完成对象，秒传也为当前用户记录单独的任务。
	key, err := s.reusableKey(ctx, input)
	if err != nil {
		return initResponse{}, err
	}
	record := task{ID: s.ids.Next(), UserID: userID, FileHash: input.FileHash, FileName: input.FileName, FileSize: input.FileSize}
	if key != "" {
		record.ObjectKey, record.Status = key, statusCompleted
		if err := s.store.insert(ctx, record); err != nil {
			return initResponse{}, err
		}
		result := initResult(record, []minio.UploadedPart{})
		result.Instant = true
		return result, nil
	}
	// 续传只使用存储服务提供的实际分片清单。
	if result, found, err := s.resumeVideo(ctx, userID, input); found || err != nil {
		return result, err
	}
	// 新建存储会话，并保存后续查询和合片所需的任务记录。
	return s.newVideoUpload(ctx, record, input)
}

func (s *Service) reusableKey(ctx context.Context, input videoInput) (string, error) {
	keys, err := s.store.completedKeys(ctx, input.FileHash, input.FileSize)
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

// resumeVideo 复用在途分片，并核对上次合并是否已生效。
func (s *Service) resumeVideo(ctx context.Context, userID int64, input videoInput) (initResponse, bool, error) {
	record, err := s.store.activeTask(ctx, userID, input.FileHash, input.FileSize)
	if errors.Is(err, sql.ErrNoRows) {
		return initResponse{}, false, nil
	}
	if err != nil {
		return initResponse{}, false, err
	}
	// 1. 客户端重新选择文件时，先恢复已有任务，不能重复发起合并。
	if record.Status != statusUploading {
		if err := s.reconcile(ctx, &record); err != nil {
			return initResponse{}, false, err
		}
		if record.Status == statusCanceled {
			return initResponse{}, false, nil
		}
		result := initResult(record, []minio.UploadedPart{})
		result.Instant = record.Status == statusCompleted
		if result.Instant {
			result.ChunkSize, result.TotalChunks = 0, 0
		}
		return result, true, nil
	}
	// 2. 兼容旧版本合并成功后未能写回状态的任务。
	parts, err := s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		info, statErr := s.objects.StatObject(ctx, record.ObjectKey)
		if statErr == nil && info.Size == record.FileSize {
			if err := s.move(ctx, &record, statusCompleted, time.Time{}); err != nil {
				return initResponse{}, false, err
			}
			result := initResult(record, []minio.UploadedPart{})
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
	result := initResult(record, parts)
	result.Resumed = true
	return result, true, nil
}

func (s *Service) newVideoUpload(ctx context.Context, record task, input videoInput) (initResponse, error) {
	record.ChunkSize = chunkSize
	record.TotalChunks = int((record.FileSize + chunkSize - 1) / chunkSize)
	record.ObjectKey = fmt.Sprintf("raw/%d/%d%s", record.UserID, record.ID, input.extension)
	uploadID, err := s.objects.NewMultipartUpload(ctx, record.ObjectKey, input.ContentType)
	if err != nil {
		return initResponse{}, err
	}
	record.UploadID = &uploadID
	if err := s.store.insert(ctx, record); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return initResponse{}, errors.Join(err, s.objects.AbortMultipartUpload(cleanup, record.ObjectKey, uploadID))
	}
	return initResult(record, []minio.UploadedPart{}), nil
}

// initResult 组装上传初始化和续传共用的回执。
func initResult(record task, parts []minio.UploadedPart) initResponse {
	return initResponse{Status: record.Status, TaskID: record.ID, ObjectKey: record.ObjectKey,
		ChunkSize: record.ChunkSize, TotalChunks: record.TotalChunks, UploadedParts: parts}
}

// PartURLs 仅为仍在上传的任务签发分片地址。
func (s *Service) PartURLs(ctx context.Context, userID, taskID int64, numbers []int) (partURLResponse, error) {
	// 签名前确认调用者拥有该任务且任务处于上传状态。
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

// Complete 重复请求只核实已有合并结果，成功后可重复读取同一回执。
func (s *Service) Complete(ctx context.Context, userID, taskID int64, submitted []submittedPart) (completeResponse, error) {
	// 1. 校验归属，已完成或处理中时不再发送合并指令。
	record, err := s.ownedTask(ctx, userID, taskID)
	if err != nil {
		return completeResponse{}, err
	}
	if record.Status == statusUploading {
		if err := s.startMerge(ctx, &record, submitted); err != nil {
			return completeResponse{}, err
		}
	}
	// 2. 以最终对象为准。确认前不得向调用方报告完成。
	if record.Status == statusMerging {
		if err := s.reconcile(ctx, &record); err != nil {
			return completeResponse{}, err
		}
	}
	if record.Status != statusCompleted && record.Status != statusMerging {
		return completeResponse{}, httptransport.ErrInvalidUploadState
	}
	return completeResponse{TaskID: record.ID, ObjectKey: record.ObjectKey, Status: record.Status}, nil
}

// move 执行条件更新，允许并发核实者读取已经提交的相同终态。
func (s *Service) move(ctx context.Context, record *task, to int, cutoff time.Time) error {
	changed, err := s.store.transition(ctx, record.ID, record.Status, to, cutoff)
	if err != nil {
		return err
	}
	if !changed {
		current, err := s.store.byID(ctx, record.ID)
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

// startMerge 在取得执行权前完成只读校验，避免无效分片占住任务。
func (s *Service) startMerge(ctx context.Context, record *task, submitted []submittedPart) error {
	// 1. 分片校验失败时保持上传中，允许补传。
	actual, err := s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		// 分片会话从未进入本次合并，不能将失效会话误记为正在合并。
		latest, readErr := s.store.byID(ctx, record.ID)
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
	// 2. 合并、取消与清理只有一个能从上传中转出。
	if err := s.move(ctx, record, statusMerging, time.Time{}); err != nil {
		if errors.Is(err, httptransport.ErrInvalidUploadState) && (record.Status == statusMerging || record.Status == statusCompleted) {
			return nil
		}
		return err
	}
	// 3. 网络中断不代表合并失败，保留状态供详情与后台核实。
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

// validatedParts 核对对象存储中的分片编号、大小与客户端提交的 ETag。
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

// Abort 取消用户自己的上传任务。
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

// abortTask 在外部调用之前排除合并中的任务，清理与用户取消遵循同一规则。
func (s *Service) abortTask(ctx context.Context, record task, cutoff time.Time) error {
	if record.Status != statusUploading {
		return httptransport.ErrInvalidUploadState
	}
	if err := s.move(ctx, &record, statusCanceling, cutoff); err != nil {
		return err
	}
	return s.finishAbort(ctx, &record)
}

// finishAbort 只终止本任务的分片会话，不删除已合并对象。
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

// reconcile 核对任务独有的对象键和分片会话。结果不明时保留原状态，禁止重发合并。
func (s *Service) reconcile(ctx context.Context, record *task) error {
	// 1. 成品大小正确即可恢复丢失的成功回执。
	info, err := s.objects.StatObject(ctx, record.ObjectKey)
	if err == nil {
		if info.Size != record.FileSize {
			// 成品已存在且大小明确不符，才清理该任务的独立对象。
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
	// 2. 分片仍在不代表合并已结束，缺少成品也不是接管的依据。
	_, err = s.objects.ListObjectParts(ctx, record.ObjectKey, *record.UploadID)
	if errors.Is(err, minio.ErrUploadNotFound) {
		if record.Status == statusCanceling {
			return s.move(ctx, record, statusCanceled, time.Time{})
		}
		return nil
	}
	return err
}

// Detail 查询用户的分片上传进度。
func (s *Service) Detail(ctx context.Context, userID, taskID int64) (detailResponse, error) {
	// 读取任务归属；只有上传中的任务需要查询分片。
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
	return detailResponse{TaskID: record.ID, FileName: record.FileName, FileSize: record.FileSize,
		ChunkSize: record.ChunkSize, TotalChunks: record.TotalChunks, ObjectKey: record.ObjectKey,
		Status: record.Status, UploadedParts: parts}, nil
}

// ownedTask 读取并核验任务的上传者。
func (s *Service) ownedTask(ctx context.Context, userID, taskID int64) (task, error) {
	record, err := s.store.byID(ctx, taskID)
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
