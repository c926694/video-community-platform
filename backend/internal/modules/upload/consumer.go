package upload

import (
	"context"
	"errors"
	"time"

	"simple_bilibili/backend/internal/infra/minio"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

const (
	cleanupLockKey = "upload:cleanup:lock" // 后台清理任务分布式互斥锁键名
	cleanupLockTTL = 5 * time.Minute       // 清理锁租约时长
)

// RawKeyRefChecker 定义查询原始视频对象键是否仍被稿件分 P 引用的外部检查回调。
type RawKeyRefChecker func(ctx context.Context, keys []string) (map[string]bool, error)

// RunCleanup 定时执行未决上传任务核实与过期无引用对象清理循环。
func (s *Service) RunCleanup(ctx context.Context, checkRefs RawKeyRefChecker) error {
	ticker := time.NewTicker(s.cleanup.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.CleanupOnce(ctx, checkRefs); err != nil && !errors.Is(err, context.Canceled) {
				s.logger.WarnContext(ctx, "执行过期上传清理失败", "error", err)
			}
		}
	}
}

// CleanupOnce 抢占分布式锁后先核对未决合并/取消任务，再清理过期未完成上传与无引用的原始对象。
func (s *Service) CleanupOnce(ctx context.Context, checkRefs RawKeyRefChecker) error {
	// 1. 通过通用 Redis 分布式锁避免多 Worker 实例并发清理同一批任务。
	token, acquired, err := redisinfra.AcquireLock(ctx, s.redis, cleanupLockKey, cleanupLockTTL)
	if err != nil || !acquired {
		return err
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if releaseErr := redisinfra.ReleaseLock(releaseCtx, s.redis, cleanupLockKey, token); releaseErr != nil {
			s.logger.WarnContext(ctx, "释放上传清理锁失败", "error", releaseErr)
		}
	}()

	// 2. 分状态巡检未决合并、未决取消与超时未完成的上传任务。
	cutoff := time.Now().UTC().Add(-s.cleanup.ExpireAge)
	for _, state := range []int{statusMerging, statusCanceling, statusUploading} {
		before := time.Now().UTC()
		if state == statusUploading {
			before = cutoff
		}
		if err := s.inspectTasks(ctx, state, before); err != nil {
			return err
		}
	}

	// 3. 清理已过期且不再被任何稿件或近期活跃上传任务引用的原始视频对象。
	return s.cleanupUnreferencedCompletedTasks(ctx, cutoff, checkRefs)
}

// inspectTasks 按任务状态与主键游标分批巡检，禁止中断仍在执行中的合并操作。
func (s *Service) inspectTasks(ctx context.Context, state int, cutoff time.Time) error {
	var afterID int64
	for {
		rows, err := s.repo.FindExpiredBatch(ctx, state, cutoff, afterID, s.cleanup.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		for _, row := range rows {
			switch state {
			case statusUploading:
				err = s.abortTask(ctx, row, cutoff)
			case statusMerging, statusCanceling:
				err = s.reconcile(ctx, &row)
				if err == nil && row.Status == statusCanceling {
					err = s.finishAbort(ctx, &row)
				}
			}
			if err != nil && !errors.Is(err, httptransport.ErrInvalidUploadState) {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				s.logger.WarnContext(ctx, "核实上传任务失败，保留到下次巡检", "task_id", row.ID, "error", err)
			}
		}
		afterID = rows[len(rows)-1].ID
		if len(rows) < s.cleanup.BatchSize {
			return nil
		}
	}
}

// cleanupUnreferencedCompletedTasks 批量核对过期已完成任务的稿件与活跃引用后回收孤儿对象。
func (s *Service) cleanupUnreferencedCompletedTasks(ctx context.Context, cutoff time.Time, checkRefs RawKeyRefChecker) error {
	var afterID int64
	for {
		rows, err := s.repo.FindExpiredBatch(ctx, statusCompleted, cutoff, afterID, s.cleanup.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		keys := uniqueObjectKeys(rows)
		referenced, err := checkRefs(ctx, keys)
		if err != nil {
			return err
		}
		candidates := filterUnreferencedKeys(keys, referenced)
		active, err := s.repo.FindActiveCompletedKeys(ctx, candidates, cutoff)
		if err != nil {
			return err
		}
		for _, key := range candidates {
			if active[key] {
				continue
			}
			s.cleanCompletedObject(ctx, key, cutoff)
		}
		afterID = rows[len(rows)-1].ID
		if len(rows) < s.cleanup.BatchSize {
			return nil
		}
	}
}

// cleanCompletedObject 先将过期已完成任务条件更新为已过期，再删除对应的 MinIO 原始对象。
func (s *Service) cleanCompletedObject(ctx context.Context, key string, cutoff time.Time) {
	expiredRows, err := s.repo.ExpireCompletedByKey(ctx, key, cutoff)
	if err != nil {
		s.logger.WarnContext(ctx, "清理过期视频任务状态失败", "object_key", key, "error", err)
		return
	}
	if expiredRows == 0 {
		return
	}
	if err := s.objects.RemoveObject(ctx, key); err != nil && !errors.Is(err, minio.ErrObjectNotFound) {
		s.logger.WarnContext(ctx, "删除过期原始视频对象失败", "object_key", key, "error", err)
	}
}

// uniqueObjectKeys 从上传任务列表中提取去重后的非空对象键切片。
func uniqueObjectKeys(rows []task) []string {
	keys := make([]string, 0, len(rows))
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		if row.ObjectKey == "" || seen[row.ObjectKey] {
			continue
		}
		seen[row.ObjectKey] = true
		keys = append(keys, row.ObjectKey)
	}
	return keys
}

// filterUnreferencedKeys 过滤出未被视频稿件引用的候选对象键列表。
func filterUnreferencedKeys(keys []string, referenced map[string]bool) []string {
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		if !referenced[key] {
			out = append(out, key)
		}
	}
	return out
}
