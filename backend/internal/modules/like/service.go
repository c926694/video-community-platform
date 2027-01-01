package like

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"golang.org/x/sync/singleflight"

	"simple_bilibili/backend/internal/infra/rocketmq"
	"simple_bilibili/backend/internal/mq"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

// DownstreamHooks 封装点赞计数与关系异步落库后通知各业务域的窄回调接口，避免循环依赖。
type DownstreamHooks struct {
	// ApplyCommentDeltas 将已聚合的评论点赞净增量回写至 comment.like_count 供热评排序。
	ApplyCommentDeltas func(ctx context.Context, deltas map[int64]int64) error
	// OnRecordsPersisted 在新增有效点赞关系落库后触发下游站内通知等旁路动作。
	OnRecordsPersisted func(ctx context.Context, inserted []mq.LikeRecordChange) error
}

// Service 编排全站统一点赞的状态读写、分页、计数缓存与异步聚合刷盘。
type Service struct {
	// repo 负责 MySQL like_record / like_stat / like_stat_event 单表存取。
	repo Repository
	// store 负责 Redis ZSet 状态缓存、实时计数与双缓冲聚合。
	store LikeStore
	// publisher 负责向 RocketMQ 投递聚合后的计数与关系变更事件。
	publisher *rocketmq.Producer
	// ids 负责生成全局递增 Snowflake ID。
	ids *snowflake.Generator
	// logger 是结构化日志记录器。
	logger *slog.Logger
	// hooks 保存下游业务同步回调（由 bootstrap 注入）。
	hooks DownstreamHooks
	// countLoads 仅用于全站共享热点 like:count 回源时的 singleflight 并发合并。
	countLoads singleflight.Group
	// flushInterval 控制后台定时刷盘周期，默认 3 秒。
	flushInterval time.Duration
}

// NewService 创建统一点赞业务服务实例。
func NewService(repo Repository, store LikeStore, publisher *rocketmq.Producer, ids *snowflake.Generator, logger *slog.Logger) *Service {
	return &Service{
		repo:          repo,
		store:         store,
		publisher:     publisher,
		ids:           ids,
		logger:        logger,
		flushInterval: 3 * time.Second,
	}
}

// SetHooks 注入下游计数同步与通知回调，避免业务模块间产生循环导入。
func (s *Service) SetHooks(hooks DownstreamHooks) {
	s.hooks = hooks
}

// Toggle 执行单目标点赞或取消点赞，原子更新 Redis 状态、实时计数与聚合缓冲。
func (s *Service) Toggle(ctx context.Context, bizType uint8, userID, targetID int64, wanted bool) (ToggleResult, error) {
	// 1. 确保当前用户的该业务点赞 ZSet 已在 Redis 中加载（单用户私有缓存直接查库回填，不加 singleflight）。
	loaded, _, err := s.store.UserCacheMode(ctx, bizType, userID)
	if err != nil {
		return ToggleResult{}, err
	}
	if !loaded {
		if err := s.loadUserCache(ctx, bizType, userID); err != nil {
			return ToggleResult{}, err
		}
	}

	// 2. 执行原子 Lua 状态切换；遇到缓存刚过期或截断用户未命中时补查历史状态并重试。
	nowMs := time.Now().UTC().UnixMilli()
	knownOld := -1
	var delta int
	var liveCount int64
	for attempt := 0; attempt < 3; attempt++ {
		var status toggleCacheStatus
		status, delta, liveCount, err = s.store.ApplyToggle(ctx, bizType, userID, targetID, wanted, nowMs, knownOld)
		if err != nil {
			return ToggleResult{}, err
		}
		if status == toggleApplied {
			break
		}
		if status == toggleUserCacheMiss {
			if err := s.loadUserCache(ctx, bizType, userID); err != nil {
				return ToggleResult{}, err
			}
			continue
		}
		if status == toggleNeedOriginCheck {
			exists, err := s.checkOriginLiked(ctx, bizType, userID, targetID)
			if err != nil {
				return ToggleResult{}, err
			}
			knownOld = 0
			if exists {
				knownOld = 1
			}
			continue
		}
	}

	// 3. 若实时计数键尚未预热，通过共享计数路径加载最新值返回给调用方。
	if liveCount < 0 {
		liveCount, err = s.Count(ctx, bizType, targetID)
		if err != nil {
			return ToggleResult{}, err
		}
	}
	return ToggleResult{Liked: wanted, Delta: delta, LikeCount: liveCount}, nil
}

// IsLiked 查询单个用户是否已对单个目标点赞。
func (s *Service) IsLiked(ctx context.Context, bizType uint8, userID, targetID int64) (bool, error) {
	if userID == 0 || targetID == 0 {
		return false, nil
	}
	states, err := s.BatchIsLiked(ctx, bizType, userID, []int64{targetID})
	if err != nil {
		return false, err
	}
	return states[targetID], nil
}

// BatchIsLiked 批量查询单个用户对一组目标的点赞状态。
func (s *Service) BatchIsLiked(ctx context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, error) {
	result := make(map[int64]bool, len(targetIDs))
	if userID == 0 || len(targetIDs) == 0 {
		return result, nil
	}

	// 1. 先走 Redis 用户点赞 ZSet 批量检查，未加载时直接回源 MySQL 回填。
	liked, loaded, truncated, err := s.store.BatchCheckUserCache(ctx, bizType, userID, targetIDs)
	if err != nil {
		return nil, err
	}
	if !loaded {
		if err := s.loadUserCache(ctx, bizType, userID); err != nil {
			return nil, err
		}
		liked, loaded, truncated, err = s.store.BatchCheckUserCache(ctx, bizType, userID, targetIDs)
		if err != nil {
			return nil, err
		}
	}
	for id, ok := range liked {
		if ok {
			result[id] = true
		}
	}

	// 2. 全量用户（哨兵 -1）直接结束；仅截断用户（哨兵 -2）对未命中的 ID 回源确认更早的历史点赞。
	if !truncated {
		return result, nil
	}
	missing := make([]int64, 0, len(targetIDs)-len(result))
	for _, id := range targetIDs {
		if !result[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return result, nil
	}
	dbLiked, err := s.repo.ExistsTargets(ctx, bizType, userID, missing)
	if err != nil {
		return nil, err
	}
	for _, id := range missing {
		if pendingLiked, found, err := s.store.PendingRecordState(ctx, bizType, userID, id); err != nil {
			return nil, err
		} else if found {
			if pendingLiked {
				result[id] = true
			}
			continue
		}
		if dbLiked[id] {
			result[id] = true
		}
	}
	return result, nil
}

// ListLikedTargets 按最近点赞倒序分页查询某用户在指定业务下的点赞目标 ID 列表。
func (s *Service) ListLikedTargets(ctx context.Context, bizType uint8, userID int64, page, pageSize int) (LikedTargetPage, error) {
	offset := int64((page - 1) * pageSize)
	limit := int64(pageSize)

	// 1. 优先从用户点赞 ZSet 读取；未加载时直接查 MySQL 回填。
	ids, cachedTotal, loaded, truncated, err := s.store.ListUserCachePage(ctx, bizType, userID, offset, limit+1)
	if err != nil {
		return LikedTargetPage{}, err
	}
	if !loaded {
		if err := s.loadUserCache(ctx, bizType, userID); err != nil {
			return LikedTargetPage{}, err
		}
		ids, cachedTotal, loaded, truncated, err = s.store.ListUserCachePage(ctx, bizType, userID, offset, limit+1)
		if err != nil {
			return LikedTargetPage{}, err
		}
	}

	// 2. 全量用户或翻页仍在 ZSet 1000 条以内时直接返回缓存分页结果。
	if !truncated || offset+limit < int64(userCacheLimit) {
		total := cachedTotal
		if truncated {
			dbTotal, err := s.repo.CountByUser(ctx, bizType, userID)
			if err != nil {
				return LikedTargetPage{}, err
			}
			total = max(dbTotal, cachedTotal)
		}
		hasMore := int64(len(ids)) > limit
		if hasMore {
			ids = ids[:pageSize]
		} else if truncated && offset+int64(len(ids)) < total {
			hasMore = true
		}
		return LikedTargetPage{
			TargetIDs: ids,
			Total:     total,
			HasMore:   hasMore,
			Page:      page,
			PageSize:  pageSize,
		}, nil
	}

	// 3. 超过 1000 条上限的重度用户深翻页降级查 MySQL idx_like_user_time 索引。
	rows, err := s.repo.ListPageByUser(ctx, bizType, userID, pageSize+1, int(offset))
	if err != nil {
		return LikedTargetPage{}, err
	}
	total, err := s.repo.CountByUser(ctx, bizType, userID)
	if err != nil {
		return LikedTargetPage{}, err
	}
	hasMore := len(rows) > pageSize
	if hasMore {
		rows = rows[:pageSize]
	}
	resultIDs := make([]int64, 0, len(rows))
	for _, row := range rows {
		resultIDs = append(resultIDs, row.TargetID)
	}
	return LikedTargetPage{
		TargetIDs: resultIDs,
		Total:     total,
		HasMore:   hasMore,
		Page:      page,
		PageSize:  pageSize,
	}, nil
}

// Count 查询单个业务目标的实时总点赞数（共享热点，未命中通过 singleflight 回源）。
func (s *Service) Count(ctx context.Context, bizType uint8, targetID int64) (int64, error) {
	if targetID <= 0 {
		return 0, nil
	}
	counts, err := s.store.GetCounts(ctx, bizType, []int64{targetID})
	if err == nil {
		if count, ok := counts[targetID]; ok {
			return count, nil
		}
	} else {
		s.logger.WarnContext(ctx, "读取点赞计数缓存失败，回源数据库", "biz_type", bizType, "target_id", targetID, "error", err)
	}
	return s.loadCountSingleflight(ctx, bizType, targetID)
}

// BatchCount 批量查询一组业务目标的实时总点赞数。
func (s *Service) BatchCount(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	unique := uniqueIDs(targetIDs)

	// 1. 先批量读取 Redis 计数缓存。
	cached, err := s.store.GetCounts(ctx, bizType, unique)
	if err != nil {
		s.logger.WarnContext(ctx, "批量读取点赞计数缓存失败，回源数据库", "biz_type", bizType, "error", err)
		cached = make(map[int64]int64)
	}
	missing := make([]int64, 0, len(unique))
	for _, id := range unique {
		if count, ok := cached[id]; ok {
			result[id] = count
		} else {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return result, nil
	}

	// 2. 缺失键较少时走 singleflight 防单热点击穿；批量列表页缺失多个时直接批量回源再回填。
	if len(missing) == 1 {
		count, err := s.loadCountSingleflight(ctx, bizType, missing[0])
		if err != nil {
			return nil, err
		}
		result[missing[0]] = count
		return result, nil
	}
	dbCounts, err := s.repo.GetStatCounts(ctx, bizType, missing)
	if err != nil {
		return nil, err
	}
	for _, id := range missing {
		inFlight, err := s.store.InFlightDelta(ctx, bizType, id)
		if err != nil {
			s.logger.WarnContext(ctx, "读取在途点赞增量失败", "biz_type", bizType, "target_id", id, "error", err)
		}
		total := max(dbCounts[id]+inFlight, 0)
		result[id] = total
		if err := s.store.SetCount(ctx, bizType, id, total); err != nil {
			s.logger.WarnContext(ctx, "回填点赞计数缓存失败", "biz_type", bizType, "target_id", id, "error", err)
		}
	}
	return result, nil
}

// WarmupCounts 批量预热热门目标的点赞计数缓存，缓解整库冷启动回源压力。
func (s *Service) WarmupCounts(ctx context.Context, bizType uint8, targetIDs []int64) error {
	unique := uniqueIDs(targetIDs)
	if len(unique) == 0 {
		return nil
	}
	dbCounts, err := s.repo.GetStatCounts(ctx, bizType, unique)
	if err != nil {
		return err
	}
	for _, id := range unique {
		inFlight, err := s.store.InFlightDelta(ctx, bizType, id)
		if err != nil {
			return err
		}
		if err := s.store.SetCount(ctx, bizType, id, max(dbCounts[id]+inFlight, 0)); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileCount 以 like_record 有效记录数为真源，校准 like_stat 与 Redis 实时计数缓存。
func (s *Service) ReconcileCount(ctx context.Context, bizType uint8, targetID int64) (int64, error) {
	actual, err := s.repo.CountRecordsByTarget(ctx, bizType, targetID)
	if err != nil {
		return 0, err
	}
	if err := s.repo.SetStatCount(ctx, bizType, targetID, actual); err != nil {
		return 0, err
	}
	if err := s.store.SetCount(ctx, bizType, targetID, actual); err != nil {
		return actual, err
	}
	return actual, nil
}

// loadUserCache 从 MySQL 回源加载用户最近点赞记录并回填 Redis ZSet 缓存。
func (s *Service) loadUserCache(ctx context.Context, bizType uint8, userID int64) error {
	rows, err := s.repo.ListRecentByUser(ctx, bizType, userID, userCacheLimit+1)
	if err != nil {
		return err
	}
	truncated := len(rows) > userCacheLimit
	if truncated {
		rows = rows[:userCacheLimit]
	}
	return s.store.FillUserCache(ctx, bizType, userID, rows, truncated)
}

// checkOriginLiked 对超过 1000 条截断用户的老目标，先核对写缓冲再查 MySQL 确认真实点赞状态。
func (s *Service) checkOriginLiked(ctx context.Context, bizType uint8, userID, targetID int64) (bool, error) {
	if pendingLiked, found, err := s.store.PendingRecordState(ctx, bizType, userID, targetID); err != nil {
		return false, err
	} else if found {
		return pendingLiked, nil
	}
	found, err := s.repo.ExistsTargets(ctx, bizType, userID, []int64{targetID})
	if err != nil {
		return false, err
	}
	return found[targetID], nil
}

// loadCountSingleflight 合并同一热点目标的并发回源请求，避免缓存失效瞬间打垮 MySQL。
func (s *Service) loadCountSingleflight(ctx context.Context, bizType uint8, targetID int64) (int64, error) {
	sfKey := strconv.Itoa(int(bizType)) + ":" + strconv.FormatInt(targetID, 10)
	result := s.countLoads.DoChan(sfKey, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		dbCounts, err := s.repo.GetStatCounts(loadCtx, bizType, []int64{targetID})
		if err != nil {
			return int64(0), err
		}
		inFlight, err := s.store.InFlightDelta(loadCtx, bizType, targetID)
		if err != nil {
			s.logger.WarnContext(loadCtx, "读取在途点赞增量失败", "biz_type", bizType, "target_id", targetID, "error", err)
		}
		total := max(dbCounts[targetID]+inFlight, 0)
		if err := s.store.SetCount(loadCtx, bizType, targetID, total); err != nil {
			s.logger.WarnContext(loadCtx, "回填点赞计数缓存失败", "biz_type", bizType, "target_id", targetID, "error", err)
		}
		return total, nil
	})
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case loaded := <-result:
		if loaded.Err != nil {
			return 0, fmt.Errorf("回源点赞总数: %w", loaded.Err)
		}
		return loaded.Val.(int64), nil
	}
}

// uniqueIDs 去除输入切片中的重复与非正 ID。
func uniqueIDs(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	unique := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, exists := seen[id]; !exists {
			seen[id] = struct{}{}
			unique = append(unique, id)
		}
	}
	return unique
}
