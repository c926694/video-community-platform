package recommend

import (
	"context"
	"time"

	redisinfra "simple_bilibili/backend/internal/infra/redis"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/hotrank"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

const rankingResponseTTL = 30 * time.Second

// rankCapacity 返回全站总榜或分区榜的最大缓存条目容量。
func rankCapacity(categoryID int32) int {
	if categoryID == 0 {
		return 100
	}
	return 50
}

// Rankings 查询全站或指定分区热度排行榜，使用 singleflight 合并并发回源。
func (s *Service) Rankings(ctx context.Context, categoryID int32, limit int) (rankingsResponse, error) {
	key := video.HotRankingResponseKey(categoryID)
	result := s.rankingLoads.DoChan(key, func() (any, error) {
		// 同一分区的请求共用一次完整加载，单个请求取消时仍可服务其他请求。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.cachedRankings(loadCtx, categoryID, key)
	})
	select {
	case <-ctx.Done():
		return rankingsResponse{}, ctx.Err()
	case loaded := <-result:
		if loaded.Err != nil {
			return rankingsResponse{}, loaded.Err
		}
		page := loaded.Val.(rankingsResponse)
		page.Items = page.Items[:min(limit, len(page.Items))]
		return page, nil
	}
}

// cachedRankings 优先读取排行榜 JSON 缓存，未命中时重建榜单并写回短 TTL 缓存。
func (s *Service) cachedRankings(ctx context.Context, categoryID int32, key string) (rankingsResponse, error) {
	// 1. 尝试读取排行榜响应缓存并记录缓存命中指标。
	var page rankingsResponse
	found, err := redisinfra.Get(ctx, s.cache, key, &page)
	s.metrics.RecordCacheLookup("rankings", err == nil && found)
	if err == nil && found {
		return page, nil
	}
	if err != nil {
		s.logger.WarnContext(ctx, "读取排行榜响应缓存", "category_id", categoryID, "error", err)
	}

	// 2. 缓存未命中时回源计算最新热度榜单。
	page, err = s.buildRankings(ctx, categoryID)
	if err != nil {
		return rankingsResponse{}, err
	}
	// 空榜直接返回，第一条有效互动进入 Redis 后即可展示。
	if len(page.Items) == 0 {
		return page, nil
	}

	// 3. 写回短 TTL 响应缓存以抗住高频榜单访问。
	if err := redisinfra.Set(ctx, s.cache, key, page, rankingResponseTTL); err != nil {
		s.logger.WarnContext(ctx, "写入排行榜响应缓存", "category_id", categoryID, "error", err)
	}
	return page, nil
}

// buildRankings 校验分区有效性、读取热榜 ZSet 并批量组装视频摘要列表。
func (s *Service) buildRankings(ctx context.Context, categoryID int32) (rankingsResponse, error) {
	// 1. 指定分区查询时先确认分区存在且启用。
	if categoryID > 0 {
		enabled, err := s.videos.CategoryEnabled(ctx, categoryID)
		if err != nil {
			return rankingsResponse{}, err
		}
		if !enabled {
			return rankingsResponse{}, httptransport.ErrCategoryNotFound
		}
	}

	// 2. 读取热度榜条目并批量查询视频摘要。
	entries, err := s.videos.HotRanking(ctx, categoryID, rankCapacity(categoryID))
	if err != nil {
		return rankingsResponse{}, err
	}
	ids := make([]int64, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	videos, err := s.videos.SummariesByIDs(ctx, ids)
	if err != nil {
		return rankingsResponse{}, err
	}

	// 3. 按热榜原顺序组装排名项，所有热度值使用同一展示基准时间。
	now := time.Now().UTC()
	result := rankingsResponse{CategoryID: categoryID, UpdatedAt: now, Items: make([]rankingItem, 0, len(entries))}
	for _, entry := range entries {
		item, ok := videos[entry.ID]
		if !ok {
			continue
		}
		result.Items = append(result.Items, rankingItem{
			Rank:     len(result.Items) + 1,
			HotScore: hotrank.Current(entry.Score, now),
			Video:    item,
		})
	}
	return result, nil
}

// rankIDs 提取指定分区或全站热度榜中的视频 ID 列表供召回使用。
func (s *Service) rankIDs(ctx context.Context, categoryID int32) ([]int64, error) {
	entries, err := s.videos.HotRanking(ctx, categoryID, rankCapacity(categoryID))
	if err != nil {
		return nil, err
	}
	ids := make([]int64, 0, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.ID)
	}
	return ids, nil
}
