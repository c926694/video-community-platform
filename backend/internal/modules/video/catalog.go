package video

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"

	redisinfra "simple_bilibili/backend/internal/infra/redis"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/pkg/pagination"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Categories 查询全部启用的视频分区列表。
func (s *Service) Categories(ctx context.Context) ([]categoryListing, error) {
	return s.repo.Categories(ctx)
}

// List 按条件查询视频分页列表，对公开首屏请求启用 singleflight 合并与短 TTL 缓存。
func (s *Service) List(ctx context.Context, filter listFilter) (videoPage, error) {
	if filter.Mine || filter.Keyword != "" || filter.AuthorID != 0 || filter.Cursor != nil {
		return s.queryList(ctx, filter)
	}
	key := publicListKey(filter.CategoryID)
	field := fmt.Sprintf("%s:%d", filter.Sort, filter.Size)
	result := s.listLoads.DoChan(key+":"+field, func() (any, error) {
		// 一个请求取消时，同一首屏的其他请求仍可等待回源。
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.cachedPublicList(loadCtx, filter, key, field)
	})
	select {
	case <-ctx.Done():
		return videoPage{}, ctx.Err()
	case loaded := <-result:
		if loaded.Err != nil {
			return videoPage{}, loaded.Err
		}
		return loaded.Val.(videoPage), nil
	}
}

// publicListKey 生成公开首屏列表缓存 Hash 的 Redis 键名。
func publicListKey(categoryID int32) string {
	return fmt.Sprintf("video:list:first:{%d}", categoryID)
}

// cachedPublicList 优先读取公开首屏 Hash 字段缓存，未命中时回源查询并写回 15 秒短缓存。
func (s *Service) cachedPublicList(ctx context.Context, filter listFilter, key, field string) (videoPage, error) {
	// 1. 尝试命中公开首屏缓存并记录缓存指标。
	var page videoPage
	data, err := s.cache.HGet(ctx, key, field).Bytes()
	if err == nil {
		err = json.Unmarshal(data, &page)
	}
	s.metrics.RecordCacheLookup("video_list", err == nil)
	if err == nil {
		return page, nil
	}
	if !errors.Is(err, redis.Nil) {
		s.logger.WarnContext(ctx, "读取公共首屏缓存", "key", key, "field", field, "error", err)
	}

	// 2. 回源查询分页结果并按字段粒度写入短 TTL 缓存。
	page, err = s.queryList(ctx, filter)
	if err != nil {
		return videoPage{}, err
	}
	payload, err := json.Marshal(page)
	if err == nil {
		// 排序和页大小各自过期，同一分区的首屏可通过一次删除失效。
		_, err = s.cache.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.HSet(ctx, key, field, payload)
			pipe.HExpire(ctx, key, 15*time.Second, field)
			return nil
		})
	}
	if err != nil {
		s.logger.WarnContext(ctx, "写入公共首屏缓存", "key", key, "field", field, "error", err)
	}
	return page, nil
}

// invalidatePublicLists 在稿件发布状态或分区变更后失效受影响的公开首屏缓存并同步热榜可见性。
func (s *Service) invalidatePublicLists(ctx context.Context, before, after video) {
	if before.Status != statusPublished && after.Status != statusPublished {
		return
	}
	keys := []string{publicListKey(0)}
	if before.Status == statusPublished && before.CategoryID != nil {
		keys = append(keys, publicListKey(*before.CategoryID))
	}
	if after.Status == statusPublished && after.CategoryID != nil &&
		(before.Status != statusPublished || before.CategoryID == nil || *after.CategoryID != *before.CategoryID) {
		keys = append(keys, publicListKey(*after.CategoryID))
	}
	// 删除失败时，旧首屏仍按字段有效期过期。
	if err := redisinfra.Delete(ctx, s.cache, keys...); err != nil {
		s.logger.WarnContext(ctx, "删除公共首屏缓存", "error", err)
	}
	if err := s.syncHotRankVisibility(ctx, before, after); err != nil {
		s.logger.WarnContext(ctx, "更新稿件热榜状态", "video_id", max(before.ID, after.ID), "error", err)
	}
}

// queryList 按排序方式执行主表或统计索引分页查询，并批量拼装卡片信息与下一页游标。
func (s *Service) queryList(ctx context.Context, filter listFilter) (videoPage, error) {
	// 1. 按排序维度拉取当前页候选记录及总数。
	var rows []video
	var total int64
	var err error
	if filter.Sort == pagination.Latest {
		rows, total, err = s.repo.Latest(ctx, filter)
	} else if filter.unfilteredPublic() {
		rows, total, err = s.scanRankedVideos(ctx, filter)
	} else {
		rows, total, err = s.rankedVideos(ctx, filter)
	}
	if err != nil {
		return videoPage{}, err
	}

	// 2. 截断目标页大小并批量拼装作者、分区、统计与选集。
	result := videoPage{Total: total, PageSize: filter.Size, HasMore: len(rows) > filter.Size}
	rows = rows[:min(len(rows), filter.Size)]
	result.Items, err = s.buildItems(ctx, rows, filter.Mine)
	if err != nil {
		return videoPage{}, err
	}

	// 3. 游标沿用查询时的排序值，避免组装期间变化的统计值改变翻页位置。
	if result.HasMore {
		result.NextCursor, err = pagination.EncodeVideoCursor(pageCursor(filter, rows[len(rows)-1]))
	}
	return result, err
}

// Search 执行视频标题与公开用户的综合关键词搜索。
func (s *Service) Search(ctx context.Context, filter listFilter) (searchResult, error) {
	videos, err := s.List(ctx, filter)
	if err != nil {
		return searchResult{}, err
	}
	users, total, err := s.users.SearchPublicUsers(ctx, filter.Keyword, 0, filter.Size)
	if err != nil {
		return searchResult{}, err
	}
	return searchResult{Videos: videos, Users: userPage{Items: users, Total: total}}, nil
}

// buildItems 批量查询作者、分区、统计（叠加实时点赞数）及可选分 P 与标签，在内存中组装视频卡片。
func (s *Service) buildItems(ctx context.Context, rows []video, withParts bool) ([]videoItem, error) {
	// 1. 提取视频 ID 与分区 ID 列表并分别批量查询关联元数据。
	ids := make([]int64, 0, len(rows))
	var categoryIDs []int64
	for _, row := range rows {
		ids = append(ids, row.ID)
		if row.CategoryID != nil {
			categoryIDs = append(categoryIDs, int64(*row.CategoryID))
		}
	}
	authors, err := s.users.PublicSummariesByIDs(ctx, uniqueAuthorIDs(rows))
	if err != nil {
		return nil, err
	}
	categories, err := s.repo.CategoriesByIDs(ctx, categoryIDs)
	if err != nil {
		return nil, err
	}
	stats, err := s.repo.StatsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}

	// 2. 构建内存映射并叠加统一点赞模块的实时点赞数。
	categoryMap := make(map[int32]Category, len(categories))
	for _, cat := range categories {
		categoryMap[cat.ID] = cat
	}
	statMap := make(map[int64]statistic, len(stats))
	for _, stat := range stats {
		statMap[stat.VideoID] = stat
	}
	if s.likes != nil && len(ids) > 0 {
		if liveLikes, err := s.likes.BatchCount(ctx, like.BizVideo, ids); err != nil {
			s.logger.WarnContext(ctx, "批量读取视频实时点赞数失败，回退统计表值", "error", err)
		} else {
			for id, count := range liveLikes {
				st := statMap[id]
				st.LikeCount = count
				statMap[id] = st
			}
		}
	}

	// 3. 个人稿件管理列表额外批量加载分 P 与标签列表。
	partMap := make(map[int64][]part)
	var tags map[int64][]string
	if withParts {
		parts, err := s.repo.PartsByVideoIDs(ctx, ids)
		if err != nil {
			return nil, err
		}
		for _, p := range parts {
			partMap[p.VideoID] = append(partMap[p.VideoID], p)
		}
		tags, err = s.tagsByVideoIDs(ctx, ids)
		if err != nil {
			return nil, err
		}
	}

	// 4. 在内存中转换为最终响应卡片切片。
	items := make([]videoItem, 0, len(rows))
	for _, row := range rows {
		items = append(items, toVideoItem(row, statMap[row.ID], authors, categoryMap, withParts, partMap, tags))
	}
	return items, nil
}

// DetailByCode 按 BV 号查询视频详情，公开稿件走共享缓存+布隆防穿透+singleflight，未发布稿件仅允许作者预览。
func (s *Service) DetailByCode(ctx context.Context, code string, viewer int64) (videoDetail, error) {
	// 1. 共享缓存只收录可公开访问的详情，合并同一 BV 号的并发回源。
	result := s.detailLoads.DoChan(code, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.publicDetail(loadCtx, code)
	})
	select {
	case <-ctx.Done():
		return videoDetail{}, ctx.Err()
	case loaded := <-result:
		if loaded.Err != nil {
			return videoDetail{}, loaded.Err
		}
		if detail := loaded.Val.(*videoDetail); detail != nil {
			copyDetail := *detail
			s.overlayLikeCount(ctx, &copyDetail)
			return copyDetail, nil
		}
	}

	// 2. 公开缓存为空时，登录作者仍可回源预览自己的未下架稿件。
	if viewer != 0 {
		if err := s.acquireDetailOrigin(ctx); err != nil {
			return videoDetail{}, err
		}
		defer func() { <-s.detailOrigins }()
		row, err := s.repo.ByCode(ctx, code, false)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return videoDetail{}, err
		}
		if err == nil && row.AuthorID == viewer && row.Status != statusWithdrawn {
			return s.buildDetail(ctx, row)
		}
	}
	return videoDetail{}, httptransport.ErrVideoNotFound
}

// acquireDetailOrigin 限制不同 BV 号的并发回源数量，避免过滤器重建或 Redis 故障时耗尽数据库连接池。
func (s *Service) acquireDetailOrigin(ctx context.Context) error {
	select {
	case s.detailOrigins <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// publicDetail 执行视频详情读缓存、布隆防穿透拦截、限流回源与带抖动 TTL 回填。
func (s *Service) publicDetail(ctx context.Context, code string) (*videoDetail, error) {
	// 1. 优先读取 Redis 详情缓存（支持空值占位 JSON null）。
	data, cacheErr := s.cache.Get(ctx, detailCacheKey(code)).Result()
	s.metrics.RecordCacheLookup("video_detail", cacheErr == nil)
	if cacheErr == nil {
		var detail *videoDetail
		if err := json.Unmarshal([]byte(data), &detail); err != nil {
			return nil, fmt.Errorf("读取视频详情缓存: %w", err)
		}
		return detail, nil
	}

	// 2. 缓存未命中时使用布隆过滤器拦截确定不存在的 BV 号。
	cacheAvailable := errors.Is(cacheErr, redis.Nil)
	if cacheAvailable && s.bloom.DefinitelyMissing(ctx, code) {
		// 直接结束，包括登录请求。普通空缓存仍需单独核验作者权限。
		return nil, httptransport.ErrVideoNotFound
	}

	// 3. 获取回源信号量并查询 MySQL 组装公开详情。
	if err := s.acquireDetailOrigin(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.detailOrigins }()
	row, err := s.repo.ByCode(ctx, code, false)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var detail *videoDetail
	ttl := 15 * time.Second
	if err == nil && row.Status == statusPublished {
		value, err := s.buildDetail(ctx, row)
		if err != nil {
			return nil, err
		}
		detail = &value
		ttl = 3*time.Minute + time.Duration(rand.IntN(60))*time.Second
	}

	// 4. 序列化结果并在 Redis 可用时回填带随机抖动的缓存。
	payload, err := json.Marshal(detail)
	if err != nil {
		return nil, err
	}
	if cacheAvailable {
		if err := s.cache.Set(ctx, detailCacheKey(code), payload, ttl).Err(); err != nil {
			s.logger.WarnContext(ctx, "回填视频详情缓存失败", "error", err)
		}
	}
	return detail, nil
}

// tagsByVideoIDs 批量查询多个视频的标签名称列表并保持关联顺序。
func (s *Service) tagsByVideoIDs(ctx context.Context, videoIDs []int64) (map[int64][]string, error) {
	links, err := s.repo.TagLinksByVideoIDs(ctx, videoIDs)
	if err != nil {
		return nil, err
	}
	tagIDs := make([]int64, 0, len(links))
	for _, link := range links {
		tagIDs = append(tagIDs, link.TagID)
	}
	rows, err := s.repo.TagsByIDs(ctx, tagIDs)
	if err != nil {
		return nil, err
	}
	names := make(map[int64]string, len(rows))
	for _, row := range rows {
		names[row.ID] = row.Name
	}
	result := make(map[int64][]string, len(videoIDs))
	for _, id := range videoIDs {
		result[id] = []string{}
	}
	for _, link := range links {
		if name, exists := names[link.TagID]; exists {
			result[link.VideoID] = append(result[link.VideoID], name)
		}
	}
	return result, nil
}

// buildDetail 组装单条视频的完整详情（复用列表卡片拼装逻辑并附带分 P 与标签）。
func (s *Service) buildDetail(ctx context.Context, row video) (videoDetail, error) {
	items, err := s.buildItems(ctx, []video{row}, false)
	if err != nil {
		return videoDetail{}, err
	}
	parts, err := s.repo.PartsByVideoIDs(ctx, []int64{row.ID})
	if err != nil {
		return videoDetail{}, err
	}
	tags, err := s.tagsByVideoIDs(ctx, []int64{row.ID})
	if err != nil {
		return videoDetail{}, err
	}
	return videoDetail{videoItem: items[0], Parts: parts, Tags: tags[row.ID]}, nil
}

// detailCacheKey 生成视频公开详情 JSON 缓存的 Redis 键名。
func detailCacheKey(code string) string {
	return "video:detail:{" + code + "}"
}
