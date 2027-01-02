package video

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// PublishedVideo 表示可供互动、推荐与弹幕模块使用的已发布视频基础信息。
type PublishedVideo struct {
	ID          int64  // 视频主键 ID
	BVID        string // 公开 BV 编号
	AuthorID    int64  // 作者用户 ID
	DurationSec int64  // 视频总时长（秒）
}

// Summary 复用 videoItem 作为跨模块通用的公开视频摘要结构。
type Summary = videoItem

// PartSummary 表示分 P 播放进度展示所需的精简分 P 信息。
type PartSummary struct {
	ID          int64  `db:"id"`           // 分 P 主键 ID
	VideoID     int64  `db:"video_id"`     // 所属视频主键 ID
	PartIndex   int    `db:"part_index"`   // 分 P 序号
	Title       string `db:"title"`        // 分 P 标题
	DurationSec int    `db:"duration_sec"` // 分 P 时长（秒）
}

// cachedSummary 表示视频摘要缓存中附带热度分与统计主键的内部存储结构。
type cachedSummary struct {
	Video       Summary `json:"video"`                   // 视频公开摘要数据
	HotScore    float64 `json:"hot_score"`               // 视频热度分（不直接序列化给前端）
	StatVideoID int64   `json:"stat_video_id,omitempty"` // 统计记录视频 ID
}

// CategoryEnabled 检查指定分区是否存在且启用，供推荐排行榜校验分区参数。
func (s *Service) CategoryEnabled(ctx context.Context, id int32) (bool, error) {
	return s.repo.CategoryEnabled(ctx, id)
}

// PublishedVideo 按 BV 号校验并返回已公开发布的视频基础信息。
func (s *Service) PublishedVideo(ctx context.Context, bvid string) (PublishedVideo, error) {
	if !videoCodePattern.MatchString(bvid) {
		return PublishedVideo{}, httptransport.ErrVideoNotFound
	}
	row, err := s.repo.ByCode(ctx, bvid, false)
	if errors.Is(err, sql.ErrNoRows) {
		return PublishedVideo{}, httptransport.ErrVideoNotFound
	}
	if err != nil {
		return PublishedVideo{}, err
	}
	if row.Status != statusPublished {
		return PublishedVideo{}, httptransport.ErrVideoNotFound
	}
	return PublishedVideo{ID: row.ID, BVID: row.BVID, AuthorID: row.AuthorID, DurationSec: row.DurationSec}, nil
}

// SummariesByIDs 批量查询已发布视频摘要，优先通过 Redis MGET 命中缓存并仅对未命中项回源。
func (s *Service) SummariesByIDs(ctx context.Context, ids []int64) (map[int64]Summary, error) {
	result := make(map[int64]Summary, len(ids))
	if len(ids) == 0 {
		return result, nil
	}

	// 1. 去重视频 ID 并构造批量缓存键列表。
	keys := make([]string, 0, len(ids))
	unique := make([]int64, 0, len(ids))
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			unique = append(unique, id)
			keys = append(keys, summaryCacheKey(id))
		}
	}

	// 2. 批量读取 Redis 摘要缓存并统计命中与未命中指标。
	values, err := s.cache.MGet(ctx, keys...).Result()
	misses := unique
	if err != nil {
		s.logger.WarnContext(ctx, "读取视频摘要缓存", "error", err)
	} else {
		misses = s.readCachedSummaries(ctx, unique, values, result)
	}
	s.metrics.AddCacheLookups("video_summary", true, len(result))
	s.metrics.AddCacheLookups("video_summary", false, len(misses))

	// 3. 回源加载未命中的已发布视频摘要并回填短 TTL 随机抖动缓存。
	fresh, err := s.loadSummaries(ctx, misses)
	if err != nil {
		return nil, err
	}
	for _, item := range fresh {
		result[item.ID] = item
	}
	if len(fresh) > 0 {
		s.cacheSummaries(ctx, fresh)
	}
	return result, nil
}

// summaryCacheKey 生成单个视频摘要 JSON 缓存的 Redis 键名。
func summaryCacheKey(id int64) string {
	return "video:summary:{" + strconv.FormatInt(id, 10) + "}"
}

// readCachedSummaries 解析 MGET 返回的视频摘要缓存并收集未命中或校验失败的视频 ID。
func (s *Service) readCachedSummaries(ctx context.Context, ids []int64, values []any, result map[int64]Summary) []int64 {
	misses := make([]int64, 0, len(ids))
	for i, id := range ids {
		if data, ok := values[i].(string); ok {
			var cached cachedSummary
			if err := json.Unmarshal([]byte(data), &cached); err != nil {
				s.logger.WarnContext(ctx, "解析视频摘要缓存", "video_id", id, "error", err)
			} else if cached.Video.ID == id && cached.Video.Status == statusPublished {
				cached.Video.Stat.HotScore = cached.HotScore
				cached.Video.Stat.VideoID = cached.StatVideoID
				result[id] = cached.Video
				continue
			}
		}
		misses = append(misses, id)
	}
	return misses
}

// loadSummaries 分批从 MySQL 回源加载已发布视频并组装完整摘要卡片。
func (s *Service) loadSummaries(ctx context.Context, ids []int64) ([]Summary, error) {
	result := make([]Summary, 0, len(ids))
	for start := 0; start < len(ids); start += 500 {
		rows, err := s.repo.ListByIDs(ctx, ids[start:min(start+500, len(ids))])
		if err != nil {
			return nil, err
		}
		published := rows[:0]
		for _, row := range rows {
			if row.Status == statusPublished {
				published = append(published, row)
			}
		}
		// 作者、分区与统计继续按 ID 分步读取。
		items, err := s.buildItems(ctx, published, false)
		if err != nil {
			return nil, err
		}
		result = append(result, items...)
	}
	return result, nil
}

// cacheSummaries 通过 Redis Pipeline 批量回填视频摘要缓存并附加 30-45 秒随机过期时间。
func (s *Service) cacheSummaries(ctx context.Context, items []Summary) {
	_, err := s.cache.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, item := range items {
			data, err := json.Marshal(cachedSummary{Video: item, HotScore: item.Stat.HotScore, StatVideoID: item.Stat.VideoID})
			if err != nil {
				return err
			}
			ttl := (30 + time.Duration(rand.IntN(16))) * time.Second
			pipe.Set(ctx, summaryCacheKey(item.ID), data, ttl)
		}
		return nil
	})
	if err != nil {
		s.logger.WarnContext(ctx, "写入视频摘要缓存", "error", err)
	}
}

// PartSummariesByIDs 按分 P 主键分批查询分 P 摘要映射表，供观看历史模块展示。
func (s *Service) PartSummariesByIDs(ctx context.Context, ids []int64) (map[int64]PartSummary, error) {
	result := make(map[int64]PartSummary, len(ids))
	for start := 0; start < len(ids); start += 500 {
		rows, err := s.repo.PartSummariesByIDs(ctx, ids[start:min(start+500, len(ids))])
		if err != nil {
			return nil, err
		}
		for _, part := range rows {
			result[part.ID] = part
		}
	}
	return result, nil
}
