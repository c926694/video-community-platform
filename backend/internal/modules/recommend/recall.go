package recommend

import (
	"context"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"time"

	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/hotrank"
)

const recentWatchWindow = 7 * 24 * time.Hour

// Feed 生成首页个性化推荐流，结合兴趣召回、热门与最新兜底、未看优先及作者打散策略。
func (s *Service) Feed(ctx context.Context, userID int64, size int, excluded map[int64]bool) (feedResponse, error) {
	// 1. 登录用户优先读取分区与标签兴趣画像。
	var categories, tags []interest
	if userID != 0 {
		var err error
		categories, err = s.profiles.TopInterests(ctx, "cat", userID, 3)
		if err != nil {
			return feedResponse{}, err
		}
		tags, err = s.profiles.TopInterests(ctx, "tag", userID, 5)
		if err != nil {
			return feedResponse{}, err
		}
	}

	// 2. 多路召回候选视频 ID 并综合兴趣匹配、热度与轻微探索扰动打分排序。
	ids, err := s.feedIDs(ctx, categories, tags)
	if err != nil {
		return feedResponse{}, err
	}
	categoryWeights, tagWeights := interestWeights(categories), interestWeights(tags)
	rows, err := s.scoreCandidates(ctx, ids, userID, excluded, func(row video.RecallMeta, tags []int64) float64 {
		var categoryWeight, matched float64
		if row.CategoryID != nil {
			categoryWeight = categoryWeights[int64(*row.CategoryID)]
		}
		for _, id := range tags {
			matched += tagWeights[id]
		}
		return categoryWeight*1.5 + min(matched, 2) + rand.Float64()*0.3
	})
	if err != nil {
		return feedResponse{}, err
	}

	// 3. 登录用户优先展示近期未看稿件，不足时再用近期看过稿件补齐。
	if userID != 0 {
		rows, err = s.preferUnwatched(ctx, userID, rows, size)
		if err != nil {
			return feedResponse{}, err
		}
	}

	// 4. 按作者维度打散并批量组装视频摘要返回。
	items, err := s.summaries(ctx, diversify(rows, size))
	return feedResponse{Items: items, PageSize: size}, err
}

// Related 生成视频详情页的相关推荐列表，综合同标签、同分区、同作者与热度排序。
func (s *Service) Related(ctx context.Context, bvid string, userID int64, limit int) ([]video.Summary, error) {
	// 1. 校验目标视频并加载其分区、作者与标签特征。
	target, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return nil, err
	}
	ids := []int64{target.ID}
	videos, err := s.videos.RecallVideosByIDs(ctx, ids, false)
	if err != nil {
		return nil, err
	}
	tags, err := s.videos.TagIDsByVideoIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	info := videos[target.ID]

	// 2. 按标签、作者与分区多路召回候选池，并计算综合相关性得分。
	pool, err := s.relatedIDs(ctx, info, tags[target.ID])
	if err != nil {
		return nil, err
	}
	matching := make(map[int64]bool, len(tags[target.ID]))
	for _, id := range tags[target.ID] {
		matching[id] = true
	}
	rows, err := s.scoreCandidates(ctx, pool, userID, map[int64]bool{target.ID: true}, func(row video.RecallMeta, tags []int64) float64 {
		var score float64
		for _, tagID := range tags {
			if matching[tagID] {
				score += 3
			}
		}
		if info.CategoryID != nil && row.CategoryID != nil && *info.CategoryID == *row.CategoryID {
			score += 2
		}
		if row.AuthorID == target.AuthorID {
			score += 1.5
		}
		return score
	})
	if err != nil {
		return nil, err
	}

	// 3. 截断目标数量并批量加载视频摘要。
	selected := make([]int64, 0, min(limit, len(rows)))
	for _, row := range rows[:min(limit, len(rows))] {
		selected = append(selected, row.ID)
	}
	return s.summaries(ctx, selected)
}

// interestWeights 将兴趣列表转换为 ID 到归一化权重的映射表。
func interestWeights(rows []interest) map[int64]float64 {
	weights := make(map[int64]float64, len(rows))
	for _, row := range rows {
		weights[row.ID] = row.Weight
	}
	return weights
}

// feedIDs 执行首页推荐流的多路召回（全站热榜、最新稿件、兴趣分区与兴趣标签）。
func (s *Service) feedIDs(ctx context.Context, categories, tags []interest) ([]int64, error) {
	global, err := s.rankIDs(ctx, 0)
	if err != nil {
		return nil, err
	}
	// 即使首页已展示最新的 100 条，也继续提供下一批候选。
	latest, err := s.videos.LatestPublishedIDs(ctx, 0, 0, maxExcludedIDs+maxFeedSize)
	if err != nil {
		return nil, err
	}
	ids := append(global, latest...)
	for _, category := range categories {
		ranked, err := s.rankIDs(ctx, int32(category.ID))
		if err != nil {
			return nil, err
		}
		if len(ranked) == 0 {
			ranked, err = s.videos.LatestPublishedIDs(ctx, int32(category.ID), 0, 50)
			if err != nil {
				return nil, err
			}
		}
		ids = append(ids, ranked...)
	}
	tagIDs := make([]int64, 0, len(tags))
	for _, tag := range tags {
		tagIDs = append(tagIDs, tag.ID)
	}
	tagged, err := s.videos.RecentVideoIDsByTags(ctx, tagIDs, 120)
	if err != nil {
		return nil, err
	}
	return append(ids, tagged...), nil
}

// relatedIDs 执行详情页相关推荐的多路召回（同标签、同作者与同分区热榜）。
func (s *Service) relatedIDs(ctx context.Context, target video.RecallMeta, tags []int64) ([]int64, error) {
	tagged, err := s.videos.RecentVideoIDsByTags(ctx, tags, 100)
	if err != nil {
		return nil, err
	}
	author, err := s.videos.LatestPublishedIDs(ctx, 0, target.AuthorID, 50)
	if err != nil {
		return nil, err
	}
	ids := append(tagged, author...)
	if target.CategoryID != nil {
		ranked, err := s.rankIDs(ctx, *target.CategoryID)
		if err != nil {
			return nil, err
		}
		ids = append(ids, ranked...)
	}
	return ids, nil
}

// scoreCandidates 对候选视频集合去重、过滤屏蔽项、加载元数据并按综合得分倒序排列。
func (s *Service) scoreCandidates(ctx context.Context, ids []int64, userID int64, excluded map[int64]bool,
	score func(video.RecallMeta, []int64) float64) ([]candidate, error) {
	// 1. 去重并排除请求显式跳过及用户已屏蔽的视频。
	unique := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if !excluded[id] {
			unique[id] = struct{}{}
		}
	}
	ids = slices.Collect(maps.Keys(unique))
	if userID != 0 && len(ids) > 0 {
		var err error
		ids, err = s.profiles.FilterDisliked(ctx, userID, ids)
		if err != nil {
			return nil, err
		}
	}

	// 2. 批量加载已发布视频元数据、实时热度与关联标签。
	videos, err := s.videos.RecallVideosByIDs(ctx, ids, true)
	if err != nil {
		return nil, err
	}
	ids = slices.Collect(maps.Keys(videos))
	hot, err := s.videos.HotScoresByVideoIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	tags, err := s.videos.TagIDsByVideoIDs(ctx, ids)
	if err != nil {
		return nil, err
	}

	// 3. 计算业务相关性加对数衰减热度的综合分并稳定倒序排序。
	rows := make([]candidate, 0, len(videos))
	now := time.Now()
	for id, row := range videos {
		rows = append(rows, candidate{
			RecallMeta: row,
			score:      score(row, tags[id]) + math.Log1p(hotrank.Current(hot[id], now)),
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].score == rows[j].score {
			return rows[i].ID > rows[j].ID
		}
		return rows[i].score > rows[j].score
	})
	return rows, nil
}

// preferUnwatched 将近期未观看的候选视频排到前列，数量不足时再用近期已看视频补齐。
func (s *Service) preferUnwatched(ctx context.Context, userID int64, rows []candidate, size int) ([]candidate, error) {
	ids := make([]int64, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	watched, err := s.history.RecentWatchedVideoIDs(ctx, userID, ids, time.Now().UTC().Add(-recentWatchWindow))
	if err != nil {
		return nil, err
	}
	fresh := make([]candidate, 0, len(rows))
	var recent []candidate
	for _, row := range rows {
		if watched[row.ID] {
			recent = append(recent, row)
		} else {
			fresh = append(fresh, row)
		}
	}
	if len(fresh) >= size {
		return fresh, nil
	}
	return append(fresh, recent...), nil
}

// diversify 控制推荐结果中每位作者优先最多展示两条，不足目标条数时再从余量补齐。
func diversify(rows []candidate, size int) []int64 {
	authors := make(map[int64]int)
	chosen := make([]int64, 0, size)
	var rest []int64
	for _, row := range rows {
		if authors[row.AuthorID] >= 2 {
			rest = append(rest, row.ID)
			continue
		}
		authors[row.AuthorID]++
		chosen = append(chosen, row.ID)
		if len(chosen) == size {
			return chosen
		}
	}
	return append(chosen, rest[:min(len(rest), size-len(chosen))]...)
}

// summaries 按给定顺序批量拉取并组装视频摘要切片。
func (s *Service) summaries(ctx context.Context, ids []int64) ([]video.Summary, error) {
	byID, err := s.videos.SummariesByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	items := make([]video.Summary, 0, len(ids))
	for _, id := range ids {
		if row, ok := byID[id]; ok {
			items = append(items, row)
		}
	}
	return items, nil
}
