package user

import (
	"context"

	"simple_bilibili/backend/internal/pkg/search"
)

// PublicSummariesByIDs 批量查询一组用户的精简公开摘要，供视频、评论与动态模块组装作者卡片。
func (s *Service) PublicSummariesByIDs(ctx context.Context, ids []int64) (map[int64]PublicSummary, error) {
	result := make(map[int64]PublicSummary, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	rows, err := s.repo.FindByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = toPublicSummary(row)
	}
	return result, nil
}

// SearchPublicUsers 按关键词模糊搜索正常状态用户并返回公开资料分页结果。
func (s *Service) SearchPublicUsers(ctx context.Context, keyword string, offset int64, limit int) ([]PublicProfile, int64, error) {
	rows, total, err := s.repo.SearchActiveUsers(ctx, search.ContainsPattern(keyword), offset, limit)
	if err != nil {
		return nil, 0, err
	}
	items := make([]PublicProfile, 0, len(rows))
	for _, row := range rows {
		items = append(items, toPublicProfileResponse(row))
	}
	return items, total, nil
}
