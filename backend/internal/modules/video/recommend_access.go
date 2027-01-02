package video

import "context"

// Banners 查询当前生效时段内的首页轮播图配置列表。
func (s *Service) Banners(ctx context.Context) ([]Banner, error) {
	rows, err := s.repo.ListActiveBanners(ctx)
	if err != nil {
		return nil, err
	}
	return toBanners(rows), nil
}

// RecallVideosByIDs 批量查询候选视频的作者与分区元数据，供推荐召回与打分使用。
func (s *Service) RecallVideosByIDs(ctx context.Context, ids []int64, publishedOnly bool) (map[int64]RecallMeta, error) {
	return s.repo.RecallMetaByIDs(ctx, ids, publishedOnly)
}

// TagIDsByVideoIDs 批量查询候选视频关联的标签 ID 列表，供推荐召回与画像累加使用。
func (s *Service) TagIDsByVideoIDs(ctx context.Context, ids []int64) (map[int64][]int64, error) {
	return s.repo.TagIDsByVideoIDs(ctx, ids)
}

// RecentVideoIDsByTags 按标签列表倒序召回近期视频 ID，供推荐多路召回使用。
func (s *Service) RecentVideoIDsByTags(ctx context.Context, tagIDs []int64, limit int) ([]int64, error) {
	return s.repo.RecentVideoIDsByTags(ctx, tagIDs, limit)
}

// LatestPublishedIDs 按分区或作者条件倒序召回最新已发布视频 ID，供推荐兜底召回使用。
func (s *Service) LatestPublishedIDs(ctx context.Context, categoryID int32, authorID int64, limit int) ([]int64, error) {
	return s.repo.LatestPublishedIDs(ctx, categoryID, authorID, limit)
}

// HotScoresByVideoIDs 批量查询候选视频的当前热度排序分，供推荐打分使用。
func (s *Service) HotScoresByVideoIDs(ctx context.Context, ids []int64) (map[int64]float64, error) {
	return s.repo.HotScoresByVideoIDs(ctx, ids)
}
