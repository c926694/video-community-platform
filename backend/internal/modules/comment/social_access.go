package comment

import "context"

// VideoIDsByCommentIDs 批量查询一组评论各自所属的视频 ID，供站内通知跳转解析使用。
func (s *Service) VideoIDsByCommentIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(ids))
	rows, err := s.repo.FindCommentVideos(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row.VideoID
	}
	return result, nil
}
