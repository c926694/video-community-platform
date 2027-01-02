package upload

import (
	"context"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// GetCompletedTasks 批量校验并查询指定用户已完成的视频上传任务，供视频投稿模块关联分 P。
func (s *Service) GetCompletedTasks(ctx context.Context, userID int64, ids []int64) (map[int64]CompletedTask, error) {
	result := make(map[int64]CompletedTask, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	rows, err := s.repo.FindByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.UserID != userID {
			return nil, httptransport.ErrForbidden
		}
		if row.Status != statusCompleted {
			return nil, httptransport.ErrInvalidUploadState
		}
		result[row.ID] = toCompletedTask(row)
	}
	for _, id := range ids {
		if _, ok := result[id]; !ok {
			return nil, httptransport.ErrUploadNotFound
		}
	}
	return result, nil
}
