package video

import (
	"context"
	"database/sql"
	"errors"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// CommentVideo 表示评论模块校验视频归属与发布状态所需的精简视频信息。
type CommentVideo struct {
	ID        int64 // 视频主键 ID
	AuthorID  int64 // 作者用户 ID
	Published bool  // 是否已公开发布
}

// CommentVideoByID 按视频主键查询评论模块所需的归属与发布状态，可选加排他行锁。
func (s *Service) CommentVideoByID(ctx context.Context, id int64, lock bool) (CommentVideo, error) {
	row, err := s.repo.ByID(ctx, id, lock)
	if errors.Is(err, sql.ErrNoRows) {
		return CommentVideo{}, httptransport.ErrVideoNotFound
	}
	if err != nil {
		return CommentVideo{}, err
	}
	return CommentVideo{ID: row.ID, AuthorID: row.AuthorID, Published: row.Status == statusPublished}, nil
}
