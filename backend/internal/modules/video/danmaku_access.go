package video

import (
	"context"
	"database/sql"
	"errors"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// PublishedPart 表示弹幕与播放进度接口所需的已发布分 P 基础信息。
type PublishedPart struct {
	VideoID     int64  // 所属视频主键 ID
	PartID      int64  // 分 P 主键 ID
	DurationSec int    // 分 P 时长（秒）
	PartIndex   int    // 分 P 顺序号
	Title       string // 分 P 标题
}

// PublishedVideoID 按 BV 号校验视频已发布并返回其内部主键 ID。
func (s *Service) PublishedVideoID(ctx context.Context, bvid string) (int64, error) {
	row, err := s.PublishedVideo(ctx, bvid)
	return row.ID, err
}

// PublishedVideoPart 按 BV 号与分 P ID 校验已发布视频及分 P 存在性并返回分 P 信息。
func (s *Service) PublishedVideoPart(ctx context.Context, bvid string, partID int64) (PublishedPart, error) {
	videoID, err := s.PublishedVideoID(ctx, bvid)
	if err != nil {
		return PublishedPart{}, err
	}
	row, err := s.repo.PartByID(ctx, videoID, partID)
	if errors.Is(err, sql.ErrNoRows) {
		return PublishedPart{}, httptransport.ErrVideoPartNotFound
	}
	if err != nil {
		return PublishedPart{}, err
	}
	return PublishedPart{VideoID: videoID, PartID: row.ID, DurationSec: row.Duration, PartIndex: row.Index, Title: row.Title}, nil
}
