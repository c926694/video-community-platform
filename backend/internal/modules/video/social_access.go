package video

import "context"

// Stats 对外暴露视频统计结构别名，供集成测试与调用方读取统计字段。
type Stats = statistic

// NotificationVideo 表示站内通知卡片展示所需的精简视频元数据。
type NotificationVideo struct {
	ID       int64  `db:"id"`        // 视频主键 ID
	BVID     string `db:"bv_id"`     // 公开 BV 编号
	Title    string `db:"title"`     // 视频标题
	CoverURL string `db:"cover_url"` // 视频封面地址
}

// NotificationVideosByIDs 批量查询站内通知卡片所需的视频信息映射表。
func (s *Service) NotificationVideosByIDs(ctx context.Context, ids []int64) (map[int64]NotificationVideo, error) {
	rows, err := s.repo.NotificationVideosByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	result := make(map[int64]NotificationVideo, len(rows))
	for _, row := range rows {
		result[row.ID] = row
	}
	return result, nil
}
