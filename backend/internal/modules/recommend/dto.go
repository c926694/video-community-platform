package recommend

import (
	"time"

	"simple_bilibili/backend/internal/modules/video"
)

// rankingItem 表示排行榜响应中的单条视频排名项。
type rankingItem struct {
	Rank     int           `json:"rank"`      // 榜单名次（从 1 开始）
	HotScore float64       `json:"hot_score"` // 衰减计算后的当前热度值
	Video    video.Summary `json:"video"`     // 对应的视频摘要信息
}

// rankingsResponse 表示全站或分区热度排行榜接口响应。
type rankingsResponse struct {
	Items      []rankingItem `json:"items"`       // 排行榜条目列表
	CategoryID int32         `json:"category_id"` // 分区 ID（0 表示全站总榜）
	UpdatedAt  time.Time     `json:"updated_at"`  // 本次榜单展示时间
}

// feedResponse 表示首页个性化推荐信息流接口响应。
type feedResponse struct {
	Items    []video.Summary `json:"items"`     // 推荐视频摘要列表
	PageSize int             `json:"page_size"` // 请求的推荐条数
}
