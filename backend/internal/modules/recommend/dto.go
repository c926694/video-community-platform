package recommend

import (
	"time"

	"simple_bilibili/backend/internal/modules/video"
)

// Banner 表示接口返回的首页轮播图展示项。
type Banner struct {
	ID        int64  `json:"id,string"`  // 轮播图主键 ID
	Title     string `json:"title"`      // 轮播图标题
	ImageURL  string `json:"image_url"`  // 轮播图图片地址
	LinkURL   string `json:"link_url"`   // 点击跳转链接地址
	SortOrder int    `json:"sort_order"` // 展示排序权重
}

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

// toBanners 将数据库轮播图记录列表转换为接口响应结构列表。
func toBanners(rows []BannerRecord) []Banner {
	items := make([]Banner, 0, len(rows))
	for _, row := range rows {
		items = append(items, Banner{
			ID:        row.ID,
			Title:     row.Title,
			ImageURL:  row.ImageURL,
			LinkURL:   row.LinkURL,
			SortOrder: row.SortOrder,
		})
	}
	return items
}
