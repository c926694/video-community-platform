package video

import (
	"time"

	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/pkg/pagination"
)

// Banner 表示接口返回的首页轮播图展示项。
type Banner struct {
	ID        int64  `json:"id,string"`  // 轮播图主键 ID
	Title     string `json:"title"`      // 轮播图标题
	ImageURL  string `json:"image_url"`  // 轮播图图片地址
	LinkURL   string `json:"link_url"`   // 点击跳转链接地址
	SortOrder int    `json:"sort_order"` // 展示排序权重
}

// Detail 表示对外提供的视频及作者昵称简要信息。
type Detail struct {
	ID             int64  // 视频主键 ID
	AuthorID       int64  // 作者用户 ID
	AuthorNickname string // 作者昵称
	Title          string // 视频标题
}

// categoryListing 表示启用分区列表接口返回的分区条目。
type categoryListing struct {
	Category      // 分区基础编号与名称
	SortOrder int `db:"sort_order" json:"sort_order"` // 分区展示排序权重
}

// partInput 表示投稿或编辑接口中单个分 P 的入参结构。
type partInput struct {
	ID           int64  `json:"id,string"`             // 已有分 P 主键 ID（编辑保留分 P 时传）
	PartID       int64  `json:"part_id,string"`        // 兼容旧前端字段名的已有分 P 主键 ID
	UploadTaskID int64  `json:"upload_task_id,string"` // 新增分 P 对应的已完成上传任务 ID
	Title        string `json:"title"`                 // 分 P 标题
}

// draftInput 表示创建或编辑视频稿件接口的 JSON 请求体。
type draftInput struct {
	UploadTaskID       *int64       `json:"upload_task_id,string"` // 单 P 快捷投稿上传任务 ID
	Title              *string      `json:"title"`                 // 稿件标题
	Description        *string      `json:"description"`           // 稿件简介
	CategoryID         *int32       `json:"category_id"`           // 所属分区 ID
	CoverURL           *string      `json:"cover_url"`             // 封面图片地址
	Tags               *[]string    `json:"tags"`                  // 稿件标签名称列表
	Parts              *[]partInput `json:"parts"`                 // 分 P 编排列表
	ScheduledPublishAt *time.Time   `json:"scheduled_publish_at"`  // 预约发布时间
}

// publicationInput 表示更新稿件发布方式（预约、取消预约、立即发布）的请求体。
type publicationInput struct {
	Action string     `json:"action"`               // 操作类型（schedule / cancel / publish）
	At     *time.Time `json:"scheduled_publish_at"` // 预约发布时间（仅 schedule 时传）
}

// publicationEvent 表示投递到延迟队列的定时发布事件载荷。
type publicationEvent struct {
	VideoID int64     `json:"video_id,string"`      // 待发布的视频主键 ID
	At      time.Time `json:"scheduled_publish_at"` // 预期生效的预约发布时间
}

// listFilter 封装视频列表、个人稿件列表与搜索接口的查询条件。
type listFilter struct {
	CategoryID int32                   // 分区过滤 ID（0 表示不限分区）
	AuthorID   int64                   // 作者过滤 ID（0 表示不限作者）
	Status     *uint8                  // 个人稿件状态过滤（为空表示排除已下架的全部状态）
	Mine       bool                    // 是否为作者本人管理列表查询
	Keyword    string                  // 标题搜索关键词
	Sort       string                  // 排序维度（latest / play / danmaku / hot）
	Size       int                     // 单页条目数
	Cursor     *pagination.VideoCursor // 游标分页起点
}

// scope 返回当前查询对应的游标作用域（个人管理或公开列表）。
func (f listFilter) scope() string {
	if f.Mine {
		return pagination.Mine
	}
	return pagination.Public
}

// videoItem 表示视频列表与搜索接口返回的单条视频卡片结构。
type videoItem struct {
	ID                 int64               `json:"id,string"`                      // 视频主键 ID
	BVID               string              `json:"bv_id"`                          // 公开 BV 编号
	Title              string              `json:"title"`                          // 稿件标题
	Description        string              `json:"description"`                    // 稿件简介
	CoverURL           string              `json:"cover_url"`                      // 封面原图地址
	CoverThumbURL      string              `json:"cover_thumb_url"`                // 封面缩略图地址
	DurationSec        int64               `json:"duration_sec"`                   // 总时长（秒）
	Status             uint8               `json:"status"`                         // 稿件状态
	PublishedAt        *time.Time          `json:"published_at"`                   // 发布时间
	ScheduledPublishAt *time.Time          `json:"scheduled_publish_at,omitempty"` // 预约发布时间
	CreatedAt          time.Time           `json:"created_at"`                     // 创建时间
	Category           *Category           `json:"category"`                       // 所属分区信息
	Author             *user.PublicSummary `json:"author"`                         // 作者简要信息
	Stat               statistic           `json:"stat"`                           // 视频互动统计
	Parts              *[]part             `json:"parts,omitempty"`                // 分 P 列表（管理列表附带）
	Tags               *[]string           `json:"tags,omitempty"`                 // 标签列表（管理列表附带）
}

// videoDetail 表示视频详情接口返回的完整稿件信息（含分 P 与标签）。
type videoDetail struct {
	videoItem          // 视频基础信息、作者、分区与统计
	Tags      []string `json:"tags"`  // 稿件标签名称列表
	Parts     []part   `json:"parts"` // 稿件全部分 P 播放信息
}

// videoPage 表示游标分页视频列表响应。
type videoPage struct {
	Items      []videoItem `json:"items"`       // 当前页视频卡片列表
	Total      int64       `json:"total"`       // 符合条件的视频总数
	PageSize   int         `json:"page_size"`   // 请求的每页条数
	NextCursor string      `json:"next_cursor"` // 下一页游标字符串
	HasMore    bool        `json:"has_more"`    // 是否存在下一页数据
}

// userPage 表示搜索结果中的用户分页块。
type userPage struct {
	Items []user.PublicProfile `json:"items"` // 匹配的公开用户列表
	Total int64                `json:"total"` // 匹配用户总数
}

// searchResult 表示综合搜索接口返回的稿件与用户聚合结果。
type searchResult struct {
	Videos videoPage `json:"videos"` // 匹配的视频分页结果
	Users  userPage  `json:"users"`  // 匹配的用户分页结果
}

// toVideoItem 将单条视频模型与已查出的作者、分区、统计及可选分 P/标签组装为响应结构。
func toVideoItem(row video, stat statistic, authors map[int64]user.PublicSummary, categoryMap map[int32]Category, withParts bool, partMap map[int64][]part, tags map[int64][]string) videoItem {
	item := videoItem{
		ID:                 row.ID,
		BVID:               row.BVID,
		Title:              row.Title,
		Description:        row.Description,
		CoverURL:           row.CoverURL,
		CoverThumbURL:      row.CoverThumbURL,
		DurationSec:        row.DurationSec,
		Status:             row.Status,
		PublishedAt:        row.PublishedAt,
		ScheduledPublishAt: row.ScheduledPublishAt,
		CreatedAt:          row.CreatedAt,
		Stat:               stat,
	}
	if withParts {
		parts := partMap[row.ID]
		if parts == nil {
			parts = []part{}
		}
		names := tags[row.ID]
		item.Parts, item.Tags = &parts, &names
	}
	if author, ok := authors[row.AuthorID]; ok {
		item.Author = &author
	}
	if row.CategoryID != nil {
		if cat, ok := categoryMap[*row.CategoryID]; ok {
			item.Category = &cat
		}
	}
	return item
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
