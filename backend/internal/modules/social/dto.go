package social

import (
	"time"

	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
)

// FollowState 表示查看者与目标用户之间的单向/互关状态。
type FollowState struct {
	Following  bool `json:"is_following"`   // 查看者是否已关注目标用户
	FollowedBy bool `json:"is_followed_by"` // 目标用户是否关注了查看者
	Mutual     bool `json:"is_mutual"`      // 双方是否互相关注
}

// followResult 表示关注或取关操作返回的关系状态及双方实时计数。
type followResult struct {
	Following      bool  `json:"is_following"`    // 操作后的关注状态
	Mutual         bool  `json:"is_mutual"`       // 操作后的互关状态
	Followers      int64 `json:"follower_count"`  // 目标用户当前粉丝数
	FollowingCount int64 `json:"following_count"` // 当前操作者的关注总数
}

// followItem 表示关注列表或粉丝列表中的单个用户条目。
type followItem struct {
	User user.PublicProfile `json:"user"` // 用户公开资料
	FollowState
	FollowedAt time.Time `json:"followed_at"` // 建立关注的时间
}

// pageResult 表示带游标的通用分页列表响应。
type pageResult[T any] struct {
	Items      []T    `json:"items"`           // 当前页数据列表
	Total      *int64 `json:"total,omitempty"` // 总条数，关注流等不统计总数的接口省略
	PageSize   int    `json:"page_size"`       // 请求的每页条数
	NextCursor string `json:"next_cursor"`     // 下一页游标，无更多数据时为空
	HasMore    bool   `json:"has_more"`        // 是否存在下一页
}

// dynamicInput 表示发表图文动态的请求体参数。
type dynamicInput struct {
	Content   string   `json:"content"`    // 动态文本内容
	ImageURLs []string `json:"image_urls"` // 配图地址列表（最多 9 张）
}

// dynamicLikeResponse 表示动态点赞或取消点赞接口的响应。
type dynamicLikeResponse struct {
	Liked     bool  `json:"liked"`      // 变更后的最新点赞状态
	Delta     int   `json:"delta"`      // 本次操作实际产生的赞数净增量（-1/0/+1）
	LikeCount int64 `json:"like_count"` // 动态当前实时点赞总数
}

// videoCard 表示嵌入在视频投稿动态中的精简视频卡片。
type videoCard struct {
	ID          int64       `json:"id,string"`    // 视频主键 ID
	BVID        string      `json:"bv_id"`        // 视频 BV 编号
	Title       string      `json:"title"`        // 视频标题
	Description string      `json:"description"`  // 视频简介
	CoverURL    string      `json:"cover_url"`    // 封面地址
	DurationSec int64       `json:"duration_sec"` // 总时长（秒）
	PublishedAt *time.Time  `json:"published_at"` // 发布时间
	Stat        video.Stats `json:"stat"`         // 视频统计数据
}

// DynamicItem 表示关注流与个人动态页中的单条动态响应。
type DynamicItem struct {
	ID        int64              `json:"id,string"`    // 动态主键 ID
	Type      uint8              `json:"dynamic_type"` // 动态类型（1 视频投稿，2 图文动态）
	Content   string             `json:"content"`      // 动态文案
	ImageURLs []string           `json:"image_urls"`   // 配图地址列表
	CreatedAt time.Time          `json:"created_at"`   // 发布时间
	Author    user.PublicSummary `json:"author"`       // 发布者资料摘要
	Video     *videoCard         `json:"video"`        // 关联视频卡片，图文动态为空
	LikeCount int64              `json:"like_count"`   // 动态实时点赞总数
	Liked     bool               `json:"liked"`        // 当前登录用户是否已点赞
}

// toVideoCard 将视频摘要 DTO 转换为动态卡片内嵌视频视图。
func toVideoCard(s video.Summary) *videoCard {
	return &videoCard{
		ID:          s.ID,
		BVID:        s.BVID,
		Title:       s.Title,
		Description: s.Description,
		CoverURL:    s.CoverURL,
		DurationSec: s.DurationSec,
		PublishedAt: s.PublishedAt,
		Stat:        s.Stat,
	}
}
