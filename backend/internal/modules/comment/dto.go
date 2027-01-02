package comment

import (
	"time"

	"simple_bilibili/backend/internal/modules/user"
)

// author 表示评论展示卡片中的作者简要信息。
type author struct {
	ID        int64  `json:"id,string"`  // 评论作者用户 ID
	Nickname  string `json:"nickname"`   // 作者展示昵称
	AvatarURL string `json:"avatar_url"` // 作者头像访问地址
	IsUP      bool   `json:"is_up"`      // 是否为当前视频 UP 主
}

// replyUser 表示楼中楼子回复所指向的被回复用户信息。
type replyUser struct {
	ID       int64  `json:"id,string"` // 被回复用户 ID
	Nickname string `json:"nickname"`  // 被回复用户昵称
}

// Item 表示对外返回的评论与回复展示对象。
type Item struct {
	ID             int64      `json:"id,string"`                 // 评论主键 ID
	VideoID        int64      `json:"video_id,string"`           // 所属视频 ID
	RootID         int64      `json:"root_id,string"`            // 所属根评论 ID
	ParentID       int64      `json:"parent_id,string"`          // 直接父评论 ID
	Content        string     `json:"content"`                   // 评论正文
	LikeCount      int        `json:"like_count"`                // 实时点赞数
	ReplyCount     int        `json:"reply_count"`               // 子回复总数
	IsPinned       bool       `json:"is_pinned"`                 // 是否被 UP 主置顶
	IsUPLiked      bool       `json:"is_up_liked"`               // 是否获 UP 主点赞
	MyReaction     uint8      `json:"my_reaction"`               // 当前查看者表态（0 无，1 点赞，2 点踩）
	CreatedAt      time.Time  `json:"created_at"`                // 发表时间
	Author         author     `json:"author"`                    // 评论作者信息
	ReplyToUser    *replyUser `json:"reply_to_user"`             // 被回复用户信息，直接回复根评论或根评论自身为空
	RepliesPreview *[]Item    `json:"replies_preview,omitempty"` // 根评论附带的前 3 条子回复预览
}

// pagination 表示评论列表的页码与每页条数参数。
type pagination struct {
	Page     int `json:"page"`      // 当前页码（从 1 开始）
	PageSize int `json:"page_size"` // 每页条数
}

// offset 计算当前分页在 SQL 查询中的偏移量。
func (p pagination) offset() int64 { return int64(p.Page-1) * int64(p.PageSize) }

// replyList 表示单条根评论下的子回复分页响应。
type replyList struct {
	Items []Item `json:"items"` // 当前页评论列表
	Total int64  `json:"total"` // 符合条件的总条数
	pagination
}

// rootList 表示视频根评论分页响应，额外包含全区有效评论总数。
type rootList struct {
	replyList
	TotalAll int64 `json:"total_all"` // 当前视频下全部有效根评论与子回复总条数
}

// reactionResponse 表示评论点赞/点踩/取消表态后的最新状态响应。
type reactionResponse struct {
	MyReaction uint8 `json:"my_reaction"` // 最新个人表态（0 无，1 点赞，2 点踩）
	LikeCount  int   `json:"like_count"`  // 最新实时点赞数
	IsUPLiked  bool  `json:"is_up_liked"` // 最新 UP 主点赞标记
}

// toCommentItem 将评论数据库模型与作者、实时点赞及个人表态组装为对外响应 DTO。
func toCommentItem(r row, creator user.PublicSummary, recipient *user.PublicSummary, upID int64, likeCount int, myReaction uint8) Item {
	item := Item{
		ID:         r.ID,
		VideoID:    r.VideoID,
		RootID:     r.RootID,
		ParentID:   r.ParentID,
		Content:    r.Content,
		LikeCount:  likeCount,
		ReplyCount: r.ReplyCount,
		IsPinned:   r.IsPinned,
		IsUPLiked:  r.IsUPLiked,
		MyReaction: myReaction,
		CreatedAt:  r.CreatedAt,
		Author: author{
			ID:        creator.ID,
			Nickname:  creator.Nickname,
			AvatarURL: creator.AvatarURL,
			IsUP:      creator.ID == upID,
		},
	}
	if recipient != nil {
		item.ReplyToUser = &replyUser{
			ID:       recipient.ID,
			Nickname: recipient.Nickname,
		}
	}
	return item
}
