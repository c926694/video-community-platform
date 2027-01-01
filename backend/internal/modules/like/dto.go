package like

// ToggleResult 表示一次点赞或取消点赞操作的结果。
type ToggleResult struct {
	// Liked 表示操作完成后的目标点赞状态。
	Liked bool `json:"liked"`
	// Delta 表示本次操作产生的真实计数变化（1、-1 或 0）。
	Delta int `json:"delta"`
	// LikeCount 表示该目标当前的实时点赞总数。
	LikeCount int64 `json:"like_count"`
}

// LikedTargetPage 表示用户近期点赞目标的分页查询结果。
type LikedTargetPage struct {
	// TargetIDs 是按点赞时间倒序排列的当前页目标 ID 列表。
	TargetIDs []int64
	// Total 是用户该业务下的有效点赞总数（近似或精确值，用于分页展示）。
	Total int64
	// HasMore 表示是否还有下一页。
	HasMore bool
	// Page 是当前页码（从 1 开始）。
	Page int
	// PageSize 是每页条数。
	PageSize int
}
