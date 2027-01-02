package interaction

import (
	"strconv"
	"time"

	"simple_bilibili/backend/internal/modules/video"
)

// stateResponse 表示登录用户查看单个视频时的个人互动状态与断点续播进度响应。
type stateResponse struct {
	Liked     bool           `json:"liked"`               // 是否已点赞
	CoinCount int            `json:"coin_count"`          // 已投币数（0~2）
	Favorited bool           `json:"favorited"`           // 是否已收藏至任意收藏夹
	FolderIDs []string       `json:"favorite_folder_ids"` // 已收藏该视频的收藏夹 ID 列表
	Balance   int            `json:"coin_balance"`        // 当前用户可用硬币余额
	Progress  *watchProgress `json:"watch_progress"`      // 最近观看进度，无记录时为空
}

// watchProgress 表示用户对单个视频最近一次观看的分 P 与秒级进度。
type watchProgress struct {
	PartID    int64     `json:"part_id,string"` // 最后观看的分 P ID
	PartIndex int       `json:"part_index"`     // 最后观看的分 P 序号（从 1 开始）
	Progress  int       `json:"progress_sec"`   // 观看进度，单位：秒
	WatchedAt time.Time `json:"watched_at"`     // 最近观看时间
}

// likeResponse 表示视频点赞或取消点赞接口的响应。
type likeResponse struct {
	Liked bool `json:"liked"` // 变更后的最新点赞状态
	Delta int  `json:"delta"` // 本次操作实际产生的赞数净增量（-1/0/+1）
}

// coinResponse 表示单次投币成功或幂等重放时的回执。
type coinResponse struct {
	CoinCount  int `json:"coin_count"`   // 投币后对该视频的累计投币数
	AddedCoins int `json:"added_coins"`  // 本次实际新增的投币数
	Balance    int `json:"coin_balance"` // 扣款后用户剩余硬币余额
}

// tripleResponse 表示一键三连编排结果的响应（允许投币部分跳过或点赞部分降级）。
type tripleResponse struct {
	coinResponse
	Liked             bool     `json:"liked"`               // 三连后点赞状态
	LikeDelta         int      `json:"like_delta"`          // 本次三连实际产生的点赞增量
	CoinSkippedReason string   `json:"coin_skipped_reason"` // 投币被跳过的原因（self_video / insufficient_coins）
	Favorited         bool     `json:"favorited"`           // 三连后收藏状态
	FavoriteDelta     int      `json:"favorite_delta"`      // 本次三连实际产生的收藏增量
	FolderIDs         []string `json:"favorite_folder_ids"` // 当前收藏该视频的收藏夹 ID 列表
}

// favoriteResponse 表示设置视频收藏夹后的响应。
type favoriteResponse struct {
	Favorited bool     `json:"favorited"`           // 当前是否处于已收藏状态
	FolderIDs []string `json:"favorite_folder_ids"` // 生效后的收藏夹 ID 列表
	Delta     int      `json:"delta"`               // 对视频收藏人数产生的净变化（-1/0/+1）
}

// countedResponse 表示播放或分享计数上报接口的去重计入结果。
type countedResponse struct {
	Counted bool `json:"counted"` // 本次上报是否计入有效计数
}

// folderInput 表示创建或编辑收藏夹的请求参数。
type folderInput struct {
	Title    string `json:"title"`     // 收藏夹名称
	IsPublic bool   `json:"is_public"` // 是否对外公开
}

// coinInput 表示投币接口的请求体参数。
type coinInput struct {
	Count     int    `json:"count" binding:"oneof=1 2"`            // 本次投币枚数（1 或 2）
	RequestID string `json:"request_id" binding:"required,max=64"` // 幂等请求标识
}

// tripleInput 表示一键三连接口的请求体参数。
type tripleInput struct {
	RequestID string `json:"request_id" binding:"required,max=64"` // 幂等请求标识
}

// page 表示标准页码分页参数。
type page struct {
	Page     int `json:"page"`      // 当前页码（从 1 开始）
	PageSize int `json:"page_size"` // 每页条数
}

// bounds 根据总条数计算当前页在切片中的安全起止下标。
func (p page) bounds(total int) (int, int) {
	start := min(total, (p.Page-1)*p.PageSize)
	return start, min(total, start+p.PageSize)
}

// folderVideos 表示单个收藏夹及其视频列表的分页响应。
type folderVideos struct {
	Folder Folder          `json:"folder"` // 收藏夹元信息
	Items  []video.Summary `json:"items"`  // 当前页可见视频摘要列表
	Total  int             `json:"total"`  // 收藏夹内可见视频总数
	page
}

// likedVideosPage 表示当前用户“我赞过的视频”分页响应。
type likedVideosPage struct {
	Items   []video.Summary `json:"items"`    // 按最近点赞时间倒序排列的视频摘要列表
	Total   int64           `json:"total"`    // 用户赞过的视频总数
	HasMore bool            `json:"has_more"` // 是否还有下一页
	page
}

// progressResponse 表示上报观看进度接口的响应。
type progressResponse struct {
	VideoID   int64     `json:"video_id,string"` // 视频 ID
	PartID    int64     `json:"part_id,string"`  // 分 P ID
	Progress  int       `json:"progress_sec"`    // 有效保存的观看进度，单位：秒
	WatchedAt time.Time `json:"watched_at"`      // 记录的观看时间
}

// historyItem 表示观看历史列表中的单条记录响应。
type historyItem struct {
	Video video.Summary `json:"video"` // 视频摘要信息
	watchProgress
	PartTitle string `json:"part_title"` // 最后观看的分 P 标题
}

// historyPage 表示用户观看历史分页列表响应。
type historyPage struct {
	Items []historyItem `json:"items"` // 当前页观看历史列表
	Total int           `json:"total"` // 符合条件的历史总条数
	page
}

// checkinResponse 表示每日签到面板状态、活跃日历与连续签到天数响应。
type checkinResponse struct {
	CheckedInToday bool   `json:"checked_in_today"`       // 今天是否已签到
	JustCheckedIn  bool   `json:"just_checked_in"`        // 本次访问是否刚触发签到
	Month          string `json:"month"`                  // 当前年月（YYYY-MM）
	MonthDays      int    `json:"month_days"`             // 当月自然日总数
	StreakDays     int    `json:"streak_days"`            // 当前连续签到天数（支持跨月）
	CheckedDates   []int  `json:"checked_dates"`          // 当月已签到的日期列表（1~31）
	CoinBalance    int    `json:"coin_balance"`           // 用户当前硬币余额
	RewardCoins    int    `json:"reward_coins,omitempty"` // 显式触发签到时本次奖励硬币数
}

// stringIDs 将 int64 ID 切片格式化为前端 JSON 使用的字符串切片。
func stringIDs(ids []int64) []string {
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		result = append(result, strconv.FormatInt(id, 10))
	}
	return result
}
