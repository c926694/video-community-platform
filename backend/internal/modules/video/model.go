package video

import "time"

const (
	// statusDraft 表示草稿或已取消预约发布的稿件状态。
	statusDraft = 0
	// statusTranscoding 表示正在转码中的稿件状态。
	statusTranscoding = 1
	// statusReviewing 表示待审核状态。
	statusReviewing = 2
	// statusPublished 表示已公开发布的稿件状态。
	statusPublished = 3
	// statusFailed 表示存在分 P 转码失败的稿件状态。
	statusFailed = 4
	// statusWithdrawn 表示已下架/撤回的稿件状态。
	statusWithdrawn = 5
	// statusScheduled 表示已转码完成且等待定时发布的稿件状态。
	statusScheduled = 6

	// partWaiting 表示分 P 待投递或待领取转码的状态。
	partWaiting = 0
	// partRunning 表示分 P 正在执行转码的状态。
	partRunning = 1
	// partSucceeded 表示分 P 转码成功的状态。
	partSucceeded = 2
	// partFailed 表示分 P 转码失败的状态。
	partFailed = 3
)

// video 映射 video 表中的视频稿件主记录。
type video struct {
	ID                 int64      `db:"id"`                   // 视频主键 ID（Snowflake）
	BVID               string     `db:"bv_id"`                // 对外公开的 BV 编号
	AuthorID           int64      `db:"author_id"`            // 投稿作者用户 ID
	CategoryID         *int32     `db:"category_id"`          // 所属分区 ID（可为空）
	Title              string     `db:"title"`                // 稿件标题
	Description        string     `db:"description"`          // 稿件简介
	CoverURL           string     `db:"cover_url"`            // 封面原图公开访问地址
	CoverThumbURL      string     `db:"cover_thumb_url"`      // 封面缩略图公开访问地址
	DurationSec        int64      `db:"duration_sec"`         // 稿件总时长（秒）
	Status             uint8      `db:"status"`               // 稿件当前状态
	PublishedAt        *time.Time `db:"published_at"`         // 实际首次发布时间
	ScheduledPublishAt *time.Time `db:"scheduled_publish_at"` // 预约发布时间（空表示非预约）
	CreatedAt          time.Time  `db:"created_at"`           // 稿件创建时间
	rank               statistic  // 列表排序查询阶段附带的统计快照，用于生成稳定游标
}

// Category 表示视频分区基础信息（映射 category 表并复用于响应展示）。
type Category struct {
	ID   int32  `db:"id" json:"id"`     // 分区主键 ID
	Name string `db:"name" json:"name"` // 分区名称
}

// statistic 映射 video_stat 表中的视频累计互动统计记录。
type statistic struct {
	VideoID       int64   `db:"video_id" json:"-"`                    // 视频主键 ID
	PlayCount     int64   `db:"play_count" json:"play_count"`         // 累计播放次数
	DanmakuCount  int64   `db:"danmaku_count" json:"danmaku_count"`   // 累计弹幕条数
	LikeCount     int64   `db:"like_count" json:"like_count"`         // 累计点赞数
	CoinCount     int64   `db:"coin_count" json:"coin_count"`         // 累计投币数
	FavoriteCount int64   `db:"favorite_count" json:"favorite_count"` // 累计收藏数
	ShareCount    int64   `db:"share_count" json:"share_count"`       // 累计分享数
	CommentCount  int64   `db:"comment_count" json:"comment_count"`   // 累计评论数
	HotScore      float64 `db:"hot_score" json:"-"`                   // 衰减热度排序分
}

// part 映射 video_part 表中的单个视频分 P 记录。
type part struct {
	ID         int64      `db:"id" json:"id,string"`                      // 分 P 主键 ID
	VideoID    int64      `db:"video_id" json:"-"`                        // 所属视频主键 ID
	Index      int        `db:"part_index" json:"part_index"`             // 分 P 顺序号（从 1 开始）
	Title      string     `db:"title" json:"title"`                       // 分 P 标题
	Duration   int        `db:"duration_sec" json:"duration_sec"`         // 分 P 时长（秒）
	RawKey     string     `db:"raw_object_key" json:"-"`                  // 原始上传视频对象键
	HLSMaster  *string    `db:"hls_master_url" json:"hls_master_url"`     // 多码率主索引 m3u8 地址
	HLS1080    *string    `db:"hls_1080p_url" json:"hls_1080p_url"`       // 1080p 清晰度 m3u8 地址
	HLS720     *string    `db:"hls_720p_url" json:"hls_720p_url"`         // 720p 清晰度 m3u8 地址
	HLS480     *string    `db:"hls_480p_url" json:"hls_480p_url"`         // 480p 清晰度 m3u8 地址
	HLS360     *string    `db:"hls_360p_url" json:"hls_360p_url"`         // 360p 清晰度 m3u8 地址
	Status     uint8      `db:"transcode_status" json:"transcode_status"` // 分 P 转码状态
	JobID      int64      `db:"transcode_job_id" json:"-"`                // 当前有效转码任务标识
	Attempt    int        `db:"transcode_attempt" json:"-"`               // 当前转码重试次数
	DispatchAt *time.Time `db:"transcode_dispatch_at" json:"-"`           // 下次计划投递转码时间
	LeaseUntil *time.Time `db:"transcode_lease_until" json:"-"`           // 当前转码执行租约截止时间
}

// videoTagLink 映射 video_tag 表中的视频与标签关联行。
type videoTagLink struct {
	VideoID int64 `db:"video_id"` // 视频主键 ID
	TagID   int64 `db:"tag_id"`   // 标签主键 ID
}

// tagRow 映射 tag 表中的标签字典行。
type tagRow struct {
	ID   int64  `db:"id"`   // 标签主键 ID
	Name string `db:"name"` // 标签名称
}

// bloomCodeRow 表示重建布隆过滤器时扫描出的最小视频编号记录。
type bloomCodeRow struct {
	ID   int64  `db:"id"`    // 分页扫描游标 ID
	Code string `db:"bv_id"` // 待登记的公开 BV 编号
}

// BannerRecord 映射 home_banner 表中的首页轮播图配置记录。
type BannerRecord struct {
	ID        int64  `db:"id"`         // 轮播图主键 ID
	Title     string `db:"title"`      // 轮播图标题
	ImageURL  string `db:"image_url"`  // 轮播图图片地址
	LinkURL   string `db:"link_url"`   // 点击跳转链接地址
	SortOrder int    `db:"sort_order"` // 展示排序权重（越小越靠前）
}

// RecallMeta 描述推荐召回与打分所需的最小视频元数据。
type RecallMeta struct {
	ID         int64  `db:"id"`          // 视频主键 ID
	AuthorID   int64  `db:"author_id"`   // 投稿作者用户 ID
	CategoryID *int32 `db:"category_id"` // 所属分区 ID（可为空）
}

// rankedScoreRow 映射视频热度分批量查询的单条结果。
type rankedScoreRow struct {
	ID    int64   `db:"video_id"`  // 视频主键 ID
	Score float64 `db:"hot_score"` // 当前热度得分
}
