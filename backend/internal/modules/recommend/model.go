package recommend

// videoInfo 描述推荐召回与打分所需的最小视频元数据。
type videoInfo struct {
	ID         int64  `db:"id"`          // 视频主键 ID
	AuthorID   int64  `db:"author_id"`   // 投稿作者用户 ID
	CategoryID *int32 `db:"category_id"` // 所属分区 ID（可为空）
}

// rankedVideo 映射视频热度统计查询结果中的单条记录。
type rankedVideo struct {
	ID    int64   `db:"video_id"`  // 视频主键 ID
	Score float64 `db:"hot_score"` // 当前热度得分
}

// BannerRecord 映射 home_banner 表中的首页轮播图配置记录。
type BannerRecord struct {
	ID        int64  `db:"id"`         // 轮播图主键 ID
	Title     string `db:"title"`      // 轮播图标题
	ImageURL  string `db:"image_url"`  // 轮播图图片地址
	LinkURL   string `db:"link_url"`   // 点击跳转链接地址
	SortOrder int    `db:"sort_order"` // 展示排序权重（越小越靠前）
}

// interest 表示用户画像中的单个分区或标签兴趣权重。
type interest struct {
	ID     int64   // 分区 ID 或标签 ID
	Weight float64 // 归一化后的兴趣权重
}

// candidate 表示推荐排序阶段的单条候选视频及其综合得分。
type candidate struct {
	videoInfo         // 候选视频基础元数据
	score     float64 // 候选视频综合推荐得分
}
