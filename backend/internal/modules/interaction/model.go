package interaction

import "time"

// interactionRow 对应 MySQL video_interaction 表的用户视频互动汇总记录模型。
type interactionRow struct {
	Liked     bool `db:"liked"`      // 历史点赞状态标记（现已迁移至 like 模块）
	CoinCount int  `db:"coin_count"` // 当前用户对该视频的累计投币数（0~2）
}

// ledgerRow 对应 MySQL coin_ledger 表的投币扣款流水记录模型。
type ledgerRow struct {
	VideoID      int64 `db:"video_id"`      // 投币目标视频 ID
	CoinCount    int   `db:"coin_count"`    // 本次扣除的硬币数（1 或 2）
	BalanceAfter int   `db:"balance_after"` // 扣款后的用户硬币余额
}

// Folder 对应 MySQL favorite_folder 表的用户收藏夹记录模型。
type Folder struct {
	ID        int64     `db:"id" json:"id,string"`           // 收藏夹主键 ID（Snowflake）
	UserID    int64     `db:"user_id" json:"user_id,string"` // 所属用户 ID，逻辑外键关联 user 表
	Title     string    `db:"title" json:"title"`            // 收藏夹标题
	IsDefault bool      `db:"is_default" json:"is_default"`  // 是否为默认收藏夹
	IsPublic  bool      `db:"is_public" json:"is_public"`    // 是否公开可见
	ItemCount int       `db:"item_count" json:"item_count"`  // 收藏夹内视频数量
	CreatedAt time.Time `db:"created_at" json:"created_at"`  // 创建时间
}
