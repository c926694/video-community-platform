package user

import "time"

const (
	statusActive     = 1                       // 账号正常状态
	initialCoins     = 10                      // 新注册用户初始赠送代币数
	defaultAvatarURL = "/avatars/default.webp" // 默认用户头像路径
)

// User 对应 MySQL user 表的完整用户记录模型。
type User struct {
	ID             int64     `db:"id"`              // 用户主键 ID（Snowflake）
	Username       string    `db:"username"`        // 登录账号名
	Nickname       string    `db:"nickname"`        // 展示昵称
	Email          *string   `db:"email"`           // 绑定邮箱，未绑定时为空
	Phone          *string   `db:"phone"`           // 绑定手机号，未绑定时为空
	PasswordHash   string    `db:"password_hash"`   // bcrypt 密码哈希
	AvatarURL      string    `db:"avatar_url"`      // 头像访问地址
	Bio            string    `db:"bio"`             // 个人签名简介
	CoinBalance    int       `db:"coin_balance"`    // 当前可用代币余额
	FollowerCount  int       `db:"follower_count"`  // 粉丝总数
	FollowingCount int       `db:"following_count"` // 关注总数
	Status         uint8     `db:"status"`          // 账号状态（1 正常，2 封禁）
	CreatedAt      time.Time `db:"created_at"`      // 注册时间
}

// accessSession 表示当前请求携带的 Access Token 会话信息。
type accessSession struct {
	UserID    int64     // 登录用户主键 ID
	JTI       string    // Access Token 唯一标识
	ExpiresAt time.Time // Access Token 过期时间
}

// registrationConflicts 记录注册前检查出的账号、邮箱与手机号唯一性冲突。
type registrationConflicts struct {
	username bool // 用户名是否已被占用
	email    bool // 邮箱是否已被绑定
	phone    bool // 手机号是否已被绑定
}

// SocialAccount 对外暴露给社交模块的精简账号状态与关注计数摘要。
type SocialAccount struct {
	ID        int64 `db:"id"`              // 用户主键 ID
	Following int64 `db:"following_count"` // 关注总数
	Followers int64 `db:"follower_count"`  // 粉丝总数
	Status    uint8 `db:"status"`          // 账号状态（1 正常，2 封禁）
}
