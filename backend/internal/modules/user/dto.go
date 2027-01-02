package user

import (
	"time"

	"simple_bilibili/backend/internal/pkg/jwt"
)

// registerInput 表示用户注册请求参数。
type registerInput struct {
	Username string  `json:"username"` // 登录用户名
	Password string  `json:"password"` // 原始登录密码
	Nickname string  `json:"nickname"` // 展示昵称，为空时默认使用用户名
	Email    *string `json:"email"`    // 绑定邮箱，可选
	Phone    *string `json:"phone"`    // 绑定手机号，可选
}

// loginInput 表示用户登录请求参数。
type loginInput struct {
	Account  string `json:"account"`  // 登录账号（用户名、邮箱或手机号）
	Password string `json:"password"` // 登录密码
}

// refreshInput 表示刷新或注销会话时提交的刷新凭证参数。
type refreshInput struct {
	RefreshToken string `json:"refresh_token"` // Refresh Token 字符串
}

// profileInput 表示修改个人资料请求参数。
type profileInput struct {
	Nickname  string  `json:"nickname"`   // 新展示昵称
	Bio       string  `json:"bio"`        // 个人简介
	AvatarURL string  `json:"avatar_url"` // 头像地址，为空时回退默认头像
	Email     *string `json:"email"`      // 绑定邮箱，可选
	Phone     *string `json:"phone"`      // 绑定手机号，可选
}

// passwordInput 表示修改登录密码请求参数。
type passwordInput struct {
	OldPassword string `json:"old_password"` // 原登录密码
	NewPassword string `json:"new_password"` // 新登录密码
}

// profileResponse 表示当前登录用户的完整个人资料响应。
type profileResponse struct {
	ID             int64     `json:"id,string"`       // 用户主键 ID
	Username       string    `json:"username"`        // 登录用户名
	Nickname       string    `json:"nickname"`        // 展示昵称
	Email          *string   `json:"email"`           // 绑定邮箱
	Phone          *string   `json:"phone"`           // 绑定手机号
	AvatarURL      string    `json:"avatar_url"`      // 头像访问地址
	Bio            string    `json:"bio"`             // 个人简介
	CoinBalance    int       `json:"coin_balance"`    // 当前硬币余额
	FollowerCount  int       `json:"follower_count"`  // 粉丝数量
	FollowingCount int       `json:"following_count"` // 关注数量
	CreatedAt      time.Time `json:"created_at"`      // 注册时间
}

// publicProfileResponse 表示对外展示的用户公开主页资料响应。
type publicProfileResponse struct {
	ID             int64     `json:"id,string"`       // 用户主键 ID
	Nickname       string    `json:"nickname"`        // 展示昵称
	AvatarURL      string    `json:"avatar_url"`      // 头像访问地址
	Bio            string    `json:"bio"`             // 个人简介
	FollowerCount  int       `json:"follower_count"`  // 粉丝数量
	FollowingCount int       `json:"following_count"` // 关注数量
	CreatedAt      time.Time `json:"created_at"`      // 注册时间
}

// PublicProfile 对外暴露给其他业务模块使用的用户公开资料类型别名。
type PublicProfile = publicProfileResponse

// PublicSummary 对外暴露给视频、评论、动态模块组装作者卡片的精简摘要。
type PublicSummary struct {
	ID        int64  `json:"id,string"`  // 用户主键 ID
	Username  string `json:"username"`   // 登录用户名
	Nickname  string `json:"nickname"`   // 展示昵称
	AvatarURL string `json:"avatar_url"` // 头像访问地址
}

// tokenResponse 表示登录与刷新后下发的双 Token 响应。
type tokenResponse struct {
	AccessToken      string `json:"access_token"`       // 访问令牌
	RefreshToken     string `json:"refresh_token"`      // 刷新令牌
	AccessExpiresIn  int64  `json:"access_expires_in"`  // 访问令牌有效秒数
	RefreshExpiresIn int64  `json:"refresh_expires_in"` // 刷新令牌有效秒数
}

// authResponse 表示注册与登录成功后返回的双 Token、资料与签到标记。
type authResponse struct {
	tokenResponse
	User          profileResponse `json:"user"`                      // 当前登录用户资料
	JustCheckedIn *bool           `json:"just_checked_in,omitempty"` // 本次登录是否刚触发每日签到奖励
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

// toTokenResponse 将 JWT 双令牌对转换为对外响应结构。
func toTokenResponse(pair jwt.Pair) tokenResponse {
	return tokenResponse{
		AccessToken:      pair.Access.Value,
		RefreshToken:     pair.Refresh.Value,
		AccessExpiresIn:  pair.Access.ExpiresIn,
		RefreshExpiresIn: pair.Refresh.ExpiresIn,
	}
}

// toProfileResponse 将数据库 User 模型转换为本人资料响应 DTO。
func toProfileResponse(row User) profileResponse {
	return profileResponse{
		ID:             row.ID,
		Username:       row.Username,
		Nickname:       row.Nickname,
		Email:          row.Email,
		Phone:          row.Phone,
		AvatarURL:      row.AvatarURL,
		Bio:            row.Bio,
		CoinBalance:    row.CoinBalance,
		FollowerCount:  row.FollowerCount,
		FollowingCount: row.FollowingCount,
		CreatedAt:      row.CreatedAt,
	}
}

// toPublicProfileResponse 将数据库 User 模型转换为对外公开资料响应 DTO。
func toPublicProfileResponse(row User) publicProfileResponse {
	return publicProfileResponse{
		ID:             row.ID,
		Nickname:       row.Nickname,
		AvatarURL:      row.AvatarURL,
		Bio:            row.Bio,
		FollowerCount:  row.FollowerCount,
		FollowingCount: row.FollowingCount,
		CreatedAt:      row.CreatedAt,
	}
}

// toPublicSummary 将数据库 User 模型转换为轻量作者摘要 DTO。
func toPublicSummary(row User) PublicSummary {
	return PublicSummary{
		ID:        row.ID,
		Username:  row.Username,
		Nickname:  row.Nickname,
		AvatarURL: row.AvatarURL,
	}
}
