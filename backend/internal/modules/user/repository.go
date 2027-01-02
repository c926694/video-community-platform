package user

import (
	"context"
	"fmt"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

const (
	userProfileColumns = "id, username, nickname, email, phone, avatar_url, bio, coin_balance, follower_count, following_count, status, created_at"
	userPublicColumns  = "id, username, nickname, avatar_url, bio, follower_count, following_count, created_at"
	userSocialColumns  = "id, following_count, follower_count, status"
)

// Repository 定义用户模块对 MySQL user 与 user_checkin 表的全部单表数据存取接口。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// CheckRegistrationConflicts 检查注册提交的用户名、邮箱与手机号是否已存在冲突。
	CheckRegistrationConflicts(ctx context.Context, username string, email, phone *string) (registrationConflicts, error)
	// Insert 插入一条新用户账号记录。
	Insert(ctx context.Context, u User) error
	// FindLoginCandidates 按用户名、邮箱或手机号查询可能匹配的登录候选账号。
	FindLoginCandidates(ctx context.Context, login string) ([]User, error)
	// FindByID 按主键查询单个用户完整记录，不存在时返回 sql.ErrNoRows。
	FindByID(ctx context.Context, userID int64) (User, error)
	// FindByIDs 按主键批量查询用户公开字段记录。
	FindByIDs(ctx context.Context, ids []int64) ([]User, error)
	// UpdateProfile 更新指定用户的昵称、简介、头像、邮箱与手机号。
	UpdateProfile(ctx context.Context, userID int64, nickname, bio, avatarURL string, email, phone *string) error
	// CountAvatarRefs 统计引用指定头像地址的用户数量，用于安全清理旧头像对象。
	CountAvatarRefs(ctx context.Context, avatarURL string) (int64, error)
	// FindPasswordForUpdate 加排他行锁读取指定用户的当前密码哈希，不存在时返回 sql.ErrNoRows。
	FindPasswordForUpdate(ctx context.Context, userID int64) (string, error)
	// UpdatePassword 更新指定用户的密码哈希。
	UpdatePassword(ctx context.Context, userID int64, hash string) error
	// FindCoinBalance 查询当前事务可见的指定用户代币余额，不存在时返回 sql.ErrNoRows。
	FindCoinBalance(ctx context.Context, userID int64) (int, error)
	// LockAccount 对指定用户主表记录加排他行锁，串行化投币限额校验与扣款。
	LockAccount(ctx context.Context, userID int64) error
	// AddCoins 按余额充足条件原子增减用户代币并递增版本号，返回是否更新成功。
	AddCoins(ctx context.Context, userID int64, delta int) (bool, error)
	// SearchActiveUsers 按模糊匹配模式分页搜索正常状态用户，返回列表与总数。
	SearchActiveUsers(ctx context.Context, pattern string, offset int64, limit int) ([]User, int64, error)
	// FindSocialAccount 查询单个用户的社交计数与账号状态，不存在时返回 sql.ErrNoRows。
	FindSocialAccount(ctx context.Context, id int64) (SocialAccount, error)
	// FindSocialAccountsByIDs 批量查询一组用户的社交计数与账号状态。
	FindSocialAccountsByIDs(ctx context.Context, ids []int64) ([]SocialAccount, error)
	// UpdateFollowCounts 按用户 ID 升序同步增减关注方关注数与被关注方粉丝数，避免互关死锁。
	UpdateFollowCounts(ctx context.Context, source, target int64, delta int) error
	// InsertCheckin 幂等插入用户某日签到记录，返回是否为当天首次签到。
	InsertCheckin(ctx context.Context, id, userID int64, date string) (bool, error)
	// FindCheckinDays 查询用户在指定日期区间内已签到的自然日编号列表（1~31）。
	FindCheckinDays(ctx context.Context, userID int64, start, end string) ([]int, error)
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的用户模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// CheckRegistrationConflicts 检查注册提交的用户名、邮箱与手机号是否已存在冲突。
func (r *sqlRepository) CheckRegistrationConflicts(ctx context.Context, username string, email, phone *string) (registrationConflicts, error) {
	const query = `SELECT EXISTS(SELECT 1 FROM user WHERE username = ?),
		EXISTS(SELECT 1 FROM user WHERE email = ?),
		EXISTS(SELECT 1 FROM user WHERE phone = ?)`
	var result registrationConflicts
	err := r.db.QueryRowxContext(ctx, query, username, email, phone).Scan(&result.username, &result.email, &result.phone)
	if err != nil {
		return registrationConflicts{}, fmt.Errorf("检查注册信息唯一性: %w", err)
	}
	return result, nil
}

// Insert 插入一条新用户账号记录。
func (r *sqlRepository) Insert(ctx context.Context, u User) error {
	const query = `INSERT INTO user
		(id, username, nickname, email, phone, avatar_url, password_hash, coin_balance, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query,
		u.ID, u.Username, u.Nickname, u.Email, u.Phone, u.AvatarURL, u.PasswordHash, u.CoinBalance, u.Status, u.CreatedAt)
	return err
}

// FindLoginCandidates 按用户名、邮箱或手机号查询可能匹配的登录候选账号。
func (r *sqlRepository) FindLoginCandidates(ctx context.Context, login string) ([]User, error) {
	const query = `SELECT ` + userProfileColumns + `, password_hash
		FROM user WHERE username = ? OR email = ? OR phone = ?
		ORDER BY CASE WHEN username = ? THEN 0 WHEN email = ? THEN 1 ELSE 2 END`
	var rows []User
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, query, login, login, login, login, login); err != nil {
		return nil, fmt.Errorf("按登录账号读取用户: %w", err)
	}
	return rows, nil
}

// FindByID 按主键查询单个用户完整记录，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindByID(ctx context.Context, userID int64) (User, error) {
	var row User
	query := "SELECT " + userProfileColumns + " FROM user WHERE id = ?"
	if err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, query, userID); err != nil {
		return User{}, fmt.Errorf("读取用户资料: %w", err)
	}
	return row, nil
}

// FindByIDs 按主键批量查询用户公开字段记录。
func (r *sqlRepository) FindByIDs(ctx context.Context, ids []int64) ([]User, error) {
	rows := make([]User, 0, len(ids))
	if len(ids) == 0 {
		return rows, nil
	}
	query, args, err := sqlx.In("SELECT "+userPublicColumns+" FROM user WHERE id IN (?)", ids)
	if err != nil {
		return nil, fmt.Errorf("构造用户批量查询: %w", err)
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("批量查询用户资料: %w", err)
	}
	return rows, nil
}

// UpdateProfile 更新指定用户的昵称、简介、头像、邮箱与手机号。
func (r *sqlRepository) UpdateProfile(ctx context.Context, userID int64, nickname, bio, avatarURL string, email, phone *string) error {
	const query = "UPDATE user SET nickname = ?, bio = ?, avatar_url = ?, email = ?, phone = ? WHERE id = ?"
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query, nickname, bio, avatarURL, email, phone, userID)
	return err
}

// CountAvatarRefs 统计引用指定头像地址的用户数量，用于安全清理旧头像对象。
func (r *sqlRepository) CountAvatarRefs(ctx context.Context, avatarURL string) (int64, error) {
	var count int64
	if err := r.db.GetContext(ctx, &count, "SELECT COUNT(*) FROM user WHERE avatar_url = ?", avatarURL); err != nil {
		return 0, fmt.Errorf("统计头像引用数: %w", err)
	}
	return count, nil
}

// FindPasswordForUpdate 加排他行锁读取指定用户的当前密码哈希，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindPasswordForUpdate(ctx context.Context, userID int64) (string, error) {
	var hash string
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &hash, "SELECT password_hash FROM user WHERE id = ? FOR UPDATE", userID)
	if err != nil {
		return "", fmt.Errorf("读取待修改的密码哈希: %w", err)
	}
	return hash, nil
}

// UpdatePassword 更新指定用户的密码哈希。
func (r *sqlRepository) UpdatePassword(ctx context.Context, userID int64, hash string) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE user SET password_hash = ? WHERE id = ?", hash, userID)
	if err != nil {
		return fmt.Errorf("更新密码哈希: %w", err)
	}
	return nil
}

// FindCoinBalance 查询当前事务可见的指定用户代币余额，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindCoinBalance(ctx context.Context, userID int64) (int, error) {
	var balance int
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &balance, "SELECT coin_balance FROM user WHERE id = ?", userID)
	return balance, err
}

// LockAccount 对指定用户主表记录加排他行锁，串行化投币限额校验与扣款。
func (r *sqlRepository) LockAccount(ctx context.Context, userID int64) error {
	var id int64
	return sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &id, "SELECT id FROM user WHERE id = ? FOR UPDATE", userID)
}

// AddCoins 按余额充足条件原子增减用户代币并递增版本号，返回是否更新成功。
func (r *sqlRepository) AddCoins(ctx context.Context, userID int64, delta int) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"UPDATE user SET coin_balance = coin_balance + ?, version = version + 1 WHERE id = ? AND coin_balance >= ?",
		delta, userID, max(0, -delta))
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// SearchActiveUsers 按模糊匹配模式分页搜索正常状态用户，返回列表与总数。
func (r *sqlRepository) SearchActiveUsers(ctx context.Context, pattern string, offset int64, limit int) ([]User, int64, error) {
	const where = " FROM user WHERE status = ? AND (nickname LIKE ? ESCAPE '!' OR username LIKE ? ESCAPE '!')"
	var total int64
	if err := r.db.GetContext(ctx, &total, "SELECT COUNT(*)"+where, statusActive, pattern, pattern); err != nil {
		return nil, 0, fmt.Errorf("统计匹配用户: %w", err)
	}
	rows := []User{}
	if err := r.db.SelectContext(ctx, &rows, "SELECT "+userPublicColumns+where+" ORDER BY id DESC LIMIT ? OFFSET ?",
		statusActive, pattern, pattern, limit, offset); err != nil {
		return nil, 0, fmt.Errorf("搜索用户: %w", err)
	}
	return rows, total, nil
}

// FindSocialAccount 查询单个用户的社交计数与账号状态，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindSocialAccount(ctx context.Context, id int64) (SocialAccount, error) {
	var row SocialAccount
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+userSocialColumns+" FROM user WHERE id = ?", id)
	return row, err
}

// FindSocialAccountsByIDs 批量查询一组用户的社交计数与账号状态。
func (r *sqlRepository) FindSocialAccountsByIDs(ctx context.Context, ids []int64) ([]SocialAccount, error) {
	rows := make([]SocialAccount, 0, len(ids))
	for start := 0; start < len(ids); start += 500 {
		query, args, err := sqlx.In("SELECT "+userSocialColumns+" FROM user WHERE id IN (?)", ids[start:min(start+500, len(ids))])
		if err != nil {
			return nil, err
		}
		var batch []SocialAccount
		if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &batch, r.db.Rebind(query), args...); err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
	}
	return rows, nil
}

// UpdateFollowCounts 按用户 ID 升序同步增减关注方关注数与被关注方粉丝数，避免互关死锁。
func (r *sqlRepository) UpdateFollowCounts(ctx context.Context, source, target int64, delta int) error {
	conn := tx.Executor(ctx, r.db)
	const following = "UPDATE user SET following_count = GREATEST(following_count + ?, 0) WHERE id = ?"
	const followers = "UPDATE user SET follower_count = GREATEST(follower_count + ?, 0) WHERE id = ?"
	first, second := following, followers
	if source > target {
		first, second = followers, following
	}
	// 互相关注的两个请求按相同的用户 ID 顺序更新。
	if _, err := conn.ExecContext(ctx, first, delta, min(source, target)); err != nil {
		return err
	}
	_, err := conn.ExecContext(ctx, second, delta, max(source, target))
	return err
}

// InsertCheckin 幂等插入用户某日签到记录，返回是否为当天首次签到。
func (r *sqlRepository) InsertCheckin(ctx context.Context, id, userID int64, date string) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"INSERT IGNORE INTO user_checkin (id,user_id,checkin_date,reward_coins) VALUES (?,?,?,1)", id, userID, date)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// FindCheckinDays 查询用户在指定日期区间内已签到的自然日编号列表（1~31）。
func (r *sqlRepository) FindCheckinDays(ctx context.Context, userID int64, start, end string) ([]int, error) {
	var days []int
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &days, `SELECT DAY(checkin_date) FROM user_checkin
		WHERE user_id = ? AND checkin_date >= ? AND checkin_date < ?`, userID, start, end)
	return days, err
}
