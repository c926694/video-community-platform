package user

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"golang.org/x/crypto/bcrypt"

	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/pkg/jwt"
	"simple_bilibili/backend/internal/pkg/media"
	"simple_bilibili/backend/internal/pkg/password"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Service 编排用户认证、会话管理、个人资料、硬币账户、每日签到及跨模块用户查询。
type Service struct {
	repo          Repository           // MySQL 用户与签到单表仓储接口
	sessions      SessionStore         // Redis 刷新会话与吊销黑名单存储接口
	checkinStore  CheckinStore         // Redis 月度签到 Bitmap 存储接口
	objects       *minio.Client        // 对象存储客户端，用于头像校验、转正与清理
	tokens        *jwt.Manager         // 双 Token 签发与解析管理器
	ids           *snowflake.Generator // 用户与签到主键 Snowflake 生成器
	logger        *slog.Logger         // 结构化日志器
	dailyCheckins dailyCheckins        // 进程内当日已签到用户快速命中集合
}

// NewService 创建用户模块业务服务实例。
func NewService(repo Repository, sessions SessionStore, checkinStore CheckinStore, objects *minio.Client, tokens *jwt.Manager, ids *snowflake.Generator, logger *slog.Logger) *Service {
	return &Service{
		repo:         repo,
		sessions:     sessions,
		checkinStore: checkinStore,
		objects:      objects,
		tokens:       tokens,
		ids:          ids,
		logger:       logger,
	}
}

// NicknamesByIDs 批量查询一组用户的展示昵称映射。
func (s *Service) NicknamesByIDs(ctx context.Context, ids []int64) (map[int64]string, error) {
	rows, err := s.repo.FindByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	nicknames := make(map[int64]string, len(rows))
	for _, row := range rows {
		nicknames[row.ID] = row.Nickname
	}
	return nicknames, nil
}

// Register 注册新用户账号、初始化代币并签发首组登录会话凭证。
func (s *Service) Register(ctx context.Context, input registerInput) (authResponse, error) {
	// 1. 预检查用户名、邮箱与手机号是否已被占用。
	conflicts, err := s.repo.CheckRegistrationConflicts(ctx, input.Username, input.Email, input.Phone)
	if err != nil {
		return authResponse{}, err
	}
	switch {
	case conflicts.username:
		return authResponse{}, httptransport.ErrUsernameExists
	case conflicts.email:
		return authResponse{}, httptransport.ErrEmailExists
	case conflicts.phone:
		return authResponse{}, httptransport.ErrPhoneExists
	}

	// 2. 生成密码哈希并构造新用户模型。
	hash, err := password.Hash(input.Password)
	if err != nil {
		return authResponse{}, fmt.Errorf("生成注册密码哈希: %w", err)
	}
	newUser := User{
		ID:           s.ids.Next(),
		Username:     input.Username,
		Nickname:     input.Nickname,
		Email:        input.Email,
		Phone:        input.Phone,
		PasswordHash: hash,
		AvatarURL:    defaultAvatarURL,
		CoinBalance:  initialCoins,
		Status:       statusActive,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}

	// 3. 在事务内写入用户记录并建立初始刷新会话。
	var result authResponse
	err = s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		if err := s.repo.Insert(txCtx, newUser); err != nil {
			return mapDuplicateAccountError("创建用户", err)
		}
		// 刷新会话写入失败时回退用户创建。
		var err error
		result, err = s.startSession(txCtx, toProfileResponse(newUser))
		return err
	})
	if err != nil {
		return authResponse{}, err
	}
	return result, nil
}

// Login 校验账号密码与封禁状态并签发新的双令牌会话。
func (s *Service) Login(ctx context.Context, input loginInput) (authResponse, error) {
	// 1. 读取匹配用户名、邮箱或手机号的候选账号。
	accounts, err := s.repo.FindLoginCandidates(ctx, input.Account)
	if err != nil {
		return authResponse{}, err
	}

	// 2. 校验密码并排除已封禁账号（同一数字串可能同时命中用户名与手机号）。
	matched, err := matchLogin(accounts, input.Password)
	if err != nil {
		return authResponse{}, err
	}

	// 3. 签发新双令牌并写入刷新会话集合。
	return s.startSession(ctx, toProfileResponse(matched))
}

// Refresh 校验旧 Refresh Token 并原子轮换签发新双令牌。
func (s *Service) Refresh(ctx context.Context, value string) (tokenResponse, error) {
	// 1. 解析刷新令牌并签发新凭证对。
	claims, err := s.tokens.Parse(value, jwt.Refresh)
	if err != nil {
		return tokenResponse{}, httptransport.ErrInvalidRefresh
	}
	pair, err := s.tokens.Issue(claims.UserID)
	if err != nil {
		return tokenResponse{}, fmt.Errorf("签发轮换凭证: %w", err)
	}

	// 2. 原子替换旧刷新令牌，防止重放复用。
	rotated, err := s.sessions.SaveSession(ctx, claims.UserID, claims.ID, pair.Refresh)
	if err != nil {
		return tokenResponse{}, err
	}
	if !rotated {
		return tokenResponse{}, httptransport.ErrInvalidRefresh
	}
	return toTokenResponse(pair), nil
}

// Logout 吊销当前 Access Token 并移除对应的 Refresh Token 会话。
func (s *Service) Logout(ctx context.Context, access accessSession, refresh string) error {
	refreshJTI := ""
	if refresh != "" {
		if claims, err := s.tokens.Parse(refresh, jwt.Refresh); err == nil && claims.UserID == access.UserID {
			refreshJTI = claims.ID
		}
	}
	return s.sessions.RevokeSessions(ctx, access, refreshJTI, false)
}

// Me 查询当前登录用户的完整个人资料。
func (s *Service) Me(ctx context.Context, userID int64) (profileResponse, error) {
	row, err := s.repo.FindByID(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return profileResponse{}, httptransport.ErrUserNotFound
	}
	if err != nil {
		return profileResponse{}, err
	}
	return toProfileResponse(row), nil
}

// UpdateProfile 更新用户资料，处理临时头像转正并在提交成功后回收无引用旧头像。
func (s *Service) UpdateProfile(ctx context.Context, userID int64, input profileInput) (profileResponse, error) {
	var result profileResponse
	var oldAvatar string
	var promotedKey string

	// 1. 在事务内校验并转正新头像、更新个人资料并回读最新数据。
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		current, err := s.Me(txCtx, userID)
		if err != nil {
			return err
		}
		oldAvatar = current.AvatarURL
		if strings.HasPrefix(input.AvatarURL, "/storage/tmp/avatars/") {
			promoted, err := s.promoteAvatar(txCtx, userID, input.AvatarURL)
			if err != nil {
				return err
			}
			input.AvatarURL = promoted
			if key, ok := media.PublicImageKey("avatars", promoted); ok {
				promotedKey = key
			}
		} else if strings.HasPrefix(input.AvatarURL, "/storage/avatars/") && current.AvatarURL != input.AvatarURL {
			// 只核验本次更换的直传头像。
			if err := s.verifyAvatar(txCtx, userID, input.AvatarURL); err != nil {
				return err
			}
		}
		if err := s.repo.UpdateProfile(txCtx, userID, input.Nickname, input.Bio, input.AvatarURL, input.Email, input.Phone); err != nil {
			return mapDuplicateAccountError("更新个人资料", err)
		}
		result, err = s.Me(txCtx, userID)
		return err
	})
	if err != nil {
		if promotedKey != "" {
			s.removeObjectQuietly(ctx, promotedKey, "回滚删除已转正头像失败")
		}
		return profileResponse{}, err
	}

	// 2. 事务提交后清理不再被任何账号引用的旧头像对象。
	if oldAvatar != "" && oldAvatar != result.AvatarURL {
		if oldKey, ok := media.PublicImageKey("avatars", oldAvatar); ok {
			if refs, refErr := s.repo.CountAvatarRefs(ctx, oldAvatar); refErr == nil && refs == 0 {
				s.removeObjectQuietly(ctx, oldKey, "删除旧头像失败")
			}
		}
	}
	return result, nil
}

// ChangePassword 校验原密码、更新密码哈希并在同一事务边界内吊销该用户全部已有会话。
func (s *Service) ChangePassword(ctx context.Context, access accessSession, input passwordInput) error {
	return s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		// 1. 加排他行锁读取更新前的密码哈希并核对原密码。
		oldHash, err := s.repo.FindPasswordForUpdate(txCtx, access.UserID)
		if errors.Is(err, sql.ErrNoRows) {
			return httptransport.ErrUserNotFound
		}
		if err != nil {
			return err
		}
		if err := checkPassword(oldHash, input.OldPassword, httptransport.ErrWrongPassword); err != nil {
			return err
		}

		// 2. 生成新密码哈希并写库。
		hash, err := password.Hash(input.NewPassword)
		if err != nil {
			return fmt.Errorf("生成新密码哈希: %w", err)
		}
		if err := s.repo.UpdatePassword(txCtx, access.UserID, hash); err != nil {
			return err
		}

		// 3. 吊销全部已有会话，撤销失败时回退密码更新。
		return s.sessions.RevokeSessions(txCtx, access, "", true)
	})
}

// PublicProfile 查询指定用户的公开主页资料。
func (s *Service) PublicProfile(ctx context.Context, userID int64) (publicProfileResponse, error) {
	row, err := s.repo.FindByID(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return publicProfileResponse{}, httptransport.ErrUserNotFound
	}
	if err != nil {
		return publicProfileResponse{}, err
	}
	return toPublicProfileResponse(row), nil
}

// AccessRevoked 检查指定 Access Token JTI 是否已被吊销，供鉴权中间件调用。
func (s *Service) AccessRevoked(ctx context.Context, jti string) (bool, error) {
	return s.sessions.IsAccessRevoked(ctx, jti)
}

// startSession 签发双 Token 并将刷新凭证登记到 Redis 会话集合。
func (s *Service) startSession(ctx context.Context, profile profileResponse) (authResponse, error) {
	pair, err := s.tokens.Issue(profile.ID)
	if err != nil {
		return authResponse{}, fmt.Errorf("签发登录凭证: %w", err)
	}
	if _, err := s.sessions.SaveSession(ctx, profile.ID, "", pair.Refresh); err != nil {
		return authResponse{}, err
	}
	return authResponse{tokenResponse: toTokenResponse(pair), User: profile}, nil
}

// removeObjectQuietly 限时删除不再使用的对象存储文件并记录异常告警。
func (s *Service) removeObjectQuietly(ctx context.Context, key, msg string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := s.objects.RemoveObject(cleanupCtx, key); err != nil && !errors.Is(err, minio.ErrObjectNotFound) {
		s.logger.WarnContext(ctx, msg, "object_key", key, "error", err)
	}
}

// matchLogin 从候选账号列表中匹配密码正确且状态正常的登录账号。
func matchLogin(accounts []User, value string) (User, error) {
	failure := httptransport.ErrInvalidLogin
	if len(accounts) > 0 && accounts[0].Status != statusActive {
		failure = httptransport.ErrAccountBanned
	}
	for _, candidate := range accounts {
		if candidate.Status != statusActive {
			continue
		}
		err := checkPassword(candidate.PasswordHash, value, httptransport.ErrInvalidLogin)
		if err == nil {
			return candidate, nil
		}
		if !errors.Is(err, httptransport.ErrInvalidLogin) {
			return User{}, err
		}
	}
	return User{}, failure
}

// checkPassword 核对明文密码与 bcrypt 哈希，不匹配时返回指定的业务错误。
func checkPassword(hash, value string, mismatch *httptransport.BizError) error {
	err := password.Compare(hash, value)
	if errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
		return mismatch
	}
	if err != nil {
		return fmt.Errorf("比对密码哈希: %w", err)
	}
	return nil
}

// mapDuplicateAccountError 将 MySQL 唯一索引冲突映射为用户模块的业务错误码。
func mapDuplicateAccountError(action string, err error) error {
	var constraint *mysql.MySQLError
	if errors.As(err, &constraint) && constraint.Number == 1062 {
		for _, conflict := range []struct {
			index string
			biz   *httptransport.BizError
		}{
			{"uk_user_username", httptransport.ErrUsernameExists},
			{"uk_user_email", httptransport.ErrEmailExists},
			{"uk_user_phone", httptransport.ErrPhoneExists},
		} {
			if strings.HasSuffix(constraint.Message, "."+conflict.index+"'") ||
				strings.HasSuffix(constraint.Message, " '"+conflict.index+"'") {
				return fmt.Errorf("%s: %w", action, conflict.biz)
			}
		}
	}
	return fmt.Errorf("%s: %w", action, err)
}
