package user

import (
	"context"
	"database/sql"
	"errors"

	httptransport "simple_bilibili/backend/internal/transport/http"
)

// SocialAccount 查询单个用户的社交账号状态与关注计数摘要。
func (s *Service) SocialAccount(ctx context.Context, id int64) (SocialAccount, error) {
	row, err := s.repo.FindSocialAccount(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return row, httptransport.ErrUserNotFound
	}
	return row, err
}

// SocialAccounts 批量查询一组用户的社交账号状态与关注计数映射。
func (s *Service) SocialAccounts(ctx context.Context, ids []int64) (map[int64]SocialAccount, error) {
	result := make(map[int64]SocialAccount, len(ids))
	rows, err := s.repo.FindSocialAccountsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = row
	}
	return result, nil
}

// ChangeFollowCounts 在事务内同步增减关注者关注数与被关注者粉丝数。
func (s *Service) ChangeFollowCounts(ctx context.Context, source, target int64, delta int) error {
	return s.repo.UpdateFollowCounts(ctx, source, target, delta)
}

// PublicProfilesByIDs 批量查询一组用户的完整公开资料映射。
func (s *Service) PublicProfilesByIDs(ctx context.Context, ids []int64) (map[int64]PublicProfile, error) {
	result := make(map[int64]PublicProfile, len(ids))
	rows, err := s.repo.FindByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.ID] = toPublicProfileResponse(row)
	}
	return result, nil
}
