package social

import (
	"context"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/user"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Follow 建立或取消关注关系，同事务维护双方关注/粉丝计数并写入新增粉丝通知 Outbox。
func (s *Service) Follow(ctx context.Context, viewer, target int64, wanted bool) (followResult, error) {
	// 1. 校验不可关注自己以及目标账号存在且正常。
	if viewer == target && wanted {
		return followResult{}, httptransport.ErrCannotFollowSelf
	}
	other, err := s.users.SocialAccount(ctx, target)
	if err != nil {
		return followResult{}, err
	}
	if other.Status != 1 {
		return followResult{}, httptransport.ErrUserNotFound
	}

	// 2. 在事务内幂等变更关注关系，仅实际变化时增减计数并登记通知事件。
	err = s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		id := s.ids.Next()
		var delta int
		var err error
		if wanted {
			delta, err = s.repo.InsertFollow(txCtx, id, viewer, target, time.Now().UTC().Truncate(time.Second))
		} else {
			delta, err = s.repo.DeleteFollow(txCtx, viewer, target)
			delta = -delta
		}
		if err != nil {
			return err
		}
		if delta != 0 {
			if err := s.users.ChangeFollowCounts(txCtx, viewer, target, delta); err != nil {
				return err
			}
		}
		if delta == 1 {
			event := mq.NotificationEvent{
				ID:         s.ids.Next(),
				ReceiverID: target,
				SenderID:   viewer,
				NotifyType: 3,
				Content:    "关注了你",
				CreatedAt:  time.Now().UTC(),
			}
			if err := s.outbox.Enqueue(txCtx, event.ID, mq.NotificationTopic, event); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return followResult{}, err
	}
	s.notify()

	// 3. 提交后回读最新双方计数与互关状态返回（重复操作亦返回一致结果）。
	accounts, err := s.users.SocialAccounts(ctx, []int64{viewer, target})
	if err != nil {
		return followResult{}, err
	}
	states, err := s.followStates(ctx, viewer, []int64{target})
	if err != nil {
		return followResult{}, err
	}
	state := states[target]
	return followResult{
		Following:      state.Following,
		Mutual:         state.Mutual,
		Followers:      accounts[target].Followers,
		FollowingCount: accounts[viewer].Following,
	}, nil
}

// FollowStatus 查询查看者与目标用户之间的关注与互关状态。
func (s *Service) FollowStatus(ctx context.Context, viewer, target int64) (FollowState, error) {
	if _, err := s.users.SocialAccount(ctx, target); err != nil {
		return FollowState{}, err
	}
	states, err := s.followStates(ctx, viewer, []int64{target})
	return states[target], err
}

// AreMutualFriends 检查两名用户是否已建立互相关注关系，供私信模块鉴权使用。
func (s *Service) AreMutualFriends(ctx context.Context, viewer, target int64) (bool, error) {
	state, err := s.FollowStatus(ctx, viewer, target)
	if err != nil {
		return false, err
	}
	return state.Mutual, nil
}

// FollowList 游标分页查询指定用户的关注列表或粉丝列表，并附带当前查看者的关注状态。
func (s *Service) FollowList(ctx context.Context, viewer, target int64, followers bool, p cursorPage) (pageResult[followItem], error) {
	if _, err := s.users.SocialAccount(ctx, target); err != nil {
		return pageResult[followItem]{}, err
	}
	rows, total, err := s.repo.ListFollows(ctx, target, followers, p)
	if err != nil {
		return pageResult[followItem]{}, err
	}
	more := p.more(len(rows))
	rows = rows[:min(len(rows), p.Size)]
	ids := make([]int64, len(rows))
	for i, row := range rows {
		ids[i] = row.Followee
		if followers {
			ids[i] = row.Follower
		}
	}
	profiles, err := s.users.PublicProfilesByIDs(ctx, ids)
	if err != nil {
		return pageResult[followItem]{}, err
	}
	states, err := s.followStates(ctx, viewer, ids)
	if err != nil {
		return pageResult[followItem]{}, err
	}
	items := make([]followItem, 0, len(rows))
	for i, row := range rows {
		if profile, ok := profiles[ids[i]]; ok {
			items = append(items, followItem{User: profile, FollowState: states[ids[i]], FollowedAt: row.CreatedAt})
		}
	}
	result := pageResult[followItem]{Items: items, Total: &total, PageSize: p.Size, HasMore: more}
	if more {
		result.NextCursor = nextCursor(p, rows[len(rows)-1].position, true)
	}
	return result, nil
}

// followStates 批量计算查看者与一组目标用户之间的单向关注与互关状态。
func (s *Service) followStates(ctx context.Context, viewer int64, ids []int64) (map[int64]FollowState, error) {
	result := make(map[int64]FollowState, len(ids))
	if viewer == 0 || len(ids) == 0 {
		return result, nil
	}
	rows, err := s.repo.FindFollowRelations(ctx, viewer, ids)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		id := row.Followee
		if viewer == row.Followee {
			id = row.Follower
		}
		state := result[id]
		state.Following = state.Following || viewer == row.Follower
		state.FollowedBy = state.FollowedBy || viewer == row.Followee
		state.Mutual = state.Following && state.FollowedBy
		result[id] = state
	}
	return result, nil
}

// activeAccounts 批量查询社交账号信息并过滤掉已封禁账号。
func (s *Service) activeAccounts(ctx context.Context, ids []int64) (map[int64]user.SocialAccount, error) {
	accounts, err := s.users.SocialAccounts(ctx, ids)
	if err != nil {
		return nil, err
	}
	for id, row := range accounts {
		if row.Status != 1 {
			delete(accounts, id)
		}
	}
	return accounts, nil
}
