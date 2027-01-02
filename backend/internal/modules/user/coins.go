package user

import (
	"context"
	"database/sql"
	"errors"

	"simple_bilibili/backend/internal/pkg/tx"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// CoinBalance 读取余额并识别不存在的账户。
func (s *Service) CoinBalance(ctx context.Context, userID int64) (int, error) {
	balance, err := s.store.coinBalance(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, httptransport.ErrUserNotFound
	}
	return balance, err
}

// LockForUpdate 在投币事务内锁定账户，保护限额及流水判断。
func (s *Service) LockForUpdate(ctx context.Context, userID int64) error {
	err := s.store.lockAccount(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return httptransport.ErrUserNotFound
	}
	return err
}

// ChangeCoins 在调用方事务中修改余额，独立调用时自行开启事务。
func (s *Service) ChangeCoins(ctx context.Context, userID int64, delta int) (int, error) {
	if tx.InTransaction(ctx) {
		// 互动流水和签到奖励沿用调用方的事务。
		return s.changeCoins(ctx, userID, delta)
	}
	var balance int
	err := s.store.inTransaction(ctx, func(ctx context.Context) error {
		var err error
		// 独立调用时由用户模块负责提交余额修改。
		balance, err = s.changeCoins(ctx, userID, delta)
		return err
	})
	return balance, err
}

// changeCoins 以受影响行数判断是否扣款成功，同时返回三连所需的余额。
func (s *Service) changeCoins(ctx context.Context, userID int64, delta int) (int, error) {
	if delta == 0 {
		return s.CoinBalance(ctx, userID)
	}
	// 1. 余额不足时条件更新不修改任何字段。
	changed, err := s.store.addCoins(ctx, userID, delta)
	if err != nil {
		return 0, err
	}
	// 2. 在同一事务读取本次修改后的余额，区分账户不存在和余额不足。
	balance, err := s.CoinBalance(ctx, userID)
	if err != nil {
		return 0, err
	}
	if !changed {
		return balance, httptransport.ErrInsufficientCoins
	}
	return balance, nil
}
