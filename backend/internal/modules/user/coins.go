package user

import (
	"context"
	"database/sql"
	"errors"

	"simple_bilibili/backend/internal/pkg/tx"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// CoinBalance 读取当前事务可见的用户代币余额并识别不存在的账户。
func (s *Service) CoinBalance(ctx context.Context, userID int64) (int, error) {
	balance, err := s.repo.FindCoinBalance(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, httptransport.ErrUserNotFound
	}
	return balance, err
}

// LockForUpdate 在投币事务内锁定账户主表行，串行化限额校验及流水写入。
func (s *Service) LockForUpdate(ctx context.Context, userID int64) error {
	err := s.repo.LockAccount(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return httptransport.ErrUserNotFound
	}
	return err
}

// ChangeCoins 在调用方事务中修改代币余额，独立调用时自行开启事务。
func (s *Service) ChangeCoins(ctx context.Context, userID int64, delta int) (int, error) {
	if tx.InTransaction(ctx) {
		// 互动流水和签到奖励沿用调用方的事务。
		return s.changeCoins(ctx, userID, delta)
	}
	var balance int
	err := s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		var err error
		balance, err = s.changeCoins(txCtx, userID, delta)
		return err
	})
	return balance, err
}

// changeCoins 以条件更新受影响行数判断是否扣款成功，并返回最新余额。
func (s *Service) changeCoins(ctx context.Context, userID int64, delta int) (int, error) {
	if delta == 0 {
		return s.CoinBalance(ctx, userID)
	}
	// 1. 余额不足时条件更新不修改任何字段。
	changed, err := s.repo.AddCoins(ctx, userID, delta)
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
