package user

import (
	"context"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

// coinBalance 查询当前事务可见的账户余额。
func (s *Store) coinBalance(ctx context.Context, userID int64) (int, error) {
	var balance int
	err := sqlx.GetContext(ctx, tx.Executor(ctx, s.db), &balance, "SELECT coin_balance FROM user WHERE id = ?", userID)
	return balance, err
}

// lockAccount 串行化同一账户的投币限额校验和流水写入。
func (s *Store) lockAccount(ctx context.Context, userID int64) error {
	var id int64
	return sqlx.GetContext(ctx, tx.Executor(ctx, s.db), &id, "SELECT id FROM user WHERE id = ? FOR UPDATE", userID)
}

// addCoins 在一次条件更新内校验余额并记账，保留版本递增供其他读者使用。
func (s *Store) addCoins(ctx context.Context, userID int64, delta int) (bool, error) {
	result, err := tx.Executor(ctx, s.db).ExecContext(ctx,
		"UPDATE user SET coin_balance = coin_balance + ?, version = version + 1 WHERE id = ? AND coin_balance >= ?", delta, userID, max(0, -delta))
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}
