package like

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

// Repository 定义点赞模块对 MySQL 单表存取的全部数据操作接口。
type Repository interface {
	// InTransaction 在单个数据库事务中执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// ListRecentByUser 按点赞时间倒序查询指定用户在某业务下最近的有效点赞记录。
	ListRecentByUser(ctx context.Context, bizType uint8, userID int64, limit int) ([]Record, error)
	// ListPageByUser 按点赞时间倒序分页查询指定用户在某业务下的有效点赞记录。
	ListPageByUser(ctx context.Context, bizType uint8, userID int64, limit, offset int) ([]Record, error)
	// CountByUser 查询指定用户在某业务下的有效点赞总条数。
	CountByUser(ctx context.Context, bizType uint8, userID int64) (int64, error)
	// ExistsTargets 批量查询指定用户在某业务下对一组目标是否已存在有效点赞记录。
	ExistsTargets(ctx context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, error)
	// BatchInsertRecords 批量幂等插入有效点赞记录（重复记录自动忽略）。
	BatchInsertRecords(ctx context.Context, records []Record) error
	// BatchDeleteRecords 按业务类型和 (user_id, target_id) 批量删除已取消的点赞记录。
	BatchDeleteRecords(ctx context.Context, bizType uint8, keys []RecordKey) error
	// CountRecordsByTarget 统计指定业务目标在 like_record 中的真实有效点赞总数，用于对账。
	CountRecordsByTarget(ctx context.Context, bizType uint8, targetID int64) (int64, error)
	// GetStatCounts 批量查询一组目标在 like_stat 中的累计点赞数。
	GetStatCounts(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error)
	// InsertStatEvent 写入聚合计数幂等事件记录，已存在时返回 false。
	InsertStatEvent(ctx context.Context, eventID int64, bizType uint8, targetID int64) (bool, error)
	// ApplyStatDelta 对指定目标的 like_stat 计数执行原子增减（下限截断为 0）。
	ApplyStatDelta(ctx context.Context, bizType uint8, targetID, delta int64) error
	// SetStatCount 直接覆盖写入指定目标的 like_stat 计数，用于对账校准。
	SetStatCount(ctx context.Context, bizType uint8, targetID, count int64) error
}

type sqlRepository struct {
	// db 是底层 MySQL 连接池。
	db *sqlx.DB
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的点赞仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务中执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// ListRecentByUser 按点赞时间倒序查询指定用户在某业务下最近的有效点赞记录。
func (r *sqlRepository) ListRecentByUser(ctx context.Context, bizType uint8, userID int64, limit int) ([]Record, error) {
	rows := make([]Record, 0)
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows,
		`SELECT id, biz_type, target_id, user_id, created_at
		 FROM like_record
		 WHERE biz_type = ? AND user_id = ?
		 ORDER BY created_at DESC, target_id DESC
		 LIMIT ?`,
		bizType, userID, limit,
	)
	return rows, err
}

// ListPageByUser 按点赞时间倒序分页查询指定用户在某业务下的有效点赞记录。
func (r *sqlRepository) ListPageByUser(ctx context.Context, bizType uint8, userID int64, limit, offset int) ([]Record, error) {
	rows := make([]Record, 0)
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows,
		`SELECT id, biz_type, target_id, user_id, created_at
		 FROM like_record
		 WHERE biz_type = ? AND user_id = ?
		 ORDER BY created_at DESC, target_id DESC
		 LIMIT ? OFFSET ?`,
		bizType, userID, limit, offset,
	)
	return rows, err
}

// CountByUser 查询指定用户在某业务下的有效点赞总条数。
func (r *sqlRepository) CountByUser(ctx context.Context, bizType uint8, userID int64) (int64, error) {
	var total int64
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &total,
		"SELECT COUNT(*) FROM like_record WHERE biz_type = ? AND user_id = ?",
		bizType, userID,
	)
	return total, err
}

// ExistsTargets 批量查询指定用户在某业务下对一组目标是否已存在有效点赞记录。
func (r *sqlRepository) ExistsTargets(ctx context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, error) {
	result := make(map[int64]bool, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	query, args, err := sqlx.In(
		"SELECT target_id FROM like_record WHERE biz_type = ? AND user_id = ? AND target_id IN (?)",
		bizType, userID, targetIDs,
	)
	if err != nil {
		return nil, err
	}
	var found []int64
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &found, r.db.Rebind(query), args...); err != nil {
		return nil, err
	}
	for _, id := range found {
		result[id] = true
	}
	return result, nil
}

// BatchInsertRecords 批量幂等插入有效点赞记录（重复记录自动忽略）。
func (r *sqlRepository) BatchInsertRecords(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	var query strings.Builder
	query.WriteString("INSERT IGNORE INTO like_record (id, biz_type, target_id, user_id, created_at) VALUES ")
	args := make([]any, 0, len(records)*5)
	for i, row := range records {
		if i > 0 {
			query.WriteByte(',')
		}
		query.WriteString("(?,?,?,?,?)")
		args = append(args, row.ID, row.BizType, row.TargetID, row.UserID, row.CreatedAt)
	}
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query.String(), args...)
	if err != nil {
		return fmt.Errorf("批量插入点赞记录: %w", err)
	}
	return nil
}

// BatchDeleteRecords 按业务类型和 (user_id, target_id) 批量删除已取消的点赞记录。
func (r *sqlRepository) BatchDeleteRecords(ctx context.Context, bizType uint8, keys []RecordKey) error {
	if len(keys) == 0 {
		return nil
	}
	var query strings.Builder
	query.WriteString("DELETE FROM like_record WHERE biz_type = ? AND (user_id, target_id) IN (")
	args := make([]any, 0, 1+len(keys)*2)
	args = append(args, bizType)
	for i, key := range keys {
		if i > 0 {
			query.WriteByte(',')
		}
		query.WriteString("(?,?)")
		args = append(args, key.UserID, key.TargetID)
	}
	query.WriteByte(')')
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, query.String(), args...)
	if err != nil {
		return fmt.Errorf("批量删除点赞记录: %w", err)
	}
	return nil
}

// CountRecordsByTarget 统计指定业务目标在 like_record 中的真实有效点赞总数，用于对账。
func (r *sqlRepository) CountRecordsByTarget(ctx context.Context, bizType uint8, targetID int64) (int64, error) {
	var total int64
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &total,
		"SELECT COUNT(*) FROM like_record WHERE biz_type = ? AND target_id = ?",
		bizType, targetID,
	)
	return total, err
}

// GetStatCounts 批量查询一组目标在 like_stat 中的累计点赞数。
func (r *sqlRepository) GetStatCounts(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	query, args, err := sqlx.In(
		"SELECT target_id, like_count FROM like_stat WHERE biz_type = ? AND target_id IN (?)",
		bizType, targetIDs,
	)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		TargetID  int64 `db:"target_id"`
		LikeCount int64 `db:"like_count"`
	}
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return result, nil
		}
		return nil, err
	}
	for _, row := range rows {
		result[row.TargetID] = row.LikeCount
	}
	return result, nil
}

// InsertStatEvent 写入聚合计数幂等事件记录，已存在时返回 false。
func (r *sqlRepository) InsertStatEvent(ctx context.Context, eventID int64, bizType uint8, targetID int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"INSERT IGNORE INTO like_stat_event (id, biz_type, target_id) VALUES (?, ?, ?)",
		eventID, bizType, targetID,
	)
	if err != nil {
		return false, fmt.Errorf("写入点赞计数幂等记录: %w", err)
	}
	inserted, err := result.RowsAffected()
	return inserted > 0, err
}

// ApplyStatDelta 对指定目标的 like_stat 计数执行原子增减（下限截断为 0）。
func (r *sqlRepository) ApplyStatDelta(ctx context.Context, bizType uint8, targetID, delta int64) error {
	initial := max(delta, 0)
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		`INSERT INTO like_stat (biz_type, target_id, like_count) VALUES (?, ?, ?)
		 ON DUPLICATE KEY UPDATE like_count = GREATEST(like_count + ?, 0)`,
		bizType, targetID, initial, delta,
	)
	if err != nil {
		return fmt.Errorf("更新点赞统计计数: %w", err)
	}
	return nil
}

// SetStatCount 直接覆盖写入指定目标的 like_stat 计数，用于对账校准。
func (r *sqlRepository) SetStatCount(ctx context.Context, bizType uint8, targetID, count int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		`INSERT INTO like_stat (biz_type, target_id, like_count) VALUES (?, ?, ?)
		 ON DUPLICATE KEY UPDATE like_count = VALUES(like_count)`,
		bizType, targetID, max(count, 0),
	)
	if err != nil {
		return fmt.Errorf("校准点赞统计计数: %w", err)
	}
	return nil
}
