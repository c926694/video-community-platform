package upload

import (
	"context"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/pkg/tx"
)

const taskColumns = "id, upload_id, user_id, file_hash, file_name, file_size, chunk_size, total_chunks, object_key, status"

// Repository 定义上传模块对 MySQL upload_task 表的全部单表数据存取接口。
type Repository interface {
	// FindCompletedKeys 按文件哈希与体积查询可供秒传复用的已完成对象键列表。
	FindCompletedKeys(ctx context.Context, hash string, size int64) ([]string, error)
	// FindActiveTask 查找同一用户针对同一文件最近一条未结束的上传或待核实任务。
	FindActiveTask(ctx context.Context, userID int64, hash string, size int64) (task, error)
	// Insert 插入一条新的分片上传或秒传任务记录。
	Insert(ctx context.Context, record task) error
	// FindByID 按主键查询单个上传任务记录，不存在时返回 sql.ErrNoRows。
	FindByID(ctx context.Context, id int64) (task, error)
	// FindByIDs 按主键批量查询上传任务记录。
	FindByIDs(ctx context.Context, ids []int64) ([]task, error)
	// Transition 按预期原状态与可选截止时间条件推进任务状态，返回是否推进成功。
	Transition(ctx context.Context, id int64, from, to int, cutoff time.Time) (bool, error)
	// FindExpiredBatch 按状态、更新时间阈值与主键游标分批读取待清理或待复核任务。
	FindExpiredBatch(ctx context.Context, status int, cutoff time.Time, afterID int64, limit int) ([]task, error)
	// FindActiveCompletedKeys 查询给定对象键集合中在截止时间之后仍有活跃已完成任务引用的键集合。
	FindActiveCompletedKeys(ctx context.Context, keys []string, cutoff time.Time) (map[string]bool, error)
	// ExpireCompletedByKey 将指定对象键下已过期的已完成上传任务批量标记为已过期，返回受影响行数。
	ExpireCompletedByKey(ctx context.Context, key string, cutoff time.Time) (int64, error)
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的上传任务仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// FindCompletedKeys 按文件哈希与体积查询可供秒传复用的已完成对象键列表。
func (r *sqlRepository) FindCompletedKeys(ctx context.Context, hash string, size int64) ([]string, error) {
	const query = `SELECT DISTINCT object_key FROM upload_task
		WHERE file_hash = ? AND file_size = ? AND status = ?`
	var keys []string
	if err := r.db.SelectContext(ctx, &keys, query, hash, size, statusCompleted); err != nil {
		return nil, fmt.Errorf("查询可复用视频: %w", err)
	}
	return keys, nil
}

// FindActiveTask 查找同一用户针对同一文件最近一条未结束的上传或待核实任务。
func (r *sqlRepository) FindActiveTask(ctx context.Context, userID int64, hash string, size int64) (task, error) {
	const query = "SELECT " + taskColumns + ` FROM upload_task
		WHERE user_id = ? AND file_hash = ? AND file_size = ? AND status IN (?,?,?)
		ORDER BY updated_at DESC, id DESC LIMIT 1`
	var record task
	if err := r.db.GetContext(ctx, &record, query, userID, hash, size, statusUploading, statusMerging, statusCanceling); err != nil {
		return task{}, fmt.Errorf("查询未完成的上传任务: %w", err)
	}
	return record, nil
}

// Insert 插入一条新的分片上传或秒传任务记录。
func (r *sqlRepository) Insert(ctx context.Context, record task) error {
	const query = `INSERT INTO upload_task (id, upload_id, user_id, file_hash, file_name, file_size,
		chunk_size, total_chunks, object_key, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := r.db.ExecContext(ctx, query, record.ID, record.UploadID, record.UserID, record.FileHash, record.FileName,
		record.FileSize, record.ChunkSize, record.TotalChunks, record.ObjectKey, record.Status)
	if err != nil {
		return fmt.Errorf("写入上传任务: %w", err)
	}
	return nil
}

// FindByID 按主键查询单个上传任务记录，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindByID(ctx context.Context, id int64) (task, error) {
	var record task
	err := r.db.GetContext(ctx, &record, "SELECT "+taskColumns+" FROM upload_task WHERE id = ?", id)
	return record, err
}

// FindByIDs 按主键批量查询上传任务记录。
func (r *sqlRepository) FindByIDs(ctx context.Context, ids []int64) ([]task, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In("SELECT "+taskColumns+" FROM upload_task WHERE id IN (?)", ids)
	if err != nil {
		return nil, fmt.Errorf("构造上传任务批量查询: %w", err)
	}
	var rows []task
	if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("批量读取上传任务: %w", err)
	}
	return rows, nil
}

// Transition 按预期原状态与可选截止时间条件推进任务状态，返回是否推进成功。
func (r *sqlRepository) Transition(ctx context.Context, id int64, from, to int, cutoff time.Time) (bool, error) {
	query := "UPDATE upload_task SET status = ? WHERE id = ? AND status = ?"
	args := []any{to, id, from}
	if !cutoff.IsZero() {
		query += " AND updated_at < ?"
		args = append(args, cutoff)
	}
	result, err := r.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// FindExpiredBatch 按状态、更新时间阈值与主键游标分批读取待清理或待复核任务。
func (r *sqlRepository) FindExpiredBatch(ctx context.Context, status int, cutoff time.Time, afterID int64, limit int) ([]task, error) {
	const query = "SELECT " + taskColumns + ` FROM upload_task
		WHERE status = ? AND updated_at < ? AND id > ?
		ORDER BY id ASC LIMIT ?`
	var rows []task
	if err := r.db.SelectContext(ctx, &rows, query, status, cutoff, afterID, limit); err != nil {
		return nil, fmt.Errorf("分批查询过期上传任务: %w", err)
	}
	return rows, nil
}

// FindActiveCompletedKeys 查询给定对象键集合中在截止时间之后仍有活跃已完成任务引用的键集合。
func (r *sqlRepository) FindActiveCompletedKeys(ctx context.Context, keys []string, cutoff time.Time) (map[string]bool, error) {
	active := make(map[string]bool)
	if len(keys) == 0 {
		return active, nil
	}
	query, args, err := sqlx.In(
		"SELECT DISTINCT object_key FROM upload_task WHERE object_key IN (?) AND status = ? AND updated_at >= ?",
		keys, statusCompleted, cutoff,
	)
	if err != nil {
		return nil, fmt.Errorf("构造活跃对象键查询: %w", err)
	}
	var found []string
	if err := r.db.SelectContext(ctx, &found, r.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("查询近期活跃对象键: %w", err)
	}
	for _, key := range found {
		active[key] = true
	}
	return active, nil
}

// ExpireCompletedByKey 将指定对象键下已过期的已完成上传任务批量标记为已过期，返回受影响行数。
func (r *sqlRepository) ExpireCompletedByKey(ctx context.Context, key string, cutoff time.Time) (int64, error) {
	res, err := r.db.ExecContext(ctx,
		"UPDATE upload_task SET status = ? WHERE object_key = ? AND status = ? AND updated_at <= ?",
		statusCanceled, key, statusCompleted, cutoff)
	if err != nil {
		return 0, fmt.Errorf("标记过期已完成任务: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("读取受影响行数: %w", err)
	}
	return affected, nil
}
