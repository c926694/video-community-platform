package upload

import (
	"context"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"
)

const taskColumns = "id, upload_id, user_id, file_hash, file_name, file_size, chunk_size, total_chunks, object_key, status"

type Store struct {
	db *sqlx.DB
}

func NewStore(db *sqlx.DB) *Store {
	return &Store{db: db}
}

func (s *Store) completedKeys(ctx context.Context, hash string, size int64) ([]string, error) {
	const query = `SELECT DISTINCT object_key FROM upload_task
		WHERE file_hash = ? AND file_size = ? AND status = ?`
	var keys []string
	if err := s.db.SelectContext(ctx, &keys, query, hash, size, statusCompleted); err != nil {
		return nil, fmt.Errorf("查询可复用视频: %w", err)
	}
	return keys, nil
}

// activeTask 查找同一用户可续传或正等待确认的上传。
func (s *Store) activeTask(ctx context.Context, userID int64, hash string, size int64) (task, error) {
	const query = "SELECT " + taskColumns + ` FROM upload_task
		WHERE user_id = ? AND file_hash = ? AND file_size = ? AND status IN (?,?,?)
		ORDER BY updated_at DESC, id DESC LIMIT 1`
	var record task
	if err := s.db.GetContext(ctx, &record, query, userID, hash, size, statusUploading, statusMerging, statusCanceling); err != nil {
		return task{}, fmt.Errorf("查询未完成的上传任务: %w", err)
	}
	return record, nil
}

func (s *Store) insert(ctx context.Context, record task) error {
	const query = `INSERT INTO upload_task (id, upload_id, user_id, file_hash, file_name, file_size,
		chunk_size, total_chunks, object_key, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := s.db.ExecContext(ctx, query, record.ID, record.UploadID, record.UserID, record.FileHash, record.FileName,
		record.FileSize, record.ChunkSize, record.TotalChunks, record.ObjectKey, record.Status)
	if err != nil {
		return fmt.Errorf("写入上传任务: %w", err)
	}
	return nil
}

// byID 查询上传任务，不跨对象存储请求持有数据库锁。
func (s *Store) byID(ctx context.Context, id int64) (task, error) {
	var record task
	err := s.db.GetContext(ctx, &record, "SELECT "+taskColumns+" FROM upload_task WHERE id = ?", id)
	return record, err
}

// transition 仅从指定状态推进任务，过期清理还需复核最后活动时间。
func (s *Store) transition(ctx context.Context, id int64, from, to int, cutoff time.Time) (bool, error) {
	query := "UPDATE upload_task SET status = ? WHERE id = ? AND status = ?"
	args := []any{to, id, from}
	if !cutoff.IsZero() {
		query += " AND updated_at < ?"
		args = append(args, cutoff)
	}
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// expiredTasksBatch 按状态和主键分页读取需要复核的任务。
func (s *Store) expiredTasksBatch(ctx context.Context, status int, cutoff time.Time, afterID int64, limit int) ([]task, error) {
	const query = "SELECT " + taskColumns + ` FROM upload_task
		WHERE status = ? AND updated_at < ? AND id > ?
		ORDER BY id ASC LIMIT ?`
	var rows []task
	if err := s.db.SelectContext(ctx, &rows, query, status, cutoff, afterID, limit); err != nil {
		return nil, fmt.Errorf("分批查询过期上传任务: %w", err)
	}
	return rows, nil
}

func (s *Store) activeCompletedKeys(ctx context.Context, keys []string, cutoff time.Time) (map[string]bool, error) {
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
	if err := s.db.SelectContext(ctx, &found, s.db.Rebind(query), args...); err != nil {
		return nil, fmt.Errorf("查询近期活跃对象键: %w", err)
	}
	for _, key := range found {
		active[key] = true
	}
	return active, nil
}

func (s *Store) expireCompletedByKey(ctx context.Context, key string, cutoff time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx,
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
