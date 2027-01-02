package interaction

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

const folderColumns = "id, user_id, title, is_default, is_public, item_count, created_at"

// Repository 定义互动模块对 MySQL 单表存取的全部数据操作接口（不含任何 Redis 操作）。
type Repository interface {
	// InTransaction 在单个数据库事务内执行回调函数。
	InTransaction(ctx context.Context, run func(context.Context) error) error
	// FindInteraction 查询用户对单个视频的互动汇总记录，不存在时返回零值。
	FindInteraction(ctx context.Context, userID, videoID int64) (interactionRow, error)
	// EnsureInteraction 确保用户与视频的互动汇总行存在，用于串行化收藏夹替换。
	EnsureInteraction(ctx context.Context, id, userID, videoID int64) error
	// SaveCoinCount 插入或更新用户对单个视频的累计投币数。
	SaveCoinCount(ctx context.Context, id, userID, videoID int64, count int) error
	// FindLedger 按用户与幂等请求标识查询已有投币流水记录。
	FindLedger(ctx context.Context, userID int64, requestID string) (ledgerRow, bool, error)
	// InsertLedger 写入一条新的投币扣款流水记录。
	InsertLedger(ctx context.Context, id, userID, videoID int64, requestID string, coins, balance int) error
	// InsertStatOutbox 在事务内写入待投递的视频互动统计增量。
	InsertStatOutbox(ctx context.Context, event mq.VideoStatDelta) error
	// FindPendingStatOutbox 按事件主键顺序分批读取待投递的互动统计增量。
	FindPendingStatOutbox(ctx context.Context) ([]mq.VideoStatDelta, error)
	// DeleteStatOutbox 删除已确认投递至 RocketMQ 的互动统计待发记录。
	DeleteStatOutbox(ctx context.Context, id int64) error
	// FindFolders 查询指定用户的收藏夹列表（可选仅查询公开收藏夹）。
	FindFolders(ctx context.Context, userID int64, publicOnly bool) ([]Folder, error)
	// FindFolderByID 按主键查询单个收藏夹，不存在时返回 sql.ErrNoRows。
	FindFolderByID(ctx context.Context, id int64) (Folder, error)
	// FindDefaultFolder 查询指定用户的默认收藏夹，不存在时返回 sql.ErrNoRows。
	FindDefaultFolder(ctx context.Context, userID int64) (Folder, error)
	// InsertFolder 插入一条普通收藏夹记录。
	InsertFolder(ctx context.Context, folder Folder) error
	// InsertDefaultFolder 幂等创建用户默认收藏夹并返回最终默认夹主键 ID。
	InsertDefaultFolder(ctx context.Context, folder Folder) (int64, error)
	// UpdateFolder 更新收藏夹的标题与公开属性。
	UpdateFolder(ctx context.Context, folder Folder) error
	// FindFavoriteFolderIDs 查询用户将指定视频收藏到的全部收藏夹 ID。
	FindFavoriteFolderIDs(ctx context.Context, userID, videoID int64) ([]int64, error)
	// FindVideosByFolder 按收藏时间倒序查询指定收藏夹下的全部视频 ID。
	FindVideosByFolder(ctx context.Context, folderID int64) ([]int64, error)
	// FindFoldersByIDs 按主键批量查询收藏夹列表。
	FindFoldersByIDs(ctx context.Context, ids []int64) ([]Folder, error)
	// InsertFavoriteItem 幂等插入单条收藏关系，返回是否首次插入成功。
	InsertFavoriteItem(ctx context.Context, id, userID, videoID, folderID int64) (bool, error)
	// DeleteFavoriteItem 删除指定收藏夹中的单个视频收藏关系，返回是否删除成功。
	DeleteFavoriteItem(ctx context.Context, videoID, folderID int64) (bool, error)
	// ChangeFolderItemCount 原子增减指定收藏夹的视频计数，返回是否命中有效行。
	ChangeFolderItemCount(ctx context.Context, folderID int64, delta int) (bool, error)
	// DeleteFolderItems 删除指定收藏夹下的全部收藏明细。
	DeleteFolderItems(ctx context.Context, id int64) error
	// DeleteFolder 删除单个收藏夹记录，返回是否删除成功。
	DeleteFolder(ctx context.Context, id int64) (bool, error)
	// FindStillFavorited 批量检查一组视频是否仍存在于指定用户的其他收藏夹中。
	FindStillFavorited(ctx context.Context, userID int64, ids []int64) (map[int64]bool, error)
	// InsertCheckin 幂等插入用户某日签到记录，返回是否为当天首次签到。
	InsertCheckin(ctx context.Context, id, userID int64, date string) (bool, error)
	// FindCheckinDays 查询用户在指定日期区间内已签到的自然日编号列表（1~31）。
	FindCheckinDays(ctx context.Context, userID int64, start, end string) ([]int, error)
	// FindHistoryRows 查询用户的观看历史记录（videoID>0 时仅查指定视频）。
	FindHistoryRows(ctx context.Context, userID, videoID int64) ([]mq.WatchHistoryEvent, error)
	// DeleteHistoryRows 删除用户在截止时间之前的全部或单条视频观看历史。
	DeleteHistoryRows(ctx context.Context, userID, videoID int64, cutoff time.Time) error
	// UpsertHistoryBatch 批量按时间与事件 ID 幂等合并写入观看历史记录。
	UpsertHistoryBatch(ctx context.Context, rows []mq.WatchHistoryEvent) error
}

type sqlRepository struct {
	db *sqlx.DB // 底层 MySQL 连接池
}

var _ Repository = (*sqlRepository)(nil)

// NewRepository 创建基于 MySQL 的互动模块仓储实现。
func NewRepository(db *sqlx.DB) Repository {
	return &sqlRepository{db: db}
}

// InTransaction 在单个数据库事务内执行回调函数。
func (r *sqlRepository) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return tx.WithTx(ctx, r.db, run)
}

// FindInteraction 查询用户对单个视频的互动汇总记录，不存在时返回零值。
func (r *sqlRepository) FindInteraction(ctx context.Context, userID, videoID int64) (interactionRow, error) {
	var row interactionRow
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT liked, coin_count FROM video_interaction WHERE user_id = ? AND video_id = ?", userID, videoID)
	if errors.Is(err, sql.ErrNoRows) {
		return interactionRow{}, nil
	}
	return row, err
}

// EnsureInteraction 确保用户与视频的互动汇总行存在，用于串行化收藏夹替换。
func (r *sqlRepository) EnsureInteraction(ctx context.Context, id, userID, videoID int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO video_interaction (id,user_id,video_id)
		VALUES (?,?,?) ON DUPLICATE KEY UPDATE id = video_interaction.id`, id, userID, videoID)
	return err
}

// SaveCoinCount 插入或更新用户对单个视频的累计投币数。
func (r *sqlRepository) SaveCoinCount(ctx context.Context, id, userID, videoID int64, count int) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO video_interaction (id,user_id,video_id,coin_count)
		VALUES (?,?,?,?) AS incoming ON DUPLICATE KEY UPDATE coin_count = incoming.coin_count`, id, userID, videoID, count)
	return err
}

// FindLedger 按用户与幂等请求标识查询已有投币流水记录。
func (r *sqlRepository) FindLedger(ctx context.Context, userID int64, requestID string) (ledgerRow, bool, error) {
	var row ledgerRow
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT video_id, coin_count, balance_after FROM coin_ledger WHERE user_id = ? AND request_id = ?", userID, requestID)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	return row, err == nil, err
}

// InsertLedger 写入一条新的投币扣款流水记录。
func (r *sqlRepository) InsertLedger(ctx context.Context, id, userID, videoID int64, requestID string, coins, balance int) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO coin_ledger (id,user_id,video_id,request_id,coin_count,balance_after)
		VALUES (?,?,?,?,?,?)`, id, userID, videoID, requestID, coins, balance)
	return err
}

// InsertStatOutbox 在事务内写入待投递的视频互动统计增量。
func (r *sqlRepository) InsertStatOutbox(ctx context.Context, event mq.VideoStatDelta) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO interaction_stat_outbox (id,video_id,like_delta,coin_delta,favorite_delta,share_delta)
		VALUES (?,?,?,?,?,?)`, event.EventID, event.VideoID, event.LikeDelta, event.CoinDelta, event.FavoriteDelta, event.ShareDelta)
	return err
}

// FindPendingStatOutbox 按事件主键顺序分批读取待投递的互动统计增量。
func (r *sqlRepository) FindPendingStatOutbox(ctx context.Context) ([]mq.VideoStatDelta, error) {
	var rows []mq.VideoStatDelta
	err := r.db.SelectContext(ctx, &rows, "SELECT id, video_id, like_delta, coin_delta, favorite_delta, share_delta FROM interaction_stat_outbox ORDER BY id LIMIT 100")
	return rows, err
}

// DeleteStatOutbox 删除已确认投递至 RocketMQ 的互动统计待发记录。
func (r *sqlRepository) DeleteStatOutbox(ctx context.Context, id int64) error {
	_, err := r.db.ExecContext(ctx, "DELETE FROM interaction_stat_outbox WHERE id = ?", id)
	return err
}

// FindFolders 查询指定用户的收藏夹列表（可选仅查询公开收藏夹）。
func (r *sqlRepository) FindFolders(ctx context.Context, userID int64, publicOnly bool) ([]Folder, error) {
	query := "SELECT " + folderColumns + " FROM favorite_folder WHERE user_id = ?"
	if publicOnly {
		query += " AND is_public = 1"
	}
	rows := []Folder{}
	err := r.db.SelectContext(ctx, &rows, query+" ORDER BY is_default DESC, created_at DESC, id DESC", userID)
	return rows, err
}

// FindFolderByID 按主键查询单个收藏夹，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindFolderByID(ctx context.Context, id int64) (Folder, error) {
	var row Folder
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+folderColumns+" FROM favorite_folder WHERE id = ?", id)
	return row, err
}

// FindDefaultFolder 查询指定用户的默认收藏夹，不存在时返回 sql.ErrNoRows。
func (r *sqlRepository) FindDefaultFolder(ctx context.Context, userID int64) (Folder, error) {
	var row Folder
	err := sqlx.GetContext(ctx, tx.Executor(ctx, r.db), &row, "SELECT "+folderColumns+" FROM favorite_folder WHERE user_id = ? AND is_default = 1", userID)
	return row, err
}

// InsertFolder 插入一条普通收藏夹记录。
func (r *sqlRepository) InsertFolder(ctx context.Context, folder Folder) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "INSERT INTO favorite_folder (id,user_id,title,is_default,is_public,created_at) VALUES (?,?,?,?,?,?)",
		folder.ID, folder.UserID, folder.Title, folder.IsDefault, folder.IsPublic, folder.CreatedAt)
	return err
}

// InsertDefaultFolder 幂等创建用户默认收藏夹并返回最终默认夹主键 ID。
func (r *sqlRepository) InsertDefaultFolder(ctx context.Context, folder Folder) (int64, error) {
	// 并发创建命中唯一索引时，直接返回已有默认夹的 ID。
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, `INSERT INTO favorite_folder (id,user_id,title,is_default,created_at)
		VALUES (?,?,?,1,?) ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)`, folder.ID, folder.UserID, folder.Title, folder.CreatedAt)
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	if id == 0 {
		id = folder.ID
	}
	return id, err
}

// UpdateFolder 更新收藏夹的标题与公开属性。
func (r *sqlRepository) UpdateFolder(ctx context.Context, folder Folder) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "UPDATE favorite_folder SET title = ?, is_public = ? WHERE id = ?", folder.Title, folder.IsPublic, folder.ID)
	return err
}

// FindFavoriteFolderIDs 查询用户将指定视频收藏到的全部收藏夹 ID。
func (r *sqlRepository) FindFavoriteFolderIDs(ctx context.Context, userID, videoID int64) ([]int64, error) {
	var ids []int64
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &ids, "SELECT folder_id FROM favorite_item WHERE user_id = ? AND video_id = ? ORDER BY folder_id", userID, videoID)
	return ids, err
}

// FindVideosByFolder 按收藏时间倒序查询指定收藏夹下的全部视频 ID。
func (r *sqlRepository) FindVideosByFolder(ctx context.Context, folderID int64) ([]int64, error) {
	var ids []int64
	err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &ids, "SELECT video_id FROM favorite_item WHERE folder_id = ? ORDER BY created_at DESC, id DESC", folderID)
	return ids, err
}

// FindFoldersByIDs 按主键批量查询收藏夹列表。
func (r *sqlRepository) FindFoldersByIDs(ctx context.Context, ids []int64) ([]Folder, error) {
	rows := []Folder{}
	if len(ids) == 0 {
		return rows, nil
	}
	query, args, err := sqlx.In("SELECT "+folderColumns+" FROM favorite_folder WHERE id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	err = sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &rows, r.db.Rebind(query), args...)
	return rows, err
}

// InsertFavoriteItem 幂等插入单条收藏关系，返回是否首次插入成功。
func (r *sqlRepository) InsertFavoriteItem(ctx context.Context, id, userID, videoID, folderID int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx,
		"INSERT IGNORE INTO favorite_item (id,folder_id,user_id,video_id) VALUES (?,?,?,?)", id, folderID, userID, videoID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// DeleteFavoriteItem 删除指定收藏夹中的单个视频收藏关系，返回是否删除成功。
func (r *sqlRepository) DeleteFavoriteItem(ctx context.Context, videoID, folderID int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM favorite_item WHERE folder_id = ? AND video_id = ?", folderID, videoID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// ChangeFolderItemCount 原子增减指定收藏夹的视频计数，返回是否命中有效行。
func (r *sqlRepository) ChangeFolderItemCount(ctx context.Context, folderID int64, delta int) (bool, error) {
	query := "UPDATE favorite_folder SET item_count = item_count + ? WHERE id = ?"
	if delta < 0 {
		query = "UPDATE favorite_folder SET item_count = GREATEST(item_count + ?, 0) WHERE id = ?"
	}
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, query, delta, folderID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// DeleteFolderItems 删除指定收藏夹下的全部收藏明细。
func (r *sqlRepository) DeleteFolderItems(ctx context.Context, id int64) error {
	_, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM favorite_item WHERE folder_id = ?", id)
	return err
}

// DeleteFolder 删除单个收藏夹记录，返回是否删除成功。
func (r *sqlRepository) DeleteFolder(ctx context.Context, id int64) (bool, error) {
	result, err := tx.Executor(ctx, r.db).ExecContext(ctx, "DELETE FROM favorite_folder WHERE id = ?", id)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// FindStillFavorited 批量检查一组视频是否仍存在于指定用户的其他收藏夹中。
func (r *sqlRepository) FindStillFavorited(ctx context.Context, userID int64, ids []int64) (map[int64]bool, error) {
	result := make(map[int64]bool, len(ids))
	for i := 0; i < len(ids); i += 500 {
		query, args, err := sqlx.In("SELECT DISTINCT video_id FROM favorite_item WHERE user_id = ? AND video_id IN (?)", userID, ids[i:min(i+500, len(ids))])
		if err != nil {
			return nil, err
		}
		var existing []int64
		if err := sqlx.SelectContext(ctx, tx.Executor(ctx, r.db), &existing, r.db.Rebind(query), args...); err != nil {
			return nil, err
		}
		for _, id := range existing {
			result[id] = true
		}
	}
	return result, nil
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

// FindHistoryRows 查询用户的观看历史记录（videoID>0 时仅查指定视频）。
func (r *sqlRepository) FindHistoryRows(ctx context.Context, userID, videoID int64) ([]mq.WatchHistoryEvent, error) {
	query := "SELECT id, user_id, video_id, part_id, progress_sec, watched_at FROM watch_history WHERE user_id = ?"
	args := []any{userID}
	if videoID != 0 {
		query += " AND video_id = ?"
		args = append(args, videoID)
	}
	var rows []mq.WatchHistoryEvent
	err := r.db.SelectContext(ctx, &rows, query, args...)
	return rows, err
}

// DeleteHistoryRows 删除用户在截止时间之前的全部或单条视频观看历史。
func (r *sqlRepository) DeleteHistoryRows(ctx context.Context, userID, videoID int64, cutoff time.Time) error {
	query := "DELETE FROM watch_history WHERE user_id = ? AND watched_at <= ?"
	args := []any{userID, cutoff}
	if videoID != 0 {
		query += " AND video_id = ?"
		args = append(args, videoID)
	}
	_, err := r.db.ExecContext(ctx, query, args...)
	return err
}

// UpsertHistoryBatch 批量按时间与事件 ID 幂等合并写入观看历史记录。
func (r *sqlRepository) UpsertHistoryBatch(ctx context.Context, rows []mq.WatchHistoryEvent) error {
	if len(rows) == 0 {
		return nil
	}
	var query strings.Builder
	query.WriteString("INSERT INTO watch_history (id,user_id,video_id,part_id,progress_sec,watched_at) VALUES ")
	args := make([]any, 0, len(rows)*6)
	for i, row := range rows {
		if i != 0 {
			query.WriteByte(',')
		}
		query.WriteString("(?,?,?,?,?,?)")
		args = append(args, row.ID, row.UserID, row.VideoID, row.PartID, row.Progress, row.WatchedAt)
	}
	// watched_at 与 ID 最后更新，前面的字段都按原记录判断新旧。
	const newer = "(incoming.watched_at > watch_history.watched_at OR (incoming.watched_at = watch_history.watched_at AND incoming.id > watch_history.id))"
	query.WriteString(" AS incoming ON DUPLICATE KEY UPDATE ")
	for _, field := range []string{"part_id", "progress_sec", "id"} {
		query.WriteString(field + " = IF(" + newer + ", incoming." + field + ", watch_history." + field + "), ")
	}
	query.WriteString("watched_at = GREATEST(watch_history.watched_at, incoming.watched_at)")
	_, err := r.db.ExecContext(ctx, query.String(), args...)
	return err
}
