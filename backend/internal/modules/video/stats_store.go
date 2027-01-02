package video

import (
	"context"
	"fmt"
	"strings"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/tx"
)

func (s *Store) hotRankingCutover(ctx context.Context) (int64, error) {
	var seconds int64
	err := s.db.GetContext(ctx, &seconds, "SELECT UNIX_TIMESTAMP(applied_at) FROM schema_migrations WHERE version = ?", "0012_decayed_hot_ranking.up.sql")
	return seconds * 1000, err
}

func (s *Store) hotScore(ctx context.Context, videoID int64) (float64, error) {
	var score float64
	err := sqlx.GetContext(ctx, tx.Executor(ctx, s.db), &score, "SELECT hot_score FROM video_stat WHERE video_id = ?", videoID)
	return score, err
}

func (s *Store) setHotScore(ctx context.Context, videoID int64, score float64) error {
	_, err := tx.Executor(ctx, s.db).ExecContext(ctx, "UPDATE video_stat SET hot_score = ? WHERE video_id = ?", score, videoID)
	return err
}

func (s *Store) videoCodeByID(ctx context.Context, id int64) (string, error) {
	var bvid string
	err := sqlx.GetContext(ctx, tx.Executor(ctx, s.db), &bvid, "SELECT bv_id FROM video WHERE id = ?", id)
	return bvid, err
}

func (s *Store) insertStatEvent(ctx context.Context, id, videoID int64) (bool, error) {
	result, err := tx.Executor(ctx, s.db).ExecContext(ctx, "INSERT IGNORE INTO video_stat_event (id, video_id) VALUES (?, ?)", id, videoID)
	if err != nil {
		return false, fmt.Errorf("写入视频统计处理记录: %w", err)
	}
	inserted, err := result.RowsAffected()
	return inserted > 0, err
}

func (s *Store) updateStat(ctx context.Context, event mq.VideoStatDelta) (bool, error) {
	fields := []struct {
		column string
		delta  int64
	}{
		{"play_count", event.PlayDelta}, {"danmaku_count", event.DanmakuDelta}, {"like_count", event.LikeDelta},
		{"coin_count", event.CoinDelta}, {"favorite_count", event.FavoriteDelta}, {"share_count", event.ShareDelta}, {"comment_count", event.CommentDelta},
	}
	updates := make([]string, 0, len(fields))
	args := make([]any, 0, len(fields)+1)
	for _, field := range fields {
		if field.delta == 0 {
			continue
		}
		if field.column == "like_count" {
			updates = append(updates, "like_count = GREATEST(like_count + ?, 0)")
		} else {
			updates = append(updates, field.column+" = "+field.column+" + ?")
		}
		args = append(args, field.delta)
	}
	result, err := tx.Executor(ctx, s.db).ExecContext(ctx, "UPDATE video_stat SET "+strings.Join(updates, ", ")+" WHERE video_id = ?", append(args, event.VideoID)...)
	if err != nil {
		return false, fmt.Errorf("更新视频统计: %w", err)
	}
	changed, err := result.RowsAffected()
	return changed == 1, err
}

// topHotVideoIDs 查询热度排名靠前的视频 ID 列表，供热点点赞计数预热使用。
func (s *Store) topHotVideoIDs(ctx context.Context, limit int) ([]int64, error) {
	if limit <= 0 {
		return nil, nil
	}
	var ids []int64
	err := s.db.SelectContext(ctx, &ids, "SELECT video_id FROM video_stat ORDER BY hot_score DESC, video_id DESC LIMIT ?", limit)
	return ids, err
}
