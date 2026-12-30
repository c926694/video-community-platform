package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/bootstrap"
	"simple_bilibili/backend/internal/infra/rocketmq"
	"simple_bilibili/backend/internal/mq"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

var applyBatch func(context.Context, *bootstrap.App, []rocketmq.Message) error
var refreshRanks func(context.Context, *bootstrap.App) error
var initialScore func(float64, time.Time) float64

// 两个版本使用独立的数据库，复用同一组稿件和事件分布。
func (s *suite) scaleRanks(ctx context.Context, app *bootstrap.App) error {
	ids, err := snowflake.New(472)
	if err != nil {
		return err
	}
	previous := 1
	for _, size := range []int{100000, 500000, 1000000} {
		if err := s.seedRanks(ctx, previous, size); err != nil {
			return err
		}
		previous = size
		for _, n := range []int{100, 1000, 10000} {
			batch := make([]rocketmq.Message, n)
			for i := range batch {
				body, err := json.Marshal(mq.VideoStatDelta{EventID: ids.Next(), VideoID: int64(i + 1), PlayDelta: 1})
				if err != nil {
					return err
				}
				batch[i].Body = body
			}
			if err := s.rankWindow(ctx, app, size, batch); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *suite) seedRanks(ctx context.Context, first, size int) error {
	// 基础数据中已有一条稿件，使用真实发布时间和相同初始播放数。
	now := time.Now()
	score := initialScore(1, now)
	if first == 1 && refreshRanks == nil {
		initial := initialScore(3*seedComments, now)
		if _, err := s.db.ExecContext(ctx, "UPDATE video_stat SET hot_score=? WHERE video_id=?", initial, s.data.videoID); err != nil {
			return err
		}
		for _, key := range []string{"video:hot:decay:0", "video:hot:decay:1"} {
			if err := s.redis.ZAdd(ctx, key, redis.Z{Score: initial, Member: fmt.Sprintf("%019d", s.data.videoID)}).Err(); err != nil {
				return err
			}
		}
	}
	for start := first; start < size; start += 1000 {
		end := min(start+999, size-1)
		if _, err := s.db.ExecContext(ctx, `INSERT INTO video (id,bv_id,author_id,category_id,title,duration_sec,status,published_at)
 WITH RECURSIVE seq(n) AS (SELECT CAST(? AS SIGNED) UNION ALL SELECT n+1 FROM seq WHERE n<?)
 SELECT n,CONCAT('BV',LPAD(n,10,'0')),?,1,CONCAT('热榜测试',n),120,3,CURRENT_TIMESTAMP FROM seq`, start, end, s.data.hot.id); err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, "INSERT INTO video_stat (video_id,play_count,hot_score) SELECT id,1,? FROM video WHERE id BETWEEN ? AND ?", score, start, end); err != nil {
			return err
		}
		if refreshRanks == nil {
			entries := make([]redis.Z, 0, end-start+1)
			for id := start; id <= end; id++ {
				entries = append(entries, redis.Z{Score: score, Member: fmt.Sprintf("%019d", id)})
			}
			for _, key := range []string{"video:hot:decay:0", "video:hot:decay:1"} {
				if err := s.redis.ZAdd(ctx, key, entries...).Err(); err != nil {
					return err
				}
			}
		}
	}
	return s.expectCount(ctx, size, "SELECT COUNT(*) FROM video WHERE status=3")
}

func (s *suite) sqlStats(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, "SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_select','Com_update','Com_insert','Innodb_rows_read','Innodb_rows_updated','Innodb_rows_inserted')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stats := map[string]int64{}
	for rows.Next() {
		var key string
		var value int64
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		stats[key] = value
	}
	return stats, rows.Err()
}

func (s *suite) rankWindow(ctx context.Context, app *bootstrap.App, size int, batch []rocketmq.Message) error {
	n := len(batch)
	query := "SELECT SUM(play_count) FROM video_stat WHERE video_id BETWEEN 1 AND ?"
	before, err := s.count(ctx, query, n)
	if err != nil {
		return err
	}
	stats, err := s.sqlStats(ctx)
	if err != nil {
		return err
	}
	cpu := cpuSeconds()
	start := time.Now()
	for i := 0; i < n; i += 64 {
		if err := applyBatch(ctx, app, batch[i:min(n, i+64)]); err != nil {
			return err
		}
	}
	syncTime := time.Since(start)
	mode := "incremental"
	if refreshRanks != nil {
		mode = "full"
		if err := refreshRanks(ctx, app); err != nil {
			return err
		}
	}
	elapsed := time.Since(start)
	used := cpuSeconds() - cpu
	after, err := s.sqlStats(ctx)
	if err != nil {
		return err
	}
	for k, v := range stats {
		after[k] -= v
	}
	if err := s.expectCount(ctx, before+n, query, n); err != nil {
		return err
	}
	if err := s.checkRanks(ctx, n, size); err != nil {
		return err
	}
	return s.report.Encode(map[string]any{
		"event":         "rank",
		"mode":          mode,
		"videos":        size,
		"events":        n,
		"consume_ms":    milliseconds(syncTime),
		"ready_ms":      milliseconds(elapsed),
		"go_busy_cores": used / elapsed.Seconds(),
		"mysql":         after,
	})
}

func (s *suite) checkRanks(ctx context.Context, n, size int) error {
	if refreshRanks != nil {
		if err := s.expectCount(ctx, size, "SELECT COUNT(*) FROM video_stat WHERE hot_score>0"); err != nil {
			return err
		}
		for key, limit := range map[string]int{"recommend:rank:all": 100, "recommend:rank:cat:{1}": 50} {
			raw, err := s.redis.Get(ctx, key).Bytes()
			if err != nil {
				return err
			}
			var snap struct{ IDs []int64 }
			if err := json.Unmarshal(raw, &snap); err != nil {
				return err
			}
			if len(snap.IDs) != limit {
				return fmt.Errorf("榜单 %s 条数 %d", key, len(snap.IDs))
			}
		}
		return nil
	}
	var scores []float64
	if err := s.db.SelectContext(ctx, &scores, "SELECT hot_score FROM video_stat WHERE video_id BETWEEN 1 AND ? ORDER BY video_id", n); err != nil {
		return err
	}
	if len(scores) != n {
		return fmt.Errorf("统计行数 %d", len(scores))
	}
	members := make([]string, n)
	for i := range members {
		members[i] = fmt.Sprintf("%019d", i+1)
	}
	for _, key := range []string{"video:hot:decay:0", "video:hot:decay:1"} {
		card, err := s.redis.ZCard(ctx, key).Result()
		if err != nil {
			return err
		}
		if card != int64(size) {
			return fmt.Errorf("榜单 %s 共 %d 条，期望 %d", key, card, size)
		}
		actual, err := s.redis.ZMScore(ctx, key, members...).Result()
		if err != nil {
			return err
		}
		for i, score := range scores {
			if score <= 0 || actual[i] != score {
				return fmt.Errorf("榜单 %s 视频 %d 分数不符", key, i+1)
			}
		}
	}
	return nil
}
