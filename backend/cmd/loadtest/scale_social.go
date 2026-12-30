package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"simple_bilibili/backend/internal/pkg/password"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

var fanoutDone <-chan int64
var publishedCount func() int64

// 前 500 名读者使用已有账号，其余粉丝分批创建。各规模共用同一批读者。
func (s *suite) scaleSocial(ctx context.Context) error {
	ids, err := snowflake.New(471)
	if err != nil {
		return err
	}
	hash, err := password.Hash(fixturePassword)
	if err != nil {
		return err
	}
	sizes := []int{1000, 10000, 100000, 500000, 1000000}
	readers := s.data.fans[:500]
	var readErr error
	for i, size := range sizes {
		author := actor{id: ids.Next(), username: fmt.Sprintf("scale_%d", size)}
		tokens, err := s.tokens.Issue(author.id)
		if err != nil {
			return err
		}
		author.access = tokens.Access.Value
		if _, err := s.db.ExecContext(ctx, "INSERT INTO user (id,username,nickname,password_hash,avatar_url,follower_count) VALUES (?,?,?,?,?,?)", author.id, author.username, author.username, hash, "/avatars/default.webp", size); err != nil {
			return err
		}
		previous := len(readers)
		if i > 0 {
			previous = sizes[i-1]
		}
		// 分批提交，限制单个事务的行数。
		for start := previous - len(readers) + 1; start <= size-len(readers); start += 1000 {
			end := min(start+999, size-len(readers))
			if _, err := s.db.ExecContext(ctx, `INSERT INTO user (id,username,nickname,password_hash,avatar_url,following_count)
 WITH RECURSIVE seq(n) AS (SELECT CAST(? AS SIGNED) UNION ALL SELECT n+1 FROM seq WHERE n<?)
 SELECT n,CONCAT('scale_fan_',n),CONCAT('粉丝',n),?,'/avatars/default.webp',? FROM seq`, start, end, hash, 0); err != nil {
				return err
			}
		}
		var follows [][]any
		for _, reader := range readers {
			follows = append(follows, []any{ids.Next(), reader.id, author.id})
		}
		if err := batchInsert(ctx, s.db, "INSERT INTO user_follow (id,follower_id,followee_id) VALUES ", follows); err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, "UPDATE user SET following_count=following_count+1 WHERE id BETWEEN ? AND ?", readers[0].id, readers[len(readers)-1].id); err != nil {
			return err
		}
		for start := 1; start <= size-len(readers); start += 5000 {
			end := min(start+4999, size-len(readers))
			if _, err := s.db.ExecContext(ctx, "UPDATE user SET following_count=following_count+1 WHERE id BETWEEN ? AND ?", start, end); err != nil {
				return err
			}
			if _, err := s.db.ExecContext(ctx, `INSERT INTO user_follow (id,follower_id,followee_id)
 SELECT id+?,id,? FROM user WHERE id BETWEEN ? AND ?`, (i+1)*1000000, author.id, start, end); err != nil {
				return err
			}
		}

		if err := s.expectCount(ctx, size, "SELECT COUNT(*) FROM user_follow WHERE followee_id=?", author.id); err != nil {
			return err
		}
		ids, err := s.distribute(ctx, author, size)
		if err != nil {
			return err
		}
		readErr = errors.Join(readErr, s.readFeed(ctx, author, size, ids))
	}
	return readErr
}

func (s *suite) distribute(ctx context.Context, author actor, size int) ([]int64, error) {
	posts := 1
	if size == 500000 {
		posts = 10
	}
	pending := make(map[int64]bool)
	publishedIDs := make([]int64, 0, posts)
	sentBefore := publishedCount()
	var pacing time.Duration
	begin := time.Now()
	for i := range posts {
		// 发布接口对同一作者使用 10 秒内最多 3 条的滑动窗口。
		if i > 0 && i%3 == 0 {
			pause := time.Now()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(10 * time.Second):
			}
			pacing += time.Since(pause)
		}
		var item dynamicItem
		if err := s.publishDynamic(ctx, author, fmt.Sprintf("分发测试 %d %d", size, i), nil, &item); err != nil {
			return nil, err
		}
		pending[item.ID] = true
		publishedIDs = append(publishedIDs, item.ID)
	}
	published := time.Since(begin)
	sent := publishedCount() - sentBefore
	backlog := posts - len(fanoutDone)
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case id := <-fanoutDone:
			if !pending[id] {
				return nil, fmt.Errorf("收到未预期的动态 %d", id)
			}
			delete(pending, id)
		}
	}
	elapsed := time.Since(begin)
	rows, err := s.count(ctx, "SELECT COUNT(*) FROM dynamic_inbox WHERE author_id=? AND receiver_id<>?", author.id, author.id)
	if err != nil {
		return nil, err
	}
	expected := posts * size
	if *scale == "mixed" && size >= 5000 {
		expected = 0
	}
	if err := verify(rows == expected, "粉丝收件箱 %d 条，期望 %d", rows, expected); err != nil {
		return nil, err
	}
	if err := s.expectCount(ctx, posts, "SELECT COUNT(*) FROM dynamic_inbox WHERE receiver_id=? AND author_id=?", author.id, author.id); err != nil {
		return nil, err
	}
	if err := s.report.Encode(map[string]any{
		"event":                   "distribution",
		"mode":                    *scale,
		"followers":               size,
		"posts":                   posts,
		"pacing_ms":               milliseconds(pacing),
		"http_ms":                 milliseconds(published - pacing),
		"after_publish_ms":        milliseconds(elapsed - published),
		"publish_ms":              milliseconds(published),
		"outstanding_at_publish":  backlog,
		"broker_acked_at_publish": sent,
		"completion_ms":           milliseconds(elapsed),
		"fan_rows":                rows,
	}); err != nil {
		return nil, err
	}
	return publishedIDs, nil
}
func (s *suite) readFeed(ctx context.Context, author actor, size int, ids []int64) error {
	read := func(worker, index int) error {
		var page dynamicPage
		if err := s.api.call(ctx, "GET", dynamicsPath+"/feed?page_size=20", s.data.fans[worker].access, "", nil, &page); err != nil {
			return err
		}
		if len(page.Items) == 0 || page.Items[0].ID != ids[len(ids)-1] {
			return fmt.Errorf("读者 %d 未读到最新动态", worker)
		}
		seen := map[int64]bool{}
		count := 0
		for _, item := range page.Items {
			if seen[item.ID] {
				return fmt.Errorf("动态重复 %d", item.ID)
			}
			seen[item.ID] = true
			if item.Author.ID == author.id {
				count++
			}
		}
		for _, id := range ids {
			if !seen[id] {
				return fmt.Errorf("读者 %d 缺少动态 %d", worker, id)
			}
		}
		return verify(count == len(ids), "读者 %d 收到 %d 条，期望 %d", worker, count, len(ids))
	}
	// 分发耗时可能超过 HTTP 空闲连接有效期。各档按相同步骤重新预热。
	var warmErr error
	for clients := 100; clients <= 500; clients += 100 {
		_, err := s.load(ctx, fmt.Sprintf("%s_warm_%d_%d", *scale, size, clients), clients, clients, read)
		warmErr = errors.Join(warmErr, err)
	}
	_, err := s.load(ctx, fmt.Sprintf("%s_feed_%d", *scale, size), 10000, 500, read)
	return errors.Join(warmErr, err)
}
