package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/migrations"
)

// 使用 build_scale.py 的 overlay 计数。每轮先确认删除成功，等待全部响应后再验证该轮回源。
func TestDetailEvictionBursts(t *testing.T) {
	addr, cacheAddr := os.Getenv("BLOOM_TEST_MYSQL_ADDR"), os.Getenv("BLOOM_TEST_REDIS_ADDR")
	if addr == "" || cacheAddr == "" || sourceReads == nil {
		t.Skip("需要压测 overlay、独立 MySQL bloom_burst_test 和 Redis DB 12")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg := config.MySQL{Addr: addr, User: "root", Password: os.Getenv("BLOOM_TEST_MYSQL_PASSWORD"), Database: "bloom_burst_test", MaxOpenConns: 16, MaxIdleConns: 16, ConnectTimeout: 5 * time.Second}
	if err := mysql.Migrate(ctx, cfg, migrations.FS); err != nil {
		t.Fatal(err)
	}
	db, err := mysql.Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cache := redis.NewClient(&redis.Options{Addr: cacheAddr, DB: 12})
	defer cache.Close()
	if n, err := cache.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Fatal("需要独立空 Redis DB 12", n, err)
	}
	var n int
	if err := db.GetContext(ctx, &n, "SELECT COUNT(*) FROM video"); err != nil || n != 0 {
		t.Fatal("需要空稿件表", n, err)
	}
	key := "video:detail:{" + videoCode + "}"
	defer cache.Del(t.Context(), key, "video:{bv-bloom}:v1:live", "video:{bv-bloom}:v1:next")
	db.MustExec("INSERT INTO user(id,username,nickname,password_hash) VALUES (1,'bench','bench','x')")
	defer db.Exec("DELETE FROM user WHERE id=1")
	db.MustExec("INSERT INTO video(id,bv_id,title,status,author_id) VALUES (2,?,?,3,1)", videoCode, originalTitle)
	defer db.Exec("DELETE FROM video WHERE id=2")
	db.MustExec("INSERT INTO video_part(id,video_id,part_index,title,duration_sec,raw_object_key,transcode_status) VALUES (3,2,1,'test',10,'test',2)")
	defer db.Exec("DELETE FROM video_part WHERE id=3")
	users := user.NewService(user.NewRepository(db), user.NewSessionStore(cache), user.NewCheckinStore(cache), nil, nil, nil, slog.Default())
	videos := video.NewService(video.NewRepository(db), video.NewBloomStore(cache), video.NewHotRankStore(cache), cache, users, nil, nil, nil, nil, slog.Default(), nil, nil)
	done := make(chan error, 1)
	go func() { done <- videos.RunDetailBloom(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	if err := waitFor(ctx, 5*time.Second, "构建布隆过滤器", func() (bool, error) {
		count, err := cache.Exists(ctx, "video:{bv-bloom}:v1:live").Result()
		return count == 1, err
	}); err != nil {
		t.Fatal(err)
	}
	const cycles, concurrent = 180, 1000
	gin.SetMode(gin.ReleaseMode)
	g := gin.New()
	pass := func(c *gin.Context) { c.Next() }
	video.RegisterRoutes(g.Group("/api/v1"), video.NewHandler(videos, slog.Default()), pass, pass, pass)
	// 分批预建 TCP 连接，避免把本机监听队列溢出算作详情服务故障。
	ready := make(chan struct{}, concurrent)
	release := make(chan struct{})
	g.GET("/warm", func(c *gin.Context) { ready <- struct{}{}; <-release; c.JSON(200, gin.H{"code": 0}) })
	server := httptest.NewServer(g)
	defer server.Close()
	api := httpAPI{base: server.URL, client: &http.Client{Timeout: 25 * time.Second, Transport: &http.Transport{MaxIdleConns: 2048, MaxIdleConnsPerHost: 2048, IdleConnTimeout: 90 * time.Second}}}
	defer api.client.CloseIdleConnections()
	var warm sync.WaitGroup
	for range concurrent / 40 {
		for range 40 {
			warm.Add(1)
			go func() {
				defer warm.Done()
				if err := api.call(ctx, "GET", "/warm", "", "", nil, nil); err != nil {
					t.Error(err)
				}
			}()
		}
		timer := time.NewTimer(5 * time.Second)
		for range 40 {
			select {
			case <-ready:
			case <-timer.C:
				close(release)
				warm.Wait()
				t.Fatal("连接预热超时")
			}
		}
		timer.Stop()
	}
	close(release)
	warm.Wait()
	read := func() {
		var d videoDetail
		if err := api.call(ctx, "GET", videoPath, "", "", nil, &d); err != nil || d.ID != 2 || d.Title != originalTitle || len(d.Parts) != 1 || d.Parts[0].ID != 3 {
			t.Errorf("详情不符: %v %v", d, err)
		}
	}
	read()
	for cycle := 1; cycle <= cycles; cycle++ {
		if deleted, err := cache.Del(ctx, key).Result(); err != nil || deleted != 1 {
			t.Fatalf("第 %d 轮删除失败: %d %v", cycle, deleted, err)
		}
		before := sourceReads()
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range concurrent {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; read() }()
		}
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
		if got := sourceReads() - before; got != 1 {
			t.Fatalf("第 %d 轮回源 %d 次", cycle, got)
		}
	}
	t.Logf("%d 轮，每轮 %d 个并发请求，逐轮验证均回源一次", cycles, concurrent)
}
