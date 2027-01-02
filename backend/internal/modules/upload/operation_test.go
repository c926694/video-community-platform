package upload

import (
	"os"
	"strings"
	"testing"
	"time"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/migrations"
)

// TestOperationClaimIntegration 验证用户合并、取消和过期清理无法重复取得同一任务。
func TestOperationClaimIntegration(t *testing.T) {
	name := os.Getenv("BILIBILI_UPLOAD_TEST_DATABASE")
	if name == "" {
		t.Skip("设置独立 BILIBILI_UPLOAD_TEST_DATABASE 和 BILIBILI_USER_TEST_MYSQL_*")
	}
	if !strings.HasSuffix(name, "_test") {
		t.Fatal("限测试数据库")
	}
	// 1. 只在专用库写入当前测试的独立任务。
	ctx := t.Context()
	cfg := config.MySQL{Addr: os.Getenv("BILIBILI_USER_TEST_MYSQL_ADDR"), User: os.Getenv("BILIBILI_USER_TEST_MYSQL_USER"), Password: os.Getenv("BILIBILI_USER_TEST_MYSQL_PASSWORD"), Database: name, ConnectTimeout: 5 * time.Second, MaxOpenConns: 4}
	if err := mysql.Migrate(ctx, cfg, migrations.FS); err != nil {
		t.Fatal(err)
	}
	db, err := mysql.Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	repo := NewRepository(db)
	id := time.Now().UnixNano()
	if err := repo.Insert(ctx, task{ID: id, UserID: 1, FileHash: strings.Repeat("a", 64), ObjectKey: "test/claim"}); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DELETE FROM upload_task WHERE id = ?", id)
	// 2. 最后一片上传完毕，合并与用户取消同时到达。
	start := make(chan struct{})
	results := make(chan int, 2)
	for _, state := range []int{statusMerging, statusCanceling} {
		go func() {
			<-start
			ok, err := repo.Transition(ctx, id, statusUploading, state, time.Time{})
			if err != nil {
				t.Error(err)
			}
			if !ok {
				results <- 0
				return
			}
			results <- state
		}()
	}
	close(start)
	a, b := <-results, <-results
	if (a == 0) == (b == 0) {
		t.Fatalf("只有一个请求应当取得任务，得到 %d 和 %d", a, b)
	}
	// 3. 模拟外部操作仍在执行，超过原来的接管时间也不能重复合并或清理。
	db.MustExec("UPDATE upload_task SET updated_at = CURRENT_TIMESTAMP() - INTERVAL 2 DAY WHERE id=?", id)
	for _, state := range []int{statusMerging, statusCanceling} {
		if ok, err := repo.Transition(ctx, id, statusUploading, state, time.Now().Add(-24*time.Hour)); err != nil || ok {
			t.Fatalf("未决操作被覆盖 %d: %v", state, err)
		}
	}
	record, err := repo.FindByID(ctx, id)
	if err != nil || record.Status != a+b {
		t.Fatalf("原操作未保留: %+v %v", record, err)
	}
}
