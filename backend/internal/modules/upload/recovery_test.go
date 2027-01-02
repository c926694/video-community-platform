package upload

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/migrations"
)

// TestLateMergeIntegration 模拟客户端停止等待后，MinIO 仍然完成已经收到的合并请求。
func TestLateMergeIntegration(t *testing.T) {
	name, endpoint := os.Getenv("BILIBILI_UPLOAD_TEST_DATABASE"), os.Getenv("BILIBILI_USER_TEST_MINIO_ENDPOINT")
	if name == "" || endpoint == "" {
		t.Skip("需要独立上传测试数据库和 MinIO")
	}
	if !strings.HasSuffix(name, "_test") {
		t.Fatal("限测试数据库")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.MySQL{Addr: os.Getenv("BILIBILI_USER_TEST_MYSQL_ADDR"), User: os.Getenv("BILIBILI_USER_TEST_MYSQL_USER"), Password: os.Getenv("BILIBILI_USER_TEST_MYSQL_PASSWORD"), Database: name, ConnectTimeout: 5 * time.Second, MaxOpenConns: 4}
	must(mysql.Migrate(ctx, cfg, migrations.FS))
	db, err := mysql.Connect(ctx, cfg)
	must(err)
	defer db.Close()
	// 1. 代理只延迟合并请求。上传、查询、最终合并都走真实 MinIO。
	target, err := url.Parse("http://" + endpoint)
	must(err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	ready, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	var merges, aborts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("uploadId") != "" {
			if r.Method == "DELETE" {
				aborts.Add(1)
			}
			if r.Method == "POST" && merges.Add(1) == 1 {
				defer close(done)
				data, e := io.ReadAll(r.Body)
				if e != nil {
					t.Error(e)
					return
				}
				r = r.WithContext(ctx)
				r.Body = io.NopCloser(bytes.NewReader(data))
				close(ready)
				select {
				case <-release:
				case <-ctx.Done():
					return
				}
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	defer server.Close()
	defer resume()
	conf := config.MinIO{Endpoint: strings.TrimPrefix(server.URL, "http://"), Bucket: "upload-test-" + strings.ToLower(rand.Text()), AccessKey: os.Getenv("BILIBILI_USER_TEST_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("BILIBILI_USER_TEST_MINIO_SECRET_KEY")}
	storage, err := minio.Connect(ctx, conf)
	must(err)
	admin, err := miniogo.New(endpoint, &miniogo.Options{Creds: credentials.NewStaticV4(conf.AccessKey, conf.SecretKey, "")})
	must(err)
	defer admin.RemoveBucket(ctx, conf.Bucket)
	ids, err := snowflake.New(901)
	must(err)
	svc := NewService(NewRepository(db), storage, nil, ids, slog.Default(), CleanupConfig{})
	payload := []byte("late completion")
	input := videoInput{FileName: "test.mp4", ContentType: "video/mp4", FileHash: fmt.Sprintf("%x", sha256.Sum256(payload)), FileSize: int64(len(payload)), extension: ".mp4"}
	init, err := svc.InitVideo(ctx, 1, input)
	must(err)
	defer db.Exec("DELETE FROM upload_task WHERE id=?", init.TaskID)
	defer storage.RemoveObject(ctx, init.ObjectKey)
	parts, err := svc.PartURLs(ctx, 1, init.TaskID, []int{1})
	must(err)
	req, err := http.NewRequestWithContext(ctx, "PUT", parts.URLs[0].UploadURL, bytes.NewReader(payload))
	must(err)
	res, err := http.DefaultClient.Do(req)
	must(err)
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	// 2. 客户端超时后，重复完成、取消、过期清理都不能破坏正在合并的任务。
	work, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { _, err := svc.Complete(work, 1, init.TaskID, nil); result <- err }()
	select {
	case <-ready:
	case err := <-result:
		t.Fatalf("合并请求提前返回 %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("请求取消后返回 %v", err)
	}
	db.MustExec("UPDATE upload_task SET updated_at=CURRENT_TIMESTAMP()-INTERVAL 2 DAY WHERE id=?", init.TaskID)
	retry, err := svc.Complete(ctx, 1, init.TaskID, nil)
	must(err)
	if retry.Status != statusMerging {
		t.Fatal("误报合并完成", retry.Status)
	}
	if err := svc.Abort(ctx, 1, init.TaskID); !errors.Is(err, httptransport.ErrInvalidUploadState) {
		t.Fatal("取消覆盖合并", err)
	}
	must(svc.inspectTasks(ctx, statusUploading, time.Now().Add(-24*time.Hour)))
	must(svc.inspectTasks(ctx, statusMerging, time.Now().Add(time.Second)))
	if merges.Load() != 1 || aborts.Load() != 0 {
		t.Fatalf("合并 %d 次，取消 %d 次", merges.Load(), aborts.Load())
	}
	// 3. 放行原请求，由后台发现成品。重复提交必须得到同一任务的完成回执。
	resume()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	must(svc.inspectTasks(ctx, statusMerging, time.Now().Add(time.Second)))
	row, err := svc.repo.FindByID(ctx, init.TaskID)
	must(err)
	if row.Status != statusCompleted {
		t.Fatal("未恢复合并成功状态", row.Status)
	}
	retry, err = svc.Complete(ctx, 1, init.TaskID, nil)
	must(err)
	if retry.Status != statusCompleted || retry.ObjectKey != init.ObjectKey || merges.Load() != 1 {
		t.Fatal("重复合并回执不符", retry)
	}
}
