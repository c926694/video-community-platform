package infra_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"

	"simple_bilibili/backend/internal/infra/metrics"
)

// TestRecorderScrape 验证 Prometheus 指标采集涵盖 HTTP、WS、转码、MQ、缓存与连接池维度。
func TestRecorderScrape(t *testing.T) {
	t.Parallel()
	db, err := sqlx.Open("mysql", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.SetMaxOpenConns(7)
	recorder := metrics.New(db)
	recorder.HTTPStarted()
	recorder.HTTPStarted()
	recorder.HTTPFinished("GET", "/users/:id", "10001", 100*time.Millisecond)
	recorder.AddWSConnections(2)
	recorder.AddWSConnections(-1)
	recorder.AddWSRooms(1)
	recorder.DanmakuBroadcast()
	recorder.WSDroppedClient()
	recorder.TranscodeStarted()
	for _, result := range []string{metrics.TranscodeSuccess, metrics.TranscodeRetry, metrics.TranscodeFailed} {
		recorder.TranscodeStarted()
		recorder.TranscodeFinished(result, 2*time.Second)
	}
	failed := errors.New("处理失败")
	recorder.RecordMQConsume("topicA", "groupA", 3, 200*time.Millisecond, nil)
	recorder.RecordMQConsume("topicA", "groupA", 2, 100*time.Millisecond, failed)
	recorder.RecordCacheLookup("video_detail", true)
	recorder.RecordCacheLookup("video_detail", false)

	scrape := httptest.NewRecorder()
	recorder.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape.Code != http.StatusOK || !strings.HasPrefix(scrape.Header().Get("Content-Type"), "text/plain") {
		t.Fatalf("指标响应为 HTTP %d，Content-Type %q", scrape.Code, scrape.Header().Get("Content-Type"))
	}
	body := scrape.Body.String()
	want := []string{
		"# TYPE go_goroutines gauge",
		`go_sql_max_open_connections{db_name="simple_bilibili"} 7`,
		`bilibili_http_requests_total{code="10001",method="GET",route="/users/:id"} 1`,
		`bilibili_http_request_duration_seconds_count{method="GET",route="/users/:id"} 1`,
		"bilibili_http_requests_in_flight 1",
		"bilibili_ws_connections_active 1",
		"bilibili_ws_rooms_active 1",
		"bilibili_ws_danmaku_broadcast_total 1",
		"bilibili_ws_dropped_clients_total 1",
		"bilibili_video_transcode_in_flight 1",
		"bilibili_video_transcode_duration_seconds_count 3",
		`bilibili_video_transcode_total{result="success"} 1`,
		`bilibili_video_transcode_total{result="retry"} 1`,
		`bilibili_video_transcode_total{result="failed"} 1`,
		`bilibili_mq_consume_total{group="groupA",result="success",topic="topicA"} 3`,
		`bilibili_mq_consume_total{group="groupA",result="error",topic="topicA"} 2`,
		`bilibili_mq_consume_duration_seconds_count{group="groupA",topic="topicA"} 2`,
		`bilibili_cache_lookup_total{cache="video_detail",result="hit"} 1`,
		`bilibili_cache_lookup_total{cache="video_detail",result="miss"} 1`,
	}
	if runtime.GOOS == "linux" {
		want = append(want, "# TYPE process_cpu_seconds_total counter")
	}
	for _, line := range want {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("指标输出缺少 %q", line)
		}
	}
	for _, bucket := range prometheus.DefBuckets {
		bound := strconv.FormatFloat(bucket, 'f', -1, 64)
		if !strings.Contains(body, `bilibili_http_request_duration_seconds_bucket{method="GET",route="/users/:id",le="`+bound+`"}`) {
			t.Errorf("HTTP 耗时直方图缺少分桶 %s", bound)
		}
	}
	for _, bound := range []string{"1", "3", "5", "10", "30", "60", "120", "300", "600", "+Inf"} {
		if !strings.Contains(body, `bilibili_video_transcode_duration_seconds_bucket{le="`+bound+`"}`) {
			t.Errorf("转码耗时直方图缺少分桶 %s", bound)
		}
	}
}

// TestRecorderRegistryIsolation 验证多个指标记录器实例的 Registry 相互隔离。
func TestRecorderRegistryIsolation(t *testing.T) {
	t.Parallel()
	first, second := metrics.New(nil), metrics.New(nil)
	first.AddWSConnections(4)
	first.RecordCacheLookup("video_detail", true)
	for _, item := range []struct {
		recorder *metrics.Recorder
		want     string
	}{
		{first, "bilibili_ws_connections_active 4\n"},
		{second, "bilibili_ws_connections_active 0\n"},
	} {
		scrape := httptest.NewRecorder()
		item.recorder.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if !strings.Contains(scrape.Body.String(), item.want) || strings.Contains(scrape.Body.String(), "go_sql_") {
			t.Fatalf("独立注册表未返回期望值 %q", item.want)
		}
		if item.recorder == second && strings.Contains(scrape.Body.String(), "bilibili_cache_lookup_total") {
			t.Fatal("第二个注册表包含第一个注册表的缓存指标")
		}
	}
}

// TestNilRecorder 验证空指针 Recorder 调用所有埋点方法均安全空操作。
func TestNilRecorder(t *testing.T) {
	var recorder *metrics.Recorder
	recorder.HTTPStarted()
	recorder.HTTPFinished("GET", "/users/:id", "0", 0)
	recorder.AddWSConnections(1)
	recorder.AddWSRooms(1)
	recorder.DanmakuBroadcast()
	recorder.WSDroppedClient()
	recorder.TranscodeStarted()
	recorder.TranscodeFinished(metrics.TranscodeSuccess, 0)
	recorder.RecordMQConsume("topicA", "groupA", 1, 0, nil)
	recorder.RecordCacheLookup("video_detail", true)
}
