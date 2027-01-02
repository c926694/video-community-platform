package infra_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"

	"simple_bilibili/backend/internal/bootstrap"
	"simple_bilibili/backend/internal/infra/logger"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
	ws "simple_bilibili/backend/internal/transport/websocket"
)

// TestRouterResponses 验证在线路由引擎的健康检查、404/405 统一 200 封装、panic 恢复及指标与 trace_id 联动。
func TestRouterResponses(t *testing.T) {
	var logs bytes.Buffer
	router := bootstrap.NewRouter(metrics.New(nil), slog.New(logger.NewHandler(&logs, nil)))
	router.GET("/panic", func(c *gin.Context) {
		panic("触发异常恢复")
	})
	router.GET("/panic-after-response", func(c *gin.Context) {
		httptransport.OK(c, nil)
		panic("响应发送后触发异常恢复")
	})

	tests := []struct {
		name   string
		method string
		path   string
		code   int
		data   any
		msg    string
	}{
		{name: "健康检查", method: http.MethodGet, path: "/healthz", code: 0, data: map[string]any{"status": "ok"}, msg: "ok"},
		{name: "路由不存在", method: http.MethodGet, path: "/missing", code: 10004, msg: "资源或接口不存在"},
		{name: "路径包含末尾斜杠", method: http.MethodGet, path: "/healthz/", code: 10004, msg: "资源或接口不存在"},
		{name: "请求方法不允许", method: http.MethodPost, path: "/healthz", code: 10004, msg: "请求方法不允许"},
		{name: "异常恢复", method: http.MethodGet, path: "/panic", code: 10500, msg: "服务内部错误"},
		{name: "响应发送后的异常恢复", method: http.MethodGet, path: "/panic-after-response", code: 0, msg: "ok"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			req := httptest.NewRequest(tt.method, tt.path, nil)
			if tt.path == "/panic" {
				req.Header.Set("X-Request-ID", "recovery-1")
			}
			router.ServeHTTP(recorder, req)
			assertEnvelope(t, recorder, tt.code, tt.data, tt.msg)
		})
	}
	scrape := httptest.NewRecorder()
	router.ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape.Code != http.StatusOK || !strings.Contains(scrape.Body.String(), `bilibili_http_requests_total{code="10500",method="GET",route="/panic"} 1`) {
		t.Fatal("/metrics 未记录异常恢复产生的业务状态码")
	}
	var recovery, access bool
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["trace_id"] == "recovery-1" {
			recovery = recovery || entry["level"] == "ERROR" && entry["route"] == "/panic"
			access = access || entry["msg"] == "HTTP 请求" && entry["code"] == float64(10500)
		}
	}
	if !recovery || !access {
		t.Fatal("异常恢复和访问日志应共用请求标识")
	}
}

// TestWorkerRouterResponses 验证 Worker 管理端口仅暴露 /healthz 与 /metrics 且隔离业务路由。
func TestWorkerRouterResponses(t *testing.T) {
	router := bootstrap.NewWorkerRouter(metrics.New(nil))

	health := httptest.NewRecorder()
	router.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assertEnvelope(t, health, 0, map[string]any{"status": "ok"}, "ok")

	scrape := httptest.NewRecorder()
	router.ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if scrape.Code != http.StatusOK || !strings.Contains(scrape.Body.String(), "go_goroutines") {
		t.Fatal("Worker /metrics 应输出 Prometheus 运行时指标")
	}

	missing := httptest.NewRecorder()
	router.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/api/v1/videos", nil))
	if missing.Code != http.StatusOK || !strings.Contains(missing.Body.String(), `"code":10004`) {
		t.Fatalf("Worker 管理端口不应暴露业务路由，收到: %d %s", missing.Code, missing.Body.String())
	}
}

// TestHTTPResponseEnvelope 验证 OK、Fail 与 Error 统一响应封装、带数据业务错误透传与内部错误脱敏。
func TestHTTPResponseEnvelope(t *testing.T) {
	t.Run("成功响应", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		httptransport.OK(c, gin.H{"status": "ok"})
		assertEnvelope(t, recorder, 0, map[string]any{"status": "ok"}, "ok")
	})

	for _, tt := range []struct {
		code     int
		wantCode int
		msg      string
		wantMsg  string
	}{
		{code: httptransport.CodeInvalidParams, wantCode: 10001, wantMsg: "参数错误"},
		{code: httptransport.CodeUnauthorized, wantCode: 10002, wantMsg: "未登录或凭证无效"},
		{code: httptransport.CodeForbidden, wantCode: 10003, wantMsg: "无操作权限"},
		{code: httptransport.CodeNotFound, wantCode: 10004, wantMsg: "资源或接口不存在"},
		{code: httptransport.CodeTooManyReq, wantCode: 10005, wantMsg: "请求过于频繁"},
		{code: httptransport.CodeInternalError, wantCode: 10500, wantMsg: "服务内部错误"},
		{code: httptransport.CodeInvalidParams, wantCode: 10001, msg: "缺少视频 ID", wantMsg: "缺少视频 ID"},
	} {
		t.Run("Fail/"+tt.wantMsg, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			httptransport.Fail(c, tt.code, tt.msg)
			assertEnvelope(t, recorder, tt.wantCode, nil, tt.wantMsg)
			if !c.IsAborted() {
				t.Fatal("失败响应应终止后续处理")
			}
		})
	}

	t.Run("带数据的业务错误透传", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodGet, "/", nil)
		httptransport.Error(c, httptransport.NewBizErrorWithData(httptransport.CodeVideoNotFound, "稿件不存在", map[string]any{"bv_id": "BV1"}))
		assertEnvelope(t, recorder, 20005, map[string]any{"bv_id": "BV1"}, "稿件不存在")
	})

	t.Run("内部错误脱敏返回10500", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodGet, "/", nil)
		httptransport.Error(c, errors.New("sql: connection refused"))
		assertEnvelope(t, recorder, 10500, nil, "服务内部错误")
	})
}

// TestHTTPMetricsMiddleware 验证 HTTP 指标中间件按路由模板与业务码统计并过滤探针与 WS 路由。
func TestHTTPMetricsMiddleware(t *testing.T) {
	recorder := metrics.New(nil)
	router := gin.New()
	router.Use(middleware.HTTPMetrics(recorder))
	router.GET("/metrics", gin.WrapH(recorder.Handler()))
	router.GET("/healthz", func(c *gin.Context) { httptransport.OK(c, nil) })
	var duringWS string
	router.GET("/ws/videos/:bvid", func(c *gin.Context) {
		duringWS = serveRequest(router, "/metrics").Body.String()
		c.Status(http.StatusSwitchingProtocols)
	})
	router.GET("/raw", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	router.NoRoute(func(c *gin.Context) { httptransport.Fail(c, httptransport.CodeNotFound, "") })
	var during string
	router.GET("/videos/:bvid", func(c *gin.Context) {
		if c.Param("bvid") == "BV123" {
			during = serveRequest(router, "/metrics").Body.String()
			httptransport.OK(c, nil)
			return
		}
		httptransport.Fail(c, httptransport.CodeInvalidParams, "")
	})
	for _, path := range []string{"/videos/BV123", "/videos/BV456", "/missing/BV789", "/raw", "/healthz", "/ws/videos/BV000", "/ws/missing/BV111"} {
		serveRequest(router, path)
	}
	result := serveRequest(router, "/metrics")
	if result.Code != http.StatusOK {
		t.Fatalf("/metrics 返回 HTTP %d", result.Code)
	}
	if !strings.Contains(during, "bilibili_http_requests_in_flight 1\n") {
		t.Fatal("请求处理期间未记录正确的 HTTP 在途数量")
	}
	if !strings.Contains(duringWS, "bilibili_http_requests_in_flight 0\n") {
		t.Fatal("WebSocket 请求被计入 HTTP 在途数量")
	}
	body := result.Body.String()
	for _, line := range []string{
		`bilibili_http_requests_total{code="0",method="GET",route="/videos/:bvid"} 1`,
		`bilibili_http_requests_total{code="10001",method="GET",route="/videos/:bvid"} 1`,
		`bilibili_http_requests_total{code="10004",method="GET",route="unmatched"} 1`,
		`bilibili_http_requests_total{code="204",method="GET",route="/raw"} 1`,
		`bilibili_http_request_duration_seconds_count{method="GET",route="/videos/:bvid"} 2`,
		"bilibili_http_requests_in_flight 0",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("指标输出缺少 %q", line)
		}
	}
	for _, blocked := range []string{`route="/metrics"`, `route="/healthz"`, `route="/ws/videos/:bvid"`, "BV123", "BV456", "BV789", "BV000", "BV111"} {
		if strings.Contains(body, blocked) {
			t.Errorf("指标输出包含 %q", blocked)
		}
	}
}

// TestTraceIDAndAccessLogMiddleware 验证 X-Request-ID 校验生成与结构化访问日志字段输出。
func TestTraceIDAndAccessLogMiddleware(t *testing.T) {
	validPattern := regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	router := gin.New()
	router.Use(middleware.TraceID)
	router.GET("/trace", func(c *gin.Context) {
		c.String(http.StatusOK, mq.TraceIDFromContext(c.Request.Context()))
	})
	for _, input := range []string{" Req-1.a_B ", "", strings.Repeat("a", 65), "illegal/value", "测试"} {
		req := httptest.NewRequest(http.MethodGet, "/trace", nil)
		req.Header.Set("X-Request-ID", input)
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		id := out.Header().Get("X-Request-ID")
		if !validPattern.MatchString(id) || out.Body.String() != id {
			t.Fatalf("响应和上下文的请求标识不符 %q、%q", id, out.Body.String())
		}
		if input == " Req-1.a_B " && id != "Req-1.a_B" {
			t.Fatalf("合法请求标识变为 %q", id)
		}
		if !validPattern.MatchString(strings.TrimSpace(input)) && id == strings.TrimSpace(input) {
			t.Fatalf("请求沿用了无效标识 %q", id)
		}
	}

	var logs bytes.Buffer
	logRouter := gin.New()
	if err := logRouter.SetTrustedProxies(nil); err != nil {
		t.Fatal(err)
	}
	logRouter.Use(middleware.TraceID, middleware.AccessLog(slog.New(logger.NewHandler(&logs, nil))))
	logRouter.GET("/videos/:bvid", func(c *gin.Context) { httptransport.Fail(c, httptransport.CodeInvalidParams, "") })
	for _, path := range []string{"/metrics", "/healthz"} {
		logRouter.GET(path, func(c *gin.Context) { c.Status(http.StatusOK) })
		serveRequest(logRouter, path)
	}
	req := httptest.NewRequest(http.MethodGet, "/videos/BV123", nil)
	req.Header.Set("X-Request-ID", "access-1")
	req.RemoteAddr = "192.0.2.1:1234"
	logRouter.ServeHTTP(httptest.NewRecorder(), req)
	var record map[string]any
	if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	latency, ok := record["latency_ms"].(float64)
	if record["msg"] != "HTTP 请求" || record["method"] != "GET" || record["route"] != "/videos/:bvid" ||
		record["code"] != float64(httptransport.CodeInvalidParams) || record["trace_id"] != "access-1" ||
		record["client_ip"] != "192.0.2.1" || !ok || latency < 0 {
		t.Fatalf("访问日志为 %v", record)
	}
}

// TestWebsocketHubMetrics 验证 WebSocket Hub 建立连接、广播弹幕帧与关闭释放指标闭环。
func TestWebsocketHubMetrics(t *testing.T) {
	recorder := metrics.New(nil)
	hub := ws.NewHub(recorder)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.Serve(w, r, 7, 17)
	}))
	defer server.Close()
	defer hub.Close()

	conn, _, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	scrape := func() string {
		out := httptest.NewRecorder()
		recorder.Handler().ServeHTTP(out, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return out.Body.String()
	}
	before := scrape()
	for _, line := range []string{"bilibili_ws_connections_active 1", "bilibili_ws_rooms_active 1"} {
		if !strings.Contains(before, line+"\n") {
			t.Errorf("连接建立后缺少 %q", line)
		}
	}
	if err := hub.BroadcastVideo(7, "danmaku", "测试弹幕"); err != nil {
		t.Fatal(err)
	}
	var packet struct {
		Type string `json:"type"` // WebSocket 消息类型
	}
	if err := conn.ReadJSON(&packet); err != nil || packet.Type != "danmaku" {
		t.Fatalf("收到的帧为 %+v，错误 %v", packet, err)
	}
	hub.Close()
	after := scrape()
	for _, line := range []string{"bilibili_ws_connections_active 0", "bilibili_ws_rooms_active 0", "bilibili_ws_danmaku_broadcast_total 1"} {
		if !strings.Contains(after, line+"\n") {
			t.Errorf("连接关闭后缺少 %q", line)
		}
	}
}

// serveRequest 向目标 HTTP Handler 发送 GET 请求并返回录制结果。
func serveRequest(router http.Handler, path string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	return recorder
}

// assertEnvelope 断言响应 HTTP 状态码为 200 且响应体精确匹配 {code, data, msg}。
func assertEnvelope(t *testing.T, recorder *httptest.ResponseRecorder, code int, data any, msg string) {
	t.Helper()
	if recorder.Code != http.StatusOK {
		t.Fatalf("HTTP 状态码为 %d，期望 %d", recorder.Code, http.StatusOK)
	}
	var got map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatalf("解析响应 JSON: %v", err)
	}
	want := map[string]any{"code": float64(code), "data": data, "msg": msg}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("响应为 %v，期望 %v", got, want)
	}
}
