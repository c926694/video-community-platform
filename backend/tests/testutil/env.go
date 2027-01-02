package testutil

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	miniogo "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/bootstrap"
	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/mysql"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
	"simple_bilibili/backend/internal/pkg/jwt"
)

// Env 聚合集成测试所需的完整应用实例、外部基础设施客户端与黑盒 HTTP 测试客户端。
type Env struct {
	App     *bootstrap.App  // 启动中的业务应用实例
	Config  config.Config   // 本次测试生效的配置副本
	DB      *sqlx.DB        // 测试用 MySQL 连接池（用于前置种子写入、状态核验与清理）
	Redis   *redis.Client   // 测试用 Redis 客户端（用于缓存校验与清理）
	Objects *miniogo.Client // 测试用 MinIO 管理客户端（用于对象校验与销毁临时桶）
	Tokens  *jwt.Manager    // JWT 解析器（用于撤销键核验）
	Client  Client          // 默认黑盒 HTTP 测试客户端
}

// BackendRoot 返回 backend 模块根目录绝对路径，供任意层级测试定位 configs/ 与 migrations/。
func BackendRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("无法解析测试文件路径")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// ExampleConfigPath 返回 backend/configs/config.example.yaml 的绝对路径。
func ExampleConfigPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(BackendRoot(t), "configs", "config.example.yaml")
}

// LoadTestConfig 映射 BILIBILI_USER_TEST_* 环境变量并加载验证测试专用配置。
func LoadTestConfig(t *testing.T, bucketPrefix string, withUploadProxy bool) config.Config {
	t.Helper()
	for _, key := range []string{
		"MYSQL_ADDR", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DATABASE",
		"REDIS_ADDR", "REDIS_USERNAME", "REDIS_PASSWORD", "REDIS_DB",
		"MINIO_ENDPOINT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_SECURE",
		"ROCKETMQ_NAME_SERVERS", "FFMPEG_BINARY", "FFMPEG_PROBE_BINARY",
	} {
		if value, ok := os.LookupEnv("BILIBILI_USER_TEST_" + key); ok {
			t.Setenv("BILIBILI_"+key, value)
		}
	}
	cfg, err := config.Load(ExampleConfigPath(t))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(cfg.MySQL.Database, "_test") {
		t.Fatal("集成测试要求使用名称以 _test 结尾的 MySQL 数据库")
	}
	cfg.App.TrustedProxies = []string{"127.0.0.1/32"}
	cfg.FFmpeg.WorkDir = filepath.Join(t.TempDir(), "transcode")
	cfg.MinIO.Bucket = bucketPrefix + "-" + strings.ToLower(rand.Text())
	if withUploadProxy {
		cfg.MinIO.PublicEndpoint = StartUploadProxy(t, cfg.MinIO)
		cfg.MinIO.PublicSecure = false
	}
	return cfg
}

// StartUploadProxy 启动本地 MinIO 反向代理，模拟生产 Nginx 对预签名直传 URL 的 Host 透传。
func StartUploadProxy(t *testing.T, cfg config.MinIO) string {
	t.Helper()
	scheme := "http"
	if cfg.Secure {
		scheme = "https"
	}
	target := &url.URL{Scheme: scheme, Host: cfg.Endpoint}
	proxy := httptest.NewServer(httputil.NewSingleHostReverseProxy(target))
	t.Cleanup(proxy.Close)
	return strings.TrimPrefix(proxy.URL, "http://")
}

// CleanBucket 创建测试用 MinIO 管理客户端，并在测试结束时自动清空并移除临时存储桶。
func CleanBucket(t *testing.T, cfg config.MinIO) *miniogo.Client {
	t.Helper()
	client, err := miniogo.New(cfg.Endpoint, &miniogo.Options{
		Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""), Secure: cfg.Secure,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for object := range client.ListObjects(ctx, cfg.Bucket, miniogo.ListObjectsOptions{Recursive: true}) {
			if object.Err != nil {
				t.Error(object.Err)
				return
			}
			if err := client.RemoveObject(ctx, cfg.Bucket, object.Key, miniogo.RemoveObjectOptions{}); err != nil {
				t.Error(err)
			}
		}
		if err := client.RemoveBucket(ctx, cfg.Bucket); err != nil {
			t.Error(err)
		}
	})
	return client
}

// StartHTTPApp 启动仅包含 HTTP/WebSocket 在线服务的完整测试环境。
func StartHTTPApp(t *testing.T, cfg config.Config, ip string) *Env {
	t.Helper()
	env := newBaseEnv(t, cfg)
	router, err := env.App.Router()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	env.Client = Client{BaseURL: server.URL, HTTP: server.Client(), IP: ip}
	return env
}

// StartFullApp 在同一进程内同时启动在线 HTTP/WebSocket 服务与全部 Worker 异步消费者。
func StartFullApp(t *testing.T, cfg config.Config, ip string) (*Env, context.CancelFunc) {
	t.Helper()
	env := newBaseEnv(t, cfg)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- env.App.RunAll(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	env.Client = Client{
		BaseURL: "http://" + listener.Addr().String(),
		HTTP:    &http.Client{Timeout: 10 * time.Second},
		IP:      ip,
	}
	env.Client.Call(t, http.MethodGet, "/healthz", "", nil, 0, nil)
	return env, cancel
}

// NewAppOnly 仅初始化 bootstrap.App 与测试辅助客户端（不启动 HTTP 监听，适用于 Canal 等纯消费测试）。
func NewAppOnly(t *testing.T, cfg config.Config) *Env {
	t.Helper()
	return newBaseEnv(t, cfg)
}

// newBaseEnv 初始化应用实例与独立测试清理客户端，并注册有序清理钩子。
func newBaseEnv(t *testing.T, cfg config.Config) *Env {
	t.Helper()
	app, err := bootstrap.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	objects := CleanBucket(t, cfg.MinIO)
	db, err := mysql.Connect(t.Context(), cfg.MySQL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cache, err := redisinfra.Connect(t.Context(), cfg.Redis)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	return &Env{
		App:     app,
		Config:  cfg,
		DB:      db,
		Redis:   cache,
		Objects: objects,
		Tokens:  jwt.New(cfg.JWT),
	}
}

// NewProducer 创建测试专用 RocketMQ 生产者（用于模拟重复消息重投等故障场景）。
func (e *Env) NewProducer(t *testing.T, group string) *mq.Producer {
	t.Helper()
	producer, err := mq.NewProducer(t.Context(), e.Config.RocketMQ, group)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Error(err)
		}
	})
	return producer
}

// RegisterFixtureVideos 为绕过投稿接口的 SQL 夹具补登记已提交的视频 BV 编号。
func (e *Env) RegisterFixtureVideos(t *testing.T, codes ...string) {
	t.Helper()
	if err := e.App.Modules.Video.RegisterImportedCodes(t.Context(), codes...); err != nil {
		t.Fatal(err)
	}
}

// CleanCheckin 清理指定测试用户在 MySQL 与 Redis 中的签到数据。
func (e *Env) CleanCheckin(t *testing.T, ctx context.Context, userID string) {
	t.Helper()
	if _, err := e.DB.ExecContext(ctx, "DELETE FROM user_checkin WHERE user_id = ?", userID); err != nil {
		t.Error(err)
	}
	keys := e.Redis.Scan(ctx, 0, "checkin:{"+userID+"}:*", 100).Iterator()
	for keys.Next(ctx) {
		if err := e.Redis.Del(ctx, keys.Val()).Err(); err != nil {
			t.Error(err)
		}
	}
	if err := keys.Err(); err != nil {
		t.Error(err)
	}
}

// WaitUntil 轮询条件函数直至返回 true，最多等待 15 秒。
func WaitUntil(t *testing.T, ready func() bool) {
	t.Helper()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-timer.C:
			t.Fatal("等待异步结果超时")
		case <-ticker.C:
		}
	}
}

// WaitVideoStat 等待视频单个统计字段在数据库与 HTTP 详情接口中均达到目标值。
func (e *Env) WaitVideoStat(t *testing.T, bvid, field string, wanted int64) {
	t.Helper()
	e.WaitVideoStats(t, bvid, map[string]int64{field: wanted})
}

// WaitVideoStats 等待视频多个统计字段在数据库落盘、旧缓存失效并通过 HTTP 详情接口可见。
func (e *Env) WaitVideoStats(t *testing.T, bvid string, wanted map[string]int64) {
	t.Helper()
	var id int64
	if err := e.DB.GetContext(t.Context(), &id, "SELECT id FROM video WHERE bv_id = ?", bvid); err != nil {
		t.Fatal(err)
	}
	fields := make([]string, 0, len(wanted))
	for field := range wanted {
		fields = append(fields, field)
	}
	slices.Sort(fields)
	stats := make([]int64, len(fields))
	dest := make([]any, len(fields))
	for i := range stats {
		dest[i] = &stats[i]
	}
	type detail struct {
		Stat map[string]int64 `json:"stat"` // 视频统计映射
	}
	cacheKey := "video:detail:{" + bvid + "}"
	WaitUntil(t, func() bool {
		if err := e.DB.QueryRowContext(t.Context(), "SELECT "+strings.Join(fields, ", ")+" FROM video_stat WHERE video_id = ?", id).Scan(dest...); err != nil {
			t.Fatal(err)
		}
		for i, field := range fields {
			if stats[i] != wanted[field] {
				return false
			}
		}
		data, err := e.Redis.Get(t.Context(), cacheKey).Bytes()
		if err == redis.Nil {
			return true
		}
		if err != nil {
			t.Fatal(err)
		}
		var cached detail
		if err := json.Unmarshal(data, &cached); err != nil {
			t.Fatal(err)
		}
		for field, value := range wanted {
			if current, ok := cached.Stat[field]; !ok || current != value {
				return false
			}
		}
		return true
	})
	var result detail
	e.Client.Call(t, http.MethodGet, VideosURL+"/"+bvid, "", nil, 0, &result)
	for field, value := range wanted {
		if current, ok := result.Stat[field]; !ok || current != value {
			t.Fatalf("视频统计 %s 为 %d，期望 %d", field, current, value)
		}
	}
}

// VideoSample 调用本地 ffmpeg 合成一段 2 秒 MP4 测试样本字节流。
func VideoSample(t *testing.T, binary, size string, audio bool) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sample.mp4")
	args := []string{"-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=" + size + ":rate=12"}
	if audio {
		args = append(args, "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=44100", "-c:a", "aac")
	}
	args = append(args, "-t", "2", "-c:v", "libx264", "-threads", "2", "-pix_fmt", "yuv420p", path)
	if output, err := exec.CommandContext(t.Context(), binary, args...).CombinedOutput(); err != nil {
		t.Fatalf("生成测试视频: %v，%s", err, output)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// CheckObject 校验 MinIO 中指定公开路径对应的对象存在且 Content-Type 匹配，并返回内容文本。
func (e *Env) CheckObject(t *testing.T, publicURL, contentType string) string {
	t.Helper()
	key, ok := strings.CutPrefix(publicURL, "/storage/")
	if !ok {
		t.Fatalf("媒体访问路径不符: %q", publicURL)
	}
	info, err := e.Objects.StatObject(t.Context(), e.Config.MinIO.Bucket, key, miniogo.StatObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Size <= 0 || info.ContentType != contentType {
		t.Fatalf("对象属性不符: %+v", info)
	}
	object, err := e.Objects.GetObject(t.Context(), e.Config.MinIO.Bucket, key, miniogo.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	var body bytes.Buffer
	if _, err := io.Copy(&body, object); err != nil {
		t.Fatal(err)
	}
	return body.String()
}
