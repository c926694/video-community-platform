package testutil

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	// AuthURL 表示用户认证路由前缀。
	AuthURL = "/api/v1/auth"
	// UsersURL 表示用户资料路由前缀。
	UsersURL = "/api/v1/users"
	// UploadsURL 表示上传服务路由前缀。
	UploadsURL = "/api/v1/uploads"
	// VideosURL 表示视频稿件路由前缀。
	VideosURL = "/api/v1/videos"
	// DefaultAvatar 表示新用户注册时的默认头像相对路径。
	DefaultAvatar = "/avatars/default.webp"
)

// Envelope 映射后端统一 JSON 响应结构 {code, data, msg}。
type Envelope struct {
	Code int             `json:"code"` // 业务状态码（0 表示成功）
	Data json.RawMessage `json:"data"` // 业务数据原始 JSON
	Msg  string          `json:"msg"`  // 提示文案
}

// Tokens 映射登录、注册与刷新接口返回的双 Token 凭证对。
type Tokens struct {
	Access           string `json:"access_token"`       // 访问令牌
	Refresh          string `json:"refresh_token"`      // 刷新令牌
	AccessExpiresIn  int64  `json:"access_expires_in"`  // 访问令牌有效秒数
	RefreshExpiresIn int64  `json:"refresh_expires_in"` // 刷新令牌有效秒数
}

// Profile 映射用户资料响应中的公共字段集合。
type Profile struct {
	ID          string  `json:"id"`           // 用户主键 ID 字符串
	Username    string  `json:"username"`     // 用户名
	Nickname    string  `json:"nickname"`     // 昵称
	Email       *string `json:"email"`        // 邮箱
	Phone       *string `json:"phone"`        // 手机号
	AvatarURL   string  `json:"avatar_url"`   // 头像访问路径
	CoinBalance int     `json:"coin_balance"` // 当前硬币余额
	CreatedAt   string  `json:"created_at"`   // 创建时间
}

// VideoTask 映射视频分片上传任务接口响应。
type VideoTask struct {
	ID            string `json:"task_id"`      // 上传任务 ID 字符串
	Instant       bool   `json:"instant"`      // 是否触发秒传
	Resumed       bool   `json:"resumed"`      // 是否复用断点续传
	ObjectKey     string `json:"object_key"`   // 原始视频对象键
	ChunkSize     int    `json:"chunk_size"`   // 分片大小（字节）
	TotalChunks   int    `json:"total_chunks"` // 总分片数
	Status        int    `json:"status"`       // 上传任务状态
	UploadedParts []struct {
		PartNumber int    `json:"part_number"` // 已上传分片序号
		ETag       string `json:"etag"`        // 分片 ETag
		Size       int    `json:"size"`        // 分片字节大小
	} `json:"uploaded_parts"` // 已上传分片列表
}

// SignedParts 映射分片预签名 URL 响应。
type SignedParts struct {
	URLs []struct {
		Number int    `json:"part_number"` // 分片序号
		URL    string `json:"upload_url"`  // 预签名上传地址
	} `json:"urls"` // 分片上传链接列表
	ExpiresIn int `json:"expires_in"` // 预签名有效期（秒）
}

// VideoDetail 映射视频详情接口中集成测试常需校验的核心字段。
type VideoDetail struct {
	ID            string     `json:"id"`                   // 视频主键 ID 字符串
	BVID          string     `json:"bv_id"`                // 公开 BV 编号
	Title         string     `json:"title"`                // 标题
	Description   string     `json:"description"`          // 简介
	CoverURL      string     `json:"cover_url"`            // 封面原图地址
	CoverThumbURL string     `json:"cover_thumb_url"`      // 封面缩略图地址
	DurationSec   int64      `json:"duration_sec"`         // 总时长（秒）
	Status        int        `json:"status"`               // 稿件状态
	PublishedAt   *time.Time `json:"published_at"`         // 实际发布时间
	ScheduledAt   *time.Time `json:"scheduled_publish_at"` // 预约发布时间
	Category      *struct {
		ID   int32  `json:"id"`   // 分区 ID
		Name string `json:"name"` // 分区名称
	} `json:"category"` // 所属分区
	Author *struct {
		ID       string `json:"id"`       // 作者用户 ID 字符串
		Nickname string `json:"nickname"` // 作者昵称
	} `json:"author"` // 投稿作者
	Stat struct {
		PlayCount     int64 `json:"play_count"`     // 播放数
		DanmakuCount  int64 `json:"danmaku_count"`  // 弹幕数
		LikeCount     int64 `json:"like_count"`     // 点赞数
		CoinCount     int64 `json:"coin_count"`     // 投币数
		FavoriteCount int64 `json:"favorite_count"` // 收藏数
		ShareCount    int64 `json:"share_count"`    // 分享数
		CommentCount  int64 `json:"comment_count"`  // 评论数
	} `json:"stat"` // 互动统计
	Tags  []string `json:"tags"` // 标签列表
	Parts []struct {
		ID              string  `json:"id"`               // 分 P 主键 ID 字符串
		PartIndex       int     `json:"part_index"`       // 分 P 顺序号
		Title           string  `json:"title"`            // 分 P 标题
		DurationSec     int     `json:"duration_sec"`     // 分 P 时长
		HLSMasterURL    *string `json:"hls_master_url"`   // 主索引 m3u8 地址
		HLS1080PURL     *string `json:"hls_1080p_url"`    // 1080p 地址
		HLS720PURL      *string `json:"hls_720p_url"`     // 720p 地址
		HLS480PURL      *string `json:"hls_480p_url"`     // 480p 地址
		HLS360PURL      *string `json:"hls_360p_url"`     // 360p 地址
		TranscodeStatus int     `json:"transcode_status"` // 转码状态
	} `json:"parts"` // 分 P 列表
}

// Client 封装面向测试 HTTP 服务的黑盒请求客户端，统一注入代理 IP 与鉴权令牌。
type Client struct {
	BaseURL string       // 测试服务基础地址（http://127.0.0.1:...）
	HTTP    *http.Client // 底层 HTTP 客户端
	IP      string       // 写入 X-Forwarded-For 的测试客户端 IP
}

// WithIP 复制当前客户端并切换模拟来源 IP，便于测试独立限流桶。
func (c Client) WithIP(ip string) Client {
	c.IP = ip
	return c
}

// Request 发送 JSON 请求并解析统一业务响应包体，断言 HTTP 状态码为 200。
func (c Client) Request(ctx context.Context, method, path, access string, input any) (Envelope, error) {
	var body []byte
	if input != nil {
		var err error
		body, err = json.Marshal(input)
		if err != nil {
			return Envelope{}, err
		}
	}
	return c.Send(ctx, method, path, access, "application/json", bytes.NewReader(body))
}

// Send 以指定 Content-Type 发送原始请求并解码统一业务响应信封。
func (c Client) Send(ctx context.Context, method, path, access, contentType string, body io.Reader) (Envelope, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return Envelope{}, err
	}
	req.Header.Set("Content-Type", contentType)
	if c.IP != "" {
		req.Header.Set("X-Forwarded-For", c.IP)
	}
	if access != "" {
		req.Header.Set("Authorization", "Bearer "+access)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return Envelope{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return Envelope{}, fmt.Errorf("HTTP 状态码为 %d，期望 %d", res.StatusCode, http.StatusOK)
	}
	var env Envelope
	err = json.NewDecoder(res.Body).Decode(&env)
	return env, err
}

// Call 发送 JSON 请求，断言业务状态码与预期一致并按需将 data 反序列化到 dst。
func (c Client) Call(t *testing.T, method, path, access string, input any, wantCode int, dst any) {
	t.Helper()
	res, err := c.Request(t.Context(), method, path, access, input)
	if err != nil {
		t.Fatal(err)
	}
	if res.Code != wantCode || res.Msg == "" || (wantCode != 0 && string(res.Data) != "null") {
		t.Fatalf("%s %s 返回 %d 和 %q，期望错误码 %d", method, path, res.Code, res.Msg, wantCode)
	}
	if dst != nil {
		if err := json.Unmarshal(res.Data, dst); err != nil {
			t.Fatal(err)
		}
	}
}

// Decode 将响应信封中的 Data 反序列化为指定泛型类型。
func Decode[T any](t *testing.T, env Envelope) T {
	t.Helper()
	var dst T
	if err := json.Unmarshal(env.Data, &dst); err != nil {
		t.Fatalf("反序列化 data 失败: %v, raw=%s", err, string(env.Data))
	}
	return dst
}

// PutPresigned 通过预签名 URL 向 MinIO 直传字节内容并返回响应 ETag。
func (c Client) PutPresigned(t *testing.T, endpoint string, headers map[string]string, body []byte) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		message, err := io.ReadAll(res.Body)
		t.Fatalf("MinIO 直传返回 HTTP %d，响应 %q，读取错误 %v", res.StatusCode, message, err)
	}
	return res.Header.Get("ETag")
}

// RotateConcurrently 并发发起两次 Refresh Token 轮换，断言恰有一次成功、一次拒绝。
func (c Client) RotateConcurrently(t *testing.T, refresh string) Tokens {
	t.Helper()
	type result struct {
		res Envelope
		err error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			res, err := c.Request(t.Context(), http.MethodPost, AuthURL+"/refresh", "", map[string]string{"refresh_token": refresh})
			results <- result{res: res, err: err}
		}()
	}
	var accepted, rejected int
	var tokens Tokens
	for range 2 {
		item := <-results
		if item.err != nil {
			t.Fatal(item.err)
		}
		switch item.res.Code {
		case 0:
			accepted++
			if err := json.Unmarshal(item.res.Data, &tokens); err != nil {
				t.Fatal(err)
			}
		case 11008:
			rejected++
		default:
			t.Fatalf("并发刷新返回意外错误码 %d", item.res.Code)
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatalf("同一凭证并发轮换收到 %d 次成功和 %d 次拒绝", accepted, rejected)
	}
	return tokens
}

// UploadVideoSample 通过真实视频上传接口完成单分片上传合并并返回任务 ID。
func (c Client) UploadVideoSample(t *testing.T, access, name string, data []byte) string {
	t.Helper()
	var upload VideoTask
	c.Call(t, http.MethodPost, UploadsURL+"/video/init", access, map[string]any{
		"file_name": name,
		"file_hash": fmt.Sprintf("%x", sha256.Sum256(data)),
		"file_size": len(data),
	}, 0, &upload)
	if !upload.Instant {
		path := UploadsURL + "/video/" + upload.ID
		var parts SignedParts
		c.Call(t, http.MethodPost, path+"/part-urls", access, map[string]any{"part_numbers": []int{1}}, 0, &parts)
		if len(parts.URLs) != 1 {
			t.Fatal("测试视频应只需要一个上传分片")
		}
		c.PutPresigned(t, parts.URLs[0].URL, nil, data)
		c.Call(t, http.MethodPost, path+"/complete", access, nil, 0, nil)
	}
	return upload.ID
}

// WaitVideoState 轮询视频详情接口直至目标稿件进入指定状态。
func (c Client) WaitVideoState(t *testing.T, bvid, access string, status int) VideoDetail {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		resp, err := c.Request(ctx, http.MethodGet, VideosURL+"/"+bvid, access, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Code == 0 {
			var result VideoDetail
			if err := json.Unmarshal(resp.Data, &result); err != nil {
				t.Fatal(err)
			}
			if result.Status == status {
				return result
			}
		} else if resp.Code != 20005 {
			t.Fatalf("读取转码状态返回 %d，%s", resp.Code, resp.Msg)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("稿件 %s 未进入状态 %d", bvid, status)
		case <-ticker.C:
		}
	}
}

// Register 通过真实注册接口创建测试用户并返回双令牌与完整用户资料。
func (c Client) Register(t *testing.T, username, password, nickname string) (Tokens, Profile) {
	t.Helper()
	body := map[string]string{"username": username, "password": password}
	if nickname != "" {
		body["nickname"] = nickname
	}
	var out struct {
		Tokens
		User Profile `json:"user"` // 注册返回的用户资料
	}
	c.Call(t, http.MethodPost, AuthURL+"/register", "", body, 0, &out)
	return out.Tokens, out.User
}

// CheckConcurrentCodes 并发执行两个 HTTP 请求并校验返回的业务码集合精确匹配预期。
func CheckConcurrentCodes(t *testing.T, run func(int) (Envelope, error), first, second int) {
	t.Helper()
	start := make(chan struct{})
	type outcome struct {
		res Envelope
		err error
	}
	results := make(chan outcome, 2)
	for i := range 2 {
		go func(index int) {
			<-start
			res, err := run(index)
			results <- outcome{res: res, err: err}
		}(i)
	}
	close(start)
	var got [2]int
	for i := range 2 {
		item := <-results
		if item.err != nil {
			t.Fatal(item.err)
		}
		got[i] = item.res.Code
	}
	if !((got[0] == first && got[1] == second) || (got[0] == second && got[1] == first)) {
		t.Fatalf("并发请求返回业务码 %v，期望 {%d, %d}", got, first, second)
	}
}

// CheckConcurrentDeltas 并发执行两次幂等变更请求，断言恰有一次 delta=1、一次 delta=0。
func CheckConcurrentDeltas(t *testing.T, run func() (Envelope, error)) {
	t.Helper()
	start := make(chan struct{})
	type outcome struct {
		res Envelope
		err error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() {
			<-start
			res, err := run()
			results <- outcome{res: res, err: err}
		}()
	}
	close(start)
	var deltas [2]int
	for i := range 2 {
		item := <-results
		if item.err != nil {
			t.Fatal(item.err)
		}
		if item.res.Code != 0 {
			t.Fatalf("并发幂等请求返回业务码 %d: %s", item.res.Code, item.res.Msg)
		}
		var payload struct {
			Delta int `json:"delta"` // 本次操作实际产生的净变化
		}
		if err := json.Unmarshal(item.res.Data, &payload); err != nil {
			t.Fatal(err)
		}
		deltas[i] = payload.Delta
	}
	if !((deltas[0] == 1 && deltas[1] == 0) || (deltas[0] == 0 && deltas[1] == 1)) {
		t.Fatalf("并发幂等请求返回 delta=%v，期望 {1, 0}", deltas)
	}
}

// WSURL 将 http(s):// 服务地址转换为 ws(s):// 地址。
func WSURL(baseURL string) string {
	if strings.HasPrefix(baseURL, "https://") {
		return "wss://" + strings.TrimPrefix(baseURL, "https://")
	}
	return "ws://" + strings.TrimPrefix(baseURL, "http://")
}
