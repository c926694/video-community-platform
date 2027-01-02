package video_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	miniogo "github.com/minio/minio-go/v7"

	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/tests/testutil"
)

// videoCard 映射视频详情与列表接口的核心字段，便于黑盒断言。
type videoCard struct {
	ID          string     `json:"id"`                   // 视频 ID 字符串
	BVID        string     `json:"bv_id"`                // BV 编号
	Title       string     `json:"title"`                // 标题
	CoverURL    string     `json:"cover_url"`            // 封面地址
	Status      int        `json:"status"`               // 稿件状态
	Duration    int        `json:"duration_sec"`         // 总时长（秒）
	PublishedAt *time.Time `json:"published_at"`         // 实际发布时间
	ScheduledAt *time.Time `json:"scheduled_publish_at"` // 预约发布时间
	Tags        []string   `json:"tags"`                 // 标签列表
	Author      struct {
		ID       string `json:"id"`       // 作者 ID 字符串
		Username string `json:"username"` // 作者用户名
	} `json:"author"` // 作者信息
	Parts []struct {
		ID        string `json:"id"`               // 分 P ID 字符串
		Title     string `json:"title"`            // 分 P 标题
		Index     int    `json:"part_index"`       // 分 P 顺序
		Status    int    `json:"transcode_status"` // 转码状态
		HLSMaster string `json:"hls_master_url"`   // 主索引 m3u8 地址
		HLS1080   string `json:"hls_1080p_url"`    // 1080p 地址
		HLS720    string `json:"hls_720p_url"`     // 720p 地址
		HLS480    string `json:"hls_480p_url"`     // 480p 地址
		HLS360    string `json:"hls_360p_url"`     // 360p 地址
	} `json:"parts"` // 分 P 列表
}

// videoPage 映射视频游标分页响应。
type videoPage struct {
	Items      []videoCard `json:"items"`       // 当前页稿件列表
	Total      int64       `json:"total"`       // 命中总条数
	PageSize   int         `json:"page_size"`   // 每页大小
	NextCursor string      `json:"next_cursor"` // 下一页游标
	HasMore    bool        `json:"has_more"`    // 是否还有下一页
}

// signedCover 映射封面预签名响应。
type signedCover struct {
	UploadURL string            `json:"upload_url"` // MinIO 直传预签名地址
	ObjectKey string            `json:"object_key"` // 临时对象键
	PublicURL string            `json:"public_url"` // 公开相对访问路径
	Headers   map[string]string `json:"headers"`    // 直传请求头
}

// TestVideoIntegration 端到端验证投稿转码、复用、首屏缓存、搜索、分 P 编辑、重试、下架、游标分页、封面转正、预约发布与首页轮播。
func TestVideoIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_VIDEO_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_VIDEO_INTEGRATION=1 以使用真实 FFmpeg 与容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-video-test", true)
	nonce := strings.ToLower(rand.Text())
	cfg.FFmpeg.TaskTimeout = 40 * time.Second
	probe, err := exec.LookPath(cfg.FFmpeg.ProbeBinary)
	if err != nil {
		t.Fatal(err)
	}
	cfg.FFmpeg.ProbeBinary = filepath.Join(t.TempDir(), "ffprobe")
	if err := os.Symlink(probe, cfg.FFmpeg.ProbeBinary); err != nil {
		t.Fatal(err)
	}

	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:face::4")
	c := env.Client
	var userID string
	var codes []string
	var bannerIDs []int64
	tagName := "tag-" + nonce

	t.Cleanup(func() {
		if dirs, err := os.ReadDir(cfg.FFmpeg.WorkDir); err != nil || len(dirs) != 0 {
			t.Errorf("停机后转码目录仍有内容: %v，%v", dirs, err)
		}
	})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range bannerIDs {
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM home_banner WHERE id = ?", id); err != nil {
				t.Error(err)
			}
		}
		if userID == "" {
			return
		}
		env.CleanCheckin(t, ctx, userID)
		type cleanupVideo struct {
			ID   int64
			BVID string `db:"bv_id"`
		}
		var rows []cleanupVideo
		if err := env.DB.SelectContext(ctx, &rows, "SELECT id, bv_id FROM video WHERE author_id = ?", userID); err != nil {
			t.Error(err)
		}
		for _, row := range rows {
			for _, table := range []string{"video_part", "video_stat", "video_tag", "dynamic_post", "social_video_publication"} {
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE video_id = ?", row.ID); err != nil {
					t.Error(err)
				}
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM video WHERE id = ?", row.ID); err != nil {
				t.Error(err)
			}
			codes = append(codes, row.BVID)
		}
		for _, statement := range []struct {
			query string
			arg   any
		}{
			{"DELETE FROM upload_task WHERE user_id = ?", userID},
			{"DELETE FROM tag WHERE name = ?", tagName},
			{"DELETE FROM user WHERE id = ?", userID},
		} {
			if _, err := env.DB.ExecContext(ctx, statement.query, statement.arg); err != nil {
				t.Error(err)
			}
		}
		keys := []string{"user:refresh:" + userID, "rate:auth:register:" + c.IP}
		for _, row := range rows {
			keys = append(keys, fmt.Sprintf("video:summary:{%d}", row.ID))
		}
		for _, category := range []int{0, 1, 2, 13, 99999} {
			keys = append(keys, fmt.Sprintf("video:list:first:{%d}", category))
		}
		for _, code := range codes {
			keys = append(keys, "video:detail:{"+code+"}")
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	username := "video_" + nonce[:16]
	tokens, user := c.Register(t, username, "1", "稿件 %_!")
	userID = user.ID
	access := tokens.Access
	if userID == "" {
		t.Fatal("注册未返回用户 ID")
	}

	var categories []struct {
		ID        int    `json:"id"`         // 分区 ID
		Name      string `json:"name"`       // 分区名称
		SortOrder int    `json:"sort_order"` // 排序序号
	}
	c.Call(t, http.MethodGet, "/api/v1/categories", "", nil, 0, &categories)
	if len(categories) != 15 || categories[0].Name != "动画" || categories[14].ID != 15 || categories[14].SortOrder != 15 {
		t.Fatalf("分区种子数据不符: %v", categories)
	}

	low := testutil.VideoSample(t, cfg.FFmpeg.Binary, "320x180", false)
	uploaded := c.UploadVideoSample(t, access, "sample.mp4", low)
	firstPages := []string{testutil.VideosURL, testutil.VideosURL + "?category_id=1", testutil.VideosURL + "?category_id=1&sort=play&page_size=5"}
	listVideo := func(path, bvid string) (videoCard, bool) {
		var page videoPage
		c.Call(t, http.MethodGet, path, "", nil, 0, &page)
		for _, item := range page.Items {
			if item.BVID == bvid {
				return item, true
			}
		}
		return videoCard{}, false
	}
	for _, path := range firstPages {
		listVideo(path, "")
	}

	title := "测试稿件 %_! " + nonce
	create := map[string]any{
		"title": title, "description": "用于验证同进程转码", "category_id": 1,
		"tags": []string{tagName, tagName}, "upload_task_id": uploaded,
	}
	c.Call(t, http.MethodPost, testutil.VideosURL, access, map[string]any{
		"title": title, "category_id": 1, "upload_task_id": uploaded, "parts": []map[string]string{{"upload_task_id": uploaded, "title": title}},
	}, 10001, nil)
	var created videoCard
	c.Call(t, http.MethodPost, testutil.VideosURL, access, create, 0, &created)
	if created.Status != 1 || len(created.Parts) != 1 || created.Parts[0].Title != title || !strings.HasPrefix(created.BVID, "BV") {
		t.Fatalf("投稿响应不符: %+v", created)
	}
	full := waitVideoCard(t, c, created.BVID, "", 3)
	fullID, err := strconv.ParseInt(full.ID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, func() bool {
		for _, path := range firstPages {
			if _, found := listVideo(path, full.BVID); !found {
				return false
			}
		}
		return true
	})

	listKey := "video:list:first:{1}"
	ttls, err := env.Redis.HTTL(t.Context(), listKey, "latest:20", "play:5").Result()
	if err != nil || len(ttls) != 2 || ttls[0] <= 0 || ttls[0] > 15 || ttls[1] <= 0 || ttls[1] > 15 {
		t.Fatalf("首屏缓存字段有效期为 %v，错误 %v", ttls, err)
	}
	if err := env.Redis.HSet(t.Context(), listKey, "latest:20", "{").Err(); err != nil {
		t.Fatal(err)
	}
	if _, found := listVideo(firstPages[1], full.BVID); !found {
		t.Fatal("首屏缓存损坏时回源未返回已发布稿件")
	}

	first := full.Parts[0]
	if first.HLSMaster == "" || first.HLS360 == "" || first.HLS480 != "" || first.HLS720 != "" || first.HLS1080 != "" ||
		full.Duration < 1 || full.PublishedAt == nil ||
		full.Author.ID != userID || full.Author.Username != username || len(full.Tags) != 1 || full.Tags[0] != tagName {
		t.Fatalf("已发布稿件详情不符: %+v", full)
	}
	env.CheckObject(t, full.CoverURL, "image/jpeg")
	master := env.CheckObject(t, first.HLSMaster, "application/vnd.apple.mpegurl")
	if !strings.Contains(master, "RESOLUTION=320x180") || !strings.Contains(master, "360p/index.m3u8") {
		t.Fatalf("自适应主播放列表不符: %s", master)
	}
	playlist := env.CheckObject(t, first.HLS360, "application/vnd.apple.mpegurl")
	if !strings.Contains(playlist, "#EXTM3U") || !strings.Contains(playlist, "#EXT-X-ENDLIST") {
		t.Fatal("HLS 播放列表不完整")
	}
	env.CheckObject(t, strings.TrimSuffix(first.HLS360, "index.m3u8")+"seg_00000.ts", "video/mp2t")
	if err := env.Redis.Get(t.Context(), "video:detail:{"+full.BVID+"}").Err(); err != nil {
		t.Fatalf("已发布详情未写入缓存: %v", err)
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+full.BVID, "", nil, 0, nil)

	instantID := c.UploadVideoSample(t, access, "same.mp4", low)
	delete(create, "upload_task_id")
	create["parts"] = []map[string]string{{"upload_task_id": instantID, "title": "复用选集"}}
	create["title"] = "复用 " + nonce
	var reused videoCard
	c.Call(t, http.MethodPost, testutil.VideosURL, access, create, 0, &reused)
	if reused.Status != 3 || reused.Parts[0].HLSMaster != first.HLSMaster || reused.Parts[0].HLS360 != first.HLS360 || reused.Duration != full.Duration {
		t.Fatalf("同文件未复用转码结果: %+v", reused)
	}
	reusedID, err := strconv.ParseInt(reused.ID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	summaryKey := "video:summary:{" + full.ID + "}"
	if _, err := env.App.Modules.Video.SummariesByIDs(ctx, []int64{fullID}); err != nil {
		t.Fatal(err)
	}
	if ttl, err := env.Redis.TTL(ctx, summaryKey).Result(); err != nil || ttl < 29*time.Second || ttl > 45*time.Second {
		t.Fatalf("视频摘要 TTL 为 %s，错误 %v", ttl, err)
	}
	if err := env.Redis.Set(ctx, "video:summary:{"+reused.ID+"}", "{", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := env.DB.ExecContext(ctx, "UPDATE video SET title = ? WHERE id = ?", "摘要回源测试标题", fullID); err != nil {
		t.Fatal(err)
	}
	summaries, err := env.App.Modules.Video.SummariesByIDs(ctx, []int64{fullID, reusedID, fullID, 1})
	if err != nil || len(summaries) != 2 || summaries[fullID].Title != full.Title || summaries[reusedID].Title != reused.Title {
		t.Fatalf("摘要混合命中结果为 %v，错误 %v", summaries, err)
	}
	if _, err := env.DB.ExecContext(ctx, "UPDATE video SET title = ? WHERE id = ?", full.Title, fullID); err != nil {
		t.Fatal(err)
	}
	for _, path := range firstPages {
		if _, found := listVideo(path, reused.BVID); !found {
			t.Fatalf("首屏 %s 未包含复用发布的稿件", path)
		}
	}

	var found struct {
		Videos videoPage `json:"videos"` // 视频搜索结果页
		Users  struct {
			Items []testutil.Profile `json:"items"` // 用户搜索结果列表
		} `json:"users"` // 用户搜索结果
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/search?keyword="+url.QueryEscape("%_!"), "", nil, 0, &found)
	if found.Videos.Total != 1 || found.Videos.Items[0].BVID != full.BVID || len(found.Users.Items) != 1 ||
		found.Users.Items[0].ID != userID || found.Users.Items[0].CreatedAt == "" {
		t.Fatalf("搜索未按字面匹配关键词: %+v", found)
	}
	var authored videoPage
	c.Call(t, http.MethodGet, "/api/v1/users/"+userID+"/videos?sort=play&page_size=1", "", nil, 0, &authored)
	if authored.Total != 2 || len(authored.Items) != 1 {
		t.Fatalf("作者视频分页不符: %+v", authored)
	}

	high := testutil.VideoSample(t, cfg.FFmpeg.Binary, "1280x720", true)
	highID := c.UploadVideoSample(t, access, "second.mp4", high)
	if err := os.Remove(cfg.FFmpeg.ProbeBinary); err != nil {
		t.Fatal(err)
	}
	var edit videoCard
	c.Call(t, http.MethodPut, testutil.VideosURL+"/"+full.BVID, access, map[string]any{
		"title": "已编辑 " + nonce,
		"parts": []map[string]string{{"upload_task_id": highID, "title": "追加到首位"}, {"part_id": first.ID, "title": "移到次位"}},
	}, 0, &edit)
	if edit.Status != 1 || len(edit.Parts) != 2 || edit.Parts[1].ID != first.ID {
		t.Fatalf("追加并调整分 P 不符: %+v", edit)
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+full.BVID, "", nil, 20005, nil)
	waitTranscodeAttempt(t, env, edit.Parts[0].ID, 1)
	if err := os.Symlink(probe, cfg.FFmpeg.ProbeBinary); err != nil {
		t.Fatal(err)
	}
	full = waitVideoCard(t, c, full.BVID, "", 3)
	highPart := full.Parts[0]
	if full.Title != "已编辑 "+nonce || highPart.HLSMaster == "" || highPart.HLS720 == "" || highPart.HLS480 == "" ||
		highPart.HLS360 == "" || highPart.HLS1080 != "" || full.Parts[1].HLS360 != first.HLS360 {
		t.Fatalf("追加分 P 后的稿件不符: %+v", full)
	}

	newCategory := testutil.VideosURL + "?category_id=2"
	for _, path := range append(slices.Clone(firstPages), newCategory) {
		listVideo(path, full.BVID)
	}
	if _, err := env.App.Modules.Video.SummariesByIDs(ctx, []int64{fullID}); err != nil {
		t.Fatal(err)
	}
	editedTitle := "更新分区 **** " + nonce
	c.Call(t, http.MethodPut, testutil.VideosURL+"/"+full.BVID, access, map[string]any{
		"title": "更新分区 出售假证 " + nonce, "category_id": 2,
		"parts": []map[string]string{{"id": first.ID, "title": "只保留原视频"}},
	}, 0, &edit)
	if len(edit.Parts) != 1 || edit.Parts[0].Index != 1 || edit.Status != 3 {
		t.Fatalf("删除分 P 后的稿件不符: %+v", edit)
	}
	summaries, err = env.App.Modules.Video.SummariesByIDs(ctx, []int64{fullID})
	if err != nil || summaries[fullID].Title != editedTitle {
		t.Fatalf("编辑后的摘要为 %v，错误 %v", summaries[fullID], err)
	}
	for _, path := range firstPages[1:] {
		if _, found := listVideo(path, full.BVID); found {
			t.Fatalf("编辑分区后旧首屏 %s 仍包含稿件", path)
		}
	}
	for _, path := range []string{testutil.VideosURL, newCategory} {
		if item, found := listVideo(path, full.BVID); !found || item.Title != editedTitle {
			t.Fatalf("编辑后首屏 %s 未返回新标题", path)
		}
	}

	badID := c.UploadVideoSample(t, access, "broken.mp4", []byte("不可解码的源视频数据"))
	create["title"] = "失败测试 " + nonce
	create["parts"] = []map[string]string{{"upload_task_id": badID, "title": "损坏源文件"}}
	var broken videoCard
	c.Call(t, http.MethodPost, testutil.VideosURL, access, create, 0, &broken)
	broken = waitVideoCard(t, c, broken.BVID, access, 4)
	codes = append(codes, broken.BVID)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+broken.BVID, "", nil, 20005, nil)
	if len(broken.Parts) != 1 || broken.Parts[0].Status != 3 {
		t.Fatalf("损坏视频未标记失败: %+v", broken)
	}
	var oldJob, newJob int64
	if err := env.DB.GetContext(ctx, &oldJob, "SELECT transcode_job_id FROM video_part WHERE id = ?", broken.Parts[0].ID); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodPost, testutil.VideosURL+"/"+broken.BVID+"/parts/"+broken.Parts[0].ID+"/retry-transcode", access, nil, 0, &edit)
	if edit.Status != 1 {
		t.Fatalf("重试后稿件没有进入转码状态: %+v", edit)
	}
	broken = waitVideoCard(t, c, broken.BVID, access, 4)
	if err := env.DB.GetContext(ctx, &newJob, "SELECT transcode_job_id FROM video_part WHERE id = ?", broken.Parts[0].ID); err != nil {
		t.Fatal(err)
	}
	if newJob == oldJob || broken.Parts[0].Status != 3 {
		t.Fatal("失败分 P 未使用新任务重新处理")
	}

	c.Call(t, http.MethodDelete, testutil.VideosURL+"/"+full.BVID, access, nil, 0, nil)
	if summaries, err := env.App.Modules.Video.SummariesByIDs(ctx, []int64{fullID}); err != nil || len(summaries) != 0 {
		t.Fatalf("下架后返回摘要 %v，错误 %v", summaries, err)
	}
	for _, path := range []string{testutil.VideosURL, newCategory} {
		if _, found := listVideo(path, full.BVID); found {
			t.Fatalf("下架后首屏 %s 仍包含稿件", path)
		}
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+full.BVID, "", nil, 20005, nil)
	var mine videoPage
	c.Call(t, http.MethodGet, testutil.VideosURL+"/mine", access, nil, 0, &mine)
	if mine.Total != 2 {
		t.Fatalf("本人列表仍含已下架稿件: %+v", mine)
	}
	for _, item := range mine.Items {
		if len(item.Tags) != 1 || item.Tags[0] != tagName || len(item.Parts) != 1 {
			t.Fatalf("本人稿件列表未返回编辑所需字段: %+v", item)
		}
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/mine?status=5", access, nil, 0, &mine)
	if mine.Total != 1 || mine.Items[0].BVID != full.BVID {
		t.Fatalf("按状态查询稿件不符: %+v", mine)
	}

	verifyVideoCursors(t, env, access, userID, username, reused.BVID)
	verifyCoverPromotionAndUploadCleanup(t, env, access, low)
	t.Run("预约发布、改期与取消", func(t *testing.T) {
		verifyScheduledPublication(t, env, access, probe, c.UploadVideoSample(t, access, "scheduled.mp4", low))
	})
	t.Run("首页轮播时间窗", func(t *testing.T) {
		bannerIDs = verifyHomeBanners(t, env)
	})
}

// waitVideoCard 轮询稿件详情接口直至稿件状态达到目标值并返回完整卡片。
func waitVideoCard(t *testing.T, c testutil.Client, bvid, access string, status int) videoCard {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		resp, err := c.Request(ctx, http.MethodGet, testutil.VideosURL+"/"+bvid, access, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Code == 0 {
			card := testutil.Decode[videoCard](t, resp)
			if card.Status == status {
				return card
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

// verifyScheduledPublication 验证预约发布、改期、取消预约转立即发布以及转码晚于预约时间场景。
func verifyScheduledPublication(t *testing.T, env *testutil.Env, access, probe, task string) {
	t.Helper()
	c := env.Client
	submit := func(title, task string, at time.Time) videoCard {
		t.Helper()
		var row videoCard
		c.Call(t, http.MethodPost, testutil.VideosURL, access, map[string]any{
			"title": title, "category_id": 1, "upload_task_id": task, "scheduled_publish_at": at,
		}, 0, &row)
		return row
	}
	action := func(row videoCard, kind string, at *time.Time, expected int) {
		t.Helper()
		var result videoCard
		c.Call(t, http.MethodPut, testutil.VideosURL+"/"+row.BVID+"/publication", access,
			map[string]any{"action": kind, "scheduled_publish_at": at}, 0, &result)
		if result.Status != expected || (at != nil && (result.ScheduledAt == nil || !result.ScheduledAt.Equal(*at))) {
			t.Fatalf("更新预约返回 %+v", result)
		}
	}
	waitDispatched := func(row videoCard) {
		t.Helper()
		testutil.WaitUntil(t, func() bool {
			var pending int
			if err := env.DB.GetContext(t.Context(), &pending,
				"SELECT COUNT(*) FROM social_outbox WHERE topic = 'video_publish_topic' AND payload->>'$.video_id' = ?", row.ID); err != nil {
				t.Fatal(err)
			}
			return pending == 0
		})
	}
	checkPublished := func(row videoCard, at time.Time) {
		t.Helper()
		if row.PublishedAt == nil || row.PublishedAt.Add(time.Second).Before(at) || row.ScheduledAt != nil {
			t.Fatalf("实际发布时间与预约不符: %+v，预约 %s", row, at)
		}
		testutil.WaitUntil(t, func() bool {
			var count int
			if err := env.DB.GetContext(t.Context(), &count, "SELECT COUNT(*) FROM dynamic_post WHERE video_id = ?", row.ID); err != nil {
				t.Fatal(err)
			}
			if count > 1 {
				t.Fatalf("视频 %s 生成了 %d 条动态", row.BVID, count)
			}
			return count == 1
		})
		var page videoPage
		c.Call(t, http.MethodGet, testutil.VideosURL+"?page_size=50&category_id=1", "", nil, 0, &page)
		if !slices.ContainsFunc(page.Items, func(item videoCard) bool { return item.BVID == row.BVID }) {
			t.Fatalf("公开列表缺少已发布稿件 %s", row.BVID)
		}
	}

	at := time.Now().UTC().Truncate(time.Millisecond).Add(5 * time.Second)
	changedAt := at.Add(5 * time.Second)
	scheduled := submit("预约改期", task, at)
	cancelled := submit("取消预约", task, at)
	for _, row := range []videoCard{scheduled, cancelled} {
		if row.Status != 6 || row.PublishedAt != nil {
			t.Fatalf("复用转码产物的预约稿件状态为 %+v", row)
		}
		c.Call(t, http.MethodGet, testutil.VideosURL+"/"+row.BVID, "", nil, 20005, nil)
		waitDispatched(row)
	}
	action(scheduled, "schedule", &changedAt, 6)
	action(cancelled, "cancel", nil, 0)
	time.Sleep(time.Until(at.Add(1500 * time.Millisecond)))
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+scheduled.BVID, "", nil, 20005, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+cancelled.BVID, "", nil, 20005, nil)
	checkPublished(waitVideoCard(t, c, scheduled.BVID, "", 3), changedAt)
	action(cancelled, "publish", nil, 3)
	checkPublished(waitVideoCard(t, c, cancelled.BVID, "", 3), at)

	lateTask := c.UploadVideoSample(t, access, "late.mp4", testutil.VideoSample(t, env.Config.FFmpeg.Binary, "640x360", true))
	if err := os.Remove(env.Config.FFmpeg.ProbeBinary); err != nil {
		t.Fatal(err)
	}
	lateAt := time.Now().UTC().Add(3 * time.Second)
	late := submit("转码晚于预约", lateTask, lateAt)
	if late.Status != 1 || len(late.Parts) != 1 {
		t.Fatalf("待转码预约稿件状态为 %+v", late)
	}
	waitTranscodeAttempt(t, env, late.Parts[0].ID, 1)
	time.Sleep(time.Until(lateAt))
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+late.BVID, "", nil, 20005, nil)
	if err := os.Symlink(probe, env.Config.FFmpeg.ProbeBinary); err != nil {
		t.Fatal(err)
	}
	checkPublished(waitVideoCard(t, c, late.BVID, "", 3), lateAt)
}

// verifyVideoCursors 验证全站、指定作者、本人稿件与搜索接口在 4 种排序及跨作用域防串用下的游标分页。
func verifyVideoCursors(t *testing.T, env *testutil.Env, access, userID, keyword, reused string) {
	t.Helper()
	c := env.Client
	ids, err := snowflake.New(1023)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	clock := base.Add(-time.Hour)
	tx, err := env.DB.BeginTxx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	series := []struct {
		published, created int
		plays, danmaku     int64
		score              float64
	}{
		{3, 2, 9007199254740998, 3, 9.50},
		{2, 3, 9007199254740993, 10, 10.01},
		{2, 2, 9007199254740993, 1, 10.009},
		{1, 0, 9007199254740992, 10, 10.01},
		{0, 1, 10, 12, 10.15},
	}
	var imported []string
	insert := func(label string, category, status int, published *time.Time, created time.Time, plays, danmaku int64, score float64) string {
		t.Helper()
		id := ids.Next()
		code := "BV" + strconv.FormatInt(id, 36)
		imported = append(imported, code)
		if _, err := tx.ExecContext(t.Context(), "INSERT INTO video (id,bv_id,author_id,category_id,title,status,published_at,created_at) VALUES (?,?,?,?,?,?,?,?)",
			id, code, userID, category, label, status, published, created); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(t.Context(), "INSERT INTO video_stat (video_id,play_count,danmaku_count,hot_score) VALUES (?,?,?,?)",
			id, plays, danmaku, score); err != nil {
			t.Fatal(err)
		}
		return code
	}
	codes := make([]string, 0, len(series))
	for i, v := range series {
		published := base.Add(time.Duration(v.published) * time.Second)
		created := clock.Add(time.Duration(v.created) * time.Second)
		codes = append(codes, insert(fmt.Sprintf("%s 游标 %d", keyword, i), 15, 3, &published, created, v.plays, v.danmaku, v.score))
	}
	for range 70 {
		insert("下架测试稿件", 15, 5, &base, clock, 9100000000000000, 1000, 1000)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	env.RegisterFixtureVideos(t, imported...)
	order := map[string][]int{
		"latest": {0, 2, 1, 3, 4}, "play": {0, 2, 1, 3, 4}, "danmaku": {4, 3, 1, 0, 2}, "hot": {4, 3, 1, 2, 0},
	}
	endpoints := []struct {
		name, path, access string
		filter             url.Values
	}{
		{"全站", testutil.VideosURL, "", nil},
		{"指定作者", "/api/v1/users/" + userID + "/videos", "", url.Values{"category_id": {"15"}}},
		{"本人", testutil.VideosURL + "/mine", access, url.Values{"status": {"3"}, "category_id": {"15"}}},
		{"搜索", testutil.VideosURL + "/search", "", url.Values{"keyword": {keyword}, "category_id": {"15"}}},
	}
	for _, endpoint := range endpoints {
		for _, sort := range []string{"latest", "play", "danmaku", "hot"} {
			t.Run(endpoint.name+"/"+sort, func(t *testing.T) {
				ranking := order[sort]
				if endpoint.name == "本人" && sort == "latest" {
					ranking = []int{1, 2, 0, 4, 3}
				}
				want := make([]string, 0, len(codes)+1)
				for _, index := range ranking {
					want = append(want, codes[index])
				}
				if endpoint.name == "全站" {
					want = append(want, reused)
				}
				verifyCursorPages(t, c, endpoint.path, endpoint.access, endpoint.filter, sort, want, userID)
			})
		}
	}

	var public, mine videoPage
	c.Call(t, http.MethodGet, testutil.VideosURL+"?page_size=1", "", nil, 0, &public)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/mine?page_size=1", access, nil, 0, &mine)
	if public.NextCursor == "" || mine.NextCursor == "" {
		t.Fatal("首条记录应提供游标")
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"?cursor=%25%25%25", "", nil, 10001, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"?sort=play&cursor="+url.QueryEscape(public.NextCursor), "", nil, 10001, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/mine?cursor="+url.QueryEscape(public.NextCursor), access, nil, 10001, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"?cursor="+url.QueryEscape(mine.NextCursor), "", nil, 10001, nil)

	var empty videoPage
	c.Call(t, http.MethodGet, testutil.VideosURL+"?category_id=99999", "", nil, 0, &empty)
	if empty.Items == nil || len(empty.Items) != 0 || empty.Total != 0 || empty.PageSize != 20 || empty.HasMore || empty.NextCursor != "" {
		t.Fatalf("空视频页字段不符: %+v", empty)
	}

	legacy := make([]string, 0, 4)
	for i := range 4 {
		id := ids.Next()
		code := "BV" + strconv.FormatInt(id, 36)
		var published *time.Time
		if i == 0 {
			published = &base
		}
		if _, err := env.DB.ExecContext(t.Context(), "INSERT INTO video (id,bv_id,author_id,category_id,title,status,published_at) VALUES (?,?,?,?,?,3,?)",
			id, code, userID, 13, "旧稿件游标", published); err != nil {
			t.Fatal(err)
		}
		legacy = append(legacy, code)
	}
	env.RegisterFixtureVideos(t, legacy...)
	verifyCursorPages(t, c, testutil.VideosURL, "", url.Values{"category_id": {"13"}}, "latest",
		[]string{legacy[0], legacy[3], legacy[2], legacy[1]}, userID)
}

// verifyCursorPages 逐页拉取并断言游标翻页结果与期望 BV 序列严格一致。
func verifyCursorPages(t *testing.T, c testutil.Client, path, access string, filter url.Values, sort string, want []string, userID string) {
	t.Helper()
	params := url.Values{"page_size": {"2"}, "sort": {sort}}
	for key, value := range filter {
		params[key] = value
	}
	for offset, cursor := 0, ""; offset < len(want); {
		params.Set("cursor", cursor)
		fullPath := path + "?" + params.Encode()
		var page videoPage
		if strings.HasSuffix(path, "/search") {
			var result struct {
				Videos videoPage `json:"videos"` // 视频分页
				Users  struct {
					Items []testutil.Profile `json:"items"` // 匹配用户列表
					Total int                `json:"total"` // 匹配用户总数
				} `json:"users"` // 用户分页
			}
			c.Call(t, http.MethodGet, fullPath, access, nil, 0, &result)
			if result.Users.Total != 1 || len(result.Users.Items) != 1 || result.Users.Items[0].ID != userID {
				t.Fatalf("翻视频页时用户搜索结果改变: %+v", result.Users)
			}
			page = result.Videos
		} else {
			c.Call(t, http.MethodGet, fullPath, access, nil, 0, &page)
		}
		end := min(offset+2, len(want))
		got := make([]string, 0, len(page.Items))
		for _, item := range page.Items {
			got = append(got, item.BVID)
		}
		if page.Total != int64(len(want)) || page.PageSize != 2 || !slices.Equal(got, want[offset:end]) {
			t.Fatalf("分页结果为 %+v，当前页期望 %v，总数期望 %d", page, want[offset:end], len(want))
		}
		more := end < len(want)
		if page.HasMore != more || (page.NextCursor != "") != more || (more && page.NextCursor == cursor) {
			t.Fatalf("分页游标未正确推进: %+v", page)
		}
		offset, cursor = end, page.NextCursor
	}
}

// waitTranscodeAttempt 轮询数据库等待指定分 P 的转码尝试次数达到期望值。
func waitTranscodeAttempt(t *testing.T, env *testutil.Env, partID string, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var attempt int
		if err := env.DB.GetContext(ctx, &attempt, "SELECT transcode_attempt FROM video_part WHERE id = ?", partID); err != nil {
			t.Fatal(err)
		}
		if attempt == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("分 P 重试次数为 %d，期望 %d", attempt, want)
		case <-ticker.C:
		}
	}
}

// verifyCoverPromotionAndUploadCleanup 验证稿件封面转正、替换旧封面以及定时清理过期上传任务但保留被引用原文件。
func verifyCoverPromotionAndUploadCleanup(t *testing.T, env *testutil.Env, access string, sample []byte) {
	t.Helper()
	c := env.Client
	var pngBuf bytes.Buffer
	if err := png.Encode(&pngBuf, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	var cover1 signedCover
	c.Call(t, http.MethodPost, testutil.UploadsURL+"/image-presign", access, map[string]any{
		"biz_type": "cover", "content_type": "image/png", "file_size": pngBuf.Len(),
	}, 0, &cover1)
	c.PutPresigned(t, cover1.UploadURL, cover1.Headers, pngBuf.Bytes())

	taskID := c.UploadVideoSample(t, access, "cover-test.mp4", sample)
	var created videoCard
	c.Call(t, http.MethodPost, testutil.VideosURL, access, map[string]any{
		"title": "封面转正验证", "category_id": 1, "cover_url": cover1.PublicURL, "upload_task_id": taskID,
	}, 0, &created)
	wantCover1 := strings.Replace(cover1.PublicURL, "/storage/tmp/", "/storage/", 1)
	if created.CoverURL != wantCover1 {
		t.Fatalf("封面未转正: got %q, want %q", created.CoverURL, wantCover1)
	}
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, cover1.ObjectKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("临时封面对象未删除: %v", err)
	}
	env.CheckObject(t, created.CoverURL, "image/png")

	var cover2 signedCover
	c.Call(t, http.MethodPost, testutil.UploadsURL+"/image-presign", access, map[string]any{
		"biz_type": "cover", "content_type": "image/png", "file_size": pngBuf.Len(),
	}, 0, &cover2)
	c.PutPresigned(t, cover2.UploadURL, cover2.Headers, pngBuf.Bytes())
	var edited videoCard
	c.Call(t, http.MethodPut, testutil.VideosURL+"/"+created.BVID, access, map[string]any{"cover_url": cover2.PublicURL}, 0, &edited)
	wantCover2 := strings.Replace(cover2.PublicURL, "/storage/tmp/", "/storage/", 1)
	if edited.CoverURL != wantCover2 {
		t.Fatalf("编辑封面未转正: got %q, want %q", edited.CoverURL, wantCover2)
	}
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, strings.TrimPrefix(wantCover1, "/storage/"), miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("更换封面后旧封面未删除: %v", err)
	}

	var staleUploading testutil.VideoTask
	c.Call(t, http.MethodPost, testutil.UploadsURL+"/video/init", access, map[string]any{
		"file_name": "stale-uploading.mp4", "file_hash": fmt.Sprintf("%x", sha256.Sum256([]byte("stale-uploading-data"))), "file_size": 1024,
	}, 0, &staleUploading)

	orphanBytes := []byte("orphan-raw-video-content")
	orphanID := c.UploadVideoSample(t, access, "orphan.mp4", orphanBytes)
	var orphanKey string
	if err := env.DB.GetContext(t.Context(), &orphanKey, "SELECT object_key FROM upload_task WHERE id = ?", orphanID); err != nil {
		t.Fatal(err)
	}

	oldTime := time.Now().UTC().Add(-48 * time.Hour)
	for _, tid := range []string{staleUploading.ID, orphanID, taskID} {
		if _, err := env.DB.ExecContext(t.Context(), "UPDATE upload_task SET updated_at = ? WHERE id = ?", oldTime, tid); err != nil {
			t.Fatal(err)
		}
	}

	if err := env.App.Modules.Upload.CleanupOnce(t.Context(), env.App.Modules.Video.ReferencedRawKeys); err != nil {
		t.Fatalf("执行定时清理失败: %v", err)
	}

	var staleStatus, orphanStatus, referencedStatus int
	if err := env.DB.GetContext(t.Context(), &staleStatus, "SELECT status FROM upload_task WHERE id = ?", staleUploading.ID); err != nil {
		t.Fatal(err)
	}
	if err := env.DB.GetContext(t.Context(), &orphanStatus, "SELECT status FROM upload_task WHERE id = ?", orphanID); err != nil {
		t.Fatal(err)
	}
	if err := env.DB.GetContext(t.Context(), &referencedStatus, "SELECT status FROM upload_task WHERE id = ?", taskID); err != nil {
		t.Fatal(err)
	}
	if staleStatus != 2 || orphanStatus != 2 || referencedStatus != 1 {
		t.Fatalf("清理后任务状态不符: stale=%d orphan=%d referenced=%d", staleStatus, orphanStatus, referencedStatus)
	}
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, orphanKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("未投稿的过期原视频未被删除: %v", err)
	}
	var referencedKey string
	if err := env.DB.GetContext(t.Context(), &referencedKey, "SELECT object_key FROM upload_task WHERE id = ?", taskID); err != nil {
		t.Fatal(err)
	}
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, referencedKey, miniogo.StatObjectOptions{}); err != nil {
		t.Fatalf("已被稿件引用的原始视频不应被删除: %v", err)
	}
}

// verifyHomeBanners 验证首页轮播图接口按生效时间窗过滤与排序返回。
func verifyHomeBanners(t *testing.T, env *testutil.Env) []int64 {
	t.Helper()
	const bannersURL = "/api/v1/home/banners"
	var list []video.Banner
	env.Client.Call(t, http.MethodGet, bannersURL, "", nil, 0, &list)
	if list == nil || len(list) != 0 {
		t.Fatalf("无轮播时返回 %+v", list)
	}
	ids, err := snowflake.New(1002)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	var created []int64
	for _, scenario := range []struct {
		sort, status int
		starts, ends any
	}{
		{2, 1, nil, nil},
		{1, 1, now.Add(-time.Hour), now.Add(time.Hour)},
		{1, 1, nil, nil},
		{0, 1, now.Add(time.Hour), nil},
		{0, 1, nil, now.Add(-time.Hour)},
		{0, 0, nil, nil},
	} {
		id := ids.Next()
		created = append(created, id)
		if _, err := env.DB.ExecContext(t.Context(),
			"INSERT INTO home_banner (id,title,image_url,link_url,sort_order,status,starts_at,ends_at) VALUES (?,'轮播测试','/banner.png','/rankings',?,?,?,?)",
			id, scenario.sort, scenario.status, scenario.starts, scenario.ends); err != nil {
			t.Fatal(err)
		}
	}
	env.Client.Call(t, http.MethodGet, bannersURL, "", nil, 0, &list)
	gotIDs := make([]int64, 0, len(list))
	for _, row := range list {
		gotIDs = append(gotIDs, row.ID)
		if row.Title != "轮播测试" || row.ImageURL != "/banner.png" || row.LinkURL != "/rankings" {
			t.Fatalf("轮播字段不符 %+v", row)
		}
	}
	if want := []int64{created[1], created[2], created[0]}; !slices.Equal(gotIDs, want) {
		t.Fatalf("轮播顺序为 %v，期望 %v", gotIDs, want)
	}
	return created
}
