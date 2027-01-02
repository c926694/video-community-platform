package interaction_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/tests/testutil"
)

// videoFixture 保存测试视频的主键、分 P 主键与 BV 编号。
type videoFixture struct {
	id   int64  // 视频主键 ID
	part int64  // 分 P 主键 ID
	code string // 视频 BV 编号
}

// TestInteractionIntegration 端到端验证投币、三连、视频点赞与我赞过的列表、收藏夹、播放/分享去重、观看历史及写限流。
func TestInteractionIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_INTERACTION_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_INTERACTION_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-interaction-test", false)
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:face::9")
	c := env.Client
	producer := env.NewProducer(t, "test-interaction-"+nonce)

	var users []string
	var videos []videoFixture
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		keys := []string{
			"rate:auth:register:" + c.IP, "interaction:{play}:buffer", "interaction:{play}:pending",
			"like:{agg:1}:delta", "like:{agg:1}:delta:pending", "like:{agg:1}:delta:pending_ids",
			"like:{agg:1}:records", "like:{agg:1}:records:pending",
		}
		for _, v := range videos {
			for _, table := range []string{"like_record", "like_stat", "like_stat_event"} {
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE biz_type = 1 AND target_id = ?", v.id); err != nil {
					t.Error(err)
				}
			}
			for _, table := range []string{"interaction_stat_outbox", "video_stat_event", "watch_history", "coin_ledger",
				"favorite_item", "video_interaction", "video_part", "video_stat"} {
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE video_id = ?", v.id); err != nil {
					t.Error(err)
				}
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM video WHERE id = ?", v.id); err != nil {
				t.Error(err)
			}
			keys = append(keys, "video:detail:{"+v.code+"}", fmt.Sprintf("like:count:1:%d", v.id),
				fmt.Sprintf("interaction:{play}:seen:%d:ip:%s", v.id, c.IP), fmt.Sprintf("interaction:share:%d:ip:%s", v.id, c.IP))
			for _, userID := range users {
				keys = append(keys, fmt.Sprintf("interaction:{play}:seen:%d:user:%s", v.id, userID), fmt.Sprintf("interaction:share:%d:user:%s", v.id, userID))
			}
		}
		for _, userID := range users {
			env.CleanCheckin(t, ctx, userID)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM favorite_folder WHERE user_id = ?", userID); err != nil {
				t.Error(err)
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", userID); err != nil {
				t.Error(err)
			}
			keys = append(keys, "user:refresh:"+userID, "watch:{"+userID+"}:hot", "watch:{"+userID+"}:deleted", "like:user:1:"+userID)
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	ctx := t.Context()
	register := func(name string) string {
		t.Helper()
		tokens, profile := c.Register(t, name+"_"+nonce, "1", "")
		users = append(users, profile.ID)
		return tokens.Access
	}
	author := register("intAuthor")
	viewer := register("intViewer")
	poor := register("intPoor")
	poorID, err := strconv.ParseInt(users[2], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if balance, err := env.App.Modules.User.ChangeCoins(ctx, poorID, -10); err != nil || balance != 0 {
		t.Fatalf("准备余额为 %d，错误 %v", balance, err)
	}

	ids, err := snowflake.New(1023)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		v := videoFixture{id: ids.Next(), part: ids.Next(), code: fmt.Sprintf("BV%s%d", nonce, i)}
		videos = append(videos, v)
		if _, err := env.DB.ExecContext(ctx, "INSERT INTO video (id,bv_id,author_id,category_id,title,duration_sec,status,published_at) VALUES (?,?,?,1,?,45,3,CURRENT_TIMESTAMP)",
			v.id, v.code, users[0], fmt.Sprintf("互动 %%_ 测试 %d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := env.DB.ExecContext(ctx, "INSERT INTO video_part (id,video_id,part_index,title,duration_sec,raw_object_key,transcode_status) VALUES (?,?,1,'第一段',20,'raw/interaction.mp4',2)", v.part, v.id); err != nil {
			t.Fatal(err)
		}
		if _, err := env.DB.ExecContext(ctx, "INSERT INTO video_stat (video_id) VALUES (?)", v.id); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range videos {
		env.RegisterFixtureVideos(t, v.code)
	}

	first, second, third := videos[0], videos[1], videos[2]
	firstPath := testutil.VideosURL + "/" + first.code
	c.Call(t, http.MethodGet, firstPath+"/interaction", viewer, nil, 0, nil)
	var checkins int
	if err := env.DB.GetContext(ctx, &checkins, "SELECT COUNT(*) FROM user_checkin WHERE user_id = ?", users[1]); err != nil || checkins != 0 {
		t.Fatalf("普通鉴权请求产生 %d 条签到记录，错误 %v", checkins, err)
	}
	c.Call(t, http.MethodGet, testutil.UsersURL+"/me", viewer, nil, 0, nil)
	c.Call(t, http.MethodGet, testutil.UsersURL+"/me/checkin", poor, nil, 0, nil)

	c.Call(t, http.MethodPost, firstPath+"/coin", author, map[string]any{"count": 1, "request_id": "self"}, 40002, nil)
	testutil.CheckConcurrentCodes(t, func(index int) (testutil.Envelope, error) {
		return c.Request(ctx, http.MethodPost, firstPath+"/coin", viewer, map[string]any{"count": 2, "request_id": "viewer-" + strconv.Itoa(index)})
	}, 0, 40003)
	var requestID string
	if err := env.DB.GetContext(ctx, &requestID, "SELECT request_id FROM coin_ledger WHERE user_id = ? AND video_id = ?", users[1], first.id); err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Count   int `json:"coin_count"`   // 本视频累计投币数
		Added   int `json:"added_coins"`  // 本次新增投币数
		Balance int `json:"coin_balance"` // 剩余硬币余额
	}
	c.Call(t, http.MethodPost, firstPath+"/coin", viewer, map[string]any{"count": 2, "request_id": requestID}, 0, &receipt)
	if receipt.Count != 2 || receipt.Added != 2 || receipt.Balance != 9 {
		t.Fatalf("并发投币回执不符: %+v", receipt)
	}
	env.WaitVideoStat(t, first.code, "coin_count", 2)

	testutil.CheckConcurrentCodes(t, func(index int) (testutil.Envelope, error) {
		return c.Request(ctx, http.MethodPost, testutil.VideosURL+"/"+videos[index].code+"/coin", poor, map[string]any{"count": 1, "request_id": "poor-" + strconv.Itoa(index)})
	}, 0, 40001)

	thirdPath := testutil.VideosURL + "/" + third.code
	var triple struct {
		Liked     bool     `json:"liked"`               // 是否点赞成功
		Favorited bool     `json:"favorited"`           // 是否收藏成功
		Reason    string   `json:"coin_skipped_reason"` // 跳过投币原因
		Balance   int      `json:"coin_balance"`        // 当前硬币余额
		Added     int      `json:"added_coins"`         // 本次新增投币数
		Folders   []string `json:"favorite_folder_ids"` // 收藏夹 ID 列表
	}
	c.Call(t, http.MethodPost, thirdPath+"/triple", poor, map[string]string{"request_id": "poor-triple"}, 0, &triple)
	if !triple.Liked || !triple.Favorited || triple.Reason != "insufficient_coins" || triple.Balance != 0 || triple.Added != 0 || len(triple.Folders) != 1 {
		t.Fatalf("余额不足三连结果不符: %+v", triple)
	}
	env.WaitVideoStats(t, third.code, map[string]int64{"like_count": 1, "favorite_count": 1})
	c.Call(t, http.MethodPost, thirdPath+"/triple", author, map[string]string{"request_id": "author-triple"}, 0, &triple)
	if !triple.Liked || !triple.Favorited || triple.Reason != "self_video" || triple.Added != 0 {
		t.Fatalf("自己的稿件三连结果不符: %+v", triple)
	}

	var liked struct {
		Delta int `json:"delta"` // 本次操作净增量
	}
	testutil.CheckConcurrentDeltas(t, func() (testutil.Envelope, error) {
		return c.Request(t.Context(), http.MethodPost, firstPath+"/like", viewer, nil)
	})
	c.Call(t, http.MethodPost, firstPath+"/like", viewer, nil, 0, &liked)
	if liked.Delta != 0 {
		t.Fatalf("重复点赞增量为 %d", liked.Delta)
	}
	var likedPage struct {
		Items []struct {
			BVID string `json:"bv_id"` // 点赞过的视频 BV 号
		} `json:"items"` // 列表
	}
	c.Call(t, http.MethodGet, testutil.UsersURL+"/me/likes", viewer, nil, 0, &likedPage)
	if len(likedPage.Items) != 1 || likedPage.Items[0].BVID != first.code {
		t.Fatalf("我的点赞列表不符: %+v", likedPage)
	}
	c.Call(t, http.MethodDelete, firstPath+"/like", viewer, nil, 0, &liked)
	if liked.Delta != -1 {
		t.Fatalf("取消点赞增量为 %d", liked.Delta)
	}

	verifyFavoriteFolders(t, env, viewer, poor, users[1], first)
	verifyPlaybackCounts(t, env, viewer, users[1], first)
	verifyWatchHistory(t, env, producer, ids, viewer, users[1], first, second)
	limitUser := register("intLimit")
	verifyWriteLimits(t, c, firstPath, users[0], limitUser)
}

// verifyWriteLimits 验证互动、上传与搜索写限流桶按配额拦截超限请求。
func verifyWriteLimits(t *testing.T, c testutil.Client, videoPath, authorID, access string) {
	t.Helper()
	image := map[string]any{"biz_type": "avatar", "content_type": "image/png", "file_size": 10}
	for range 30 {
		c.Call(t, http.MethodPost, videoPath+"/like", access, nil, 0, nil)
		c.Call(t, http.MethodPost, testutil.UploadsURL+"/image-presign", access, image, 0, nil)
		c.Call(t, http.MethodGet, testutil.VideosURL+"/search?keyword=互动", "", nil, 0, nil)
	}
	c.Call(t, http.MethodPost, testutil.UsersURL+"/"+authorID+"/follow", access, nil, 10005, nil)
	c.Call(t, http.MethodPost, testutil.UploadsURL+"/video/init", access, nil, 10005, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/search?keyword=互动", "", nil, 10005, nil)
}

// verifyFavoriteFolders 验证默认收藏夹并发初始化、隐私访问隔离、多夹收藏去重与删夹重算收藏数。
func verifyFavoriteFolders(t *testing.T, env *testutil.Env, viewer, other, owner string, v videoFixture) {
	t.Helper()
	c := env.Client
	const path = "/api/v1/favorite-folders"
	type folder struct {
		ID      string `json:"id"`         // 收藏夹 ID
		Title   string `json:"title"`      // 收藏夹标题
		Default bool   `json:"is_default"` // 是否默认收藏夹
		Public  bool   `json:"is_public"`  // 是否公开
		Count   int    `json:"item_count"` // 收藏夹视频数量
	}
	testutil.CheckConcurrentCodes(t, func(int) (testutil.Envelope, error) {
		return c.Request(t.Context(), http.MethodGet, path, viewer, nil)
	}, 0, 0)
	var folders []folder
	c.Call(t, http.MethodGet, path, viewer, nil, 0, &folders)
	if len(folders) != 1 || !folders[0].Default {
		t.Fatalf("默认收藏夹不符: %+v", folders)
	}
	c.Call(t, http.MethodDelete, path+"/"+folders[0].ID, viewer, nil, 40005, nil)

	var private, public folder
	c.Call(t, http.MethodPost, path, viewer, map[string]any{"title": "私密", "is_public": false}, 0, &private)
	c.Call(t, http.MethodPost, path, viewer, map[string]any{"title": "计划公开", "is_public": false}, 0, &public)
	c.Call(t, http.MethodPut, path+"/"+public.ID, viewer, map[string]any{"title": "公开", "is_public": true}, 0, &public)
	if !public.Public || public.Title != "公开" {
		t.Fatalf("更新后的收藏夹不符: %+v", public)
	}
	c.Call(t, http.MethodGet, path+"?user_id="+owner, other, nil, 0, &folders)
	if len(folders) != 1 || folders[0].ID != public.ID {
		t.Fatalf("公开收藏夹列表不符: %+v", folders)
	}
	c.Call(t, http.MethodGet, path+"/"+private.ID+"/videos", other, nil, 10003, nil)

	p := testutil.VideosURL + "/" + v.code + "/favorites"
	var favorites struct {
		Delta     int      `json:"delta"`               // 净变化量
		FolderIDs []string `json:"favorite_folder_ids"` // 生效收藏夹 ID 列表
	}
	target := map[string]any{"folder_ids": []string{private.ID, public.ID}}
	testutil.CheckConcurrentDeltas(t, func() (testutil.Envelope, error) {
		return c.Request(t.Context(), http.MethodPut, p, viewer, target)
	})
	c.Call(t, http.MethodPut, p, viewer, target, 0, &favorites)
	if favorites.Delta != 0 || len(favorites.FolderIDs) != 2 {
		t.Fatalf("新增多夹收藏返回 %+v", favorites)
	}
	env.WaitVideoStat(t, v.code, "favorite_count", 1)

	var listing struct {
		Folder folder                 `json:"folder"` // 收藏夹信息
		Items  []testutil.VideoDetail `json:"items"`  // 收藏视频列表
		Total  int                    `json:"total"`  // 视频总数
	}
	c.Call(t, http.MethodGet, path+"/"+public.ID+"/videos?page=1", other, nil, 0, &listing)
	if listing.Folder.Count != 1 || listing.Total != 1 || len(listing.Items) != 1 || listing.Items[0].BVID != v.code {
		t.Fatalf("收藏夹内容不符: %+v", listing)
	}
	c.Call(t, http.MethodDelete, path+"/"+private.ID, viewer, nil, 0, nil)
	var state struct {
		Favorited bool     `json:"favorited"`           // 是否仍处于收藏状态
		FolderIDs []string `json:"favorite_folder_ids"` // 剩余收藏夹 ID
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+v.code+"/interaction", viewer, nil, 0, &state)
	if !state.Favorited || len(state.FolderIDs) != 1 || state.FolderIDs[0] != public.ID {
		t.Fatalf("删除一个收藏夹后的状态不符: %+v", state)
	}
	env.WaitVideoStat(t, v.code, "favorite_count", 1)
	c.Call(t, http.MethodDelete, path+"/"+public.ID, viewer, nil, 0, nil)
	env.WaitVideoStat(t, v.code, "favorite_count", 0)
}

// verifyPlaybackCounts 验证播放与分享按游客 IP / 登录用户去重以及动态去重窗口 TTL。
func verifyPlaybackCounts(t *testing.T, env *testutil.Env, viewer, viewerID string, v videoFixture) {
	t.Helper()
	c := env.Client
	path := testutil.VideosURL + "/" + v.code
	var result struct {
		Counted bool `json:"counted"` // 本次上报是否计入统计
	}
	for _, scenario := range []struct {
		suffix, access string
		wanted         bool
	}{
		{"/play", "", true}, {"/play", "", false}, {"/play", viewer, true}, {"/play", viewer, false},
		{"/share", "", true}, {"/share", "", false},
	} {
		c.Call(t, http.MethodPost, path+scenario.suffix, scenario.access, nil, 0, &result)
		if result.Counted != scenario.wanted {
			t.Fatalf("%s 去重返回 %+v", scenario.suffix, result)
		}
	}
	key := fmt.Sprintf("interaction:{play}:seen:%d:user:%s", v.id, viewerID)
	ttl, err := env.Redis.TTL(t.Context(), key).Result()
	if err != nil || ttl > 135*time.Second || ttl < 130*time.Second {
		t.Fatalf("45 秒视频去重期限为 %s，错误 %v", ttl, err)
	}
	env.WaitVideoStats(t, v.code, map[string]int64{"play_count": 2, "share_count": 1})
}

// verifyWatchHistory 验证进度夹紧、Redis 热进度、异步批量落盘乱序合并与删除防复活。
func verifyWatchHistory(t *testing.T, env *testutil.Env, producer *mq.Producer, ids *snowflake.Generator, access, userID string, first, second videoFixture) {
	t.Helper()
	c := env.Client
	path := testutil.VideosURL + "/" + first.code
	progress := map[string]any{"part_id": strconv.FormatInt(first.part, 10), "progress_sec": 999}
	var result struct {
		PartID   string `json:"part_id"`      // 分 P ID
		Progress int    `json:"progress_sec"` // 夹紧后的观看进度（秒）
	}
	tx, err := env.DB.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var locked int64
	if err := tx.QueryRowContext(t.Context(), "SELECT id FROM user WHERE id = ? FOR UPDATE", userID).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodPost, path+"/progress", access, progress, 0, &result)
	if result.PartID != strconv.FormatInt(first.part, 10) || result.Progress != 20 {
		t.Fatalf("尾部进度夹紧返回 %+v", result)
	}
	var state struct {
		Progress struct {
			Seconds   int `json:"progress_sec"` // 秒数
			PartIndex int `json:"part_index"`   // 分 P 顺序号
		} `json:"watch_progress"` // 当前观看进度
	}
	c.Call(t, http.MethodGet, path+"/interaction", access, nil, 0, &state)
	if state.Progress.Seconds != 20 || state.Progress.PartIndex != 1 {
		t.Fatalf("热进度返回 %+v", state)
	}
	var stored int64
	hotKey := "watch:{" + userID + "}:hot"
	exists, err := env.Redis.HExists(t.Context(), hotKey, strconv.FormatInt(first.id, 10)).Result()
	if err != nil || !exists {
		t.Fatalf("Redis 热进度存在状态为 %t，错误 %v", exists, err)
	}
	testutil.WaitUntil(t, func() bool {
		if err := env.DB.GetContext(t.Context(), &stored, "SELECT COUNT(*) FROM watch_history WHERE user_id = ?", userID); err != nil {
			t.Fatal(err)
		}
		return stored == 1
	})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	var old mq.WatchHistoryEvent
	if err := env.DB.GetContext(t.Context(), &old, "SELECT id,user_id,video_id,part_id,progress_sec,watched_at FROM watch_history WHERE user_id = ? AND video_id = ?", userID, first.id); err != nil {
		t.Fatal(err)
	}
	newer, older := old, old
	newer.ID, newer.Progress, newer.WatchedAt = ids.Next(), 12, time.Now().UTC().Truncate(time.Microsecond)
	older.ID, older.Progress, older.WatchedAt = ids.Next(), 4, newer.WatchedAt.Add(-time.Microsecond)
	if err := producer.PublishBatchJSON(t.Context(), mq.WatchHistorySyncTopic, []any{newer, older}); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, func() bool {
		var saved mq.WatchHistoryEvent
		if err := env.DB.GetContext(t.Context(), &saved, "SELECT id,user_id,video_id,part_id,progress_sec,watched_at FROM watch_history WHERE user_id = ? AND video_id = ?", userID, first.id); err != nil {
			t.Fatal(err)
		}
		old = saved
		return saved.ID == newer.ID && saved.Progress == 12
	})

	var list struct {
		Items []struct {
			Video testutil.VideoDetail `json:"video"`      // 视频信息
			Title string               `json:"part_title"` // 分 P 标题
		} `json:"items"` // 历史列表
		Total int `json:"total"` // 历史总数
	}
	c.Call(t, http.MethodGet, "/api/v1/history?keyword="+url.QueryEscape("%_"), access, nil, 0, &list)
	if list.Total != 1 || len(list.Items) != 1 || list.Items[0].Video.BVID != first.code || list.Items[0].Title != "第一段" {
		t.Fatalf("历史标题字面匹配或分 P 组装不符: %+v", list)
	}
	c.Call(t, http.MethodDelete, "/api/v1/history/"+first.code, access, nil, 0, nil)
	c.Call(t, http.MethodDelete, "/api/v1/history", access, nil, 0, nil)
	if _, err := producer.PublishJSON(t.Context(), mq.WatchHistorySyncTopic, old); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodPost, testutil.VideosURL+"/"+second.code+"/progress", access, map[string]any{
		"part_id": strconv.FormatInt(second.part, 10), "progress_sec": 7,
	}, 0, nil)
	testutil.WaitUntil(t, func() bool {
		if err := env.DB.GetContext(t.Context(), &stored, "SELECT COUNT(*) FROM watch_history WHERE user_id = ?", userID); err != nil {
			t.Fatal(err)
		}
		return stored == 1
	})
	if err := env.DB.GetContext(t.Context(), &stored, "SELECT COUNT(*) FROM watch_history WHERE user_id = ? AND video_id = ?", userID, first.id); err != nil {
		t.Fatal(err)
	}
	if stored != 0 {
		t.Fatal("迟到事件恢复了已删除的观看历史")
	}
	c.Call(t, http.MethodGet, "/api/v1/history", access, nil, 0, &list)
	if list.Total != 1 || list.Items[0].Video.BVID != second.code {
		t.Fatalf("清空后观看历史不符: %+v", list)
	}
}
