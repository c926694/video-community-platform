package social_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	miniogo "github.com/minio/minio-go/v7"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/modules/social"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/internal/pkg/tx"
	"simple_bilibili/backend/tests/testutil"
)

const dynamicsURL = "/api/v1/dynamics"

// socialPage 映射社交模块带游标的通用分页响应。
type socialPage[T any] struct {
	Items      []T    `json:"items"`       // 当前页列表
	Total      int64  `json:"total"`       // 总数
	PageSize   int    `json:"page_size"`   // 每页大小
	NextCursor string `json:"next_cursor"` // 下一页游标
	HasMore    bool   `json:"has_more"`    // 是否还有更多
}

// testUser 封装社交测试用户的令牌与资料。
type testUser struct {
	Tokens testutil.Tokens  // 访问与刷新令牌
	User   testutil.Profile // 用户资料
}

// path 返回该用户的公开资源路径前缀。
func (u testUser) path() string { return testutil.UsersURL + "/" + u.User.ID }

// signedImage 映射图片预签名接口返回。
type signedImage struct {
	UploadURL string            `json:"upload_url"` // 直传地址
	ObjectKey string            `json:"object_key"` // 临时对象键
	PublicURL string            `json:"public_url"` // 对外相对路径
	Headers   map[string]string `json:"headers"`    // 必填请求头
}

// TestSocialIntegration 端到端验证事务发件箱回退、并发关注计数、推拉混合动态流、图文转正与动态点赞闭环。
func TestSocialIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_SOCIAL_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_SOCIAL_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-social-test", true)
	cfg.Social.FanoutThreshold = 2
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:50c::8")
	c := env.Client

	var users []testUser
	t.Cleanup(func() { cleanSocialRows(t, env, c.IP, users) })

	for _, label := range []string{"viewer", "small", "large", "other"} {
		tokens, profile := c.Register(t, "social_"+label+"_"+nonce, "1", label)
		users = append(users, testUser{Tokens: tokens, User: profile})
	}
	viewer, small, large, other := users[0], users[1], users[2], users[3]

	t.Run("业务和发件箱一起回退", func(t *testing.T) {
		verifyOutboxRollback(t, env, viewer.User.ID, small.User.ID)
	})
	t.Run("关注计数和游标", func(t *testing.T) {
		verifyFollows(t, c, viewer, small, large, other)
	})
	t.Run("动态分发、图片与点赞", func(t *testing.T) {
		verifyDynamicsAndLikes(t, env, viewer, small, large, other)
	})
	t.Run("投稿视频动态流", func(t *testing.T) {
		verifyVideoPublicationDynamics(t, env, viewer, small)
	})
}

// verifyOutboxRollback 验证业务表更新与发件箱写入处于同一本地事务，异常时原子回退。
func verifyOutboxRollback(t *testing.T, env *testutil.Env, sourceID, targetID string) {
	t.Helper()
	ctx := t.Context()
	source, err := strconv.ParseInt(sourceID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	target, err := strconv.ParseInt(targetID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := snowflake.New(1000)
	if err != nil {
		t.Fatal(err)
	}
	event := mq.NotificationEvent{
		ID: ids.Next(), ReceiverID: target, SenderID: source, NotifyType: 3,
		Content: "关注了你", CreatedAt: time.Now().UTC(),
	}
	destination := outbox.NewStore(env.DB)
	rollback := errors.New("测试事务回退")
	err = tx.WithTx(ctx, env.DB, func(ctx context.Context) error {
		if err := env.App.Modules.User.ChangeFollowCounts(ctx, source, target, 1); err != nil {
			return err
		}
		if err := destination.Enqueue(ctx, event.ID, mq.NotificationTopic, event); err != nil {
			return err
		}
		accounts, err := env.App.Modules.User.SocialAccounts(ctx, []int64{source, target})
		if err != nil {
			return err
		}
		var exists bool
		if err := sqlx.GetContext(ctx, tx.Executor(ctx, env.DB), &exists,
			"SELECT EXISTS(SELECT 1 FROM social_outbox WHERE id = ?)", event.ID); err != nil {
			return err
		}
		if accounts[source].Following != 1 || accounts[target].Followers != 1 || !exists {
			t.Errorf("事务内的关注计数或发件箱记录不符: %v，已记录 %t", accounts, exists)
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("事务返回 %v，期望测试回退错误", err)
	}
	accounts, err := env.App.Modules.User.SocialAccounts(ctx, []int64{source, target})
	if err != nil {
		t.Fatal(err)
	}
	var exists bool
	if err := env.DB.GetContext(ctx, &exists, "SELECT EXISTS(SELECT 1 FROM social_outbox WHERE id = ?)", event.ID); err != nil {
		t.Fatal(err)
	}
	if accounts[source].Following != 0 || accounts[target].Followers != 0 || exists {
		t.Fatalf("回退后的关注计数或发件箱记录不符: %v，已记录 %t", accounts, exists)
	}
}

// verifyFollows 验证关注/取关并发幂等、互关状态以及关注与粉丝列表游标分页。
func verifyFollows(t *testing.T, c testutil.Client, viewer, small, large, other testUser) {
	t.Helper()
	path := small.path() + "/follow"
	c.Call(t, http.MethodPost, viewer.path()+"/follow", viewer.Tokens.Access, nil, 50001, nil)
	c.Call(t, http.MethodPost, "/api/v1/users/1/follow", viewer.Tokens.Access, nil, 11006, nil)

	for _, method := range []string{http.MethodPost, http.MethodDelete} {
		var group sync.WaitGroup
		for range 8 {
			group.Add(1)
			go func() {
				defer group.Done()
				got, err := c.Request(t.Context(), method, path, viewer.Tokens.Access, nil)
				if err != nil || got.Code != 0 {
					t.Errorf("并发 %s 关注关系返回 %+v，%v", method, got, err)
				}
			}()
		}
		group.Wait()
		var result struct {
			FollowerCount  int64 `json:"follower_count"`  // 被关注者粉丝数
			FollowingCount int64 `json:"following_count"` // 当前用户关注数
		}
		c.Call(t, method, path, viewer.Tokens.Access, nil, 0, &result)
		var want int64
		if method == http.MethodPost {
			want = 1
		}
		if result.FollowerCount != want || result.FollowingCount != want {
			t.Fatalf("关注人数计算错误: %+v", result)
		}
	}

	for _, pair := range [][2]testUser{{viewer, small}, {viewer, large}, {other, large}, {small, viewer}} {
		c.Call(t, http.MethodPost, pair[1].path()+"/follow", pair[0].Tokens.Access, nil, 0, nil)
	}
	var state social.FollowState
	c.Call(t, http.MethodGet, small.path()+"/follow-status", viewer.Tokens.Access, nil, 0, &state)
	if !state.Following || !state.FollowedBy || !state.Mutual {
		t.Fatalf("互相关注状态为 %+v", state)
	}
	c.Call(t, http.MethodGet, small.path()+"/follow-status", "", nil, 0, &state)
	if state != (social.FollowState{}) {
		t.Fatalf("游客关注状态为 %+v", state)
	}

	type item struct {
		User struct {
			ID string `json:"id"` // 用户 ID
		} `json:"user"` // 用户摘要
		social.FollowState
		FollowedAt time.Time `json:"followed_at"` // 关注时间
	}
	for _, query := range []struct{ path, newest, oldest string }{
		{viewer.path() + "/following?page_size=1", large.User.ID, small.User.ID},
		{large.path() + "/followers?page_size=1", other.User.ID, viewer.User.ID},
	} {
		var page socialPage[item]
		c.Call(t, http.MethodGet, query.path, viewer.Tokens.Access, nil, 0, &page)
		if len(page.Items) != 1 || page.Items[0].User.ID != query.newest || page.Items[0].FollowedAt.IsZero() ||
			page.Total != 2 || !page.HasMore || page.NextCursor == "" || page.PageSize != 1 {
			t.Fatalf("关注列表首页为 %+v", page)
		}
		c.Call(t, http.MethodGet, query.path+"&cursor="+url.QueryEscape(page.NextCursor), viewer.Tokens.Access, nil, 0, &page)
		if len(page.Items) != 1 || page.Items[0].User.ID != query.oldest || page.Total != 2 || page.HasMore || page.NextCursor != "" {
			t.Fatalf("关注列表末页为 %+v", page)
		}
		if query.oldest == small.User.ID && !page.Items[0].Mutual {
			t.Fatalf("关注列表缺少查看者的互关状态: %+v", page.Items[0])
		}
		c.Call(t, http.MethodGet, query.path+"&cursor=%25", viewer.Tokens.Access, nil, 10001, nil)
	}
}

// verifyDynamicsAndLikes 验证图文动态发布、图片转正、推拉混合分发、动态点赞/取消点赞闭环以及删除清理。
func verifyDynamicsAndLikes(t *testing.T, env *testutil.Env, viewer, small, large, other testUser) {
	t.Helper()
	c := env.Client
	var pngFile bytes.Buffer
	if err := png.Encode(&pngFile, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	var signed signedImage
	c.Call(t, http.MethodPost, testutil.UploadsURL+"/image-presign", small.Tokens.Access, map[string]any{
		"biz_type": "dynamic", "content_type": "image/png", "file_size": pngFile.Len(),
	}, 0, &signed)
	c.PutPresigned(t, signed.UploadURL, signed.Headers, pngFile.Bytes())
	c.Call(t, http.MethodPost, dynamicsURL, other.Tokens.Access, map[string]any{"image_urls": []string{signed.PublicURL}}, 10001, nil)

	var smallPost, largePost social.DynamicItem
	c.Call(t, http.MethodPost, dynamicsURL, small.Tokens.Access, map[string]any{
		"content": "  配图动态  ", "image_urls": []string{signed.PublicURL},
	}, 0, &smallPost)
	if smallPost.Type != 2 || smallPost.Content != "配图动态" || smallPost.Video != nil ||
		len(smallPost.ImageURLs) != 1 || !strings.HasPrefix(smallPost.ImageURLs[0], "/storage/dynamics/"+small.User.ID+"/") {
		t.Fatalf("图文动态返回 %+v", smallPost)
	}
	key := strings.TrimPrefix(smallPost.ImageURLs[0], "/storage/")
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, key, miniogo.StatObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, signed.ObjectKey, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("配图临时对象查询返回 %v", err)
	}

	c.Call(t, http.MethodPost, dynamicsURL, large.Tokens.Access, map[string]string{"content": "大账号动态"}, 0, &largePost)
	testutil.WaitUntil(t, func() bool {
		var inbox int
		err := env.DB.GetContext(t.Context(), &inbox,
			"SELECT COUNT(*) FROM dynamic_inbox WHERE receiver_id = ? AND dynamic_id = ? AND author_id = ? AND dynamic_type = 2 AND video_id IS NULL",
			viewer.User.ID, smallPost.ID, small.User.ID)
		if err != nil {
			t.Fatal(err)
		}
		return inbox == 1
	})
	testutil.WaitUntil(t, func() bool {
		var pending int
		err := env.DB.GetContext(t.Context(), &pending, "SELECT COUNT(*) FROM social_outbox WHERE topic = ?", mq.DynamicFanoutTopic)
		if err != nil {
			t.Fatal(err)
		}
		return pending == 0
	})

	var n int
	if err := env.DB.GetContext(t.Context(), &n, "SELECT COUNT(*) FROM dynamic_inbox WHERE dynamic_id = ?", largePost.ID); err != nil || n != 1 {
		t.Fatalf("大账号动态收件箱有 %d 条，%v", n, err)
	}

	// 验证动态点赞与取消点赞通过统一点赞底座生效并在 Feed 卡片中回显。
	likePath := dynamicsURL + "/" + strconv.FormatInt(largePost.ID, 10) + "/like"
	var likeResp struct {
		Liked     bool  `json:"liked"`      // 点赞状态
		Delta     int   `json:"delta"`      // 净增量
		LikeCount int64 `json:"like_count"` // 实时点赞总数
	}
	testutil.CheckConcurrentDeltas(t, func() (testutil.Envelope, error) {
		return c.Request(t.Context(), http.MethodPost, likePath, viewer.Tokens.Access, nil)
	})
	c.Call(t, http.MethodPost, likePath, viewer.Tokens.Access, nil, 0, &likeResp)
	if !likeResp.Liked || likeResp.Delta != 0 || likeResp.LikeCount != 1 {
		t.Fatalf("重复点赞动态响应不符: %+v", likeResp)
	}

	var feed socialPage[social.DynamicItem]
	query := dynamicsURL + "/feed?type=text&page_size=1"
	c.Call(t, http.MethodGet, query, viewer.Tokens.Access, nil, 0, &feed)
	if len(feed.Items) != 1 || feed.Items[0].ID != largePost.ID || !feed.Items[0].Liked || feed.Items[0].LikeCount != 1 || !feed.HasMore || feed.NextCursor == "" {
		t.Fatalf("关注动态首页及点赞回显不符: %+v", feed)
	}
	c.Call(t, http.MethodDelete, likePath, viewer.Tokens.Access, nil, 0, &likeResp)
	if likeResp.Liked || likeResp.Delta != -1 || likeResp.LikeCount != 0 {
		t.Fatalf("取消动态点赞响应不符: %+v", likeResp)
	}

	cursor := url.QueryEscape(feed.NextCursor)
	c.Call(t, http.MethodGet, query+"&cursor="+cursor, viewer.Tokens.Access, nil, 0, &feed)
	if len(feed.Items) != 1 || feed.Items[0].ID != smallPost.ID || feed.HasMore || feed.NextCursor != "" {
		t.Fatalf("关注动态末页为 %+v", feed)
	}
	c.Call(t, http.MethodGet, dynamicsURL+"/feed?type=video&cursor="+cursor, viewer.Tokens.Access, nil, 10001, nil)
	c.Call(t, http.MethodGet, dynamicsURL+"/feed?author_id="+other.User.ID, viewer.Tokens.Access, nil, 0, &feed)
	if feed.Items == nil || len(feed.Items) != 0 {
		t.Fatalf("未关注作者筛选返回 %+v", feed)
	}

	c.Call(t, http.MethodDelete, dynamicsURL+"/"+strconv.FormatInt(smallPost.ID, 10), viewer.Tokens.Access, nil, 10003, nil)
	c.Call(t, http.MethodDelete, dynamicsURL+"/"+strconv.FormatInt(smallPost.ID, 10), small.Tokens.Access, nil, 0, nil)
	c.Call(t, http.MethodDelete, dynamicsURL+"/"+strconv.FormatInt(smallPost.ID, 10), small.Tokens.Access, nil, 50002, nil)
	if _, err := env.Objects.StatObject(t.Context(), env.Config.MinIO.Bucket, key, miniogo.StatObjectOptions{}); miniogo.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("动态删除后图片查询返回 %v", err)
	}
	if err := env.DB.GetContext(t.Context(), &n, "SELECT COUNT(*) FROM dynamic_inbox WHERE dynamic_id = ?", smallPost.ID); err != nil || n != 0 {
		t.Fatalf("动态删除后收件箱有 %d 条，%v", n, err)
	}
	c.Call(t, http.MethodPost, dynamicsURL, small.Tokens.Access, map[string]string{"content": "第二条"}, 0, nil)
	c.Call(t, http.MethodPost, dynamicsURL, small.Tokens.Access, map[string]string{"content": "第三条"}, 0, nil)
	c.Call(t, http.MethodPost, dynamicsURL, small.Tokens.Access, map[string]string{"content": "限制发布"}, 10005, nil)
}

// verifyVideoPublicationDynamics 验证视频投稿发布自动生成动态、收件箱过滤以及稿件下架后自动隐藏对应动态。
func verifyVideoPublicationDynamics(t *testing.T, env *testutil.Env, viewer, author testUser) {
	t.Helper()
	c := env.Client
	sample := testutil.VideoSample(t, env.Config.FFmpeg.Binary, "320x180", false)
	task := c.UploadVideoSample(t, author.Tokens.Access, "social.mp4", sample)
	create := func(title, uploadID string) testutil.VideoDetail {
		t.Helper()
		var v testutil.VideoDetail
		c.Call(t, http.MethodPost, testutil.VideosURL, author.Tokens.Access, map[string]any{"title": title, "category_id": 1, "upload_task_id": uploadID}, 0, &v)
		return v
	}
	first := create("社交测试稿件", task)
	c.WaitVideoState(t, first.BVID, author.Tokens.Access, 3)
	reused := create("复用社交测试稿件", task)
	if reused.Status != 3 {
		t.Fatalf("复用稿件状态为 %d", reused.Status)
	}

	var profile socialPage[social.DynamicItem]
	testutil.WaitUntil(t, func() bool {
		c.Call(t, http.MethodGet, author.path()+"/dynamics?type=video", "", nil, 0, &profile)
		return profile.Total == 2 && len(profile.Items) == 2
	})
	if len(profile.Items) != 2 || profile.Items[0].Video.BVID != reused.BVID ||
		profile.Items[1].Video.BVID != first.BVID || len(profile.Items[0].ImageURLs) != 0 {
		t.Fatalf("投稿动态列表为 %+v", profile)
	}
	testutil.WaitUntil(t, func() bool {
		var matched int
		err := env.DB.GetContext(t.Context(), &matched,
			"SELECT COUNT(*) FROM dynamic_inbox WHERE receiver_id = ? AND author_id = ? AND dynamic_type = 1 AND video_id IN (?, ?)",
			viewer.User.ID, author.User.ID, first.ID, reused.ID)
		if err != nil {
			t.Fatal(err)
		}
		return matched == 2
	})
	var videoFeed socialPage[social.DynamicItem]
	c.Call(t, http.MethodGet, dynamicsURL+"/feed?type=video&author_id="+author.User.ID, viewer.Tokens.Access, nil, 0, &videoFeed)
	if len(videoFeed.Items) != 2 || videoFeed.Items[0].Video == nil || videoFeed.Items[1].Video == nil ||
		videoFeed.Items[0].Video.BVID != reused.BVID || videoFeed.Items[1].Video.BVID != first.BVID {
		t.Fatalf("收件箱视频动态流返回 %+v", videoFeed)
	}

	c.Call(t, http.MethodDelete, testutil.VideosURL+"/"+reused.BVID, author.Tokens.Access, nil, 0, nil)
	c.Call(t, http.MethodGet, author.path()+"/dynamics?type=video", "", nil, 0, &profile)
	if profile.Total != 1 || len(profile.Items) != 1 || profile.Items[0].Video.BVID != first.BVID {
		t.Fatalf("稿件下架后动态列表为 %+v", profile)
	}
}

// cleanSocialRows 清理社交集成测试产生的 MySQL 与 Redis 测试数据。
func cleanSocialRows(t *testing.T, env *testutil.Env, ip string, users []testUser) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := env.DB.ExecContext(ctx, query, args...); err != nil {
			t.Error(err)
		}
	}
	keys := []string{
		"rate:auth:register:" + ip,
		"like:{agg:3}:delta", "like:{agg:3}:delta:pending", "like:{agg:3}:delta:pending_ids",
		"like:{agg:3}:records", "like:{agg:3}:records:pending",
	}
	for _, u := range users {
		id := u.User.ID
		var postIDs []int64
		if err := env.DB.SelectContext(ctx, &postIDs, "SELECT id FROM dynamic_post WHERE user_id = ?", id); err != nil {
			t.Error(err)
		}
		for _, postID := range postIDs {
			exec("DELETE FROM dynamic_inbox WHERE dynamic_id = ?", postID)
			for _, table := range []string{"like_record", "like_stat", "like_stat_event"} {
				exec("DELETE FROM "+table+" WHERE biz_type = 3 AND target_id = ?", postID)
			}
			keys = append(keys, "like:count:3:"+strconv.FormatInt(postID, 10))
		}
		var videos []struct {
			ID   int64
			BVID string `db:"bv_id"`
		}
		if err := env.DB.SelectContext(ctx, &videos, "SELECT id, bv_id FROM video WHERE author_id = ?", id); err != nil {
			t.Error(err)
		}
		for _, v := range videos {
			for _, table := range []string{"social_video_publication", "video_part", "video_stat", "video_stat_event"} {
				exec("DELETE FROM "+table+" WHERE video_id = ?", v.ID)
			}
			exec("DELETE FROM video WHERE id = ?", v.ID)
			keys = append(keys, "video:detail:{"+v.BVID+"}")
		}
		exec("DELETE FROM user_follow WHERE followee_id = ? OR follower_id = ?", id, id)
		exec("DELETE FROM notification WHERE receiver_id = ? OR sender_id = ?", id, id)
		exec("DELETE FROM dynamic_post WHERE user_id = ?", id)
		exec("DELETE FROM upload_task WHERE user_id = ?", id)
		env.CleanCheckin(t, ctx, id)
		exec("DELETE FROM user WHERE id = ?", id)
		keys = append(keys, "social:unread:{"+id+"}", "user:refresh:"+id, "rate:user:dynamic:"+id, "like:user:3:"+id)
	}
	if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
		t.Error(err)
	}
}
