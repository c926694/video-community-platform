package notification_test

import (
	"context"
	"crypto/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/notification"
	"simple_bilibili/backend/tests/testutil"
)

const notificationsURL = "/api/v1/notifications"

// notificationPage 映射通知游标分页响应。
type notificationPage struct {
	Items      []notification.NotificationItem `json:"items"`       // 当前页通知列表
	Total      int64                           `json:"total"`       // 通知总数
	PageSize   int                             `json:"page_size"`   // 每页大小
	NextCursor string                          `json:"next_cursor"` // 下一页游标
	HasMore    bool                            `json:"has_more"`    // 是否还有下一页
}

// TestNotificationIntegration 端到端验证关注/评论/点赞/系统转码通知、分类未读数缓存回填、已读标记与消息重投幂等。
func TestNotificationIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_SOCIAL_INTEGRATION") != "1" && os.Getenv("BILIBILI_NOTIFICATION_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_NOTIFICATION_INTEGRATION=1 或 BILIBILI_SOCIAL_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-notify-test", true)
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:50c::a")
	c := env.Client

	viewerTokens, viewerUser := c.Register(t, "nt_v_"+nonce, "1", "viewer")
	authorTokens, authorUser := c.Register(t, "nt_a_"+nonce, "1", "author")
	userIDs := []string{viewerUser.ID, authorUser.ID}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		keys := []string{
			"rate:auth:register:" + c.IP,
			"like:{agg:1}:delta", "like:{agg:1}:delta:pending", "like:{agg:1}:delta:pending_ids",
			"like:{agg:1}:records", "like:{agg:1}:records:pending",
			"like:{agg:2}:delta", "like:{agg:2}:delta:pending", "like:{agg:2}:delta:pending_ids",
			"like:{agg:2}:records", "like:{agg:2}:records:pending",
		}
		for _, id := range userIDs {
			var postIDs []int64
			if err := env.DB.SelectContext(ctx, &postIDs, "SELECT id FROM dynamic_post WHERE user_id = ?", id); err != nil {
				t.Error(err)
			}
			for _, postID := range postIDs {
				_, _ = env.DB.ExecContext(ctx, "DELETE FROM dynamic_inbox WHERE dynamic_id = ?", postID)
			}
			var videos []struct {
				ID   int64
				BVID string `db:"bv_id"`
			}
			if err := env.DB.SelectContext(ctx, &videos, "SELECT id, bv_id FROM video WHERE author_id = ?", id); err != nil {
				t.Error(err)
			}
			for _, v := range videos {
				var comments []int64
				if err := env.DB.SelectContext(ctx, &comments, "SELECT id FROM comment WHERE video_id = ?", v.ID); err != nil {
					t.Error(err)
				}
				for _, cid := range comments {
					_, _ = env.DB.ExecContext(ctx, "DELETE FROM comment_reaction WHERE comment_id = ?", cid)
					for _, table := range []string{"like_record", "like_stat", "like_stat_event"} {
						_, _ = env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE biz_type = 2 AND target_id = ?", cid)
					}
					keys = append(keys, "like:count:2:"+strconv.FormatInt(cid, 10))
				}
				for _, table := range []string{"like_record", "like_stat", "like_stat_event"} {
					_, _ = env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE biz_type = 1 AND target_id = ?", v.ID)
				}
				for _, table := range []string{"comment", "comment_stat_outbox", "interaction_stat_outbox", "social_video_publication",
					"video_interaction", "video_part", "video_stat", "video_stat_event"} {
					_, _ = env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE video_id = ?", v.ID)
				}
				_, _ = env.DB.ExecContext(ctx, "DELETE FROM video WHERE id = ?", v.ID)
				keys = append(keys, "video:detail:{"+v.BVID+"}", "like:count:1:"+strconv.FormatInt(v.ID, 10))
			}
			_, _ = env.DB.ExecContext(ctx, "DELETE FROM user_follow WHERE followee_id = ? OR follower_id = ?", id, id)
			_, _ = env.DB.ExecContext(ctx, "DELETE FROM notification WHERE receiver_id = ? OR sender_id = ?", id, id)
			_, _ = env.DB.ExecContext(ctx, "DELETE FROM dynamic_post WHERE user_id = ?", id)
			_, _ = env.DB.ExecContext(ctx, "DELETE FROM upload_task WHERE user_id = ?", id)
			env.CleanCheckin(t, ctx, id)
			_, _ = env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id)
			keys = append(keys, "social:unread:{"+id+"}", "user:refresh:"+id, "rate:user:comment:"+id, "like:user:1:"+id, "like:user:2:"+id)
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	// 制造互相关注通知。
	c.Call(t, http.MethodPost, testutil.UsersURL+"/"+authorUser.ID+"/follow", viewerTokens.Access, nil, 0, nil)
	c.Call(t, http.MethodPost, testutil.UsersURL+"/"+viewerUser.ID+"/follow", authorTokens.Access, nil, 0, nil)

	sample := testutil.VideoSample(t, env.Config.FFmpeg.Binary, "320x180", false)
	task := c.UploadVideoSample(t, authorTokens.Access, "notify.mp4", sample)
	create := func(title, uploadID string) testutil.VideoDetail {
		t.Helper()
		var v testutil.VideoDetail
		c.Call(t, http.MethodPost, testutil.VideosURL, authorTokens.Access, map[string]any{"title": title, "category_id": 1, "upload_task_id": uploadID}, 0, &v)
		return v
	}
	first := create("通知测试稿件", task)
	c.WaitVideoState(t, first.BVID, authorTokens.Access, 3)
	reused := create("复用通知测试稿件", task)
	if reused.Status != 3 {
		t.Fatalf("复用稿件状态为 %d", reused.Status)
	}

	path := testutil.VideosURL + "/" + first.BVID
	var postedComment struct {
		ID string `json:"id"` // 评论 ID
	}
	c.Call(t, http.MethodPost, path+"/comments", viewerTokens.Access, map[string]string{"content": "第一条评论"}, 0, &postedComment)
	c.Call(t, http.MethodPost, path+"/comments", authorTokens.Access, map[string]string{"content": "回复测试", "parent_id": postedComment.ID}, 0, nil)
	c.Call(t, http.MethodPost, "/api/v1/comments/"+postedComment.ID+"/reaction", authorTokens.Access, map[string]int{"type": 1}, 0, nil)
	for range 2 {
		c.Call(t, http.MethodPost, path+"/like", viewerTokens.Access, nil, 0, nil)
	}
	c.Call(t, http.MethodPost, path+"/like", authorTokens.Access, nil, 0, nil)

	type counts struct {
		Total  int `json:"total"`  // 未读总数
		Reply  int `json:"reply"`  // 回复未读数
		Like   int `json:"like"`   // 点赞未读数
		Follow int `json:"follow"` // 关注未读数
		System int `json:"system"` // 系统未读数
	}
	var got counts
	want := counts{Total: 5, Reply: 1, Like: 1, Follow: 1, System: 2}
	testutil.WaitUntil(t, func() bool {
		c.Call(t, http.MethodGet, notificationsURL+"/unread-count", authorTokens.Access, nil, 0, &got)
		return got == want
	})
	testutil.WaitUntil(t, func() bool {
		c.Call(t, http.MethodGet, notificationsURL+"/unread-count", viewerTokens.Access, nil, 0, &got)
		return got == (counts{Total: 3, Reply: 1, Like: 1, Follow: 1})
	})

	cacheKey := "social:unread:{" + authorUser.ID + "}"
	fields, err := env.Redis.HGetAll(t.Context(), cacheKey).Result()
	if err != nil || fields["1"] != "1" || fields["2"] != "1" || fields["3"] != "1" || fields["4"] != "2" {
		t.Fatalf("Redis 未读分类返回 %v，%v", fields, err)
	}

	var list notificationPage
	c.Call(t, http.MethodGet, notificationsURL+"?type=1", authorTokens.Access, nil, 0, &list)
	if list.Total != 1 || len(list.Items) != 1 || list.Items[0].Sender == nil || list.Items[0].Video == nil ||
		list.Items[0].Video.BVID != first.BVID || list.Items[0].Content != "第一条评论" {
		t.Fatalf("回复通知返回 %+v", list)
	}
	id := strconv.FormatInt(list.Items[0].ID, 10)
	c.Call(t, http.MethodPost, notificationsURL+"/read", authorTokens.Access, map[string]any{"id": id, "all": true}, 10001, nil)
	c.Call(t, http.MethodPost, notificationsURL+"/read", authorTokens.Access, map[string]string{"id": id}, 0, &got)
	if got.Reply != 0 || got.Total != 4 {
		t.Fatalf("单条已读后返回 %+v", got)
	}

	c.Call(t, http.MethodGet, notificationsURL+"?page_size=1", authorTokens.Access, nil, 0, &list)
	if len(list.Items) != 1 || !list.HasMore || list.NextCursor == "" || list.Total != 5 {
		t.Fatalf("通知首页为 %+v", list)
	}
	latest := list.Items[0].ID
	cursor := url.QueryEscape(list.NextCursor)
	c.Call(t, http.MethodGet, notificationsURL+"?type=2&cursor="+cursor, authorTokens.Access, nil, 10001, nil)
	c.Call(t, http.MethodGet, notificationsURL+"?page_size=1&cursor="+cursor, authorTokens.Access, nil, 0, &list)
	if len(list.Items) != 1 || list.Items[0].ID == latest || list.Total != 5 {
		t.Fatalf("通知第二页为 %+v", list)
	}
	c.Call(t, http.MethodPost, notificationsURL+"/read", authorTokens.Access, map[string]int{"notify_type": 2}, 0, &got)
	if got.Like != 0 || got.Total != 3 {
		t.Fatalf("按分类已读后返回 %+v", got)
	}
	c.Call(t, http.MethodPost, notificationsURL+"/read", authorTokens.Access, map[string]bool{"all": true}, 0, &got)
	if got != (counts{}) {
		t.Fatalf("全部已读后返回 %+v", got)
	}

	verifyReplay(t, env, authorTokens.Access, authorUser.ID, list.Total)
	if err := env.Redis.Del(t.Context(), cacheKey).Err(); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodGet, notificationsURL+"/unread-count", authorTokens.Access, nil, 0, &got)
	if got != (counts{}) {
		t.Fatalf("未读缓存回填后返回 %+v", got)
	}

	badTask := c.UploadVideoSample(t, authorTokens.Access, "broken.mp4", []byte("无效的视频文件"))
	failed := create("无法转码的稿件", badTask)
	c.WaitVideoState(t, failed.BVID, authorTokens.Access, 4)
	testutil.WaitUntil(t, func() bool {
		c.Call(t, http.MethodGet, notificationsURL+"/unread-count", authorTokens.Access, nil, 0, &got)
		return got == (counts{Total: 1, System: 1})
	})
	c.Call(t, http.MethodGet, notificationsURL+"?type=4", authorTokens.Access, nil, 0, &list)
	if len(list.Items) != 3 || list.Items[0].Sender != nil || list.Items[0].Video == nil ||
		list.Items[0].Video.BVID != failed.BVID || list.Items[0].Content != "视频转码失败" {
		t.Fatalf("转码失败通知返回 %+v", list)
	}
}

// verifyReplay 模拟通知事件重投，验证数据库唯一键幂等与未读数不被重复累加。
func verifyReplay(t *testing.T, env *testutil.Env, access, receiverID string, wantTotal int64) {
	t.Helper()
	var row struct {
		ID         int64     `db:"id"`
		ReceiverID int64     `db:"receiver_id"`
		SenderID   int64     `db:"sender_id"`
		Content    string    `db:"content"`
		CreatedAt  time.Time `db:"created_at"`
	}
	if err := env.DB.GetContext(t.Context(), &row,
		"SELECT id, receiver_id, sender_id, content, created_at FROM notification WHERE receiver_id = ? AND notify_type = 3 ORDER BY id LIMIT 1",
		receiverID); err != nil {
		t.Fatal(err)
	}
	event := mq.NotificationEvent{
		ID: row.ID, ReceiverID: row.ReceiverID, SenderID: row.SenderID,
		NotifyType: 3, Content: row.Content, CreatedAt: row.CreatedAt,
	}
	if err := env.App.Modules.Notification.SaveNotification(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	var unread struct {
		Total int `json:"total"` // 未读总数
	}
	env.Client.Call(t, http.MethodGet, notificationsURL+"/unread-count", access, nil, 0, &unread)
	if unread.Total != 0 {
		t.Fatalf("通知重投后未读数为 %d", unread.Total)
	}
	var list notificationPage
	env.Client.Call(t, http.MethodGet, notificationsURL+"?type=", access, nil, 0, &list)
	if list.Total != wantTotal {
		t.Fatalf("通知重投后消息总数为 %d，期望 %d", list.Total, wantTotal)
	}
}
