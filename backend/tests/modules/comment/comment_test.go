package comment_test

import (
	"context"
	"crypto/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"simple_bilibili/backend/internal/modules/comment"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/tests/testutil"
)

// commentPage 映射评论列表与子回复分页响应结构。
type commentPage struct {
	Items    []comment.Item `json:"items"`     // 当前页评论列表
	Total    int64          `json:"total"`     // 当前维度总条数
	TotalAll int64          `json:"total_all"` // 视频全部有效评论数
	Page     int            `json:"page"`      // 当前页码
	PageSize int            `json:"page_size"` // 每页大小
}

// TestCommentIntegration 端到端验证评论发布、楼中楼、限流、点赞点踩表态、并发置顶与级联软删。
func TestCommentIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_COMMENT_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_COMMENT_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-comment-test", false)
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:ca::8")
	c := env.Client

	ids, err := snowflake.New(1023)
	if err != nil {
		t.Fatal(err)
	}
	videoID, otherID, pendingID := ids.Next(), ids.Next(), ids.Next()
	bvid, other, pending := "BV"+nonce, "BV"+nonce+"O", "BV"+nonce+"P"
	var users []string
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		keys := []string{
			"rate:auth:register:" + c.IP,
			"like:{agg:2}:delta", "like:{agg:2}:delta:pending", "like:{agg:2}:delta:pending_ids",
			"like:{agg:2}:records", "like:{agg:2}:records:pending",
		}
		for _, id := range []int64{videoID, otherID, pendingID} {
			var comments []int64
			if err := env.DB.SelectContext(ctx, &comments, "SELECT id FROM comment WHERE video_id = ?", id); err != nil {
				t.Error(err)
			}
			for _, cid := range comments {
				for _, table := range []string{"like_record", "like_stat", "like_stat_event"} {
					if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE biz_type = 2 AND target_id = ?", cid); err != nil {
						t.Error(err)
					}
				}
				keys = append(keys, "like:count:2:"+strconv.FormatInt(cid, 10))
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM comment_reaction WHERE comment_id = ?", cid); err != nil {
					t.Error(err)
				}
			}
			for _, table := range []string{"comment", "comment_stat_outbox", "video_stat_event", "video_stat"} {
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE video_id = ?", id); err != nil {
					t.Error(err)
				}
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM video WHERE id = ?", id); err != nil {
				t.Error(err)
			}
		}
		for _, id := range users {
			env.CleanCheckin(t, ctx, id)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id); err != nil {
				t.Error(err)
			}
			keys = append(keys, "user:refresh:"+id, "rate:user:comment:"+id, "like:user:2:"+id)
		}
		for _, code := range []string{bvid, other, pending} {
			keys = append(keys, "video:detail:{"+code+"}")
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	ctx := t.Context()
	register := func(name string) string {
		t.Helper()
		tokens, profile := c.Register(t, name+"_"+nonce, "1", name)
		users = append(users, profile.ID)
		return tokens.Access
	}
	up, a, b, c3 := register("up"), register("jia"), register("yi"), register("bing")
	for _, item := range []struct {
		id     int64
		code   string
		status int
	}{{videoID, bvid, 3}, {otherID, other, 3}, {pendingID, pending, 1}} {
		if _, err := env.DB.ExecContext(ctx, "INSERT INTO video (id,bv_id,author_id,category_id,title,status,published_at) VALUES (?,?,?,1,?,?,CURRENT_TIMESTAMP)",
			item.id, item.code, users[0], "测试评论", item.status); err != nil {
			t.Fatal(err)
		}
		if _, err := env.DB.ExecContext(ctx, "INSERT INTO video_stat (video_id) VALUES (?)", item.id); err != nil {
			t.Fatal(err)
		}
	}
	env.RegisterFixtureVideos(t, bvid, other, pending)

	path := testutil.VideosURL + "/" + bvid + "/comments"
	post := func(access, content string, parent int64) comment.Item {
		t.Helper()
		var item comment.Item
		c.Call(t, http.MethodPost, path, access, map[string]string{"content": content, "parent_id": formatID(parent)}, 0, &item)
		return item
	}
	endpoint := func(id int64) string { return "/api/v1/comments/" + formatID(id) }

	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+pending+"/comments", "", nil, 20005, nil)
	c.Call(t, http.MethodPost, path, "", map[string]string{"content": "未登录"}, 10002, nil)
	var initial commentPage
	c.Call(t, http.MethodGet, path, "", nil, 0, &initial)
	if initial.Items == nil || initial.Total != 0 || initial.TotalAll != 0 || initial.PageSize != 20 {
		t.Fatalf("初始评论列表不符: %+v", initial)
	}
	env.WaitVideoStat(t, bvid, "comment_count", 0)

	root := post(a, "  第一条根评论  ", 0)
	latest := post(up, "UP 主的根评论", 0)
	if root.RootID != 0 || root.ParentID != 0 || root.Content != "第一条根评论" || root.ReplyToUser != nil ||
		root.Author.IsUP || !latest.Author.IsUP || root.VideoID != videoID || root.CreatedAt.IsZero() {
		t.Fatalf("根评论字段不符: %+v，%+v", root, latest)
	}
	first := post(b, "回复根评论", root.ID)
	deep := post(a, "回复子评论", first.ID)
	third := post(c3, "第三条回复", root.ID)
	fourth := post(c3, "第四条回复", root.ID)
	if first.RootID != root.ID || first.ParentID != root.ID || first.ReplyToUser != nil ||
		deep.RootID != root.ID || deep.ParentID != first.ID || deep.ReplyToUser == nil || formatID(deep.ReplyToUser.ID) != users[2] ||
		deep.ReplyToUser.Nickname != "yi" || deep.RepliesPreview != nil {
		t.Fatalf("楼中楼归属或回复对象不符: %+v，%+v", first, deep)
	}
	c.Call(t, http.MethodPost, testutil.VideosURL+"/"+other+"/comments", a, map[string]string{"content": "错误的归属", "parent_id": formatID(root.ID)}, 30001, nil)
	c.Call(t, http.MethodPost, path, a, map[string]string{"content": "第四次请求"}, 10005, nil)
	c.Call(t, http.MethodPost, testutil.VideosURL+"/"+pending+"/comments", b, map[string]string{"content": "未发布视频"}, 20005, nil)
	c.Call(t, http.MethodPost, path, b, map[string]string{"content": "  \t "}, 10001, nil)

	var list commentPage
	c.Call(t, http.MethodGet, path+"?sort=hot", "", nil, 0, &list)
	if list.Total != 2 || list.TotalAll != 6 || len(list.Items) != 2 || list.Items[0].ID != root.ID ||
		list.Items[0].ReplyCount != 4 || list.Items[0].RepliesPreview == nil || list.Items[1].RepliesPreview == nil ||
		len(*list.Items[1].RepliesPreview) != 0 {
		t.Fatalf("热门评论列表不符: %+v", list)
	}
	preview := *list.Items[0].RepliesPreview
	if len(preview) != 3 || preview[0].ID != first.ID || preview[1].ID != deep.ID || preview[2].ID != third.ID {
		t.Fatalf("前 3 条回复不符: %+v", preview)
	}
	c.Call(t, http.MethodGet, path+"?sort=latest&page_size=1", "", nil, 0, &list)
	if len(list.Items) != 1 || list.Items[0].ID != latest.ID || list.Total != 2 {
		t.Fatalf("按时间排序分页不符: %+v", list)
	}
	c.Call(t, http.MethodGet, endpoint(root.ID)+"/replies?page_size=2&page=2", "", nil, 0, &list)
	if list.Total != 4 || len(list.Items) != 2 || list.Items[0].ID != third.ID || list.Items[1].ID != fourth.ID {
		t.Fatalf("子回复分页不符: %+v", list)
	}
	c.Call(t, http.MethodGet, endpoint(first.ID)+"/replies", "", nil, 30001, nil)
	env.WaitVideoStat(t, bvid, "comment_count", 6)

	reactionPath := endpoint(root.ID) + "/reaction"
	testutil.CheckConcurrentCodes(t, func(_ int) (testutil.Envelope, error) {
		return c.Request(ctx, http.MethodPost, reactionPath, b, map[string]int{"type": 1})
	}, 0, 0)
	type reaction struct {
		Kind    int  `json:"my_reaction"` // 当前用户表态（0 无 / 1 赞 / 2 踩）
		Likes   int  `json:"like_count"`  // 评论点赞总数
		UPLiked bool `json:"is_up_liked"` // UP 主是否点赞
	}
	var state reaction
	c.Call(t, http.MethodPost, reactionPath, b, map[string]int{"type": 1}, 0, &state)
	if state.Kind != 1 || state.Likes != 1 || state.UPLiked {
		t.Fatalf("并发点赞重复计数: %+v", state)
	}
	c.Call(t, http.MethodGet, path, b, nil, 0, &list)
	if list.Items[0].MyReaction != 1 {
		t.Fatalf("未合并当前用户表态: %+v", list.Items[0])
	}
	c.Call(t, http.MethodGet, path, "", nil, 0, &list)
	if list.Items[0].MyReaction != 0 {
		t.Fatal("游客看到其他用户的表态")
	}
	c.Call(t, http.MethodPost, reactionPath, up, map[string]int{"type": 1}, 0, &state)
	if state.Likes != 2 || !state.UPLiked {
		t.Fatalf("UP 主点赞状态不符: %+v", state)
	}
	c.Call(t, http.MethodPost, reactionPath, b, map[string]int{"type": 2}, 0, &state)
	if state.Kind != 2 || state.Likes != 1 || !state.UPLiked {
		t.Fatalf("点赞改点踩状态不符: %+v", state)
	}
	c.Call(t, http.MethodPost, reactionPath, up, map[string]int{"type": 2}, 0, &state)
	if state.Likes != 0 || state.UPLiked {
		t.Fatalf("UP 主改点踩状态不符: %+v", state)
	}
	c.Call(t, http.MethodPost, reactionPath, b, map[string]int{"type": 0}, 0, &state)
	if state.Kind != 0 || state.Likes != 0 {
		t.Fatalf("取消表态状态不符: %+v", state)
	}

	c.Call(t, http.MethodPost, endpoint(root.ID)+"/pin", b, nil, 10003, nil)
	c.Call(t, http.MethodPost, endpoint(first.ID)+"/pin", up, nil, 10001, nil)
	testutil.CheckConcurrentCodes(t, func(i int) (testutil.Envelope, error) {
		id := []int64{root.ID, latest.ID}[i]
		return c.Request(ctx, http.MethodPost, endpoint(id)+"/pin", up, nil)
	}, 0, 0)
	var pinned int64
	if err := env.DB.GetContext(ctx, &pinned, "SELECT COUNT(*) FROM comment WHERE video_id = ? AND is_pinned = 1 AND status = 1", videoID); err != nil {
		t.Fatal(err)
	}
	if pinned != 1 {
		t.Fatalf("并发置顶后有 %d 条置顶", pinned)
	}
	c.Call(t, http.MethodPost, endpoint(latest.ID)+"/pin", up, nil, 0, nil)
	c.Call(t, http.MethodGet, path+"?sort=hot", "", nil, 0, &list)
	if len(list.Items) != 2 || list.Items[0].ID != latest.ID || !list.Items[0].IsPinned || list.Items[1].IsPinned {
		t.Fatalf("置顶优先级不符: %+v", list)
	}
	c.Call(t, http.MethodDelete, endpoint(latest.ID)+"/pin", up, nil, 0, nil)

	c.Call(t, http.MethodDelete, endpoint(first.ID), c3, nil, 10003, nil)
	var deleted struct {
		Count int64 `json:"deleted_count"` // 本次逻辑删除的评论条数
	}
	c.Call(t, http.MethodDelete, endpoint(third.ID), up, nil, 0, &deleted)
	if deleted.Count != 1 {
		t.Fatalf("删除子回复返回 %+v", deleted)
	}
	c.Call(t, http.MethodGet, path, "", nil, 0, &list)
	if list.Items[0].ID != root.ID || list.Items[0].ReplyCount != 3 || list.TotalAll != 5 {
		t.Fatalf("删除子回复后计数不符: %+v", list)
	}
	c.Call(t, http.MethodPost, endpoint(root.ID)+"/pin", up, nil, 0, nil)
	c.Call(t, http.MethodDelete, endpoint(root.ID), a, nil, 0, &deleted)
	if deleted.Count != 4 {
		t.Fatalf("级联删除有效回复返回 %+v", deleted)
	}
	if err := env.DB.GetContext(ctx, &pinned, "SELECT COUNT(*) FROM comment WHERE video_id = ? AND status = 2 AND is_pinned = 1", videoID); err != nil {
		t.Fatal(err)
	}
	if pinned != 0 {
		t.Fatal("逻辑删除后的评论仍有置顶标记")
	}
	c.Call(t, http.MethodGet, endpoint(root.ID)+"/replies", "", nil, 30001, nil)
	c.Call(t, http.MethodPost, endpoint(fourth.ID)+"/reaction", up, map[string]int{"type": 1}, 30001, nil)
	c.Call(t, http.MethodDelete, endpoint(root.ID), up, nil, 30001, nil)
	c.Call(t, http.MethodGet, path, "", nil, 0, &list)
	if list.Total != 1 || list.TotalAll != 1 || list.Items[0].ID != latest.ID {
		t.Fatalf("级联删除后的评论列表不符: %+v", list)
	}
	env.WaitVideoStat(t, bvid, "comment_count", 1)

	if _, err := env.DB.ExecContext(ctx, "UPDATE video SET status = 5 WHERE id = ?", videoID); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodGet, endpoint(latest.ID)+"/replies", "", nil, 20005, nil)
	c.Call(t, http.MethodPost, endpoint(latest.ID)+"/reaction", up, map[string]int{"type": 1}, 20005, nil)
}

// formatID 将整型雪花 ID 格式化为十进制字符串。
func formatID(id int64) string { return strconv.FormatInt(id, 10) }
