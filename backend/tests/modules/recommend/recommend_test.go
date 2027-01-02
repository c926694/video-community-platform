package recommend_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/tests/testutil"
)

const (
	rankingsURL  = "/api/v1/rankings"
	recommendURL = "/api/v1/recommendations/feed"
)

// recommendAccount 封装推荐测试用户的令牌与资料。
type recommendAccount struct {
	Tokens testutil.Tokens  // 令牌对
	User   testutil.Profile // 用户资料
}

// recommendVideo 保存推荐测试夹具视频的标识信息。
type recommendVideo struct {
	id, partID, author int64  // 视频、分 P 与作者主键 ID
	bvid               string // BV 编号
	category           int    // 分区 ID
}

// recommendFixture 持有推荐集成测试的共享环境、生产者与夹具索引。
type recommendFixture struct {
	env      *testutil.Env        // 测试应用与基础设施环境
	producer *mq.Producer         // 测试事件生产者
	ids      *snowflake.Generator // 雪花 ID 生成器
	users    []recommendAccount   // 测试用户列表
	videos   []recommendVideo     // 测试视频列表
	tags     []int64              // 测试标签 ID 列表
}

// recommendRankingPage 映射热榜接口分页响应。
type recommendRankingPage struct {
	Items []struct {
		Rank     int           `json:"rank"`      // 排名（从 1 开始）
		HotScore float64       `json:"hot_score"` // 展示热度分
		Video    video.Summary `json:"video"`     // 视频摘要
	} `json:"items"` // 榜单条目
	CategoryID int       `json:"category_id"` // 分区 ID
	UpdatedAt  time.Time `json:"updated_at"`  // 榜单更新时间
}

// recommendPage 映射推荐流与相关推荐接口响应。
type recommendPage struct {
	Items    []video.Summary `json:"items"`     // 推荐视频列表
	PageSize int             `json:"page_size"` // 每页条数
}

// TestRecommendIntegration 端到端验证半衰期热榜、行为采集与画像权重、多路召回、相关推荐与即时屏蔽。
func TestRecommendIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_RECOMMEND_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_RECOMMEND_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-recommend-test", false)
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:ac1::1")
	producer := env.NewProducer(t, "test-recommend-"+nonce)

	ids, err := snowflake.New(1001)
	if err != nil {
		t.Fatal(err)
	}
	f := &recommendFixture{env: env, producer: producer, ids: ids}
	t.Cleanup(func() { f.clean(t) })

	for _, name := range []string{"owner", "other", "viewer"} {
		tokens, profile := env.Client.Register(t, "rec_"+name+"_"+nonce, "1", "")
		f.users = append(f.users, recommendAccount{Tokens: tokens, User: profile})
	}
	f.seed(t, nonce)

	t.Run("半衰期热榜与消费重试", func(t *testing.T) { f.verifyRankings(t) })
	t.Run("行为采集和画像去重", func(t *testing.T) { f.verifyBehaviors(t) })
	t.Run("多路召回和相关视频", func(t *testing.T) { f.verifyRecall(t) })
}

// seed 准备覆盖标签、分区、同作者、草稿及 150 条热门/最新填充视频的推荐测试数据。
func (f *recommendFixture) seed(t *testing.T, nonce string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	author := func(index int) int64 {
		id, err := strconv.ParseInt(f.users[index].User.ID, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	addVideo := func(label string, owner, cat, status, plays int, published time.Time) {
		row := recommendVideo{f.ids.Next(), f.ids.Next(), author(owner), "BV" + nonce + label, cat}
		f.videos = append(f.videos, row)
		f.exec(t, "INSERT INTO video (id,bv_id,author_id,category_id,title,duration_sec,status,published_at) VALUES (?,?,?,?,?,20,?,?)",
			row.id, row.bvid, row.author, row.category, label, status, published)
		f.env.RegisterFixtureVideos(t, row.bvid)
		f.exec(t, "INSERT INTO video_part (id,video_id,part_index,title,duration_sec,raw_object_key,transcode_status) VALUES (?,?,1,'测试分集',20,'raw/recommend-test.mp4',2)",
			row.partID, row.id)
		f.exec(t, "INSERT INTO video_stat (video_id,play_count) VALUES (?,?)", row.id, plays)
	}
	addVideo("Target", 0, 1, 3, 10, now.Add(time.Hour))
	addVideo("Tags", 1, 2, 3, 0, now.Add(-48*time.Hour))
	addVideo("Category", 1, 1, 3, 0, now.Add(-24*time.Hour))
	addVideo("Overlap", 2, 1, 3, 0, now.Add(-24*time.Hour))
	addVideo("Author", 0, 2, 3, 1, now.Add(-12*time.Hour))
	addVideo("Draft", 0, 1, 0, 0, now)
	addVideo("Lifecycle", 1, 14, 3, 0, now)
	for i := range 150 {
		addVideo("Recent"+strconv.Itoa(i), 2, 3, 3, 1, now)
	}
	f.exec(t, `UPDATE video_stat SET danmaku_count=2, like_count=3, coin_count=4, favorite_count=5, share_count=6, comment_count=7
		WHERE video_id = ?`, f.videos[0].id)
	for i := range 2 {
		id := f.ids.Next()
		f.tags = append(f.tags, id)
		f.exec(t, "INSERT INTO tag (id,name) VALUES (?,?)", id, fmt.Sprintf("%s-%d", nonce, i))
	}
	for _, index := range []int{0, 1, 3} {
		f.exec(t, "INSERT INTO video_tag (id,video_id,tag_id) VALUES (?,?,?)", f.ids.Next(), f.videos[index].id, f.tags[0])
		if index != 3 {
			f.exec(t, "INSERT INTO video_tag (id,video_id,tag_id) VALUES (?,?,?)", f.ids.Next(), f.videos[index].id, f.tags[1])
		}
	}
}

// verifyBehaviors 验证互动触发的用户行为事件采集、Redis 兴趣画像累加与重投幂等。
func (f *recommendFixture) verifyBehaviors(t *testing.T) {
	t.Helper()
	c, a, viewer := f.env.Client, f.videos[0], f.users[2]
	path := testutil.VideosURL + "/" + a.bvid
	for _, suffix := range []string{"/play", "/share"} {
		c.Call(t, http.MethodPost, path+suffix, "", nil, 0, nil)
	}
	var folders []struct {
		ID string `json:"id"` // 收藏夹 ID
	}
	c.Call(t, http.MethodGet, "/api/v1/favorite-folders", viewer.Tokens.Access, nil, 0, &folders)
	if len(folders) != 1 {
		t.Fatalf("默认收藏夹为 %+v", folders)
	}
	for range 2 {
		for _, suffix := range []string{"/play", "/like", "/share"} {
			c.Call(t, http.MethodPost, path+suffix, viewer.Tokens.Access, nil, 0, nil)
		}
		c.Call(t, http.MethodPost, path+"/coin", viewer.Tokens.Access, map[string]any{"count": 1, "request_id": "recommend-once"}, 0, nil)
		c.Call(t, http.MethodPut, path+"/favorites", viewer.Tokens.Access, map[string]any{"folder_ids": []string{folders[0].ID}}, 0, nil)
	}
	tag := strconv.FormatInt(f.tags[0], 10)
	f.waitProfile(t, "tag", viewer.User.ID, tag, 17)

	var row []struct {
		Kind   uint8 `db:"behavior_type"`
		Weight int   `db:"weight"`
	}
	if err := f.env.DB.SelectContext(t.Context(), &row, "SELECT behavior_type,weight FROM user_video_behavior WHERE user_id = ? AND video_id = ? ORDER BY behavior_type",
		viewer.User.ID, a.id); err != nil {
		t.Fatal(err)
	}
	if len(row) != 5 {
		t.Fatalf("有效行为数为 %d，期望 5", len(row))
	}
	for index, event := range row {
		if event.Kind != uint8(index+1) || event.Weight != mq.BehaviorWeight(event.Kind) {
			t.Fatalf("行为权重不符 %+v", row)
		}
	}

	var replayID int64
	if err := f.env.DB.GetContext(t.Context(), &replayID, "SELECT id FROM user_video_behavior WHERE user_id = ? AND video_id = ? AND behavior_type = 2",
		viewer.User.ID, a.id); err != nil {
		t.Fatal(err)
	}
	userID, err := strconv.ParseInt(viewer.User.ID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	replay := mq.UserBehaviorEvent{ID: replayID, UserID: userID, VideoID: a.id, BehaviorType: mq.BehaviorLike, Weight: 3, CreatedAt: time.Now().UTC()}
	marker := mq.UserBehaviorEvent{ID: f.ids.Next(), UserID: userID, VideoID: a.id, BehaviorType: mq.BehaviorPlay, Weight: 1, CreatedAt: time.Now().UTC()}
	if err := f.producer.PublishBatchJSON(t.Context(), mq.UserBehaviorTopic, []any{replay, replay, marker}); err != nil {
		t.Fatal(err)
	}
	f.waitProfile(t, "tag", viewer.User.ID, tag, 18)
	f.waitProfile(t, "tag", viewer.User.ID, strconv.FormatInt(f.tags[1], 10), 18)
	f.waitProfile(t, "cat", viewer.User.ID, "1", 18)
	f.expectCount(t, 6, "SELECT COUNT(*) FROM user_video_behavior WHERE video_id = ? AND user_id = ?", a.id, userID)
	f.expectCount(t, 0, "SELECT COUNT(*) FROM user_video_behavior WHERE video_id = ? AND user_id = 0", a.id)

	testutil.WaitUntil(t, func() bool {
		var stat struct {
			Play     int `db:"play_count"`
			Share    int `db:"share_count"`
			Like     int `db:"like_count"`
			Coin     int `db:"coin_count"`
			Favorite int `db:"favorite_count"`
		}
		if err := f.env.DB.GetContext(t.Context(), &stat, `SELECT play_count,share_count,like_count,coin_count,favorite_count
			FROM video_stat WHERE video_id = ?`, a.id); err != nil {
			t.Fatal(err)
		}
		return stat.Play == 12 && stat.Share == 8 && stat.Like == 4 && stat.Coin == 5 && stat.Favorite == 6
	})
	if ttl, err := f.env.Redis.TTL(t.Context(), "recommend:profile:cat:{"+viewer.User.ID+"}").Result(); err != nil || ttl < 29*24*time.Hour {
		t.Fatalf("画像有效期 %s，错误 %v", ttl, err)
	}
}

// verifyRecall 验证游客冷启、登录多路召回、同作者打散、相关视频、观看历史过滤与不感兴趣即时屏蔽。
func (f *recommendFixture) verifyRecall(t *testing.T) {
	t.Helper()
	c, viewer := f.env.Client, f.users[2]
	a, tagOnly, catOnly, overlap, sameAuthor, draft := f.videos[0], f.videos[1], f.videos[2], f.videos[3], f.videos[4], f.videos[5]
	path := recommendURL + "?page_size=4&exclude_ids=" + strconv.FormatInt(a.id, 10) + "," + strconv.FormatInt(a.id, 10)

	var feed recommendPage
	c.Call(t, http.MethodGet, path, "", nil, 0, &feed)
	assertRecommendIDs(t, feed.Items, nil, []int64{a.id, tagOnly.id, catOnly.id, draft.id})

	manyExcluded := []int64{a.id}
	tokens := []string{strconv.FormatInt(a.id, 10)}
	for _, row := range f.videos[len(f.videos)-99:] {
		manyExcluded = append(manyExcluded, row.id)
		tokens = append(tokens, strconv.FormatInt(row.id, 10))
	}
	c.Call(t, http.MethodGet, recommendURL+"?page_size=30&exclude_ids="+strings.Join(tokens, ","), "", nil, 0, &feed)
	if len(feed.Items) != 30 {
		t.Fatalf("排除最近 100 条后得到 %d 条推荐", len(feed.Items))
	}
	assertRecommendIDs(t, feed.Items, nil, manyExcluded)

	c.Call(t, http.MethodGet, path, viewer.Tokens.Access, nil, 0, &feed)
	if feed.PageSize != 4 || len(feed.Items) != 4 {
		t.Fatalf("推荐分页字段不符 %+v", feed)
	}
	assertRecommendIDs(t, feed.Items, []int64{overlap.id, catOnly.id, tagOnly.id}, []int64{a.id, draft.id})
	authorCounts := make(map[int64]int)
	for _, item := range feed.Items {
		authorCounts[item.Author.ID]++
		if authorCounts[item.Author.ID] > 2 {
			t.Fatalf("作者 %d 在推荐页超过两条", item.Author.ID)
		}
	}

	var related recommendPage
	relatedPath := testutil.VideosURL + "/" + a.bvid + "/related?limit=8"
	c.Call(t, http.MethodGet, relatedPath, viewer.Tokens.Access, nil, 0, &related)
	assertRecommendIDs(t, related.Items, []int64{tagOnly.id, overlap.id, catOnly.id, sameAuthor.id}, []int64{a.id, draft.id})

	f.exec(t, "INSERT INTO watch_history (id,user_id,video_id,part_id,watched_at) VALUES (?,?,?,?,NOW())",
		f.ids.Next(), viewer.User.ID, overlap.id, overlap.partID)
	c.Call(t, http.MethodGet, path, viewer.Tokens.Access, nil, 0, &feed)
	assertRecommendIDs(t, feed.Items, []int64{catOnly.id, tagOnly.id}, []int64{a.id, overlap.id})

	var disliked struct {
		Disliked bool `json:"disliked"` // 是否已屏蔽
	}
	dislikePath := testutil.VideosURL + "/" + tagOnly.bvid + "/dislike"
	c.Call(t, http.MethodPost, dislikePath, "", nil, 10002, nil)
	c.Call(t, http.MethodPost, dislikePath, viewer.Tokens.Access, nil, 0, &disliked)
	key := "recommend:dislike:{" + viewer.User.ID + "}"
	member, err := f.env.Redis.SIsMember(t.Context(), key, tagOnly.id).Result()
	if err != nil || !member || !disliked.Disliked {
		t.Fatalf("即时屏蔽状态为 %t、%t，错误 %v", member, disliked.Disliked, err)
	}
	ttl, err := f.env.Redis.TTL(t.Context(), key).Result()
	if err != nil || ttl < 6*24*time.Hour || ttl > 7*24*time.Hour {
		t.Fatalf("屏蔽有效期 %s，错误 %v", ttl, err)
	}
	c.Call(t, http.MethodGet, path, viewer.Tokens.Access, nil, 0, &feed)
	assertRecommendIDs(t, feed.Items, nil, []int64{a.id, overlap.id, tagOnly.id})
	c.Call(t, http.MethodGet, relatedPath, viewer.Tokens.Access, nil, 0, &related)
	assertRecommendIDs(t, related.Items, []int64{overlap.id, catOnly.id, sameAuthor.id}, []int64{tagOnly.id})
	f.waitProfile(t, "cat", viewer.User.ID, "2", -5)
	f.waitProfile(t, "tag", viewer.User.ID, strconv.FormatInt(f.tags[0], 10), 13)
	f.expectCount(t, 1, "SELECT COUNT(*) FROM user_video_behavior WHERE video_id = ? AND user_id = ? AND behavior_type = 6 AND weight = -5", tagOnly.id, viewer.User.ID)

	for _, v := range f.videos {
		f.exec(t, "INSERT IGNORE INTO watch_history (id,user_id,video_id,part_id,watched_at) VALUES (?,?,?,?,NOW())",
			f.ids.Next(), viewer.User.ID, v.id, v.partID)
	}
	c.Call(t, http.MethodGet, path, viewer.Tokens.Access, nil, 0, &feed)
	if len(feed.Items) != 4 {
		t.Fatalf("近期全部看过时未补齐推荐 %+v", feed)
	}
	assertRecommendIDs(t, feed.Items, nil, []int64{a.id, tagOnly.id, draft.id})
	for _, bad := range []string{"page_size=31", "exclude_ids=0", "exclude_ids=1,abc", "exclude_ids=" + strings.Repeat("1,", 100) + "1"} {
		c.Call(t, http.MethodGet, recommendURL+"?"+bad, viewer.Tokens.Access, nil, 10001, nil)
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+draft.bvid+"/related", "", nil, 20005, nil)
	c.Call(t, http.MethodPost, testutil.VideosURL+"/"+draft.bvid+"/dislike", viewer.Tokens.Access, nil, 20005, nil)
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+a.bvid+"/related?limit=21", "", nil, 10001, nil)
}

// assertRecommendIDs 校验推荐返回视频全部已发布、无重复、不含排除集合且满足期望前缀顺序。
func assertRecommendIDs(t *testing.T, items []video.Summary, prefix, excluded []int64) {
	t.Helper()
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		if slices.Contains(excluded, item.ID) || slices.Contains(ids, item.ID) || item.Status != 3 {
			t.Fatalf("包含重复、未发布或已排除的视频 %+v", item)
		}
		ids = append(ids, item.ID)
	}
	if len(ids) < len(prefix) || !slices.Equal(ids[:len(prefix)], prefix) {
		t.Fatalf("视频顺序为 %v，期望前缀 %v", ids, prefix)
	}
}

// waitProfile 等待指定用户画像维度的分值收敛到期望值。
func (f *recommendFixture) waitProfile(t *testing.T, kind, userID, member string, expected float64) {
	t.Helper()
	testutil.WaitUntil(t, func() bool {
		value, err := f.env.Redis.ZScore(t.Context(), "recommend:profile:"+kind+":{"+userID+"}", member).Result()
		return err == nil && value == expected
	})
}

// exec 在测试数据库上执行单条 SQL 语句并在出错时终止测试。
func (f *recommendFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := f.env.DB.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

// expectCount 断言 SQL 计数查询结果与预期精确相等。
func (f *recommendFixture) expectCount(t *testing.T, want int, query string, args ...any) {
	t.Helper()
	var got int
	if err := f.env.DB.GetContext(t.Context(), &got, query, args...); err != nil || got != want {
		t.Fatalf("查询 %q 得到 %d，期望 %d，错误 %v", query, got, want, err)
	}
}

// clean 清理推荐集成测试写入的数据库记录与 Redis 缓存键。
func (f *recommendFixture) clean(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.env.DB.ExecContext(ctx, query, args...); err != nil {
			t.Error(err)
		}
	}
	deleteIDs := func(table, field string, ids []int64) {
		t.Helper()
		if len(ids) == 0 {
			return
		}
		query, args, err := sqlx.In("DELETE FROM "+table+" WHERE "+field+" IN (?)", ids)
		if err != nil {
			t.Error(err)
			return
		}
		exec(query, args...)
	}
	ids := make([]int64, 0, len(f.videos))
	fields := make([]string, 0, len(f.videos))
	members := make([]any, 0, len(f.videos))
	keys := []string{"rate:auth:register:" + f.env.Client.IP}
	for _, row := range f.videos {
		ids = append(ids, row.id)
		members = append(members, fmt.Sprintf("%019d", row.id))
		field := strconv.FormatInt(row.id, 10)
		fields = append(fields, field)
		keys = append(keys, "video:detail:{"+row.bvid+"}", "video:summary:{"+field+"}",
			"interaction:{play}:seen:"+field+":ip:"+f.env.Client.IP, "interaction:share:"+field+":ip:"+f.env.Client.IP)
	}
	for i := range 16 {
		keys = append(keys, video.HotRankingResponseKey(int32(i)), fmt.Sprintf("video:list:first:{%d}", i))
		if len(members) > 0 {
			if err := f.env.Redis.ZRem(ctx, fmt.Sprintf("video:hot:decay:%d", i), members...).Err(); err != nil {
				t.Error(err)
			}
		}
	}
	var posts []int64
	if len(ids) > 0 {
		query, args, err := sqlx.In("SELECT id FROM dynamic_post WHERE video_id IN (?)", ids)
		if err != nil {
			t.Error(err)
		} else if err := f.env.DB.SelectContext(ctx, &posts, query, args...); err != nil {
			t.Error(err)
		}
	}
	deleteIDs("dynamic_inbox", "dynamic_id", posts)
	deleteIDs("dynamic_post", "id", posts)
	for _, table := range []string{"user_video_behavior", "video_stat_event", "interaction_stat_outbox", "watch_history",
		"video_interaction", "coin_ledger", "favorite_item", "video_tag", "video_part", "video_stat", "social_video_publication"} {
		deleteIDs(table, "video_id", ids)
	}
	deleteIDs("video", "id", ids)
	deleteIDs("tag", "id", f.tags)
	for _, user := range f.users {
		id := user.User.ID
		exec("DELETE FROM favorite_folder WHERE user_id = ?", id)
		exec("DELETE FROM notification WHERE receiver_id = ? OR sender_id = ?", id, id)
		f.env.CleanCheckin(t, ctx, id)
		exec("DELETE FROM user WHERE id = ?", id)
		keys = append(keys, "recommend:profile:cat:{"+id+"}", "recommend:profile:tag:{"+id+"}", "recommend:dislike:{"+id+"}", "user:refresh:"+id, "social:unread:{"+id+"}")
		for _, field := range fields {
			keys = append(keys, "interaction:{play}:seen:"+field+":user:"+id, "interaction:share:"+field+":user:"+id)
		}
	}
	if err := f.env.Redis.Del(ctx, keys...).Err(); err != nil {
		t.Error(err)
	}
}
