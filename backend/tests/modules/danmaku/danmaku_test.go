package danmaku_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/danmaku"
	"simple_bilibili/backend/internal/pkg/snowflake"
	ws "simple_bilibili/backend/internal/transport/websocket"
	"simple_bilibili/backend/tests/testutil"
)

// TestDanmakuIntegration 端到端验证弹幕 WebSocket 房间广播、Redis 热读直出、5 分钟分段边界、限流与异步入库幂等。
func TestDanmakuIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_DANMAKU_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_DANMAKU_INTEGRATION=1，以连接真实数据库、Redis、MinIO 与 RocketMQ")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-danmaku-test", false)
	nonce := strings.ToLower(rand.Text())[:16]
	env, cancel := testutil.StartFullApp(t, cfg, "2001:db8:ca::7")
	c := env.Client
	producer := env.NewProducer(t, "test-danmaku-"+nonce)

	ids, err := snowflake.New(1023)
	if err != nil {
		t.Fatal(err)
	}
	videoID, partID, pendingID := ids.Next(), ids.Next(), ids.Next()
	bvid, pendingCode := "BV"+nonce, "BV"+nonce+"X"
	var users []string
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, table := range []string{"danmaku", "video_stat_event", "danmaku_stat_outbox", "video_part", "video_stat"} {
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM "+table+" WHERE video_id = ?", videoID); err != nil {
				t.Error(err)
			}
		}
		if _, err := env.DB.ExecContext(ctx, "DELETE FROM video WHERE id IN (?, ?)", videoID, pendingID); err != nil {
			t.Error(err)
		}
		keys := []string{"rate:auth:register:" + c.IP, "video:detail:{" + bvid + "}"}
		for _, id := range users {
			env.CleanCheckin(t, ctx, id)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id); err != nil {
				t.Error(err)
			}
			keys = append(keys, "user:refresh:"+id, "rate:user:danmaku:"+id)
		}
		for i := range 2 {
			key := fmt.Sprintf("danmaku:{%d:%d}", partID, i)
			keys = append(keys, key+":history", key+":hot")
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	ctx := t.Context()
	first, firstUser := c.Register(t, "dm1_"+nonce, "1", "")
	second, secondUser := c.Register(t, "dm2_"+nonce, "1", "")
	users = append(users, firstUser.ID, secondUser.ID)
	authorID, err := strconv.ParseInt(firstUser.ID, 10, 64)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := env.DB.ExecContext(ctx, "INSERT INTO video (id,bv_id,author_id,category_id,title,duration_sec,status,published_at) VALUES (?,?,?,?,?,310,3,CURRENT_TIMESTAMP), (?,?,?,?,?,0,1,NULL)",
		videoID, bvid, authorID, 1, "弹幕集成", pendingID, pendingCode, authorID, 1, "尚未发布"); err != nil {
		t.Fatal(err)
	}
	if _, err := env.DB.ExecContext(ctx, "INSERT INTO video_part (id,video_id,part_index,title,duration_sec,raw_object_key,transcode_status) VALUES (?,?,1,?,310,?,2)",
		partID, videoID, "第一集", "raw/danmaku-integration.mp4"); err != nil {
		t.Fatal(err)
	}
	if _, err := env.DB.ExecContext(ctx, "INSERT INTO video_stat (video_id) VALUES (?)", videoID); err != nil {
		t.Fatal(err)
	}
	env.RegisterFixtureVideos(t, bvid, pendingCode)

	wsURL := testutil.WSURL(c.BaseURL) + "/ws/videos/"
	for _, code := range []string{"BVunknown", pendingCode} {
		_, reply, err := websocket.DefaultDialer.DialContext(ctx, wsURL+code, nil)
		if reply != nil {
			reply.Body.Close()
		}
		if err == nil || reply == nil || reply.StatusCode != http.StatusNotFound {
			t.Fatalf("房间 %s 握手返回 %v，%v", code, reply, err)
		}
	}

	guest, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL+bvid, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer guest.Close()
	waitOnlineCount(t, guest, 1)

	dialer := *websocket.DefaultDialer
	dialer.Subprotocols = []string{ws.Protocol, "bearer." + first.Access}
	headers := http.Header{"Origin": []string{c.BaseURL}}
	viewer, _, err := dialer.DialContext(ctx, wsURL+bvid, headers)
	if err != nil {
		t.Fatal(err)
	}
	defer viewer.Close()
	if viewer.Subprotocol() != ws.Protocol {
		t.Fatalf("确认的子协议不符: %q", viewer.Subprotocol())
	}
	waitOnlineCount(t, viewer, 2)
	waitOnlineCount(t, guest, 2)

	if err := viewer.WriteJSON(map[string]string{"type": "ping"}); err != nil {
		t.Fatal(err)
	}
	readDanmakuFrame(t, viewer, "pong", nil)

	path := testutil.VideosURL + "/" + bvid + "/danmaku"
	part := strconv.FormatInt(partID, 10)
	historyPath := path + "?part_id=" + part
	var history struct {
		Segment  int               `json:"segment"`             // 分段序号
		Duration int               `json:"segment_duration_ms"` // 每段时长（毫秒）
		Online   int               `json:"online_count"`        // 当前房间在线人数
		Items    []danmaku.Message `json:"items"`               // 弹幕消息列表
	}
	c.Call(t, http.MethodGet, historyPath, "", nil, 0, &history)
	if history.Segment != 0 || history.Duration != 300000 || history.Online != 2 || history.Items == nil || len(history.Items) != 0 {
		t.Fatalf("初始历史段不符: %+v", history)
	}
	c.Call(t, http.MethodGet, path+"?part_id=1", "", nil, 20007, nil)
	c.Call(t, http.MethodGet, historyPath+"&segment=-1", "", nil, 10001, nil)

	var before struct {
		Stat struct {
			Danmaku int64 `json:"danmaku_count"` // 弹幕数
		} `json:"stat"` // 互动统计
	}
	c.Call(t, http.MethodGet, testutil.VideosURL+"/"+bvid, "", nil, 0, &before)
	if before.Stat.Danmaku != 0 {
		t.Fatal("初始视频统计应为零")
	}

	input := map[string]any{"part_id": part, "content": "  即时弹幕  ", "time_offset_ms": 0}
	c.Call(t, http.MethodPost, path, "", input, 10002, nil)
	var posted danmaku.Message
	withDanmakuReadLock(t, env.DB.DB, func(conn *sql.Conn) {
		c.Call(t, http.MethodPost, path, first.Access, input, 0, &posted)
		var count int64
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM danmaku WHERE id = ?", posted.ID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatal("此时弹幕尚未写入 MySQL")
		}
		c.Call(t, http.MethodGet, historyPath, "", nil, 0, &history)
		if len(history.Items) != 1 || history.Items[0].ID != posted.ID || history.Items[0].Content != "即时弹幕" {
			t.Fatalf("发送后立即拉取失败: %+v", history)
		}
	})
	if posted.VideoID != videoID || posted.PartID != partID || posted.UserID != authorID || posted.Mode != 1 || posted.FontSize != 25 ||
		posted.Color != "#FFFFFF" || posted.CreatedAt.IsZero() {
		t.Fatalf("弹幕默认字段不符: %+v", posted)
	}
	for _, socket := range []*websocket.Conn{guest, viewer} {
		var received danmaku.Message
		readDanmakuFrame(t, socket, "danmaku", &received)
		if received.ID != posted.ID {
			t.Fatalf("广播收到其他弹幕: %+v", received)
		}
	}

	c.Call(t, http.MethodPost, path, first.Access, map[string]any{"part_id": part, "content": "段末", "time_offset_ms": 299999, "mode": 2, "font_size": 18, "color": "#aabbcc"}, 0, nil)
	var segmentOne danmaku.Message
	c.Call(t, http.MethodPost, path, first.Access, map[string]any{"part_id": part, "content": "下一段", "time_offset_ms": 300000}, 0, &segmentOne)
	c.Call(t, http.MethodPost, path, first.Access, input, 10005, nil)
	c.Call(t, http.MethodPost, path, second.Access, input, 0, nil)

	c.Call(t, http.MethodGet, historyPath+"&segment=1", "", nil, 0, &history)
	if len(history.Items) != 1 || history.Items[0].ID != segmentOne.ID {
		t.Fatalf("分段边界不符: %+v", history)
	}
	c.Call(t, http.MethodGet, historyPath, "", nil, 0, &history)
	if len(history.Items) != 3 || history.Items[0].ID != posted.ID || history.Items[1].TimeOffsetMS != 0 ||
		history.Items[2].TimeOffsetMS != 299999 || history.Items[2].Color != "#AABBCC" {
		t.Fatalf("排序或颜色标准化不符: %+v", history)
	}
	env.WaitVideoStats(t, bvid, map[string]int64{"danmaku_count": 4, "like_count": 0, "share_count": 0})

	if _, err := producer.PublishJSON(ctx, mq.DanmakuPersistTopic, posted); err != nil {
		t.Fatal(err)
	}
	c.Call(t, http.MethodPost, path, second.Access, map[string]any{"part_id": part, "content": "重复消息之后", "time_offset_ms": 312000}, 0, nil)
	c.Call(t, http.MethodPost, path, second.Access, map[string]any{"part_id": part, "content": "超过尾帧", "time_offset_ms": 312001}, 10001, nil)
	env.WaitVideoStats(t, bvid, map[string]int64{"danmaku_count": 5, "like_count": 0, "share_count": 0})
	var count int64
	if err := env.DB.GetContext(ctx, &count, "SELECT COUNT(*) FROM danmaku WHERE video_id = ?", videoID); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("弹幕入库数量为 %d，期望 5", count)
	}

	delta := mq.VideoStatDelta{EventID: ids.Next(), VideoID: videoID, LikeDelta: 2}
	for range 2 {
		if _, err := producer.PublishJSON(ctx, mq.VideoStatSyncTopic, delta); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := producer.PublishJSON(ctx, mq.VideoStatSyncTopic, mq.VideoStatDelta{EventID: ids.Next(), VideoID: videoID, ShareDelta: 1}); err != nil {
		t.Fatal(err)
	}
	env.WaitVideoStats(t, bvid, map[string]int64{"danmaku_count": 5, "like_count": 2, "share_count": 1})

	if err := viewer.Close(); err != nil {
		t.Fatal(err)
	}
	waitOnlineCount(t, guest, 1)
	c.Call(t, http.MethodGet, historyPath, "", nil, 0, &history)
	if history.Online != 1 {
		t.Fatalf("断开后在线人数为 %d", history.Online)
	}

	cancel()
	if err := guest.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		if _, _, err := guest.ReadMessage(); err != nil {
			break
		}
	}
}

// withDanmakuReadLock 对 danmaku 表加 MySQL READ 锁，用于验证发送弹幕时先写 Redis 缓存即可即时读出。
func withDanmakuReadLock(t *testing.T, db *sql.DB, run func(*sql.Conn)) {
	t.Helper()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(t.Context(), "LOCK TABLES danmaku READ"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(ctx, "UNLOCK TABLES"); err != nil {
			t.Error(err)
		}
	}()
	run(conn)
}

// readDanmakuFrame 从 WebSocket 连接读取直至收到指定类型的帧并按需反序列化载荷。
func readDanmakuFrame(t *testing.T, conn *websocket.Conn, kind string, data any) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		var packet struct {
			Type string          `json:"type"` // 帧类型
			Data json.RawMessage `json:"data"` // 帧载荷
		}
		if err := conn.ReadJSON(&packet); err != nil {
			t.Fatalf("等待 %s 帧: %v", kind, err)
		}
		if packet.Type != kind {
			continue
		}
		if data != nil {
			if err := json.Unmarshal(packet.Data, data); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
}

// waitOnlineCount 等待房间广播推送的在线人数达到期望值。
func waitOnlineCount(t *testing.T, conn *websocket.Conn, wanted int) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		var packet struct {
			Type string `json:"type"` // 帧类型
			Data struct {
				Count int `json:"count"` // 在线人数
			} `json:"data"` // 载荷
		}
		if err := conn.ReadJSON(&packet); err != nil {
			t.Fatalf("等待在线人数 %d: %v", wanted, err)
		}
		if packet.Type == "online_count" && packet.Data.Count == wanted {
			return
		}
	}
}
