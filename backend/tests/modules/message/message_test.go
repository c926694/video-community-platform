package message_test

import (
	"context"
	"crypto/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"simple_bilibili/backend/internal/modules/message"
	"simple_bilibili/backend/tests/testutil"
)

// messagePage 映射私信会话与消息游标分页响应。
type messagePage[T any] struct {
	Items      []T    `json:"items"`       // 当前页列表
	Total      int64  `json:"total"`       // 总条数
	PageSize   int    `json:"page_size"`   // 每页大小
	NextCursor string `json:"next_cursor"` // 下一页游标
	HasMore    bool   `json:"has_more"`    // 是否还有更多
}

// TestPrivateMessageIntegration 端到端验证互关校验、在线 WS 推送、幂等重试、离线分页历史、已读水位同步与取关拦截。
func TestPrivateMessageIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_SOCIAL_INTEGRATION") != "1" && os.Getenv("BILIBILI_MESSAGE_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_MESSAGE_INTEGRATION=1 或 BILIBILI_SOCIAL_INTEGRATION=1 以使用真实容器")
	}
	cfg := testutil.LoadTestConfig(t, "bilibili-message-test", false)
	nonce := strings.ToLower(rand.Text())[:16]
	env, _ := testutil.StartFullApp(t, cfg, "2001:db8:50c::9")
	c := env.Client

	senderTokens, senderUser := c.Register(t, "pm_s_"+nonce, "1", "sender")
	receiverTokens, receiverUser := c.Register(t, "pm_r_"+nonce, "1", "receiver")
	outsiderTokens, outsiderUser := c.Register(t, "pm_o_"+nonce, "1", "outsider")
	userIDs := []string{senderUser.ID, receiverUser.ID, outsiderUser.ID}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		keys := []string{"rate:auth:register:" + c.IP}
		for _, id := range userIDs {
			var conversations []int64
			if err := env.DB.SelectContext(ctx, &conversations, "SELECT id FROM private_conversation WHERE lower_user_id = ? OR upper_user_id = ?", id, id); err != nil {
				t.Error(err)
			}
			for _, convID := range conversations {
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM private_message WHERE conversation_id = ?", convID); err != nil {
					t.Error(err)
				}
				if _, err := env.DB.ExecContext(ctx, "DELETE FROM private_conversation WHERE id = ?", convID); err != nil {
					t.Error(err)
				}
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user_follow WHERE followee_id = ? OR follower_id = ?", id, id); err != nil {
				t.Error(err)
			}
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM notification WHERE receiver_id = ? OR sender_id = ?", id, id); err != nil {
				t.Error(err)
			}
			env.CleanCheckin(t, ctx, id)
			if _, err := env.DB.ExecContext(ctx, "DELETE FROM user WHERE id = ?", id); err != nil {
				t.Error(err)
			}
			keys = append(keys, "social:unread:{"+id+"}", "user:refresh:"+id)
		}
		if err := env.Redis.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})

	// 建立 sender 与 receiver 互相关注关系。
	c.Call(t, http.MethodPost, testutil.UsersURL+"/"+receiverUser.ID+"/follow", senderTokens.Access, nil, 0, nil)
	c.Call(t, http.MethodPost, testutil.UsersURL+"/"+senderUser.ID+"/follow", receiverTokens.Access, nil, 0, nil)

	const base = "/api/v1/private"
	wsURL := testutil.WSURL(c.BaseURL) + "/ws/private-messages"
	connect := func() *websocket.Conn {
		t.Helper()
		dialer := websocket.Dialer{Subprotocols: []string{"bilibili", "bearer." + receiverTokens.Access}, HandshakeTimeout: 5 * time.Second}
		conn, _, err := dialer.DialContext(t.Context(), wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	readFrame := func(conn *websocket.Conn, kind string, messageID int64) {
		t.Helper()
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		var frame struct {
			Type string `json:"type"` // 帧类型
			Data struct {
				ID     int64 `json:"id,string"`                   // 消息 ID
				ReadID int64 `json:"last_read_message_id,string"` // 已读水位消息 ID
			} `json:"data"` // 帧载荷
		}
		if err := conn.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		if frame.Type != kind || max(frame.Data.ID, frame.Data.ReadID) != messageID {
			t.Fatalf("私信事件为 %+v，期望 %s %d", frame, kind, messageID)
		}
	}

	c.Call(t, http.MethodPost, base+"/messages", outsiderTokens.Access, map[string]string{
		"recipient_id": receiverUser.ID, "content": "未经互关的消息", "client_message_id": "blocked",
	}, 10003, nil)

	conn := connect()
	send := func(clientID, content string) message.PrivateMessage {
		t.Helper()
		var result message.PrivateMessage
		c.Call(t, http.MethodPost, base+"/messages", senderTokens.Access, map[string]string{
			"recipient_id": receiverUser.ID, "content": content, "client_message_id": clientID,
		}, 0, &result)
		return result
	}
	first := send("first", "在线消息")
	readFrame(conn, "message_created", first.ID)
	if duplicate := send("first", "客户端重试"); duplicate.ID != first.ID || duplicate.Content != first.Content {
		t.Fatalf("重试返回 %+v，期望 %+v", duplicate, first)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	second := send("second", "离线消息")
	conv := base + "/conversations/" + strconv.FormatInt(first.ConversationID, 10)
	var page messagePage[message.PrivateMessage]
	c.Call(t, http.MethodGet, conv+"/messages?page_size=1", outsiderTokens.Access, nil, 10003, nil)
	c.Call(t, http.MethodGet, conv+"/messages?page_size=1", receiverTokens.Access, nil, 0, &page)
	if len(page.Items) != 1 || page.Items[0].ID != second.ID || page.NextCursor == "" {
		t.Fatalf("离线历史为 %+v", page)
	}
	c.Call(t, http.MethodGet, conv+"/messages?page_size=1&cursor="+page.NextCursor, receiverTokens.Access, nil, 0, &page)
	if len(page.Items) != 1 || page.Items[0].ID != first.ID || page.NextCursor != "" {
		t.Fatalf("私信历史末页为 %+v", page)
	}

	type convItem struct {
		Unread int64 `json:"unread_count"`                // 未读条数
		ReadID int64 `json:"last_read_message_id,string"` // 已读水位 ID
	}
	checkUnread := func(unread, readID int64) {
		t.Helper()
		var list messagePage[convItem]
		c.Call(t, http.MethodGet, base+"/conversations", receiverTokens.Access, nil, 0, &list)
		if len(list.Items) != 1 || list.Items[0] != (convItem{Unread: unread, ReadID: readID}) {
			t.Fatalf("私信会话为 %+v，期望未读 %d，已读位置 %d", list, unread, readID)
		}
	}
	checkUnread(2, 0)

	reopened := connect()
	read := map[string]string{"last_read_message_id": strconv.FormatInt(second.ID, 10)}
	c.Call(t, http.MethodPut, conv+"/read", outsiderTokens.Access, read, 10003, nil)
	c.Call(t, http.MethodPut, conv+"/read", receiverTokens.Access, read, 0, nil)
	readFrame(reopened, "conversation_read", second.ID)
	checkUnread(0, second.ID)

	c.Call(t, http.MethodDelete, testutil.UsersURL+"/"+receiverUser.ID+"/follow", senderTokens.Access, nil, 0, nil)
	c.Call(t, http.MethodPost, base+"/messages", senderTokens.Access, map[string]string{
		"recipient_id": receiverUser.ID, "content": "取消关注后的消息", "client_message_id": "after-unfollow",
	}, 10003, nil)
	c.Call(t, http.MethodGet, conv+"/messages", senderTokens.Access, nil, 0, &page)
	if len(page.Items) != 2 {
		t.Fatalf("取关后的会话历史为 %+v", page)
	}
}
