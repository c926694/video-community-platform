package websocket

import (
	"encoding/json"
	"time"

	"github.com/gorilla/websocket"
)

const (
	pongWait     = 60 * time.Second // 读心跳超时阈值，超时判定为半开连接
	pingInterval = 25 * time.Second // 服务端定时发送控制帧 Ping 的周期
	writeTimeout = 5 * time.Second  // 单帧网络写入超时阈值
)

type frame struct {
	Type string `json:"type"` // 帧业务类型（如 danmaku、online_count、pong、private_message）
	Data any    `json:"data"` // 帧业务载荷
}

type peer struct {
	conn    *websocket.Conn // 底层 WebSocket 连接句柄
	out     chan []byte     // 独立有界发送缓冲，隔离慢连接
	videoID int64           // 当前加入的视频弹幕房间 ID，非房间连接为 0
	userID  int64           // 关联的登录用户 ID，匿名连接为 0
}

// onlineCountFrame 编码房间实时在线人数推送帧。
func onlineCountFrame(count int) []byte {
	payload, _ := json.Marshal(frame{
		Type: "online_count",
		Data: struct {
			Count int `json:"count"` // 当前房间在线人数
		}{Count: count},
	})
	return payload
}

// queueLocked 在持有 Hub 锁的前提下非阻塞入队，队列满时立即剔除慢连接。
func (h *Hub) queueLocked(p *peer, payload []byte) {
	select {
	case p.out <- payload:
	default:
		// 满队列的连接立即移除，其他订阅者可继续收到广播。
		h.metrics.WSDroppedClient()
		h.removeLocked(p)
	}
}

// read 持续读取客户端心跳帧并在超时或断开时退出连接循环。
func (h *Hub) read(p *peer) {
	p.conn.SetReadLimit(4096)
	if err := p.conn.SetReadDeadline(time.Now().Add(pongWait)); err != nil {
		return
	}
	p.conn.SetPongHandler(func(string) error { return p.conn.SetReadDeadline(time.Now().Add(pongWait)) })
	for {
		kind, data, err := p.conn.ReadMessage()
		if err != nil {
			return
		}
		if kind != websocket.TextMessage {
			continue
		}
		var msg struct {
			Type string `json:"type"` // 客户端上行消息类型
		}
		if json.Unmarshal(data, &msg) != nil || msg.Type != "ping" {
			continue
		}
		h.mu.Lock()
		if _, ok := h.peers[p]; ok {
			h.queueLocked(p, []byte(`{"type":"pong","data":{}}`))
		}
		h.unlockAndClose()
	}
}

// write 在独立协程中将发送队列中的帧下发给客户端，并周期发送 Ping 保活。
func (p *peer) write() {
	defer p.conn.Close()
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case payload, ok := <-p.out:
			if !ok {
				return
			}
			if err := p.conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
				return
			}
			if err := p.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-ticker.C:
			if err := p.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				return
			}
		}
	}
}
