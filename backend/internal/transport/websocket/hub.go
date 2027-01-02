package websocket

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"simple_bilibili/backend/internal/infra/metrics"
)

const countInterval = 200 * time.Millisecond

type room struct {
	peers map[*peer]struct{} // 房间内活跃连接集合
	dirty bool               // 标记在线人数发生变化，待周期合并广播
}

// Hub 管理进程内全部 WebSocket 连接、视频弹幕房间、用户多端连接表及在线人数合并推送。
type Hub struct {
	mu      sync.Mutex                   // 保护成员关系、出队列关闭和待断开列表
	closing []*websocket.Conn            // 摘除后由持锁方在解锁后关闭，避免锁内阻塞网络关闭
	metrics *metrics.Recorder            // WebSocket 活跃连接与广播指标记录器
	rooms   map[int64]*room              // 视频 ID 到弹幕房间的映射
	users   map[int64]map[*peer]struct{} // 用户 ID 到全部在线连接的映射
	peers   map[*peer]struct{}           // 全量活跃连接集合
	closed  bool                         // 标记 Hub 是否已进入关闭状态
	clients sync.WaitGroup               // 追踪仍在运行的客户端读写协程
}

// NewHub 创建 WebSocket 连接中心实例。
func NewHub(recorder *metrics.Recorder) *Hub {
	return &Hub{
		metrics: recorder,
		rooms:   make(map[int64]*room),
		users:   make(map[int64]map[*peer]struct{}),
		peers:   make(map[*peer]struct{}),
	}
}

// Run 启动房间在线人数合并广播循环，并在上下文取消时关闭全部活跃连接。
func (h *Hub) Run(ctx context.Context) {
	ticker := time.NewTicker(countInterval)
	defer ticker.Stop()
	defer h.Close()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.broadcastCounts()
		}
	}
}

// Close 停止接收新连接、摘除现有连接并等待全部读写协程退出。
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed = true
	for p := range h.peers {
		h.removeLocked(p)
	}
	h.unlockAndClose()
	h.clients.Wait()
}

// OnlineCount 返回指定视频弹幕房间当前的在线连接数。
func (h *Hub) OnlineCount(videoID int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if active := h.rooms[videoID]; active != nil {
		return len(active.peers)
	}
	return 0
}

// BroadcastVideo 向指定视频房间的全部在线成员非阻塞广播同一 JSON 帧。
func (h *Hub) BroadcastVideo(videoID int64, kind string, data any) error {
	payload, err := json.Marshal(frame{Type: kind, Data: data})
	if err != nil {
		return err
	}
	if kind == "danmaku" {
		h.metrics.DanmakuBroadcast()
	}
	h.mu.Lock()
	defer h.unlockAndClose()
	if active := h.rooms[videoID]; active != nil {
		for p := range active.peers {
			h.queueLocked(p, payload)
		}
	}
	return nil
}

// SendUser 向指定用户的全部在线设备推送实时消息帧。
func (h *Hub) SendUser(userID int64, kind string, data any) error {
	payload, err := json.Marshal(frame{Type: kind, Data: data})
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.unlockAndClose()
	for p := range h.users[userID] {
		h.queueLocked(p, payload)
	}
	return nil
}

// broadcastCounts 合并发送有成员变动的视频房间在线人数更新。
func (h *Hub) broadcastCounts() {
	h.mu.Lock()
	defer h.unlockAndClose()
	for _, active := range h.rooms {
		if !active.dirty {
			continue
		}
		active.dirty = false
		payload := onlineCountFrame(len(active.peers))
		for p := range active.peers {
			h.queueLocked(p, payload)
		}
	}
}

// removeLocked 在锁内移除连接成员、维护房间与用户索引并关闭其发送通道。
func (h *Hub) removeLocked(p *peer) {
	if _, exists := h.peers[p]; !exists {
		return
	}
	delete(h.peers, p)
	h.metrics.AddWSConnections(-1)
	if active := h.rooms[p.videoID]; active != nil {
		delete(active.peers, p)
		active.dirty = true
		if len(active.peers) == 0 {
			delete(h.rooms, p.videoID)
			h.metrics.AddWSRooms(-1)
		}
	}
	if p.userID != 0 {
		delete(h.users[p.userID], p)
		if len(h.users[p.userID]) == 0 {
			delete(h.users, p.userID)
		}
	}
	close(p.out)
	h.closing = append(h.closing, p.conn)
}

// unlockAndClose 释放锁后统一关闭本轮摘除的底层网络连接，避免在房间锁内等待网络关闭。
func (h *Hub) unlockAndClose() {
	closing := h.closing
	h.closing = nil
	h.mu.Unlock()
	for _, conn := range closing {
		conn.Close()
	}
}
