package websocket

import (
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/gorilla/websocket"
)

// Protocol 是浏览器与后端协商使用的自定义 WebSocket 子协议名称。
const Protocol = "bilibili"

var upgrader = websocket.Upgrader{
	Subprotocols: []string{Protocol},
	CheckOrigin:  sameOrigin,
}

// Serve 将 HTTP 请求升级为 WebSocket 长连接，注册到房间和用户索引并托管读写循环。
func (h *Hub) Serve(w http.ResponseWriter, r *http.Request, videoID, userID int64) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	p := &peer{conn: conn, out: make(chan []byte, 64), videoID: videoID, userID: userID}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		conn.Close()
		return
	}
	h.peers[p] = struct{}{}
	if videoID != 0 {
		active := h.rooms[videoID]
		if active == nil {
			active = &room{peers: make(map[*peer]struct{})}
			h.rooms[videoID] = active
			h.metrics.AddWSRooms(1)
		}
		active.peers[p] = struct{}{}
		active.dirty = true
		p.out <- onlineCountFrame(len(active.peers))
	}
	h.metrics.AddWSConnections(1)
	if userID != 0 {
		if h.users[userID] == nil {
			h.users[userID] = make(map[*peer]struct{})
		}
		h.users[userID][p] = struct{}{}
	}
	h.clients.Add(1)
	h.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.write()
	}()
	defer func() {
		h.mu.Lock()
		h.removeLocked(p)
		h.unlockAndClose()
		<-done
		h.clients.Done()
	}()
	h.read(p)
}

// sameOrigin 校验 WebSocket 握手请求的 Origin 与 Host 同源，防范跨站长连接劫持。
func sameOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	// 代理使用 Host 的主机名转发时，Origin 仍带浏览器访问端口。
	_, _, portErr := net.SplitHostPort(r.Host)
	return portErr != nil && strings.EqualFold(u.Hostname(), strings.Trim(r.Host, "[]"))
}
