package middleware

import (
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// WebsocketCredentials 从浏览器 WebSocket 子协议列表中提取 bearer 凭证并写入 Authorization 请求头。
func WebsocketCredentials(c *gin.Context) {
	if c.GetHeader("Authorization") == "" {
		// 浏览器通过子协议传递 Bearer，握手只确认 bilibili 子协议。
		for _, protocol := range websocket.Subprotocols(c.Request) {
			if token, ok := strings.CutPrefix(protocol, "bearer."); ok && token != "" {
				c.Request.Header.Set("Authorization", "Bearer "+token)
				break
			}
		}
	}
	c.Next()
}
