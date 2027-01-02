package danmaku

import (
	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/transport/http/middleware"
)

// RegisterRoutes 注册视频弹幕 WebSocket 房间路由与 REST 分段读写路由组。
func RegisterRoutes(router *gin.Engine, h *Handler, auth, optionalAuth, limit gin.HandlerFunc) {
	router.GET("/ws/videos/:bvid", middleware.WebsocketCredentials, optionalAuth, h.connect)

	danmakuGroup := router.Group("/api/v1/videos/:bvid/danmaku")
	{
		danmakuGroup.GET("", h.history)
		danmakuGroup.POST("", auth, limit, h.send)
	}
}
