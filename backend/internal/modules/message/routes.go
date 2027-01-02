package message

import (
	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/transport/http/middleware"
)

// RegisterRoutes 按私信路由组挂载互关私信 REST 接口与实时推送 WebSocket 入口。
func RegisterRoutes(router *gin.Engine, api *gin.RouterGroup, h *Handler, auth gin.HandlerFunc) {
	private := api.Group("/private", auth)
	{
		private.GET("/conversations", h.conversations)
		private.POST("/messages", h.send)
		private.GET("/conversations/:id/messages", h.history)
		private.PUT("/conversations/:id/read", h.read)
	}
	router.GET("/ws/private-messages", middleware.WebsocketCredentials, auth, h.connect)
}
