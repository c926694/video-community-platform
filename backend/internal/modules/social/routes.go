package social

import (
	"github.com/gin-gonic/gin"

	"simple_bilibili/backend/internal/transport/http/middleware"
)

// RegisterRoutes 按用户关系、动态流与站内通知路由组挂载社交模块 HTTP 接口。
func RegisterRoutes(group *gin.RouterGroup, h *Handler, auth, optionalAuth, limit, writeLimit gin.HandlerFunc) {
	users := group.Group("/users/:id")
	{
		users.POST("/follow", auth, writeLimit, h.follow(true))
		users.DELETE("/follow", auth, writeLimit, h.follow(false))
		users.GET("/follow-status", optionalAuth, h.followStatus)
		users.GET("/following", optionalAuth, h.followList(false))
		users.GET("/followers", optionalAuth, h.followList(true))
		users.GET("/dynamics", optionalAuth, h.userDynamics)
	}

	dynamics := group.Group("/dynamics", auth)
	{
		dynamics.POST("", limit, h.createDynamic)
		dynamics.DELETE("/:id", h.deleteDynamic)
		dynamics.GET("/feed", h.feed)
	}

	notifications := group.Group("/notifications", auth)
	{
		notifications.GET("/unread-count", h.unread)
		notifications.GET("", h.notifications)
		notifications.POST("/read", h.read)
	}
}

// RegisterPrivateRoutes 注册互关私信 REST 接口路由组与实时推送 WebSocket 入口。
func RegisterPrivateRoutes(router *gin.Engine, api *gin.RouterGroup, h *Handler, auth gin.HandlerFunc) {
	private := api.Group("/private", auth)
	{
		private.GET("/conversations", h.privateConversations)
		private.POST("/messages", h.sendPrivate)
		private.GET("/conversations/:id/messages", h.privateHistory)
		private.PUT("/conversations/:id/read", h.readPrivate)
	}
	router.GET("/ws/private-messages", middleware.WebsocketCredentials, auth, h.connectPrivate)
}
