package notification

import "github.com/gin-gonic/gin"

// RegisterRoutes 按站内通知路由组挂载未读数查询、通知列表与标记已读接口。
func RegisterRoutes(group *gin.RouterGroup, h *Handler, auth gin.HandlerFunc) {
	notifications := group.Group("/notifications", auth)
	{
		notifications.GET("/unread-count", h.unread)
		notifications.GET("", h.notifications)
		notifications.POST("/read", h.read)
	}
}
