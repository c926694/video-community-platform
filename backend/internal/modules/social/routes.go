package social

import "github.com/gin-gonic/gin"

// RegisterRoutes 按用户关系与动态流路由组挂载社交模块 HTTP 接口。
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
		dynamics.POST("/:id/like", writeLimit, h.likeDynamic(true))
		dynamics.DELETE("/:id/like", writeLimit, h.likeDynamic(false))
	}
}
