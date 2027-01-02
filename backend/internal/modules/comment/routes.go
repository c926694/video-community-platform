package comment

import "github.com/gin-gonic/gin"

// RegisterRoutes 按视频评论与单条评论路由组挂载评论模块全部 HTTP 接口。
func RegisterRoutes(api *gin.RouterGroup, h *Handler, auth, optionalAuth, limit gin.HandlerFunc) {
	videoComments := api.Group("/videos/:bvid/comments")
	{
		videoComments.GET("", optionalAuth, h.list)
		videoComments.POST("", auth, limit, h.create)
	}

	comments := api.Group("/comments/:id")
	{
		comments.GET("/replies", optionalAuth, h.replies)
		comments.DELETE("", auth, h.remove)
		comments.POST("/reaction", auth, h.react)
		comments.POST("/pin", auth, h.pin(true))
		comments.DELETE("/pin", auth, h.pin(false))
	}
}
