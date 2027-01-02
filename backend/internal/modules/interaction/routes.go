package interaction

import "github.com/gin-gonic/gin"

// RegisterRoutes 按视频互动、收藏夹、观看历史与个人中心路由组挂载互动模块全部接口。
func RegisterRoutes(api *gin.RouterGroup, h *Handler, auth, optionalAuth, writeLimit gin.HandlerFunc) {
	videos := api.Group("/videos/:bvid")
	{
		videos.GET("/interaction", auth, h.state)
		videos.POST("/like", auth, writeLimit, h.like(true))
		videos.DELETE("/like", auth, writeLimit, h.like(false))
		videos.POST("/coin", auth, writeLimit, h.coin)
		videos.POST("/triple", auth, writeLimit, h.triple)
		videos.POST("/share", optionalAuth, h.share)
		videos.POST("/play", optionalAuth, h.play)
		videos.PUT("/favorites", auth, writeLimit, h.setFavorites)
		videos.POST("/progress", auth, h.progress)
	}

	folders := api.Group("/favorite-folders")
	{
		folders.GET("", optionalAuth, h.folders)
		folders.POST("", auth, writeLimit, h.createFolder)
		folders.PUT("/:id", auth, writeLimit, h.editFolder)
		folders.DELETE("/:id", auth, writeLimit, h.deleteFolder)
		folders.GET("/:id/videos", optionalAuth, h.folderVideos)
	}

	history := api.Group("/history", auth)
	{
		history.GET("", h.history)
		history.DELETE("", h.deleteHistory)
		history.DELETE("/:bvid", h.deleteHistory)
	}

	me := api.Group("/users/me", auth)
	{
		me.GET("/likes", h.likedVideos)
		me.GET("/checkin", h.checkinStatus)
		me.POST("/checkin", h.checkinStatus)
	}
}
