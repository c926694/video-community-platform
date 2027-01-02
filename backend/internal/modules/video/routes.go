package video

import "github.com/gin-gonic/gin"

// RegisterRoutes 按路由组注册分区列表、首页轮播图、作者投稿列表、视频检索、详情与创作管理接口。
func RegisterRoutes(router *gin.RouterGroup, h *Handler, auth, optionalAuth, searchLimit gin.HandlerFunc) {
	router.GET("/categories", h.categories)
	router.GET("/home/banners", h.banners)
	router.GET("/users/:id/videos", h.byAuthor)

	videos := router.Group("/videos")
	{
		videos.GET("", h.list)
		videos.GET("/search", searchLimit, h.search)
		videos.GET("/mine", auth, h.mine)
		videos.POST("", auth, h.create)

		byCode := videos.Group("/:bvid")
		{
			byCode.GET("", optionalAuth, h.detail)
			byCode.PUT("", auth, h.edit)
			byCode.PUT("/publication", auth, h.publication)
			byCode.DELETE("", auth, h.withdraw)
			byCode.POST("/parts/:part_id/retry-transcode", auth, h.retry)
		}
	}
}
