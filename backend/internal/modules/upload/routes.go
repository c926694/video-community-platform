package upload

import "github.com/gin-gonic/gin"

// RegisterRoutes 按路由组挂载图片直传与视频分片上传接口。
func RegisterRoutes(router *gin.RouterGroup, h *Handler, auth, initLimit gin.HandlerFunc) {
	uploads := router.Group("/uploads", auth)
	{
		uploads.POST("/image-presign", initLimit, h.imagePresign)

		videos := uploads.Group("/video")
		{
			videos.POST("/init", initLimit, h.initVideo)
			videos.POST("/:task_id/part-urls", h.partURLs)
			videos.POST("/:task_id/complete", h.complete)
			videos.POST("/:task_id/abort", h.abort)
			videos.GET("/:task_id", h.detail)
		}
	}
}
