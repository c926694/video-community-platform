package recommend

import "github.com/gin-gonic/gin"

// RegisterRoutes 按路由组注册排行榜、推荐流、相关推荐、负反馈与首页轮播图接口。
func RegisterRoutes(group *gin.RouterGroup, handler *Handler, auth, optionalAuth gin.HandlerFunc) {
	group.GET("/rankings", handler.rankings)
	group.GET("/recommendations/feed", optionalAuth, handler.feed)
	group.GET("/home/banners", handler.banners)

	videos := group.Group("/videos/:bvid")
	{
		videos.GET("/related", optionalAuth, handler.related)
		videos.POST("/dislike", auth, handler.dislike)
	}
}
