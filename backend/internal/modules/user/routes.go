package user

import "github.com/gin-gonic/gin"

// RegisterRoutes 按认证与用户路由组挂载用户模块全部 HTTP 接口。
func RegisterRoutes(router *gin.RouterGroup, h *Handler, auth, registerLimit, loginLimit gin.HandlerFunc) {
	authGroup := router.Group("/auth")
	{
		authGroup.POST("/register", registerLimit, h.register)
		authGroup.POST("/login", loginLimit, h.login)
		authGroup.POST("/refresh", h.refresh)
		authGroup.POST("/logout", auth, h.logout)
	}

	users := router.Group("/users")
	{
		me := users.Group("/me", auth)
		{
			me.GET("", h.me)
			me.PUT("", h.updateProfile)
			me.PUT("/password", h.changePassword)
			me.GET("/checkin", h.checkinStatus)
			me.POST("/checkin", h.checkinStatus)
		}
		users.GET("/:id", h.publicProfile)
	}
}
