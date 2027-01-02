package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/modules/comment"
	"simple_bilibili/backend/internal/modules/danmaku"
	"simple_bilibili/backend/internal/modules/interaction"
	"simple_bilibili/backend/internal/modules/message"
	"simple_bilibili/backend/internal/modules/notification"
	"simple_bilibili/backend/internal/modules/recommend"
	"simple_bilibili/backend/internal/modules/social"
	"simple_bilibili/backend/internal/modules/upload"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	httptransport "simple_bilibili/backend/internal/transport/http"
	"simple_bilibili/backend/internal/transport/http/middleware"
)

// RunServer 监听配置的 HTTP 地址并启动在线 API 与 WebSocket 服务。
func (a *App) RunServer(ctx context.Context) error {
	gin.SetMode(a.config.Mode)
	listener, err := net.Listen("tcp", a.config.HTTPAddr)
	if err != nil {
		return fmt.Errorf("监听 HTTP 地址 %q: %w", a.config.HTTPAddr, err)
	}
	return a.serveServer(ctx, listener)
}

// serveServer 编排 HTTP 服务、WebSocket Hub 与推荐行为投递器的启动与优雅停机。
func (a *App) serveServer(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, runCtx := errgroup.WithContext(ctx)

	router, err := a.Router()
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return runCtx },
	}

	group.Go(func() error {
		defer cancel()
		return httpServeError(server.Serve(listener))
	})
	group.Go(func() error { a.hub.Run(runCtx); return nil })
	group.Go(func() error { a.behavior.Run(runCtx); return nil })
	a.logger.Info("Server 已启动", "addr", listener.Addr().String())

	group.Go(func() error {
		<-runCtx.Done()
		return shutdownHTTPServer(server, a.config.ShutdownTimeout, "关闭 HTTP 服务")
	})
	return group.Wait()
}

// RunAll 在同一进程内并发启动在线 API 服务与后台 Worker 消费者，供单进程集成测试与本地联调使用。
func (a *App) RunAll(ctx context.Context, listener net.Listener) error {
	group, runCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return a.serveServer(runCtx, listener) })
	group.Go(func() error { return a.serveWorker(runCtx, nil) })
	return group.Wait()
}

// Router 构建 Gin 引擎、配置可信代理并挂载全部业务模块的 HTTP 与 WebSocket 路由。
func (a *App) Router() (*gin.Engine, error) {
	router := NewRouter(a.metrics, a.logger)
	if err := router.SetTrustedProxies(a.config.TrustedProxies); err != nil {
		return nil, fmt.Errorf("配置可信代理: %w", err)
	}
	api := router.Group("/api/v1")
	auth := middleware.Authenticate(a.tokens, a.Modules.User.AccessRevoked, a.logger)
	optionalAuth := middleware.AuthenticateOptional(a.tokens, a.Modules.User.AccessRevoked, a.logger)
	writeLimit := middleware.RateLimitByUser(a.redis, a.logger, "interaction-write", 30, 10*time.Second)

	user.RegisterRoutes(api, user.NewHandler(a.Modules.User, a.logger), auth,
		middleware.RateLimit(a.redis, a.logger, "register", 5, time.Minute),
		middleware.RateLimit(a.redis, a.logger, "login", 20, time.Minute),
	)
	upload.RegisterRoutes(api, upload.NewHandler(a.Modules.Upload, a.logger), auth,
		middleware.RateLimitByUser(a.redis, a.logger, "upload-init", 30, time.Minute))
	video.RegisterRoutes(api, video.NewHandler(a.Modules.Video, a.logger), auth, optionalAuth,
		middleware.RateLimit(a.redis, a.logger, "video-search", 30, 10*time.Second))
	danmaku.RegisterRoutes(router, danmaku.NewHandler(a.Modules.Danmaku, a.logger), auth, optionalAuth,
		middleware.RateLimitByUser(a.redis, a.logger, "danmaku", 3, 5*time.Second))
	interaction.RegisterRoutes(api, interaction.NewHandler(a.Modules.Interaction, a.logger), auth, optionalAuth, writeLimit)
	comment.RegisterRoutes(api, comment.NewHandler(a.Modules.Comment, a.logger), auth, optionalAuth,
		middleware.RateLimitByUser(a.redis, a.logger, "comment", 3, 10*time.Second))
	social.RegisterRoutes(api, social.NewHandler(a.Modules.Social, a.logger), auth, optionalAuth,
		middleware.RateLimitByUser(a.redis, a.logger, "dynamic", 3, 10*time.Second), writeLimit)
	message.RegisterRoutes(router, api, message.NewHandler(a.Modules.Message, a.logger), auth)
	notification.RegisterRoutes(api, notification.NewHandler(a.Modules.Notification, a.logger), auth)
	recommend.RegisterRoutes(api, recommend.NewHandler(a.Modules.Recommend, a.logger), auth, optionalAuth)
	return router, nil
}

// NewRouter 创建挂载链路追踪、指标、访问日志、异常恢复及健康检查的基础 Gin 路由引擎。
func NewRouter(recorder *metrics.Recorder, logger *slog.Logger) *gin.Engine {
	router := gin.New()
	// 路径末尾的斜杠需要按未匹配路由处理，确保响应仍为 HTTP 200。
	router.RedirectTrailingSlash = false
	router.HandleMethodNotAllowed = true
	// 将统计放在异常恢复外层，以读取恢复产生的业务状态码。
	router.Use(middleware.TraceID, middleware.HTTPMetrics(recorder), middleware.AccessLog(logger))
	router.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, value any) {
		logger.ErrorContext(c.Request.Context(), "HTTP 请求发生异常", "method", c.Request.Method,
			"route", c.FullPath(), "panic", fmt.Sprint(value), "stack", string(debug.Stack()))
		if c.Writer.Written() {
			c.Abort()
			return
		}
		httptransport.Fail(c, httptransport.CodeInternalError, "")
	}))

	router.NoRoute(func(c *gin.Context) {
		httptransport.Fail(c, httptransport.CodeNotFound, "")
	})
	router.NoMethod(func(c *gin.Context) {
		httptransport.Fail(c, httptransport.CodeNotFound, "请求方法不允许")
	})
	router.GET("/healthz", func(c *gin.Context) {
		httptransport.OK(c, gin.H{"status": "ok"})
	})
	router.GET("/metrics", gin.WrapH(recorder.Handler()))
	return router
}
