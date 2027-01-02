package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/modules/like"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// RunWorker 启动 Worker 监控管理端口以及全部异步消息消费者与定时任务。
func (a *App) RunWorker(ctx context.Context) error {
	gin.SetMode(a.config.Mode)
	listener, err := net.Listen("tcp", a.config.WorkerHTTPAddr)
	if err != nil {
		return fmt.Errorf("监听 Worker 管理地址 %q: %w", a.config.WorkerHTTPAddr, err)
	}
	return a.serveWorker(ctx, listener)
}

// serveWorker 编排转码消费者、缓存预热、全部后台消费任务与管理端口的生命周期。
func (a *App) serveWorker(ctx context.Context, listener net.Listener) (err error) {
	if listener != nil {
		defer listener.Close()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, runCtx := errgroup.WithContext(ctx)

	// 1. 启动视频转码推消费者并预热热点视频点赞计数缓存。
	transcoder, err := a.Modules.Video.StartConsumer(runCtx, a.messaging, a.ffmpeg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, transcoder.Close()) }()

	if hotIDs, err := a.Modules.Video.TopHotVideoIDs(runCtx, 500); err != nil {
		a.logger.WarnContext(runCtx, "启动预热热点视频点赞计数失败", "error", err)
	} else if err := a.Modules.Like.WarmupCounts(runCtx, like.BizVideo, hotIDs); err != nil {
		a.logger.WarnContext(runCtx, "写入热点视频点赞计数预热缓存失败", "error", err)
	}

	// 2. 集中注册各业务模块的异步消费者与周期后台任务。
	a.registerConsumers(runCtx, group)

	// 3. 按需挂载仅暴露 /healthz 与 /metrics 的管理端口。
	addr := ""
	if listener != nil {
		addr = listener.Addr().String()
		server := &http.Server{
			Handler:           NewWorkerRouter(a.metrics),
			ReadHeaderTimeout: 5 * time.Second,
			BaseContext:       func(net.Listener) context.Context { return runCtx },
		}
		group.Go(func() error {
			defer cancel()
			return httpServeError(server.Serve(listener))
		})
		group.Go(func() error {
			<-runCtx.Done()
			return shutdownHTTPServer(server, a.config.ShutdownTimeout, "关闭 Worker 管理服务")
		})
	}

	a.logger.Info("Worker 已启动", "addr", addr)
	waitErr := group.Wait()
	a.logger.Info("Worker 已停止")
	return waitErr
}

// NewWorkerRouter 构建仅暴露健康检查与 Prometheus 指标的 Worker 管理路由。
func NewWorkerRouter(recorder *metrics.Recorder) *gin.Engine {
	router := gin.New()
	router.RedirectTrailingSlash = false
	router.HandleMethodNotAllowed = true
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
