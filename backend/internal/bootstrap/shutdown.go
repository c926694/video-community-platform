package bootstrap

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"simple_bilibili/backend/internal/config"
)

// Run 解析命令行配置文件参数、监听系统退出信号并托管进程启动与优雅关闭。
func Run(serve func(*App, context.Context) error) (err error) {
	path := flag.String("config", "configs/config.yaml", "YAML 配置文件路径")
	flag.Parse()
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app, err := New(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, app.Close())
	}()
	return serve(app, ctx)
}

// Close 按顺序关闭 WebSocket 连接中心、RocketMQ 生产者、Redis 与 MySQL 连接池。
func (a *App) Close() error {
	a.hub.Close()
	return errors.Join(a.behaviorProducer.Close(), a.producer.Close(), a.redis.Close(), a.db.Close())
}

// shutdownHTTPServer 在指定超时内优雅关闭 HTTP Server，超时或出错时强制关闭底层连接。
func shutdownHTTPServer(server *http.Server, timeout time.Duration, label string) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return errors.Join(fmt.Errorf("%s: %w", label, err), server.Close())
	}
	return nil
}

// httpServeError 过滤正常停机产生的 http.ErrServerClosed，其余错误包装后向上返回。
func httpServeError(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return fmt.Errorf("运行 HTTP 服务: %w", err)
}
