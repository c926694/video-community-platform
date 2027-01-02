package main

import (
	"log/slog"
	"os"

	"simple_bilibili/backend/internal/bootstrap"
)

// main 启动在线 HTTP 与 WebSocket 服务进程。
func main() {
	if err := bootstrap.Run((*bootstrap.App).RunServer); err != nil {
		slog.Error("Server 进程终止", "error", err)
		os.Exit(1)
	}
}
