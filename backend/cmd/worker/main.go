package main

import (
	"log/slog"
	"os"

	"simple_bilibili/backend/internal/bootstrap"
)

// main 启动后台异步消费与定时任务 Worker 进程。
func main() {
	if err := bootstrap.Run((*bootstrap.App).RunWorker); err != nil {
		slog.Error("Worker 进程终止", "error", err)
		os.Exit(1)
	}
}
