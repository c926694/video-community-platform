package logger

import (
	"context"
	"io"
	"log/slog"
	"os"

	"simple_bilibili/backend/internal/infra/mq"
)

// New 按运行模式创建结构化 JSON 日志器，并自动注入上下文中的 trace_id。
func New(mode string) *slog.Logger {
	level := slog.LevelInfo
	if mode == "debug" {
		level = slog.LevelDebug
	}
	return slog.New(NewHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}

// NewHandler 包装标准 JSON Handler，在日志输出前自动附加 trace_id 属性。
func NewHandler(out io.Writer, options *slog.HandlerOptions) slog.Handler {
	return traceHandler{Handler: slog.NewJSONHandler(out, options)}
}

type traceHandler struct {
	slog.Handler // 底层被包装的结构化日志处理器
}

// Handle 从上下文提取 trace_id 并注入当前日志记录。
func (h traceHandler) Handle(ctx context.Context, record slog.Record) error {
	if traceID := mq.TraceIDFromContext(ctx); traceID != "" {
		record.AddAttrs(slog.String("trace_id", traceID))
	}
	return h.Handler.Handle(ctx, record)
}

// WithAttrs 派生携带固定属性的日志处理器并保持 trace_id 注入能力。
func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{Handler: h.Handler.WithAttrs(attrs)}
}

// WithGroup 派生带分组前缀的日志处理器并保持 trace_id 注入能力。
func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{Handler: h.Handler.WithGroup(name)}
}
