package mq

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/rlog"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
)

func init() {
	rlog.SetLogLevel("warn")
}

// MessageModel 表示 RocketMQ 推消费者的消息消费模式（集群或广播）。
type MessageModel = consumer.MessageModel

// ConsumeFromWhere 表示新消费组首次启动时的起始消费位点策略。
type ConsumeFromWhere = consumer.ConsumeFromWhere

const (
	Clustering             = consumer.Clustering             // 集群消费模式
	Broadcasting           = consumer.BroadCasting           // 广播消费模式
	ConsumeFromLastOffset  = consumer.ConsumeFromLastOffset  // 从队列尾部最新位点开始消费
	ConsumeFromFirstOffset = consumer.ConsumeFromFirstOffset // 从队列头部最早位点开始消费
	ConsumeFromTimestamp   = consumer.ConsumeFromTimestamp   // 从指定时间戳位点开始消费
)

// resolveNameServers 将配置中的 NameServer 主机名解析为 RocketMQ SDK 所需的 IP:Port 列表。
func resolveNameServers(ctx context.Context, hosts []string) (primitive.NamesrvAddr, error) {
	if len(hosts) == 0 {
		return nil, errors.New("RocketMQ NameServer 地址不能为空")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	addresses := make(primitive.NamesrvAddr, 0, len(hosts))
	for _, endpoint := range hosts {
		host, port, err := net.SplitHostPort(endpoint)
		if err != nil {
			return nil, fmt.Errorf("解析 RocketMQ NameServer 地址 %q: %w", endpoint, err)
		}
		// RocketMQ Go 客户端接收 IP 地址，Compose 服务名由 DNS 解析。
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("解析 RocketMQ NameServer 主机 %q: %w", host, err)
		}
		for _, ip := range ips {
			addresses = append(addresses, net.JoinHostPort(ip.String(), port))
		}
	}
	if err := addresses.Check(); err != nil {
		return nil, fmt.Errorf("校验 RocketMQ NameServer 地址: %w", err)
	}
	return addresses, nil
}

type permanentError struct {
	cause error // 原始不可重试错误
}

// Error 返回被标记为永久性失败的原始错误描述。
func (e *permanentError) Error() string { return e.cause.Error() }

// Unwrap 暴露底层原始错误以支持 errors.Is 和 errors.As。
func (e *permanentError) Unwrap() error { return e.cause }

// PermanentError 将错误标记为不可重试的永久性错误，消费者遇到后不再重试。
func PermanentError(err error) error {
	if err == nil || IsPermanentError(err) {
		return err
	}
	return &permanentError{cause: err}
}

// IsPermanentError 判断错误链中是否包含永久性失败标记。
func IsPermanentError(err error) bool {
	var target *permanentError
	return errors.As(err, &target)
}

// PullBatchHandler 定义拉模式消费者的批量消息处理回调。
type PullBatchHandler func(ctx context.Context, batch []Message) error

// PullBatchConfig 控制拉模式消费者的批量拉取与失败退避参数。
type PullBatchConfig struct {
	BatchSize    int           // 单次拉取的最大消息条数
	PollTimeout  time.Duration // 单次长轮询等待超时
	RetryBackoff time.Duration // 批次处理失败后的原批重试退避间隔
}

type pullSettings struct {
	fromWhere ConsumeFromWhere  // 初始消费位点策略
	metrics   *metrics.Recorder // 消费指标记录器
}

// PullOption 定义创建拉模式消费者时的可选配置函数。
type PullOption func(*pullSettings)

// WithPullConsumeFromWhere 设置拉模式消费者的起始消费位点策略。
func WithPullConsumeFromWhere(from ConsumeFromWhere) PullOption {
	return func(settings *pullSettings) { settings.fromWhere = from }
}

// WithPullMetrics 为拉模式消费者注入消费耗时与成功率指标记录器。
func WithPullMetrics(recorder *metrics.Recorder) PullOption {
	return func(settings *pullSettings) { settings.metrics = recorder }
}

// PullConsumer 封装关闭自动提交的 RocketMQ 批量拉模式消费者，批次成功后手动 ACK 并持久化位点。
type PullConsumer struct {
	options  []consumer.Option  // 传递给底层 SDK 的消费者选项
	group    string             // 消费组名称
	metrics  *metrics.Recorder  // 消费监控指标记录器
	mu       sync.Mutex         // 保护启停状态字段
	cancel   context.CancelFunc // 停止拉取循环的取消函数
	done     chan struct{}      // 标识拉取循环已完全退出的通道
	closed   bool               // 是否已触发关闭
	closeErr error              // 关闭底层客户端时返回的错误
}

// NewPullConsumer 创建拉模式消费者配置实例（实际连接在 RunBatch 时建立）。
func NewPullConsumer(ctx context.Context, cfg config.RocketMQ, groupName string, opts ...PullOption) (*PullConsumer, error) {
	settings := pullSettings{fromWhere: ConsumeFromLastOffset}
	for _, opt := range opts {
		opt(&settings)
	}
	if strings.TrimSpace(groupName) == "" || settings.fromWhere < ConsumeFromLastOffset || settings.fromWhere > ConsumeFromTimestamp {
		return nil, errors.New("RocketMQ 拉消费者组名或起始位点设置无效")
	}
	addresses, err := resolveNameServers(ctx, cfg.NameServers)
	if err != nil {
		return nil, err
	}
	return &PullConsumer{
		options: []consumer.Option{
			consumer.WithNameServer(addresses),
			consumer.WithGroupName(groupName),
			consumer.WithInstance("pull-" + rand.Text()),
			consumer.WithConsumeFromWhere(settings.fromWhere),
			consumer.WithAutoCommit(false),
		},
		group:   groupName,
		metrics: settings.metrics,
	}, nil
}

// RunBatch 订阅目标 Topic 并阻塞循环拉取消息批次，整批处理成功后确认并持久化位点。
func (c *PullConsumer) RunBatch(ctx context.Context, topic, tagExpr string, cfg PullBatchConfig, handler PullBatchHandler) (err error) {
	if strings.TrimSpace(topic) == "" || handler == nil || cfg.BatchSize <= 0 || cfg.BatchSize > math.MaxInt32 ||
		cfg.PollTimeout <= 0 || cfg.RetryBackoff <= 0 {
		return errors.New("RocketMQ 拉取 Topic、批次大小、处理函数、等待时间或重试间隔无效")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.mu.Lock()
	if c.closed || c.done != nil {
		c.mu.Unlock()
		return errors.New("RocketMQ 拉消费者已运行或已关闭")
	}
	c.cancel, c.done = cancel, make(chan struct{})
	c.mu.Unlock()
	defer close(c.done)

	opts := append(c.options, consumer.WithPullBatchSize(int32(cfg.BatchSize)))
	client, err := rocketmq.NewPullConsumer(opts...)
	if err != nil {
		return fmt.Errorf("初始化 RocketMQ 拉消费者: %w", err)
	}
	selector := consumer.MessageSelector{Type: consumer.TAG, Expression: subscription(tagExpr)}
	if err := client.Subscribe(topic, selector); err != nil {
		return fmt.Errorf("订阅 RocketMQ Topic %q: %w", topic, err)
	}
	if err := client.Start(); err != nil {
		return fmt.Errorf("启动 RocketMQ 拉消费者: %w", err)
	}
	defer func() {
		c.closeErr = client.Shutdown()
		err = errors.Join(err, c.closeErr)
	}()

	for ctx.Err() == nil {
		request, err := client.Poll(ctx, cfg.PollTimeout)
		if errors.Is(err, consumer.ErrNoNewMsg) {
			continue
		}
		if err != nil {
			return fmt.Errorf("批量拉取 RocketMQ 消息: %w", err)
		}
		batch := make([]Message, 0, len(request.GetMsgList()))
		for _, message := range request.GetMsgList() {
			batch = append(batch, fromSDK(message))
		}
		handled, err := c.handleBatch(ctx, topic, cfg.RetryBackoff, handler, batch)
		if err != nil || !handled {
			return err
		}
		// 成功才更新 SDK 位点并持久化，取消信号不会跳过已完成批次的确认。
		commitCtx := context.WithoutCancel(ctx)
		client.ACK(commitCtx, request, consumer.ConsumeSuccess)
		if err := client.PersistOffset(commitCtx, topic); err != nil {
			return fmt.Errorf("提交 RocketMQ 消费位点: %w", err)
		}
	}
	return nil
}

// handleBatch 执行单批消息处理，临时失败时原地退避重试不跳过消费位点。
func (c *PullConsumer) handleBatch(ctx context.Context, topic string, backoff time.Duration, handler PullBatchHandler, batch []Message) (bool, error) {
	// 同一批次只在消息共用追踪标识时绑定到批次上下文。
	traceID := batch[0].Properties[TraceIDProperty]
	for _, msg := range batch[1:] {
		if msg.Properties[TraceIDProperty] != traceID {
			traceID = ""
			break
		}
	}
	ctx = WithTraceID(ctx, traceID)
	for ctx.Err() == nil {
		start := time.Now()
		err := handler(ctx, batch)
		c.metrics.RecordMQConsume(topic, c.group, len(batch), time.Since(start), err)
		if err == nil {
			return true, nil
		}
		if IsPermanentError(err) {
			return false, err
		}
		rlog.Warning("批量处理 RocketMQ 消息失败，等待重试", map[string]any{
			"topic": batch[0].Topic, "count": len(batch), "error": err.Error(),
		})
		// 重试同一批次，期间不给 SDK 发送确认。
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, nil
		case <-timer.C:
		}
	}
	return false, nil
}

// Close 停止拉取循环并等待底层消费者优雅关闭。
func (c *PullConsumer) Close() error {
	c.mu.Lock()
	c.closed = true
	cancel, done := c.cancel, c.done
	c.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	<-done
	return c.closeErr
}

// PushHandler 定义推模式消费者的单条消息处理回调。
type PushHandler func(ctx context.Context, msg Message) error

// PushConsumer 封装 RocketMQ 推模式消费者，支持处理超时控制、panic 恢复与指标埋点。
type PushConsumer struct {
	client        rocketmq.PushConsumer // 底层 RocketMQ SDK 推消费者实例
	group         string                // 消费组名称
	metrics       *metrics.Recorder     // 消费监控指标记录器
	handleTimeout time.Duration         // 单条消息处理超时上限
	mu            sync.Mutex            // 保护启停状态
	started       bool                  // 是否已启动消费
	startErr      error                 // 启动阶段错误缓存
	closed        bool                  // 是否已关闭
}

type pushSettings struct {
	maxReconsume  int32             // 最大重投次数，-1 使用服务端默认值
	handleTimeout time.Duration     // 单条消息处理超时上限
	messageModel  MessageModel      // 消费模式（集群或广播）
	fromWhere     ConsumeFromWhere  // 起始消费位点策略
	metrics       *metrics.Recorder // 消费指标记录器
}

// PushOption 定义创建推模式消费者时的可选配置函数。
type PushOption func(*pushSettings)

// WithMaxReconsumeTimes 设置推消息失败后的最大重试次数。
func WithMaxReconsumeTimes(times int32) PushOption {
	return func(settings *pushSettings) { settings.maxReconsume = times }
}

// WithHandleTimeout 设置单条推消息处理回调的超时时间。
func WithHandleTimeout(timeout time.Duration) PushOption {
	return func(settings *pushSettings) { settings.handleTimeout = timeout }
}

// WithMessageModel 设置推消费者的消费模式（集群或广播）。
func WithMessageModel(model MessageModel) PushOption {
	return func(settings *pushSettings) { settings.messageModel = model }
}

// WithConsumeFromWhere 设置推消费者的起始消费位点策略。
func WithConsumeFromWhere(from ConsumeFromWhere) PushOption {
	return func(settings *pushSettings) { settings.fromWhere = from }
}

// WithPushMetrics 为推模式消费者注入消费耗时与成功率指标记录器。
func WithPushMetrics(recorder *metrics.Recorder) PushOption {
	return func(settings *pushSettings) { settings.metrics = recorder }
}

// NewPushConsumer 创建推模式消费者实例，需在调用 Subscribe 后再调用 Start 启动。
func NewPushConsumer(ctx context.Context, cfg config.RocketMQ, groupName string, opts ...PushOption) (*PushConsumer, error) {
	settings := pushSettings{
		maxReconsume:  -1,
		handleTimeout: 30 * time.Second,
		messageModel:  Clustering,
		fromWhere:     ConsumeFromLastOffset,
	}
	for _, opt := range opts {
		opt(&settings)
	}
	if strings.TrimSpace(groupName) == "" || settings.maxReconsume < -1 || settings.handleTimeout <= 0 {
		return nil, errors.New("RocketMQ 推消费者组名、重试次数或处理超时无效")
	}
	if (settings.messageModel != Clustering && settings.messageModel != Broadcasting) ||
		settings.fromWhere < ConsumeFromLastOffset || settings.fromWhere > ConsumeFromTimestamp {
		return nil, errors.New("RocketMQ 推消费者的消息模式或起始位点设置无效")
	}
	addresses, err := resolveNameServers(ctx, cfg.NameServers)
	if err != nil {
		return nil, err
	}
	client, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer(addresses),
		consumer.WithGroupName(groupName),
		consumer.WithInstance("push-"+rand.Text()),
		consumer.WithMaxReconsumeTimes(settings.maxReconsume),
		// 封装负责处理期限与重投，底层不再独立扫描并重投同一条消息。
		consumer.WithConsumeTimeout(time.Duration(math.MaxInt64)),
		consumer.WithConsumerModel(settings.messageModel),
		consumer.WithConsumeFromWhere(settings.fromWhere),
		consumer.WithConsumeMessageBatchMaxSize(1),
	)
	if err != nil {
		return nil, fmt.Errorf("初始化 RocketMQ 推消费者: %w", err)
	}
	return &PushConsumer{client: client, group: groupName, metrics: settings.metrics, handleTimeout: settings.handleTimeout}, nil
}

// Subscribe 注册指定 Topic 和标签过滤表达式的消息处理函数。
func (c *PushConsumer) Subscribe(topic, tagExpr string, handler PushHandler) error {
	if strings.TrimSpace(topic) == "" || handler == nil {
		return errors.New("RocketMQ Topic 和推消息处理函数不能为空")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.closed {
		return errors.New("RocketMQ 推消费者须在启动前订阅")
	}
	selector := consumer.MessageSelector{Type: consumer.TAG, Expression: subscription(tagExpr)}
	err := c.client.Subscribe(topic, selector, func(ctx context.Context, messages ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
		for _, message := range messages {
			msg := fromSDK(message)
			start := time.Now()
			err := c.handle(ctx, handler, msg)
			c.metrics.RecordMQConsume(topic, c.group, 1, time.Since(start), err)
			if err != nil {
				rlog.Warning("处理 RocketMQ 推消息失败", map[string]any{"msg_id": msg.MsgID, "topic": msg.Topic, "error": err.Error()})
				if !IsPermanentError(err) {
					return consumer.ConsumeRetryLater, nil
				}
			}
		}
		return consumer.ConsumeSuccess, nil
	})
	if err != nil {
		return fmt.Errorf("订阅 RocketMQ Topic %q: %w", topic, err)
	}
	return nil
}

// handle 在超时上下文与 panic 恢复保护下执行单条推消息处理回调。
func (c *PushConsumer) handle(ctx context.Context, handler PushHandler, msg Message) (err error) {
	ctx, cancel := context.WithTimeout(WithTraceID(ctx, msg.Properties[TraceIDProperty]), c.handleTimeout)
	defer cancel()
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("处理 RocketMQ 推消息时发生 panic: %v", value)
		}
	}()

	if err := handler(ctx, msg); err != nil {
		return err
	}
	return ctx.Err()
}

// Start 启动推消费者开始接收消息。
func (c *PushConsumer) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("RocketMQ 推消费者已关闭")
	}
	if !c.started {
		c.started = true
		if err := c.client.Start(); err != nil {
			c.startErr = fmt.Errorf("启动 RocketMQ 推消费者: %w", err)
		}
	}
	return c.startErr
}

// Close 优雅关闭推消费者。
func (c *PushConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if !c.started || c.startErr != nil {
		return nil
	}
	return c.client.Shutdown()
}
