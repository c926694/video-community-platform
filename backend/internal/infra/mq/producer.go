package mq

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"

	"simple_bilibili/backend/internal/config"
)

const (
	timerDeliverMS = "TIMER_DELIVER_MS"
	// RocketMQ 5.3.4 的默认 timerMaxDelaySec 为 72 小时。
	maxDeliveryDelay = 72 * time.Hour
)

// Producer 封装 RocketMQ 同步生产者，支持 JSON 序列化、延迟定时投递、分片保序与 TraceID 透传。
type Producer struct {
	client rocketmq.Producer // 底层 RocketMQ SDK 生产者实例
}

type producerSettings struct {
	sendTimeout time.Duration // 单次同步发送超时时长
	retries     int           // 发送失败时的自动重试次数
}

// ProducerOption 定义创建 RocketMQ 生产者时的可选配置函数。
type ProducerOption func(*producerSettings)

// WithSendTimeout 设置同步发送超时时长。
func WithSendTimeout(timeout time.Duration) ProducerOption {
	return func(settings *producerSettings) { settings.sendTimeout = timeout }
}

// WithProducerRetries 设置同步发送失败后的重试次数。
func WithProducerRetries(retries int) ProducerOption {
	return func(settings *producerSettings) { settings.retries = retries }
}

// NewProducer 创建并启动一个 RocketMQ 生产者实例。
func NewProducer(ctx context.Context, cfg config.RocketMQ, groupName string, opts ...ProducerOption) (*Producer, error) {
	settings := producerSettings{sendTimeout: 3 * time.Second, retries: 3}
	for _, opt := range opts {
		opt(&settings)
	}
	if strings.TrimSpace(groupName) == "" || settings.sendTimeout <= 0 || settings.retries < 0 {
		return nil, errors.New("RocketMQ 生产者组名、发送超时或重试次数无效")
	}
	addresses, err := resolveNameServers(ctx, cfg.NameServers)
	if err != nil {
		return nil, err
	}
	client, err := rocketmq.NewProducer(
		producer.WithNameServer(addresses),
		producer.WithGroupName(groupName),
		producer.WithInstanceName("producer-"+rand.Text()),
		producer.WithSendMsgTimeout(settings.sendTimeout),
		producer.WithRetry(settings.retries),
		producer.WithQueueSelector(&shardingQueueSelector{
			hash:       producer.NewHashQueueSelector(),
			roundRobin: producer.NewRoundRobinQueueSelector(),
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("初始化 RocketMQ 生产者: %w", err)
	}
	if err := client.Start(); err != nil {
		return nil, fmt.Errorf("启动 RocketMQ 生产者: %w", err)
	}
	return &Producer{client: client}, nil
}

type shardingQueueSelector struct {
	hash       producer.QueueSelector // 带分片键时按哈希路由到固定队列，保证同分片键有序
	roundRobin producer.QueueSelector // 未设置分片键时按轮询分发
}

// Select 根据消息是否携带分片键选择固定队列或轮询队列。
func (s *shardingQueueSelector) Select(msg *primitive.Message, mqs []*primitive.MessageQueue, lastBrokerName string) *primitive.MessageQueue {
	if msg.GetShardingKey() != "" {
		return s.hash.Select(msg, mqs, lastBrokerName)
	}
	return s.roundRobin.Select(msg, mqs, lastBrokerName)
}

type sendSettings struct {
	tag         string            // 消息过滤标签
	keys        []string          // 业务索引键列表
	shardingKey string            // 顺序消息哈希分片键
	delay       *time.Duration    // 相对延迟投递时长
	deliverAt   *time.Time        // 绝对定时投递时间点
	properties  map[string]string // 自定义消息属性
}

// SendOption 定义单次消息投递的可选参数函数。
type SendOption func(*sendSettings)

// WithTag 设置消息过滤标签。
func WithTag(tag string) SendOption {
	return func(settings *sendSettings) { settings.tag = tag }
}

// WithKeys 设置业务索引键，便于在 RocketMQ 控制台按业务 ID 追踪消息。
func WithKeys(keys ...string) SendOption {
	return func(settings *sendSettings) { settings.keys = keys }
}

// WithShardingKey 设置顺序消息路由分片键，相同分片键路由至同一队列。
func WithShardingKey(key string) SendOption {
	return func(settings *sendSettings) { settings.shardingKey = key }
}

// WithDelay 设置消息的相对延迟投递时长。
func WithDelay(delay time.Duration) SendOption {
	return func(settings *sendSettings) { settings.delay = &delay }
}

// WithDeliverAt 设置消息的绝对定时投递时刻。
func WithDeliverAt(deliverAt time.Time) SendOption {
	return func(settings *sendSettings) { settings.deliverAt = &deliverAt }
}

// WithProperty 为消息附加自定义键值对属性。
func WithProperty(key, value string) SendOption {
	return func(settings *sendSettings) { settings.properties[key] = value }
}

// PublishJSON 将对象序列化为 JSON 并同步发送至指定 Topic，返回 Broker 生成的消息 ID。
func (p *Producer) PublishJSON(ctx context.Context, topic string, payload any, opts ...SendOption) (string, error) {
	settings, err := prepareSend(time.Now(), opts)
	if err != nil {
		return "", err
	}
	msg, err := settings.message(ctx, topic, payload)
	if err != nil {
		return "", err
	}
	return p.send(ctx, msg)
}

// PublishBatchJSON 批量将对象切片序列化为 JSON 并同步发送至指定 Topic。
func (p *Producer) PublishBatchJSON(ctx context.Context, topic string, payloads []any, opts ...SendOption) error {
	if len(payloads) == 0 {
		return errors.New("RocketMQ 批量消息不能为空")
	}
	settings, err := prepareSend(time.Now(), opts)
	if err != nil {
		return err
	}
	messages := make([]*primitive.Message, 0, len(payloads))
	for i, payload := range payloads {
		message, err := settings.message(ctx, topic, payload)
		if err != nil {
			return fmt.Errorf("准备第 %d 条批量消息: %w", i+1, err)
		}
		messages = append(messages, message)
	}

	// SDK 批量信封不携带消息的定时属性，定时批次逐条同步投递。
	if settings.properties[timerDeliverMS] != "" {
		for i, message := range messages {
			if _, err := p.send(ctx, message); err != nil {
				return fmt.Errorf("发送第 %d 条定时消息: %w", i+1, err)
			}
		}
		return nil
	}
	_, err = p.send(ctx, messages...)
	return err
}

// send 调用底层 SDK 执行同步发送并校验发送确认状态。
func (p *Producer) send(ctx context.Context, messages ...*primitive.Message) (string, error) {
	result, err := p.client.SendSync(ctx, messages...)
	if err != nil {
		return "", fmt.Errorf("发送 RocketMQ 消息至 %q: %w", messages[0].Topic, err)
	}
	if result.Status != primitive.SendOK {
		return "", fmt.Errorf("RocketMQ 未确认消息，Topic %q，状态 %v", messages[0].Topic, result.Status)
	}
	return result.MsgID, nil
}

// Close 优雅关闭底层 RocketMQ 生产者连接。
func (p *Producer) Close() error {
	return p.client.Shutdown()
}

// prepareSend 校验并整合发送选项，解析相对延迟或绝对定时投递属性。
func prepareSend(now time.Time, opts []SendOption) (sendSettings, error) {
	settings := sendSettings{properties: make(map[string]string)}
	for _, opt := range opts {
		opt(&settings)
	}
	for key, value := range settings.properties {
		switch key {
		case timerDeliverMS, "TIMER_DELAY_MS", "TIMER_DELAY_SEC", primitive.PropertyDelayTimeLevel:
			return sendSettings{}, fmt.Errorf("RocketMQ 定时属性 %q 只能通过定时选项设置", key)
		}
		if key == "" || strings.ContainsAny(key, "\x01\x02") || strings.ContainsAny(value, "\x01\x02") {
			return sendSettings{}, fmt.Errorf("RocketMQ 消息属性 %q 无效", key)
		}
	}

	if settings.delay != nil && settings.deliverAt != nil {
		return sendSettings{}, errors.New("RocketMQ 相对延迟和绝对投递时间不能同时设置")
	}
	deliverAt := settings.deliverAt
	if settings.delay != nil {
		if *settings.delay <= 0 {
			return sendSettings{}, errors.New("RocketMQ 延迟时长必须为正数")
		}
		target := now.Add(*settings.delay)
		deliverAt = &target
	}
	if deliverAt != nil {
		if !deliverAt.After(now) || deliverAt.Sub(now) > maxDeliveryDelay {
			return sendSettings{}, fmt.Errorf("RocketMQ 投递时间必须晚于当前时间，且最多延迟 %s", maxDeliveryDelay)
		}
		milliseconds := max(deliverAt.UnixMilli(), now.UnixMilli()+1)
		settings.properties[timerDeliverMS] = strconv.FormatInt(milliseconds, 10)
	}
	return settings, nil
}

// message 构造带 JSON 正文、属性、分片键和 TraceID 的 RocketMQ 原始消息对象。
func (s sendSettings) message(ctx context.Context, topic string, payload any) (*primitive.Message, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("RocketMQ Topic 不能为空")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("编码 RocketMQ 消息 JSON: %w", err)
	}
	msg := primitive.NewMessage(topic, body)
	for key, value := range s.properties {
		msg.WithProperty(key, value)
	}
	msg.WithTag(s.tag).WithKeys(s.keys)
	if s.shardingKey != "" {
		msg.WithShardingKey(s.shardingKey)
	}
	if traceID := TraceIDFromContext(ctx); traceID != "" {
		msg.WithProperty(TraceIDProperty, traceID)
	}
	return msg, nil
}
