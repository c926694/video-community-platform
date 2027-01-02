package mq

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apache/rocketmq-client-go/v2/primitive"
)

// TraceIDProperty 是 RocketMQ 消息属性中传递请求链路追踪标识的键名。
const TraceIDProperty = "trace_id"

// Message 封装从 RocketMQ 消费到的统一消息信封。
type Message struct {
	MsgID          string            // RocketMQ 生成的消息唯一标识
	Topic          string            // 消息所属 Topic
	Tag            string            // 消息过滤标签
	Keys           []string          // 业务索引键列表
	ReconsumeTimes int32             // 当前消息已被重复投递的次数
	Properties     map[string]string // 消息自定义属性（含 trace_id 等）
	Body           []byte            // 原始 JSON 消息体字节流
}

// DecodeJSON 将消息体按 JSON 反序列化到目标结构体。
func (m Message) DecodeJSON(dst any) error {
	if err := json.Unmarshal(m.Body, dst); err != nil {
		return fmt.Errorf("解析 RocketMQ 消息 JSON: %w", err)
	}
	return nil
}

type traceIDKey struct{}

// WithTraceID 将链路追踪标识写入上下文，供日志记录与 MQ 生产者透传。
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

// TraceIDFromContext 从上下文读取链路追踪标识，不存在时返回空字符串。
func TraceIDFromContext(ctx context.Context) string {
	traceID, _ := ctx.Value(traceIDKey{}).(string)
	return traceID
}

// fromSDK 将底层 RocketMQ SDK 消息结构转换为内部统一 Message。
func fromSDK(msg *primitive.MessageExt) Message {
	return Message{
		MsgID:          msg.MsgId,
		Topic:          msg.Topic,
		Tag:            msg.GetTags(),
		Keys:           strings.Fields(msg.GetKeys()),
		ReconsumeTimes: msg.ReconsumeTimes,
		Properties:     msg.GetProperties(),
		Body:           bytes.Clone(msg.Body),
	}
}

// subscription 规范化标签订阅表达式，空字符串等价于匹配全部标签。
func subscription(tagExpr string) string {
	if tagExpr == "" {
		return "*"
	}
	return tagExpr
}
