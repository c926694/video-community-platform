package infra_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/rocketmq-client-go/v2/admin"
	"github.com/apache/rocketmq-client-go/v2/primitive"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/mq"
)

// TestDecodeJSONAndPermanentError 验证消息 JSON 解码与永久性错误包装判定。
func TestDecodeJSONAndPermanentError(t *testing.T) {
	var decoded map[string]string
	if err := (mq.Message{Body: []byte(`{"name":"测试"}`)}).DecodeJSON(&decoded); err != nil || decoded["name"] != "测试" {
		t.Fatalf("解码结果不符: %v，%v", decoded, err)
	}
	err := (mq.Message{Body: []byte("{")}).DecodeJSON(&decoded)
	if err == nil || mq.IsPermanentError(err) || mq.IsPermanentError(nil) || mq.PermanentError(nil) != nil {
		t.Fatalf("普通错误或空值分类不符: %v", err)
	}
	marked := mq.PermanentError(err)
	wrapped := fmt.Errorf("消息无法处理: %w", marked)
	if !mq.IsPermanentError(wrapped) || !errors.Is(wrapped, err) || mq.PermanentError(marked) != marked {
		t.Fatal("永久性错误标记或错误链不符")
	}
}

// TestRocketMQIntegration 验证真实 RocketMQ 的推送延迟重试与批量拉取位点提交链路。
func TestRocketMQIntegration(t *testing.T) {
	if os.Getenv("BILIBILI_ROCKETMQ_INTEGRATION") != "1" {
		t.Skip("设置 BILIBILI_ROCKETMQ_INTEGRATION=1，以连接本地 RocketMQ 5.3.4")
	}
	addr := os.Getenv("BILIBILI_ROCKETMQ_TEST_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9876"
	}
	broker := os.Getenv("BILIBILI_ROCKETMQ_TEST_BROKER")
	if broker == "" {
		broker = "127.0.0.1:10911"
	}
	cfg := config.RocketMQ{NameServers: []string{addr}}
	names := []string{addr}
	manager, err := admin.NewAdmin(admin.WithResolver(primitive.NewPassthroughResolver(names)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
	})
	suffix := strings.ToLower(rand.Text())
	producer, err := mq.NewProducer(t.Context(), cfg, "sdk_test_producer_"+suffix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Error(err)
		}
	})

	topic := func(t *testing.T, name string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		if err := manager.CreateTopic(ctx, admin.WithTopicCreate(name), admin.WithBrokerAddrCreate(broker),
			admin.WithReadQueueNums(1), admin.WithWriteQueueNums(1)); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			if err := manager.DeleteTopic(ctx, admin.WithTopicDelete(name), admin.WithBrokerAddrDelete(broker), admin.WithNameSrvAddr(names)); err != nil {
				t.Error(err)
			}
		})
		for {
			queues, err := manager.FetchPublishMessageQueues(ctx, name)
			if err == nil && len(queues) == 1 {
				return name
			}
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				t.Fatalf("未发现测试 Topic %s 的路由: %v", name, err)
			case <-timer.C:
			}
		}
	}

	t.Run("推送、延迟与重试", func(t *testing.T) {
		group := "sdk_test_push_" + suffix
		topic(t, "%RETRY%"+group)
		verifyPushIntegration(t, cfg, producer, topic(t, "sdk_test_push_"+suffix), group)
	})
	t.Run("批量拉取、重试与位点", func(t *testing.T) {
		verifyPullIntegration(t, cfg, producer, topic(t, "sdk_test_pull_"+suffix), "sdk_test_pull_"+suffix)
	})
}

// verifyPushIntegration 验证推送消费者的即时投递、定时延迟、永久错误拦截、临时重试与 panic 恢复。
func verifyPushIntegration(t *testing.T, cfg config.RocketMQ, producer *mq.Producer, topic, group string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	push, err := mq.NewPushConsumer(ctx, cfg, group, mq.WithMaxReconsumeTimes(3), mq.WithHandleTimeout(5*time.Second),
		mq.WithMessageModel(mq.Clustering), mq.WithConsumeFromWhere(mq.ConsumeFromFirstOffset))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := push.Close(); err != nil {
			t.Error(err)
		}
	})
	type received struct {
		kind  string
		msg   mq.Message
		trace string
		at    time.Time
	}
	events := make(chan received, 24)
	if err := push.Subscribe(topic, "sdk", func(ctx context.Context, msg mq.Message) error {
		var data struct{ Kind string }
		if err := msg.DecodeJSON(&data); err != nil {
			return mq.PermanentError(err)
		}
		events <- received{data.Kind, msg, mq.TraceIDFromContext(ctx), time.Now()}
		switch data.Kind {
		case "permanent":
			return mq.PermanentError(errors.New("此消息不可重试"))
		case "transient":
			if msg.ReconsumeTimes == 0 {
				return errors.New("此次处理暂时失败")
			}
		case "panic":
			if msg.ReconsumeTimes == 0 {
				panic("触发推消息异常恢复")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := push.Start(); err != nil {
		t.Fatal(err)
	}

	ctx = mq.WithTraceID(ctx, "sdk-push-trace")
	read := func() received {
		t.Helper()
		select {
		case event := <-events:
			if event.msg.Topic != topic || event.msg.Tag != "sdk" || event.trace != "sdk-push-trace" ||
				event.msg.Properties["source"] != "sdk-test" || !reflect.DeepEqual(event.msg.Keys, []string{event.kind, "test"}) {
				t.Fatalf("推消息元数据不符: %+v", event)
			}
			return event
		case <-ctx.Done():
			t.Fatal("等待推消息超时")
			return received{}
		}
	}
	publish := func(kind string, extra ...mq.SendOption) string {
		t.Helper()
		opts := []mq.SendOption{mq.WithTag("sdk"), mq.WithKeys(kind, "test"), mq.WithProperty("source", "sdk-test")}
		id, err := producer.PublishJSON(ctx, topic, map[string]string{"Kind": kind}, append(opts, extra...)...)
		if err != nil || id == "" {
			t.Fatalf("发送 %s 返回 ID %q，错误 %v", kind, id, err)
		}
		return id
	}
	id := publish("immediate")
	if event := read(); event.kind != "immediate" || event.msg.MsgID != id {
		t.Fatalf("即时消息不符: %+v", event)
	}
	start := time.Now()
	publish("delayed", mq.WithDelay(2*time.Second))
	publish("permanent")
	publish("transient")
	publish("panic")

	count := make(map[string]int)
	var transientRetried, panicRetried bool
	for count["delayed"] == 0 || count["permanent"] == 0 || !transientRetried || !panicRetried {
		event := read()
		count[event.kind]++
		switch event.kind {
		case "delayed":
			if event.at.Sub(start) < 2*time.Second {
				t.Fatalf("延迟消息在 %v 后提前到达", event.at.Sub(start))
			}
		case "transient":
			transientRetried = event.msg.ReconsumeTimes > 0
		case "panic":
			panicRetried = event.msg.ReconsumeTimes > 0
		}
	}
	if count["permanent"] != 1 || count["transient"] != 2 || count["panic"] != 2 {
		t.Fatalf("推消息重投次数不符: %v", count)
	}
}

// verifyPullIntegration 验证批量拉取消费者的失败不提交位点、退避重试与重启续消费行为。
func verifyPullIntegration(t *testing.T, cfg config.RocketMQ, producer *mq.Producer, topic, group string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ctx = mq.WithTraceID(ctx, "sdk-pull-trace")
	if err := producer.PublishBatchJSON(ctx, topic, []any{1, 2, 3}, mq.WithTag("sdk"), mq.WithProperty("source", "batch")); err != nil {
		t.Fatal(err)
	}
	batchConfig := mq.PullBatchConfig{BatchSize: 3, PollTimeout: 300 * time.Millisecond, RetryBackoff: 250 * time.Millisecond}
	verifyBatch := func(ctx context.Context, batch []mq.Message, wanted []int) error {
		values := make([]int, len(batch))
		for i, msg := range batch {
			if msg.Topic != topic || msg.Tag != "sdk" || msg.Properties[mq.TraceIDProperty] != "sdk-pull-trace" {
				return mq.PermanentError(fmt.Errorf("拉取消息元数据不符: %+v", msg))
			}
			if err := msg.DecodeJSON(&values[i]); err != nil {
				return mq.PermanentError(err)
			}
		}
		if !reflect.DeepEqual(values, wanted) || mq.TraceIDFromContext(ctx) != "sdk-pull-trace" {
			return mq.PermanentError(fmt.Errorf("拉取批次为 %v，期望 %v", values, wanted))
		}
		return nil
	}

	uncommittedCtx, stopUncommitted := context.WithCancel(ctx)
	defer stopUncommitted()
	uncommitted, err := mq.NewPullConsumer(uncommittedCtx, cfg, group, mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset))
	if err != nil {
		t.Fatal(err)
	}
	defer uncommitted.Close()
	var interrupted bool
	if err := uncommitted.RunBatch(uncommittedCtx, topic, "sdk", batchConfig, func(ctx context.Context, batch []mq.Message) error {
		if err := verifyBatch(ctx, batch, []int{1, 2, 3}); err != nil {
			return err
		}
		interrupted = true
		stopUncommitted()
		return errors.New("取消前此批次尚未处理成功")
	}); err != nil || !interrupted {
		t.Fatalf("批次处理失败后取消循环，返回 %v", err)
	}

	attempts := 0
	var firstAttempt time.Time
	retryCtx, stopRetry := context.WithCancel(ctx)
	pull, err := mq.NewPullConsumer(ctx, cfg, group, mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset))
	if err != nil {
		t.Fatal(err)
	}
	defer pull.Close()
	err = pull.RunBatch(retryCtx, topic, "sdk", batchConfig, func(ctx context.Context, batch []mq.Message) error {
		if err := verifyBatch(ctx, batch, []int{1, 2, 3}); err != nil {
			return err
		}
		attempts++
		if attempts == 1 {
			firstAttempt = time.Now()
			return errors.New("批量处理暂时失败")
		}
		if time.Since(firstAttempt) < batchConfig.RetryBackoff {
			return mq.PermanentError(errors.New("未等待设定的重试间隔"))
		}
		stopRetry()
		return nil
	})
	stopRetry()
	if err != nil || attempts != 2 {
		t.Fatalf("批量重试了 %d 次，返回 %v", attempts, err)
	}

	if _, err := producer.PublishJSON(ctx, topic, 4, mq.WithTag("sdk")); err != nil {
		t.Fatal(err)
	}
	var next int
	nextCtx, stopNext := context.WithCancel(ctx)
	defer stopNext()
	newPull, err := mq.NewPullConsumer(nextCtx, cfg, group, mq.WithPullConsumeFromWhere(mq.ConsumeFromFirstOffset))
	if err != nil {
		t.Fatal(err)
	}
	defer newPull.Close()
	if err := newPull.RunBatch(nextCtx, topic, "sdk", batchConfig, func(ctx context.Context, batch []mq.Message) error {
		if err := verifyBatch(ctx, batch, []int{4}); err != nil {
			return err
		}
		next += len(batch)
		stopNext()
		return nil
	}); err != nil || next != 1 {
		t.Fatalf("同组重启处理 %d 条新消息，返回 %v", next, err)
	}
}
