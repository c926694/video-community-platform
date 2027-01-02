package mq

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/pkg/snowflake"
)

// 全站业务 Topic 常量。
const (
	VideoTranscodeTopic   = "video_transcode_topic"    // 视频分 P 转码任务
	VideoStatSyncTopic    = "video_stat_sync_topic"    // 视频互动统计与热榜增量同步
	DanmakuPersistTopic   = "danmaku_persist_topic"    // 实时弹幕异步批量持久化
	UserBehaviorTopic     = "user_behavior_topic"      // 推荐用户行为采集
	WatchHistorySyncTopic = "watch_history_sync_topic" // 观看历史异步批量落库
	DynamicFanoutTopic    = "dynamic_fanout_topic"     // 动态发布写扩散分发
	NotificationTopic     = "notification_topic"       // 站内消息异步持久化
	VideoPublishTopic     = "video_publish_topic"      // 视频定时预约发布
	VideoCacheChangeTopic = "video_cache_change_topic" // Canal Binlog 驱动的视频缓存失效
	LikeCountSyncTopic    = "like_count_sync_topic"    // 统一点赞聚合计数同步
	LikeRecordSyncTopic   = "like_record_sync_topic"   // 统一点赞关系保序落库
)

// 全站生产者组与消费者组常量。
const (
	VideoTranscodeProducerGroup   = "simple_bilibili_transcode_producer"
	VideoTranscodeConsumerGroup   = "simple_bilibili_transcode_consumer"
	VideoStatSyncProducerGroup    = "simple_bilibili_video_stat_sync_producer"
	VideoStatSyncConsumerGroup    = "simple_bilibili_video_stat_sync_consumer"
	DanmakuPersistProducerGroup   = "simple_bilibili_danmaku_persist_producer"
	DanmakuPersistConsumerGroup   = "simple_bilibili_danmaku_persist_consumer"
	UserBehaviorProducerGroup     = "simple_bilibili_user_behavior_producer"
	UserBehaviorConsumerGroup     = "simple_bilibili_user_behavior_consumer"
	WatchHistorySyncProducerGroup = "simple_bilibili_watch_history_sync_producer"
	WatchHistorySyncConsumerGroup = "simple_bilibili_watch_history_sync_consumer"
	DynamicFanoutProducerGroup    = "simple_bilibili_dynamic_fanout_producer"
	DynamicFanoutConsumerGroup    = "simple_bilibili_dynamic_fanout_consumer"
	NotificationProducerGroup     = "simple_bilibili_notification_producer"
	NotificationConsumerGroup     = "simple_bilibili_notification_consumer"
	VideoPublishConsumerGroup     = "simple_bilibili_video_publish_consumer"
	VideoCacheChangeConsumerGroup = "simple_bilibili_video_cache_change_consumer"
	LikeCountSyncConsumerGroup    = "simple_bilibili_like_count_sync_consumer"
	LikeRecordSyncConsumerGroup   = "simple_bilibili_like_record_sync_consumer"
)

// 推荐系统采集的用户行为类型常量。
const (
	BehaviorPlay     uint8 = iota + 1 // 有效播放
	BehaviorLike                      // 点赞
	BehaviorFavorite                  // 收藏
	BehaviorCoin                      // 投币
	BehaviorShare                     // 转发
	BehaviorDislike                   // 不感兴趣负反馈
)

// BehaviorWeight 返回指定用户行为类型对应的推荐画像权重分值。
func BehaviorWeight(kind uint8) int {
	switch kind {
	case BehaviorPlay:
		return 1
	case BehaviorLike:
		return 3
	case BehaviorFavorite, BehaviorShare:
		return 4
	case BehaviorCoin:
		return 5
	case BehaviorDislike:
		return -5
	}
	return 0
}

// UserBehaviorEvent 表示发往推荐系统的用户行为采集事件。
type UserBehaviorEvent struct {
	ID           int64     `json:"id,string"`       // 行为记录唯一事件 ID（Snowflake）
	UserID       int64     `json:"user_id,string"`  // 行为触发用户 ID
	VideoID      int64     `json:"video_id,string"` // 目标视频 ID
	BehaviorType uint8     `json:"behavior_type"`   // 行为类型（1 播放，2 点赞，3 收藏，4 投币，5 转发，6 不感兴趣）
	Weight       int       `json:"weight"`          // 对应的兴趣画像权重
	CreatedAt    time.Time `json:"created_at"`      // 行为发生时间
}

// VideoTranscodeTask 表示单个视频分 P 的异步转码任务载荷。
type VideoTranscodeTask struct {
	VideoID      int64  `json:"video_id,string"`  // 所属视频 ID
	PartID       int64  `json:"part_id,string"`   // 目标分 P ID
	AuthorID     int64  `json:"author_id,string"` // 稿件作者 ID
	RawObjectKey string `json:"raw_object_key"`   // 原始视频在 MinIO 中的对象键
	Attempt      int    `json:"attempt"`          // 本轮重试次数，从 0 开始
	JobID        int64  `json:"job_id,string"`    // 当前任务执行标识，用于拦截重复与过期消息
}

// VideoStatDelta 表示视频七类互动计数的幂等增量同步事件。
type VideoStatDelta struct {
	EventID       int64 `json:"event_id,string" db:"id"`            // 幂等事件 ID（Snowflake）
	VideoID       int64 `json:"video_id,string" db:"video_id"`      // 目标视频 ID
	PlayDelta     int64 `json:"play_delta"`                         // 播放量增量
	DanmakuDelta  int64 `json:"danmaku_delta" db:"danmaku_delta"`   // 弹幕数增量
	LikeDelta     int64 `json:"like_delta" db:"like_delta"`         // 点赞数净增量
	CoinDelta     int64 `json:"coin_delta" db:"coin_delta"`         // 投币数增量
	FavoriteDelta int64 `json:"favorite_delta" db:"favorite_delta"` // 收藏数增量
	ShareDelta    int64 `json:"share_delta" db:"share_delta"`       // 分享数增量
	CommentDelta  int64 `json:"comment_delta" db:"comment_delta"`   // 评论数净增量
}

// WatchHistoryEvent 表示用户观看进度异步落库事件。
type WatchHistoryEvent struct {
	ID        int64     `db:"id" json:"id,string"`              // 观看历史事件 ID
	UserID    int64     `db:"user_id" json:"user_id,string"`    // 观看用户 ID
	VideoID   int64     `db:"video_id" json:"video_id,string"`  // 观看视频 ID
	PartID    int64     `db:"part_id" json:"part_id,string"`    // 观看分 P ID
	Progress  int       `db:"progress_sec" json:"progress_sec"` // 观看进度，单位：秒
	WatchedAt time.Time `db:"watched_at" json:"watched_at"`     // 观看发生时间
}

// DynamicFanoutEvent 表示动态发布或视频首发触发的粉丝收件箱分发事件。
type DynamicFanoutEvent struct {
	DynamicID   int64     `json:"dynamic_id,string"` // 已创建的动态 ID（视频首发动态未创建前为 0）
	VideoID     int64     `json:"video_id,string"`   // 视频投稿动态关联的视频 ID
	AuthorID    int64     `json:"author_id,string"`  // 动态作者用户 ID
	PublishedAt time.Time `json:"published_at"`      // 动态发布时间
}

// NotificationEvent 表示异步落库与推送的站内通知事件。
type NotificationEvent struct {
	ID         int64     `json:"id,string"`          // 通知主键 ID（重试复用同一 ID 去重）
	ReceiverID int64     `json:"receiver_id,string"` // 通知接收者用户 ID
	SenderID   int64     `json:"sender_id,string"`   // 触发通知的用户 ID，系统通知为 0
	NotifyType uint8     `json:"notify_type"`        // 通知类型（1 评论回复，2 收到点赞，3 新增粉丝，4 系统通知）
	TargetType uint8     `json:"target_type"`        // 关联对象类型（0 无目标，1 视频，2 评论）
	TargetID   *int64    `json:"target_id,string"`   // 关联对象 ID，可为空
	Content    string    `json:"content"`            // 通知摘要文本
	CreatedAt  time.Time `json:"created_at"`         // 通知创建时间
}

// LikeCountDeltaEvent 表示单业务目标在聚合窗口内的点赞净增量事件。
type LikeCountDeltaEvent struct {
	EventID  int64 `json:"event_id,string"`  // 本次聚合写入的幂等事件 ID（Snowflake）
	BizType  uint8 `json:"biz_type"`         // 业务类型（1 视频，2 评论，3 动态）
	TargetID int64 `json:"target_id,string"` // 点赞目标实体 ID
	Delta    int64 `json:"delta"`            // 聚合窗口内的点赞净增量，可正可负
}

// LikeRecordChange 表示单个用户在聚合窗口内对某一目标的最终点赞变更。
type LikeRecordChange struct {
	EventID     int64 `json:"event_id,string"`  // 本次点赞关系记录的主键 ID（新增时作为 like_record.id）
	BizType     uint8 `json:"biz_type"`         // 业务类型（1 视频，2 评论，3 动态）
	TargetID    int64 `json:"target_id,string"` // 点赞目标实体 ID
	UserID      int64 `json:"user_id,string"`   // 操作点赞的用户 ID
	Liked       bool  `json:"liked"`            // 目标状态（true 新增有效点赞，false 取消并删除点赞）
	TimestampMs int64 `json:"timestamp_ms"`     // 点赞发生的毫秒时间戳
}

// BehaviorPublisher 使用有界内存队列异步发送推荐行为事件，避免阻塞在线业务接口。
type BehaviorPublisher struct {
	producer *Producer             // 底层 RocketMQ 生产者
	ids      *snowflake.Generator  // 行为事件 Snowflake ID 生成器
	logger   *slog.Logger          // 结构化日志记录器
	queue    chan behaviorDelivery // 有界内存发送缓冲队列
}

type behaviorDelivery struct {
	event   UserBehaviorEvent // 待发送的行为事件载荷
	traceID string            // 来源请求的链路追踪标识
}

// NewBehaviorPublisher 创建带固定缓冲容量的推荐行为异步投递器。
func NewBehaviorPublisher(producer *Producer, ids *snowflake.Generator, logger *slog.Logger) *BehaviorPublisher {
	return &BehaviorPublisher{
		producer: producer,
		ids:      ids,
		logger:   logger,
		queue:    make(chan behaviorDelivery, 4096),
	}
}

// Report 非阻塞提交一条用户行为事件至内存队列，队列满时降级丢弃并记录告警日志。
func (p *BehaviorPublisher) Report(ctx context.Context, userID, videoID int64, kind uint8) {
	event := UserBehaviorEvent{
		ID:           p.ids.Next(),
		UserID:       userID,
		VideoID:      videoID,
		BehaviorType: kind,
		Weight:       BehaviorWeight(kind),
		CreatedAt:    time.Now().UTC(),
	}
	select {
	case p.queue <- behaviorDelivery{event: event, traceID: TraceIDFromContext(ctx)}:
	default:
		p.logger.WarnContext(ctx, "推荐行为发送队列已满", "id", event.ID, "video_id", videoID, "behavior_type", kind)
	}
}

// Run 持续从内存队列消费并投递行为事件，收到退出信号后在限定时间内排空队列。
func (p *BehaviorPublisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case event := <-p.queue:
			p.send(context.WithoutCancel(ctx), event)
		}
	}
	// 停机时给已接收的行为留出有限的发送时间。
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for drain.Err() == nil {
		select {
		case event := <-p.queue:
			p.send(drain, event)
		default:
			return
		}
	}
	if pending := len(p.queue); pending > 0 {
		p.logger.WarnContext(ctx, "停机时仍有推荐行为待发送", "count", pending)
	}
}

// send 带超时将单条行为事件投递至 RocketMQ。
func (p *BehaviorPublisher) send(ctx context.Context, delivery behaviorDelivery) {
	ctx = WithTraceID(ctx, delivery.traceID)
	event := delivery.event
	sendCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := p.producer.PublishJSON(sendCtx, UserBehaviorTopic, event, WithKeys(strconv.FormatInt(event.ID, 10))); err != nil {
		p.logger.WarnContext(ctx, "发送推荐行为", "id", event.ID, "error", err)
	}
}
