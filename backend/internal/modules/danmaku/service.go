package danmaku

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"simple_bilibili/backend/internal/infra/mq"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
	httptransport "simple_bilibili/backend/internal/transport/http"
	ws "simple_bilibili/backend/internal/transport/websocket"
)

// Service 编排实时弹幕房间广播、热区写入、分段缓存拉取与异步批量落库。
type Service struct {
	videos       *video.Service       // 下层视频服务，用于校验已发布稿件及分 P 时长
	repo         Repository           // MySQL 弹幕与统计 Outbox 仓储接口
	hot          HotStore             // Redis 弹幕热区 ZSet 存储接口
	redis        *goredis.Client      // Redis 客户端，用于历史分段通用 JSON 缓存
	hub          *ws.Hub              // WebSocket 房间广播中心
	publisher    *mq.Producer         // RocketMQ 生产者
	ids          *snowflake.Generator // 弹幕主键 Snowflake 生成器
	logger       *slog.Logger         // 结构化日志器
	segmentLoads singleflight.Group   // 合并同一热点历史弹幕分段的并发回源请求
	wake         chan struct{}        // 合并统计投递通知，待发事件持久化在 Outbox 表
}

// NewService 创建弹幕业务服务实例。
func NewService(videos *video.Service, repo Repository, hot HotStore, redisClient *goredis.Client, hub *ws.Hub, publisher *mq.Producer, ids *snowflake.Generator, logger *slog.Logger) *Service {
	return &Service{
		videos:    videos,
		repo:      repo,
		hot:       hot,
		redis:     redisClient,
		hub:       hub,
		publisher: publisher,
		ids:       ids,
		logger:    logger,
		wake:      make(chan struct{}, 1),
	}
}

// Send 校验目标分 P、实时广播弹幕、投递持久化消息并写入 Redis 热区。
func (s *Service) Send(ctx context.Context, userID int64, bvid string, input sendInput) (Message, error) {
	// 1. 校验稿件与分 P 已发布并确认弹幕时间偏移在视频时长范围内。
	info, err := s.videos.PublishedVideoPart(ctx, bvid, input.PartID)
	if err != nil {
		return Message{}, err
	}
	if input.TimeOffsetMS > max(int64(info.DurationSec)*1000+2000, 1000) {
		return Message{}, httptransport.ErrInvalidParams
	}

	// 2. 生成弹幕实体并向当前视频房间广播实时帧。
	item := Message{
		ID:           s.ids.Next(),
		VideoID:      info.VideoID,
		PartID:       info.PartID,
		UserID:       userID,
		Content:      input.Content,
		TimeOffsetMS: input.TimeOffsetMS,
		Mode:         input.Mode,
		FontSize:     input.FontSize,
		Color:        input.Color,
		CreatedAt:    time.Now().UTC().Truncate(time.Second),
	}
	payload, err := json.Marshal(item)
	if err != nil {
		return Message{}, err
	}
	if err := s.hub.BroadcastVideo(item.VideoID, "danmaku", item); err != nil {
		return Message{}, err
	}

	// 3. 投递 RocketMQ 异步持久化并写入 5 分钟 Redis 热区供立即可查。
	if _, err := s.publisher.PublishJSON(ctx, mq.DanmakuPersistTopic, item, mq.WithKeys(strconv.FormatInt(item.ID, 10))); err != nil {
		return Message{}, err
	}
	if err := s.hot.AddHot(ctx, item, string(payload)); err != nil {
		return Message{}, fmt.Errorf("写入刚发送的弹幕: %w", err)
	}
	return item, nil
}

// History 按 5 分钟分段加载历史弹幕缓存并合并近期 Redis 热区弹幕。
func (s *Service) History(ctx context.Context, bvid string, partID, segment int64) (historyResponse, error) {
	// 1. 校验分 P 可见性并拦截超出视频总时长的分段请求。
	info, err := s.videos.PublishedVideoPart(ctx, bvid, partID)
	if err != nil {
		return historyResponse{}, err
	}
	result := historyResponse{
		Segment:           segment,
		SegmentDurationMS: segmentDurationMS,
		OnlineCount:       s.hub.OnlineCount(info.VideoID),
		Items:             []Message{},
	}
	if segment*segmentDurationMS > max(int64(info.DurationSec)*1000+2000, 1000) {
		return result, nil
	}

	// 2. 通过 singleflight 合并同分段的缓存/数据库读取。
	baseKey, _ := segmentKeys(partID, segment)
	load := s.segmentLoads.DoChan(baseKey, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.loadSegment(loadCtx, baseKey, info.VideoID, partID, segment)
	})
	var items []Message
	select {
	case <-ctx.Done():
		return historyResponse{}, ctx.Err()
	case saved := <-load:
		if saved.Err != nil {
			return historyResponse{}, saved.Err
		}
		items = saved.Val.([]Message)
	}

	// 3. 拉取热区弹幕并与历史段按 ID 去重、按播放位置升序归并。
	hot, err := s.hot.ListHot(ctx, partID, segment, time.Now().Add(-hotRetention))
	if err != nil {
		return historyResponse{}, err
	}
	result.Items, err = mergeSegment(items, hot)
	if err != nil {
		return historyResponse{}, err
	}
	return result, nil
}

// loadSegment 读取单段历史弹幕缓存，未命中时回源 MySQL 并写入带随机抖动的缓存。
func (s *Service) loadSegment(ctx context.Context, key string, videoID, partID, segment int64) ([]Message, error) {
	var items []Message
	found, err := redisinfra.Get(ctx, s.redis, key, &items)
	if err != nil {
		return nil, fmt.Errorf("读取弹幕历史缓存: %w", err)
	}
	if found {
		return items, nil
	}
	items, err = s.repo.FindSegment(ctx, videoID, partID, segment)
	if err != nil {
		return nil, err
	}
	ttl := 2*time.Minute + time.Duration(rand.IntN(60))*time.Second
	if len(items) == 0 {
		ttl = 20*time.Second + time.Duration(rand.IntN(10))*time.Second
	}
	if err := redisinfra.Set(ctx, s.redis, key, items, ttl); err != nil {
		return nil, err
	}
	return items, nil
}

// mergeSegment 合并已落库分段与热区弹幕，按弹幕 ID 去重并按播放位置、ID 升序排列。
func mergeSegment(base []Message, hot []string) ([]Message, error) {
	byID := make(map[int64]Message, len(base)+len(hot))
	for _, item := range base {
		byID[item.ID] = item
	}
	for _, data := range hot {
		var item Message
		if err := json.Unmarshal([]byte(data), &item); err != nil {
			return nil, fmt.Errorf("读取热弹幕: %w", err)
		}
		byID[item.ID] = item
	}
	combined := make([]Message, 0, len(byID))
	for _, item := range byID {
		combined = append(combined, item)
	}
	sort.Slice(combined, func(i, j int) bool {
		if combined[i].TimeOffsetMS == combined[j].TimeOffsetMS {
			return combined[i].ID < combined[j].ID
		}
		return combined[i].TimeOffsetMS < combined[j].TimeOffsetMS
	})
	return combined, nil
}
