package recommend

import (
	"context"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/modules/video"
)

// WatchHistoryReader 定义推荐流查询用户近期观看记录所需的窄只读接口。
type WatchHistoryReader interface {
	// RecentWatchedVideoIDs 查询用户在指定时间窗口内已观看过的候选视频集合。
	RecentWatchedVideoIDs(ctx context.Context, userID int64, ids []int64, since time.Time) (map[int64]bool, error)
}

// Service 提供首页推荐流、相关推荐、热度排行榜与负反馈处理能力。
type Service struct {
	videos       *video.Service        // 视频领域服务（查询摘要、分区、热榜与召回元数据）
	history      WatchHistoryReader    // 观看历史只读接口（由 interaction 模块提供）
	repo         Repository            // 推荐模块 MySQL 仓储（独占 user_video_behavior 表）
	profiles     ProfileStore          // 用户兴趣画像与屏蔽集合 Redis 存储
	cache        *redis.Client         // Redis 通用缓存客户端（排行榜响应缓存）
	behavior     *mq.BehaviorPublisher // 用户行为异步上报器
	logger       *slog.Logger          // 结构化日志器
	metrics      *metrics.Recorder     // 监控指标记录器
	rankingLoads singleflight.Group    // 同分区排行榜回源合并控制组
}

// NewService 创建推荐模块业务服务实例。
func NewService(videos *video.Service, history WatchHistoryReader, repo Repository, profiles ProfileStore, cache *redis.Client, behavior *mq.BehaviorPublisher, logger *slog.Logger, recorder *metrics.Recorder) *Service {
	return &Service{
		videos:   videos,
		history:  history,
		repo:     repo,
		profiles: profiles,
		cache:    cache,
		behavior: behavior,
		logger:   logger,
		metrics:  recorder,
	}
}

// Dislike 记录用户对指定视频的不感兴趣反馈，立即生效屏蔽并异步上报负反馈行为。
func (s *Service) Dislike(ctx context.Context, userID int64, bvid string) error {
	// 1. 校验目标视频已发布并获取内部视频 ID。
	item, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return err
	}

	// 2. 接口返回前写入屏蔽集合，确保下一次刷新立即过滤该视频。
	if err := s.profiles.AddDislike(ctx, userID, item.ID); err != nil {
		return err
	}

	// 3. 异步上报负反馈行为以同步更新画像权重。
	s.behavior.Report(ctx, userID, item.ID, mq.BehaviorDislike)
	return nil
}
