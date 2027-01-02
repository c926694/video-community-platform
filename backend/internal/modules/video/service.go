package video

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"simple_bilibili/backend/internal/infra/ffmpeg"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/upload"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

// LikeCounter 定义视频模块读取统一点赞实时计数所需的窄接口。
type LikeCounter interface {
	// Count 查询单个目标的实时总点赞数。
	Count(ctx context.Context, bizType uint8, targetID int64) (int64, error)
	// BatchCount 批量查询一组目标的实时总点赞数。
	BatchCount(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error)
}

// Service 提供视频稿件管理、目录检索、详情缓存、转码调度与热度统计同步能力。
type Service struct {
	repo          Repository           // 视频模块 MySQL 仓储
	bloom         BloomStore           // BV 号防穿透布隆过滤器存储
	hotRank       HotRankStore         // 视频衰减热榜 ZSet 存储
	cache         *redis.Client        // Redis 通用缓存客户端（详情、摘要与首屏缓存）
	users         *user.Service        // 用户领域服务（批量查询作者信息与搜索用户）
	uploads       *upload.Service      // 上传领域服务（校验已完成分片上传任务）
	likes         LikeCounter          // 统一点赞实时计数读取接口
	objects       *minio.Client        // MinIO 对象存储客户端
	publisher     *mq.Producer         // RocketMQ 事件生产者
	outbox        *outbox.Store        // 事务发件箱存储
	ids           *snowflake.Generator // 分布式唯一 ID 生成器
	logger        *slog.Logger         // 结构化日志器
	metrics       *metrics.Recorder    // Prometheus 指标记录器
	ffmpeg        *ffmpeg.Client       // FFmpeg 转码与缩略图客户端
	workDir       string               // 转码与缩略图临时工作目录
	detailOrigins chan struct{}        // 详情回源并发上限信号量
	detailLoads   singleflight.Group   // 视频详情同 BV 号回源合并控制组
	listLoads     singleflight.Group   // 公共首屏列表同条件回源合并控制组
}

// NewService 创建视频模块业务服务实例。
func NewService(repo Repository, bloom BloomStore, hotRank HotRankStore, cache *redis.Client, users *user.Service, uploads *upload.Service, objects *minio.Client, publisher *mq.Producer, ids *snowflake.Generator, logger *slog.Logger, recorder *metrics.Recorder, socialOutbox *outbox.Store) *Service {
	return &Service{
		detailOrigins: make(chan struct{}, 16),
		repo:          repo,
		bloom:         bloom,
		hotRank:       hotRank,
		cache:         cache,
		users:         users,
		uploads:       uploads,
		objects:       objects,
		publisher:     publisher,
		ids:           ids,
		logger:        logger,
		metrics:       recorder,
		outbox:        socialOutbox,
	}
}

// SetLikes 注入统一点赞计数读取接口，实现视频详情与列表的实时点赞数叠加。
func (s *Service) SetLikes(likes LikeCounter) {
	s.likes = likes
}

// TopHotVideoIDs 查询热度靠前的视频 ID 列表，供 Worker 启动时预热热点视频点赞计数缓存。
func (s *Service) TopHotVideoIDs(ctx context.Context, limit int) ([]int64, error) {
	return s.repo.TopHotVideoIDs(ctx, limit)
}

// overlayLikeCount 将单条视频详情的点赞数叠加为统一点赞模块的实时值。
func (s *Service) overlayLikeCount(ctx context.Context, detail *videoDetail) {
	if s.likes == nil || detail == nil || detail.ID <= 0 {
		return
	}
	count, err := s.likes.Count(ctx, like.BizVideo, detail.ID)
	if err != nil {
		s.logger.WarnContext(ctx, "读取视频实时点赞数失败，回退统计表值", "video_id", detail.ID, "error", err)
		return
	}
	detail.Stat.LikeCount = count
}

// DetailsByIDs 按视频 ID 批量查询视频标题及其作者昵称信息。
func (s *Service) DetailsByIDs(ctx context.Context, ids []int64) ([]Detail, error) {
	// 1. 批量查询视频简要记录并提取去重作者 ID。
	videos, err := s.repo.VideosBriefByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	authorIDs := uniqueAuthorIDs(videos)

	// 2. 批量查询作者昵称并在内存中组装结果。
	nicknames, err := s.users.NicknamesByIDs(ctx, authorIDs)
	if err != nil {
		return nil, fmt.Errorf("读取视频作者昵称: %w", err)
	}
	return buildDetails(videos, nicknames)
}

// uniqueAuthorIDs 从视频列表中提取去重后的作者 ID 切片。
func uniqueAuthorIDs(videos []video) []int64 {
	authorIDs := make([]int64, 0, len(videos))
	seen := make(map[int64]struct{}, len(videos))
	for _, row := range videos {
		if _, exists := seen[row.AuthorID]; !exists {
			seen[row.AuthorID] = struct{}{}
			authorIDs = append(authorIDs, row.AuthorID)
		}
	}
	return authorIDs
}

// buildDetails 将视频列表与作者昵称映射组装为 Detail 切片。
func buildDetails(videos []video, nicknames map[int64]string) ([]Detail, error) {
	details := make([]Detail, 0, len(videos))
	for _, row := range videos {
		nickname, exists := nicknames[row.AuthorID]
		if !exists {
			return nil, fmt.Errorf("视频 %d 的作者 %d 不存在", row.ID, row.AuthorID)
		}
		details = append(details, Detail{ID: row.ID, AuthorID: row.AuthorID, AuthorNickname: nickname, Title: row.Title})
	}
	return details, nil
}

// PublishedIDs 过滤出给定视频 ID 中当前处于已发布状态的视频 ID 列表。
func (s *Service) PublishedIDs(ctx context.Context, ids []int64) ([]int64, error) {
	rows, err := s.repo.VideosBriefByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	published := make([]int64, 0, len(rows))
	for _, row := range rows {
		if row.Status == statusPublished {
			published = append(published, row.ID)
		}
	}
	return published, nil
}

// AuthorsByIDs 批量查询视频 ID 到作者用户 ID 的映射表。
func (s *Service) AuthorsByIDs(ctx context.Context, ids []int64) (map[int64]int64, error) {
	rows, err := s.repo.VideosBriefByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	authors := make(map[int64]int64, len(rows))
	for _, row := range rows {
		authors[row.ID] = row.AuthorID
	}
	return authors, nil
}

// TitlesByIDs 批量查询视频 ID 到视频标题的映射表。
func (s *Service) TitlesByIDs(ctx context.Context, ids []int64) (map[int64]string, error) {
	rows, err := s.repo.VideosBriefByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	titles := make(map[int64]string, len(rows))
	for _, row := range rows {
		titles[row.ID] = row.Title
	}
	return titles, nil
}

// ReferencedRawKeys 查询给定原始上传对象键中仍被视频分 P 引用的集合。
func (s *Service) ReferencedRawKeys(ctx context.Context, keys []string) (map[string]bool, error) {
	return s.repo.ReferencedRawKeys(ctx, keys)
}
