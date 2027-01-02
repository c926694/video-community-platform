package social

import (
	"context"
	"log/slog"

	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

// Service 编排关注关系、混合推拉动态流、动态点赞委托及社交 Outbox 投递。
type Service struct {
	repo      Repository           // MySQL 社交单表仓储接口
	users     *user.Service        // 下层用户服务
	videos    *video.Service       // 下层视频服务
	likes     *like.Service        // 统一点赞服务（承接动态点赞）
	objects   *minio.Client        // 对象存储客户端，用于动态配图转正与回收
	producer  *mq.Producer         // RocketMQ 生产者
	outbox    *outbox.Store        // 社交 Outbox 本地消息表存储
	ids       *snowflake.Generator // Snowflake 主键生成器
	logger    *slog.Logger         // 结构化日志器
	threshold int                  // 写扩散与读扩散切换的粉丝数阈值
	wake      chan struct{}        // 唤醒 Outbox 扫描协程的非阻塞信号通道
}

// NewService 创建社交模块业务服务实例。
func NewService(users *user.Service, videos *video.Service, likes *like.Service, repo Repository, objects *minio.Client, producer *mq.Producer,
	ids *snowflake.Generator, logger *slog.Logger, threshold int, socialOutbox *outbox.Store) *Service {
	return &Service{
		repo:      repo,
		users:     users,
		videos:    videos,
		likes:     likes,
		objects:   objects,
		producer:  producer,
		ids:       ids,
		logger:    logger,
		threshold: threshold,
		wake:      make(chan struct{}, 1),
		outbox:    socialOutbox,
	}
}

// notify 非阻塞唤醒社交 Outbox 扫描投递循环。
func (s *Service) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// cursorPage 封装社交游标分页查询的每页条数、作用域签名与上一页末条位置。
type cursorPage struct {
	Size  int       // 本页请求条数
	Scope string    // 游标作用域标识
	After *position // 上一页最后一条记录的位置，首页为空
}

// more 根据多查一条的结果条数判断是否还有下一页。
func (p cursorPage) more(items int) bool { return items > p.Size }

// summaries 分批向用户模块查询一组用户的公开摘要映射。
func (s *Service) summaries(ctx context.Context, ids []int64) (map[int64]user.PublicSummary, error) {
	result := make(map[int64]user.PublicSummary, len(ids))
	for i := 0; i < len(ids); i += 500 {
		rows, err := s.users.PublicSummariesByIDs(ctx, ids[i:min(i+500, len(ids))])
		if err != nil {
			return nil, err
		}
		for id, item := range rows {
			result[id] = item
		}
	}
	return result, nil
}
