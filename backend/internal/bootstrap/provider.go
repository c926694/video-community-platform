package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/logger"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/mq"
	"simple_bilibili/backend/internal/infra/mysql"
	"simple_bilibili/backend/internal/infra/outbox"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
	"simple_bilibili/backend/internal/modules/comment"
	"simple_bilibili/backend/internal/modules/danmaku"
	"simple_bilibili/backend/internal/modules/interaction"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/recommend"
	"simple_bilibili/backend/internal/modules/social"
	"simple_bilibili/backend/internal/modules/upload"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/pkg/jwt"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/internal/transport/websocket"
	"simple_bilibili/backend/migrations"
)

// App 持有在线服务与后台 Worker 共享的全部基础设施客户端和业务模块实例。
type App struct {
	Modules          Modules               // 已完成单向依赖注入的全部业务模块服务
	config           config.App            // 进程监听、运行模式与优雅停机配置
	ffmpeg           config.FFmpeg         // FFmpeg 二进制路径、临时目录与任务超时配置
	messaging        config.RocketMQ       // RocketMQ 集群接入地址配置
	db               *sqlx.DB              // MySQL 连接池
	metrics          *metrics.Recorder     // Prometheus 指标记录器
	redis            *redis.Client         // Redis 连接池
	producer         *mq.Producer          // 通用业务事件 RocketMQ 生产者
	behaviorProducer *mq.Producer          // 推荐用户行为专用 RocketMQ 生产者
	behavior         *mq.BehaviorPublisher // 推荐行为内存缓冲异步投递器
	tokens           *jwt.Manager          // 双 Token 签发与校验管理器
	logger           *slog.Logger          // 结构化 JSON 日志器
	hub              *websocket.Hub        // 进程内 WebSocket 连接与弹幕房间中心
}

// Modules 聚合全部高内聚业务域服务实例。
type Modules struct {
	User        *user.Service        // 用户认证、资料与硬币账户服务
	Video       *video.Service       // 视频稿件、详情缓存、转码与统计热榜服务
	Upload      *upload.Service      // 图片直传与视频分片上传服务
	Danmaku     *danmaku.Service     // 实时弹幕发送与历史分段服务
	Comment     *comment.Service     // 两级楼中楼评论服务
	Like        *like.Service        // 全站统一点赞中心服务
	Interaction *interaction.Service // 投币、一键三连、收藏、观看历史与签到服务
	Social      *social.Service      // 关注、动态流、站内通知与私信服务
	Recommend   *recommend.Service   // 推荐召回与热度排行榜服务
}

// New 初始化全部基础设施连接、执行内嵌 SQL 迁移并完成业务模块装配。
func New(ctx context.Context, cfg config.Config) (*App, error) {
	// 1. 初始化 Snowflake、MySQL 并自动执行版本化迁移。
	ids, err := snowflake.New(cfg.App.NodeID)
	if err != nil {
		return nil, fmt.Errorf("初始化 Snowflake 节点: %w", err)
	}
	db, err := mysql.Connect(ctx, cfg.MySQL)
	if err != nil {
		return nil, err
	}
	if err := mysql.Migrate(ctx, cfg.MySQL, migrations.FS); err != nil {
		return nil, errors.Join(err, db.Close())
	}

	// 2. 初始化 Redis、MinIO 与 RocketMQ 生产者。
	client, err := redisinfra.Connect(ctx, cfg.Redis)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	objects, err := minio.Connect(ctx, cfg.MinIO)
	if err != nil {
		return nil, errors.Join(err, client.Close(), db.Close())
	}
	producer, err := mq.NewProducer(ctx, cfg.RocketMQ, mq.VideoTranscodeProducerGroup)
	if err != nil {
		return nil, errors.Join(err, client.Close(), db.Close())
	}
	behaviorProducer, err := mq.NewProducer(ctx, cfg.RocketMQ, mq.UserBehaviorProducerGroup)
	if err != nil {
		return nil, errors.Join(err, producer.Close(), client.Close(), db.Close())
	}

	// 3. 装配日志、监控、WebSocket Hub 与全部业务模块。
	tokens := jwt.New(cfg.JWT)
	appLogger := logger.New(cfg.App.Mode)
	behavior := mq.NewBehaviorPublisher(behaviorProducer, ids, appLogger)
	recorder := metrics.New(db)
	hub := websocket.NewHub(recorder)
	return &App{
		Modules:          NewModules(db, client, objects, producer, behavior, tokens, ids, appLogger, hub, recorder, cfg.Upload, cfg.Social),
		config:           cfg.App,
		ffmpeg:           cfg.FFmpeg,
		messaging:        cfg.RocketMQ,
		db:               db,
		metrics:          recorder,
		redis:            client,
		producer:         producer,
		behaviorProducer: behaviorProducer,
		behavior:         behavior,
		tokens:           tokens,
		logger:           appLogger,
		hub:              hub,
	}, nil
}

// NewModules 按严格单向依赖顺序实例化全部业务模块，并通过窄回调注入点赞下游联动。
func NewModules(db *sqlx.DB, client *redis.Client, objects *minio.Client, publisher *mq.Producer, behavior *mq.BehaviorPublisher, tokens *jwt.Manager, ids *snowflake.Generator, appLogger *slog.Logger, hub *websocket.Hub, recorder *metrics.Recorder, uploadCfg config.Upload, socialCfg config.Social) Modules {
	socialOutbox := outbox.NewStore(db)
	likes := like.NewService(like.NewRepository(db), like.NewLikeStore(client), publisher, ids, appLogger)
	users := user.NewService(user.NewRepository(db), user.NewSessionStore(client), objects, tokens, ids, appLogger)
	uploads := upload.NewService(upload.NewRepository(db), objects, client, ids, appLogger, upload.CleanupConfig{
		Interval:  uploadCfg.CleanupInterval,
		ExpireAge: uploadCfg.TaskExpireAfter,
		BatchSize: uploadCfg.CleanupBatchSize,
	})
	videos := video.NewService(
		video.NewRepository(db),
		video.NewBloomStore(client),
		video.NewHotRankStore(client),
		client,
		users,
		uploads,
		objects,
		publisher,
		ids,
		appLogger,
		recorder,
		socialOutbox,
	)
	videos.SetLikes(likes)
	comments := comment.NewService(users, videos, likes, comment.NewRepository(db), publisher, ids, appLogger, socialOutbox)
	likes.SetHooks(like.DownstreamHooks{
		ApplyCommentDeltas: comments.ApplyLikeDeltas,
		OnRecordsPersisted: newLikeNotificationHook(videos, comments, publisher),
	})

	return Modules{
		User:    users,
		Video:   videos,
		Upload:  uploads,
		Danmaku: danmaku.NewService(videos, danmaku.NewRepository(db), danmaku.NewHotStore(client), client, hub, publisher, ids, appLogger),
		Comment: comments,
		Like:    likes,
		Interaction: interaction.NewService(
			users,
			videos,
			likes,
			interaction.NewRepository(db),
			interaction.NewCheckinStore(client),
			interaction.NewPlayBufferStore(client),
			interaction.NewHistoryStore(client),
			publisher,
			behavior,
			ids,
			appLogger,
			socialOutbox,
		),
		Social: social.NewService(
			users,
			videos,
			comments,
			social.NewRepository(db),
			social.NewUnreadStore(client),
			objects,
			publisher,
			ids,
			appLogger,
			socialCfg.FanoutThreshold,
			socialOutbox,
			hub,
		),
		Recommend: recommend.NewService(
			videos,
			recommend.NewRepository(db),
			recommend.NewProfileStore(client),
			client,
			behavior,
			appLogger,
			recorder,
		),
	}
}

// newLikeNotificationHook 构造点赞关系异步落库后的站内通知回调，复用 EventID 保证重试幂等。
func newLikeNotificationHook(videos *video.Service, comments *comment.Service, publisher *mq.Producer) func(context.Context, []mq.LikeRecordChange) error {
	return func(ctx context.Context, inserted []mq.LikeRecordChange) error {
		// 1. 按业务类型收集目标 ID 并批量查询对应作者。
		videoIDs := make([]int64, 0)
		commentIDs := make([]int64, 0)
		for _, change := range inserted {
			switch change.BizType {
			case like.BizVideo:
				videoIDs = append(videoIDs, change.TargetID)
			case like.BizComment:
				commentIDs = append(commentIDs, change.TargetID)
			}
		}
		videoAuthors, err := videos.AuthorsByIDs(ctx, videoIDs)
		if err != nil {
			return err
		}
		commentAuthors, err := comments.AuthorsByIDs(ctx, commentIDs)
		if err != nil {
			return err
		}

		// 2. 为非自赞的新增有效点赞构造幂等通知事件并投递至 RocketMQ。
		for _, change := range inserted {
			var receiver int64
			var targetType uint8
			var content string
			switch change.BizType {
			case like.BizVideo:
				receiver = videoAuthors[change.TargetID]
				targetType = 1
				content = "赞了你的视频"
			case like.BizComment:
				receiver = commentAuthors[change.TargetID]
				targetType = 2
				content = "赞了你的评论"
			default:
				continue
			}
			if receiver == 0 || receiver == change.UserID {
				continue
			}
			targetID := change.TargetID
			createdAt := time.UnixMilli(change.TimestampMs).UTC()
			if change.TimestampMs <= 0 {
				createdAt = time.Now().UTC()
			}
			event := mq.NotificationEvent{
				ID:         change.EventID,
				ReceiverID: receiver,
				SenderID:   change.UserID,
				NotifyType: 2,
				TargetType: targetType,
				TargetID:   &targetID,
				Content:    content,
				CreatedAt:  createdAt,
			}
			if _, err := publisher.PublishJSON(ctx, mq.NotificationTopic, event,
				mq.WithKeys(strconv.FormatInt(event.ID, 10)),
			); err != nil {
				return err
			}
		}
		return nil
	}
}
