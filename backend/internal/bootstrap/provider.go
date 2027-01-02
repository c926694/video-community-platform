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
	"simple_bilibili/backend/internal/modules/message"
	"simple_bilibili/backend/internal/modules/notification"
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

// Modules 聚合全部 11 个按 4 层严格单向 DAG 划分的高内聚业务域服务实例。
type Modules struct {
	User         *user.Service         // Layer 0：用户认证、资料、硬币账户与每日签到服务
	Upload       *upload.Service       // Layer 0：图片直传与视频分片上传服务
	Like         *like.Service         // Layer 0：全站统一点赞中心服务
	Video        *video.Service        // Layer 1：视频稿件、详情缓存、转码、轮播图与统计热榜服务
	Danmaku      *danmaku.Service      // Layer 2：实时弹幕发送与历史分段服务
	Comment      *comment.Service      // Layer 2：两级楼中楼评论服务
	Interaction  *interaction.Service  // Layer 2：投币、一键三连、收藏与观看历史服务
	Social       *social.Service       // Layer 2：关注关系、粉丝列表与混合推拉动态流服务
	Message      *message.Service      // Layer 3：互关一对一文字私信与实时推送服务
	Notification *notification.Service // Layer 3：全站站内通知与未读计数服务
	Recommend    *recommend.Service    // Layer 3：推荐多路召回与热度排行榜服务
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

// NewModules 按 4 层严格单向 DAG 依赖顺序实例化全部 11 个业务模块，并通过窄回调注入点赞下游联动。
func NewModules(db *sqlx.DB, client *redis.Client, objects *minio.Client, publisher *mq.Producer, behavior *mq.BehaviorPublisher, tokens *jwt.Manager, ids *snowflake.Generator, appLogger *slog.Logger, hub *websocket.Hub, recorder *metrics.Recorder, uploadCfg config.Upload, socialCfg config.Social) Modules {
	socialOutbox := outbox.NewStore(db)

	// Layer 0：基础底座模块（无业务模块依赖）。
	likes := like.NewService(like.NewRepository(db), like.NewLikeStore(client), publisher, ids, appLogger)
	users := user.NewService(user.NewRepository(db), user.NewSessionStore(client), user.NewCheckinStore(client), objects, tokens, ids, appLogger)
	uploads := upload.NewService(upload.NewRepository(db), objects, client, ids, appLogger, upload.CleanupConfig{
		Interval:  uploadCfg.CleanupInterval,
		ExpireAge: uploadCfg.TaskExpireAfter,
		BatchSize: uploadCfg.CleanupBatchSize,
	})

	// Layer 1：核心内容模块。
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

	// Layer 2：内容互动与社交关系模块。
	danmakus := danmaku.NewService(videos, danmaku.NewRepository(db), danmaku.NewHotStore(client), client, hub, publisher, ids, appLogger)
	comments := comment.NewService(users, videos, likes, comment.NewRepository(db), publisher, ids, appLogger, socialOutbox)
	interactions := interaction.NewService(
		users,
		videos,
		likes,
		interaction.NewRepository(db),
		interaction.NewPlayBufferStore(client),
		interaction.NewHistoryStore(client),
		publisher,
		behavior,
		ids,
		appLogger,
		socialOutbox,
	)
	socials := social.NewService(
		users,
		videos,
		likes,
		social.NewRepository(db),
		objects,
		publisher,
		ids,
		appLogger,
		socialCfg.FanoutThreshold,
		socialOutbox,
	)

	// 注入统一点赞下游窄回调（评论热评计数回写 + 站内通知投递）。
	likes.SetHooks(like.DownstreamHooks{
		ApplyCommentDeltas: comments.ApplyLikeDeltas,
		OnRecordsPersisted: newLikeNotificationHook(videos, comments, socials, publisher),
	})

	// Layer 3：聚合消费与触达模块。
	messages := message.NewService(users, socials, message.NewRepository(db), ids, appLogger, hub)
	notifications := notification.NewService(users, videos, comments, notification.NewRepository(db), notification.NewUnreadStore(client), appLogger)
	recommends := recommend.NewService(
		videos,
		interactions,
		recommend.NewRepository(db),
		recommend.NewProfileStore(client),
		client,
		behavior,
		appLogger,
		recorder,
	)

	return Modules{
		User:         users,
		Upload:       uploads,
		Like:         likes,
		Video:        videos,
		Danmaku:      danmakus,
		Comment:      comments,
		Interaction:  interactions,
		Social:       socials,
		Message:      messages,
		Notification: notifications,
		Recommend:    recommends,
	}
}

// newLikeNotificationHook 构造点赞关系异步落库后的站内通知回调，复用 EventID 保证重试幂等。
func newLikeNotificationHook(videos *video.Service, comments *comment.Service, socials *social.Service, publisher *mq.Producer) func(context.Context, []mq.LikeRecordChange) error {
	return func(ctx context.Context, inserted []mq.LikeRecordChange) error {
		// 1. 按业务类型收集目标 ID 并批量查询对应作者。
		videoIDs := make([]int64, 0)
		commentIDs := make([]int64, 0)
		dynamicIDs := make([]int64, 0)
		for _, change := range inserted {
			switch change.BizType {
			case like.BizVideo:
				videoIDs = append(videoIDs, change.TargetID)
			case like.BizComment:
				commentIDs = append(commentIDs, change.TargetID)
			case like.BizDynamic:
				dynamicIDs = append(dynamicIDs, change.TargetID)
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
		dynamicAuthors, err := socials.DynamicAuthorsByIDs(ctx, dynamicIDs)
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
			case like.BizDynamic:
				receiver = dynamicAuthors[change.TargetID]
				targetType = 0
				content = "赞了你的动态"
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
