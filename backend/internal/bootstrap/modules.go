package bootstrap

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/outbox"
	"simple_bilibili/backend/internal/infra/rocketmq"
	"simple_bilibili/backend/internal/modules/comment"
	"simple_bilibili/backend/internal/modules/danmaku"
	"simple_bilibili/backend/internal/modules/interaction"
	"simple_bilibili/backend/internal/modules/like"
	"simple_bilibili/backend/internal/modules/recommend"
	"simple_bilibili/backend/internal/modules/social"
	"simple_bilibili/backend/internal/modules/upload"
	"simple_bilibili/backend/internal/modules/user"
	"simple_bilibili/backend/internal/modules/video"
	"simple_bilibili/backend/internal/mq"
	"simple_bilibili/backend/internal/pkg/jwt"
	"simple_bilibili/backend/internal/pkg/snowflake"
	"simple_bilibili/backend/internal/ws"
)

type Modules struct {
	User        *user.Service
	Video       *video.Service
	Upload      *upload.Service
	Danmaku     *danmaku.Service
	Comment     *comment.Service
	Like        *like.Service
	Interaction *interaction.Service
	Social      *social.Service
	Recommend   *recommend.Service
}

func NewModules(db *sqlx.DB, client *redis.Client, objects *minio.Client, publisher *rocketmq.Producer, behavior *mq.BehaviorPublisher, tokens *jwt.Manager, ids *snowflake.Generator, logger *slog.Logger, hub *ws.Hub, recorder *metrics.Recorder, uploadCfg config.Upload, socialCfg config.Social) Modules {
	socialOutbox := outbox.NewStore(db)
	likes := like.NewService(like.NewRepository(db), like.NewLikeStore(client), publisher, ids, logger)
	users := user.NewService(user.NewStore(db, client), objects, tokens, ids, logger)
	uploads := upload.NewService(upload.NewStore(db), objects, client, ids, logger, upload.CleanupConfig{
		Interval:  uploadCfg.CleanupInterval,
		ExpireAge: uploadCfg.TaskExpireAfter,
		BatchSize: uploadCfg.CleanupBatchSize,
	})
	videos := video.NewService(video.NewStore(db, client), users, uploads, objects, publisher, ids, logger, recorder, socialOutbox)
	videos.SetLikes(likes)
	comments := comment.NewService(users, videos, likes, comment.NewStore(db), publisher, ids, logger, socialOutbox)
	likes.SetHooks(like.DownstreamHooks{
		ApplyCommentDeltas: comments.ApplyLikeDeltas,
		OnRecordsPersisted: newLikeNotificationHook(videos, comments, publisher),
	})

	return Modules{
		User:        users,
		Video:       videos,
		Upload:      uploads,
		Danmaku:     danmaku.NewService(videos, danmaku.NewStore(db, client), hub, publisher, ids, logger),
		Comment:     comments,
		Like:        likes,
		Interaction: interaction.NewService(users, videos, likes, interaction.NewStore(db, client), publisher, behavior, ids, logger, socialOutbox),
		Social:      social.NewService(users, videos, comments, social.NewStore(db, client), objects, publisher, ids, logger, socialCfg.FanoutThreshold, socialOutbox, hub),
		Recommend:   recommend.NewService(videos, recommend.NewStore(db, client), behavior, logger, recorder),
	}
}

// newLikeNotificationHook 构造点赞关系异步落库后的站内通知回调，复用 EventID 保证重试幂等。
func newLikeNotificationHook(videos *video.Service, comments *comment.Service, publisher *rocketmq.Producer) func(context.Context, []mq.LikeRecordChange) error {
	return func(ctx context.Context, inserted []mq.LikeRecordChange) error {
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
				rocketmq.WithKeys(strconv.FormatInt(event.ID, 10)),
			); err != nil {
				return err
			}
		}
		return nil
	}
}
