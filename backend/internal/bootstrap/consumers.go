package bootstrap

import (
	"context"

	"golang.org/x/sync/errgroup"
)

// registerConsumers 集中注册各业务模块暴露的后台消费者与周期任务，由 errgroup 统一管理生命周期。
func (a *App) registerConsumers(ctx context.Context, group *errgroup.Group) {
	group.Go(func() error { return a.Modules.Danmaku.RunPersistence(ctx, a.messaging, a.metrics) })
	group.Go(func() error { return a.Modules.Video.RunStatSync(ctx, a.messaging) })
	group.Go(func() error { return a.Modules.Video.RunPublication(ctx, a.messaging) })
	group.Go(func() error { return a.Modules.Video.RunDetailBloom(ctx) })
	group.Go(func() error { return a.Modules.Video.RunCacheChanges(ctx, a.messaging) })
	group.Go(func() error { return a.Modules.Like.Run(ctx, a.messaging, a.metrics) })
	group.Go(func() error { return a.Modules.Interaction.Run(ctx, a.messaging, a.metrics) })
	group.Go(func() error { return a.Modules.Comment.Run(ctx) })
	group.Go(func() error { return a.Modules.Social.Run(ctx, a.messaging, a.metrics) })
	group.Go(func() error { return a.Modules.Notification.Run(ctx, a.messaging, a.metrics) })
	group.Go(func() error { return a.Modules.Recommend.RunBehavior(ctx, a.messaging) })
	group.Go(func() error { return a.Modules.Upload.RunCleanup(ctx, a.Modules.Video.ReferencedRawKeys) })
}
