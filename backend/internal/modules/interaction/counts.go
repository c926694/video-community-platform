package interaction

import (
	"context"
	"errors"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
)

// viewerKey 根据登录态或客户端 IP 构造播放与分享防刷去重的访客标识。
func viewerKey(userID int64, ip string) string {
	if userID != 0 {
		return "user:" + strconv.FormatInt(userID, 10)
	}
	return "ip:" + ip
}

// Play 校验公开视频、按访客窗口去重并将有效播放累加至 Redis 播放缓冲。
func (s *Service) Play(ctx context.Context, userID int64, ip, bvid string) (countedResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return countedResponse{}, err
	}
	counted, err := s.playBuffer.RecordPlay(ctx, published.ID, viewerKey(userID, ip), max(published.DurationSec*3, 30))
	if err == nil && counted && userID > 0 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorPlay)
	}
	return countedResponse{Counted: counted}, err
}

// Share 执行分享去重防刷并写入分享统计 Outbox，写库失败时释放本次去重占位。
func (s *Service) Share(ctx context.Context, userID int64, ip, bvid string) (countedResponse, error) {
	published, err := s.videos.PublishedVideo(ctx, bvid)
	if err != nil {
		return countedResponse{}, err
	}
	id := s.ids.Next()
	viewer := viewerKey(userID, ip)
	ok, err := s.playBuffer.TryAcquireShare(ctx, published.ID, viewer, id)
	if err != nil || !ok {
		return countedResponse{}, err
	}
	if err := s.repo.InsertStatOutbox(ctx, mq.VideoStatDelta{EventID: id, VideoID: published.ID, ShareDelta: 1}); err != nil {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return countedResponse{}, errors.Join(err, s.playBuffer.ReleaseShare(releaseCtx, published.ID, viewer, id))
	}
	s.wakeOutbox()
	if userID > 0 {
		s.behavior.Report(ctx, userID, published.ID, mq.BehaviorShare)
	}
	return countedResponse{Counted: true}, nil
}

// flushPlays 原子摘取 Redis 播放量缓冲批次并投递至视频统计 Topic，确认后逐项清理待发字段。
func (s *Service) flushPlays(ctx context.Context) error {
	batch, err := s.playBuffer.TakePendingPlays(ctx)
	if err != nil {
		return err
	}
	for videoID, delta := range batch {
		if err := s.publishDelta(ctx, mq.VideoStatDelta{EventID: s.ids.Next(), VideoID: videoID, PlayDelta: delta}); err != nil {
			return err
		}
		if err := s.playBuffer.AckPendingPlay(ctx, videoID); err != nil {
			return err
		}
	}
	return nil
}

// publishDelta 将单条视频互动统计增量同步发送至 RocketMQ。
func (s *Service) publishDelta(ctx context.Context, event mq.VideoStatDelta) error {
	_, err := s.publisher.PublishJSON(ctx, mq.VideoStatSyncTopic, event, mq.WithKeys(strconv.FormatInt(event.EventID, 10)))
	return err
}
