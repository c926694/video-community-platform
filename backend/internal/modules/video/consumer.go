package video

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"simple_bilibili/backend/internal/config"
	"simple_bilibili/backend/internal/infra/ffmpeg"
	"simple_bilibili/backend/internal/infra/metrics"
	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/infra/mq"
)

// Consumer 管理视频分 P 转码推送消费者、并发槽位控制以及过期任务补投循环。
type Consumer struct {
	service  *Service           // 视频领域业务服务
	ffmpeg   *ffmpeg.Client     // FFmpeg 探测与转码客户端
	config   config.FFmpeg      // FFmpeg 路径、工作目录与任务超时配置
	client   *mq.PushConsumer   // RocketMQ 推送消费者客户端
	ctx      context.Context    // 消费者生命周期根上下文
	cancel   context.CancelFunc // 取消消费者后台任务的触发函数
	slots    chan struct{}      // 转码最大并发槽位信号量
	mu       sync.Mutex         // 保护关闭标记与在途任务注册的互斥锁
	closing  bool               // 是否已进入优雅关闭阶段
	inFlight sync.WaitGroup     // 追踪在途转码任务与补投协程退出
}

// StartConsumer 初始化转码工作目录、启动 RocketMQ 推送消费者并开启定时补投协程。
func (s *Service) StartConsumer(ctx context.Context, messaging config.RocketMQ, cfg config.FFmpeg) (*Consumer, error) {
	// 1. 准备本地临时工作目录并创建转码推送消费者。
	if err := os.MkdirAll(cfg.WorkDir, 0o750); err != nil {
		return nil, fmt.Errorf("创建转码工作目录: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	client, err := mq.NewPushConsumer(ctx, messaging, mq.VideoTranscodeConsumerGroup,
		mq.WithConsumeFromWhere(mq.ConsumeFromFirstOffset),
		mq.WithPushMetrics(s.metrics),
		// 等待信号量与执行任务分别受根上下文和 FFmpeg 执行期限控制。
		mq.WithHandleTimeout(time.Duration(1<<63-1)))
	if err != nil {
		cancel()
		return nil, err
	}

	// 2. 绑定 FFmpeg 实例到服务并启动消息订阅与定时补投循环。
	consumer := &Consumer{
		service: s, ffmpeg: ffmpeg.New(cfg), config: cfg, client: client,
		ctx: ctx, cancel: cancel, slots: make(chan struct{}, ffmpeg.DefaultMaxConcurrent),
	}
	s.ffmpeg = consumer.ffmpeg
	s.workDir = cfg.WorkDir
	s.logger.Info("视频转码消费者初始化完成", "max_concurrent", ffmpeg.DefaultMaxConcurrent, "threads", ffmpeg.DefaultThreads)
	if err := client.Subscribe(mq.VideoTranscodeTopic, "*", consumer.handle); err != nil {
		cancel()
		return nil, errors.Join(err, client.Close())
	}
	if err := client.Start(); err != nil {
		cancel()
		return nil, errors.Join(err, client.Close())
	}
	consumer.inFlight.Add(1)
	go consumer.dispatchLoop()
	return consumer, nil
}

// Close 停止接收新转码消息并等待所有在途转码与补投任务安全退出。
func (c *Consumer) Close() error {
	c.mu.Lock()
	c.closing = true
	c.cancel()
	c.mu.Unlock()
	err := c.client.Close()
	c.inFlight.Wait()
	return err
}

// dispatchLoop 每秒扫描待投递或租约过期的分 P 任务并触发补投。
func (c *Consumer) dispatchLoop() {
	defer c.inFlight.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for c.ctx.Err() == nil {
		if err := c.service.dispatchDue(c.ctx); err != nil && c.ctx.Err() == nil {
			c.service.logger.ErrorContext(c.ctx, "安排待执行的转码任务", "error", err)
		}
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// handle 处理单条视频转码消息：校验载荷、抢占并发槽位与数据库任务锁、执行转码并结算状态。
func (c *Consumer) handle(messageCtx context.Context, msg mq.Message) error {
	// 1. 注册在途任务，若消费者已进入关闭阶段则立即拒绝。
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return context.Canceled
	}
	c.inFlight.Add(1)
	c.mu.Unlock()
	defer c.inFlight.Done()

	// 2. 反序列化并校验转码任务消息。
	var event mq.VideoTranscodeTask
	if err := msg.DecodeJSON(&event); err != nil {
		return mq.PermanentError(err)
	}
	if event.VideoID <= 0 || event.PartID <= 0 || event.AuthorID <= 0 || event.JobID <= 0 || event.Attempt < 0 || event.RawObjectKey == "" {
		return mq.PermanentError(errors.New("无效的稿件转码消息"))
	}

	// 3. 申请本地并发槽位并领取数据库任务租约，过期或重复消息直接忽略。
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
	root := mq.WithTraceID(c.ctx, mq.TraceIDFromContext(messageCtx))
	ctx, cancel := context.WithTimeout(root, c.config.TaskTimeout)
	defer cancel()
	row, p, err := c.service.claimJob(ctx, event, c.config.TaskTimeout)
	if err != nil || p.ID == 0 {
		return err
	}

	// 4. 执行视频探测、自动封面、多清晰度 HLS 转码与对象上传，并记录指标。
	start := time.Now()
	result := metrics.TranscodeRetry
	c.service.metrics.TranscodeStarted()
	defer func() { c.service.metrics.TranscodeFinished(result, time.Since(start)) }()

	workErr := c.service.invalidate(ctx, row.BVID, row.ID)
	if workErr == nil {
		p, workErr = c.transcode(root, ctx, row, p)
	}

	// 5. 根据失败性质决定立即失败或指数退避重投，并在脱离取消的短上下文中提交结算结果。
	permanent := errors.Is(workErr, ffmpeg.ErrInvalidMedia) || errors.Is(workErr, minio.ErrObjectNotFound)
	canceled := workErr != nil && root.Err() != nil
	delays := [...]time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute}
	var delay time.Duration
	if workErr != nil && !canceled && !permanent && p.Attempt < len(delays) {
		delay = delays[p.Attempt]
	}
	finishCtx, finishCancel := context.WithTimeout(context.WithoutCancel(root), 5*time.Second)
	defer finishCancel()
	if err := c.service.completeJob(finishCtx, row, p, workErr, delay, canceled); err != nil {
		return errors.Join(workErr, err)
	}
	if workErr == nil {
		result = metrics.TranscodeSuccess
	} else if !canceled && delay == 0 {
		result = metrics.TranscodeFailed
		return mq.PermanentError(workErr)
	}
	return nil
}

// transcode 下载原片、探测媒体信息、按需延长租约、生成封面与多清晰度 HLS 并上传 MinIO。
func (c *Consumer) transcode(root, baseCtx context.Context, row video, p part) (result part, err error) {
	// 1. 创建独立临时目录、下载原始视频并探测音视频元数据。
	dir, err := os.MkdirTemp(c.config.WorkDir, "part-"+fmt.Sprint(p.ID)+"-")
	if err != nil {
		return p, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	input := filepath.Join(dir, "source")
	if err := c.service.objects.DownloadFile(baseCtx, p.RawKey, input); err != nil {
		return p, err
	}
	meta, err := c.ffmpeg.Probe(baseCtx, input)
	if err != nil {
		return p, err
	}

	// 2. 长视频按时长动态放宽超时时间并延长数据库任务租约。
	workCtx := baseCtx
	required := max(c.config.TaskTimeout, time.Duration(meta.DurationSec)*2*time.Second)
	if required > c.config.TaskTimeout {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(root, required)
		defer cancel()
		if err := c.service.extendJobLease(workCtx, p, required); err != nil {
			return p, err
		}
	}

	// 3. 缺省封面自动截帧回写；已有封面缺缩略图时顺带补齐。
	if row.CoverURL == "" {
		if err := c.automaticCover(workCtx, dir, input, row, meta.DurationSec); err != nil {
			return p, err
		}
	} else if row.CoverThumbURL == "" {
		if _, err := c.service.ensureCoverThumbnail(workCtx, row); err != nil {
			c.service.logger.WarnContext(workCtx, "转码期间补齐封面缩略图失败", "video_id", row.ID, "error", err)
		}
	}

	// 4. 按规划清晰度依次转码（首档优先流拷贝、其余低档合并转码）并上传分片与 master.m3u8。
	qualities := ffmpeg.PlannedQualities(meta)
	if len(qualities) == 0 {
		p.Duration = meta.DurationSec
		return p, nil
	}
	if err := c.ffmpeg.TranscodeQuality(workCtx, input, dir, meta, qualities[0], ffmpeg.DefaultThreads); err != nil {
		return p, err
	}
	variants := make([]ffmpeg.MasterVariant, 0, len(qualities))
	primaryURL, primaryBytes, err := c.uploadQuality(workCtx, dir, p, qualities[0].Name)
	if err != nil {
		return p, err
	}
	assignQualityURL(&p, qualities[0].Name, primaryURL)
	variants = append(variants, makeMasterVariant(meta, qualities[0], primaryBytes))
	if err := c.ffmpeg.TranscodeLowerQualities(workCtx, input, dir, meta, qualities[1:], ffmpeg.DefaultThreads); err != nil {
		return p, err
	}
	for _, quality := range qualities[1:] {
		url, totalBytes, err := c.uploadQuality(workCtx, dir, p, quality.Name)
		if err != nil {
			return p, err
		}
		assignQualityURL(&p, quality.Name, url)
		variants = append(variants, makeMasterVariant(meta, quality, totalBytes))
	}
	masterURL, err := c.uploadMasterPlaylist(workCtx, p, variants)
	if err != nil {
		return p, err
	}
	p.HLSMaster = &masterURL
	p.Duration = meta.DurationSec
	return p, nil
}

// makeMasterVariant 根据实际切片总大小与视频时长计算单个清晰度在 master.m3u8 中的码率条目。
func makeMasterVariant(meta ffmpeg.Meta, quality ffmpeg.Quality, totalBytes int64) ffmpeg.MasterVariant {
	width, height := ffmpeg.ScaledDimensions(meta, quality.Height)
	measured := int64(0)
	if meta.DurationSec > 0 && totalBytes > 0 {
		measured = totalBytes * 8 / int64(meta.DurationSec)
	}
	bandwidth := measured
	if bandwidth <= 0 {
		bandwidth = quality.TargetRate
	}
	return ffmpeg.MasterVariant{
		Name:      quality.Name,
		Width:     width,
		Height:    height,
		Bandwidth: bandwidth,
		URI:       quality.Name + "/index.m3u8",
	}
}

// assignQualityURL 按清晰度名称将对应的 m3u8 地址写入分 P 结构体字段。
func assignQualityURL(p *part, quality, url string) {
	switch quality {
	case "1080p":
		p.HLS1080 = &url
	case "720p":
		p.HLS720 = &url
	case "480p":
		p.HLS480 = &url
	case "360p":
		p.HLS360 = &url
	}
}

// uploadMasterPlaylist 生成并上传多码率自适应播放列表 master.m3u8。
func (c *Consumer) uploadMasterPlaylist(ctx context.Context, p part, variants []ffmpeg.MasterVariant) (string, error) {
	content := ffmpeg.BuildMasterPlaylist(variants)
	key := fmt.Sprintf("hls/%d/%d/master.m3u8", p.VideoID, p.ID)
	if err := c.service.objects.PutObject(ctx, key, strings.NewReader(content), int64(len(content)), "application/vnd.apple.mpegurl"); err != nil {
		return "", err
	}
	return "/storage/" + key, nil
}

// automaticCover 从原片抽取默认封面及缩略图上传至 MinIO，条件回写数据库并失效缓存。
func (c *Consumer) automaticCover(ctx context.Context, dir, input string, row video, duration int) error {
	local := filepath.Join(dir, "cover.jpg")
	if err := c.ffmpeg.ExtractCover(ctx, input, local, duration); err != nil {
		return err
	}
	key := fmt.Sprintf("covers/%d/%d_auto.jpg", row.AuthorID, row.ID)
	if err := c.putFile(ctx, local, key, "image/jpeg"); err != nil {
		return err
	}
	thumbURL := ""
	if thumbLocal, ext, contentType, thumbErr := c.ffmpeg.GenerateThumbnail(ctx, local, dir); thumbErr == nil {
		thumbKey := fmt.Sprintf("covers/%d/%d_auto_thumb.%s", row.AuthorID, row.ID, ext)
		if putErr := c.putFile(ctx, thumbLocal, thumbKey, contentType); putErr == nil {
			thumbURL = "/storage/" + thumbKey
		}
	}
	if err := c.service.repo.SetAutomaticCover(ctx, row.ID, "/storage/"+key, thumbURL); err != nil {
		return err
	}
	return c.service.invalidate(ctx, row.BVID, row.ID)
}

// uploadQuality 并发上传单个清晰度的全部 .ts 分片与 index.m3u8，返回播放地址与总字节数。
func (c *Consumer) uploadQuality(ctx context.Context, dir string, p part, quality string) (string, int64, error) {
	local := filepath.Join(dir, quality)
	entries, err := os.ReadDir(local)
	if err != nil {
		return "", 0, err
	}
	prefix := fmt.Sprintf("hls/%d/%d/%s/", p.VideoID, p.ID, quality)
	group, uploadCtx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	var totalBytes atomic.Int64
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".ts" {
			continue
		}
		name := entry.Name()
		group.Go(func() error {
			path := filepath.Join(local, name)
			info, statErr := os.Stat(path)
			if statErr != nil {
				return statErr
			}
			if err := c.putFile(uploadCtx, path, prefix+name, "video/mp2t"); err != nil {
				return err
			}
			totalBytes.Add(info.Size())
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return "", 0, err
	}
	key := prefix + "index.m3u8"
	if err := c.putFile(ctx, filepath.Join(local, "index.m3u8"), key, "application/vnd.apple.mpegurl"); err != nil {
		return "", 0, err
	}
	return "/storage/" + key, totalBytes.Load(), nil
}

// putFile 将本地临时文件流式上传到 MinIO 指定对象键。
func (c *Consumer) putFile(ctx context.Context, local, object, contentType string) (err error) {
	file, err := os.Open(local)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	return c.service.objects.PutObject(ctx, object, file, info.Size(), contentType)
}
