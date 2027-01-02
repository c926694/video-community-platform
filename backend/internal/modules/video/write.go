package video

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"simple_bilibili/backend/internal/infra/minio"
	"simple_bilibili/backend/internal/pkg/media"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Create 在事务外准备封面与投稿元数据，在短事务内一次提交稿件、分 P、统计、标签与发件箱事件。
func (s *Service) Create(ctx context.Context, authorID int64, input draftInput) (videoDetail, error) {
	now := time.Now().UTC().Truncate(time.Second)
	id := s.ids.Next()
	row := video{ID: id, BVID: videoCode(id), AuthorID: authorID, CreatedAt: now, Status: statusTranscoding, ScheduledPublishAt: input.ScheduledPublishAt}

	// 1. 在事务外先校验元数据、准备分 P 与转正封面，减少数据库持锁时间。
	if err := s.applyMetadata(ctx, &row, input); err != nil {
		return videoDetail{}, err
	}
	parts, err := s.prepareParts(ctx, row, *input.Parts, nil)
	if err != nil {
		return videoDetail{}, err
	}
	promotedCoverKey, err := s.prepareCover(ctx, authorID, &input)
	if err != nil {
		return videoDetail{}, err
	}
	if input.CoverURL != nil {
		row.CoverURL = *input.CoverURL
	}
	summarize(&row, parts, time.Now().UTC())

	// 2. 预登记布隆编号后在短事务内原子提交稿件、分 P、统计、发件箱与标签。
	err = s.createRegistered(ctx, row, func(ctx context.Context) error {
		for _, p := range parts {
			if err := s.repo.InsertPart(ctx, p); err != nil {
				return err
			}
		}
		if err := s.repo.InsertStat(ctx, row.ID); err != nil {
			return err
		}
		// 复用转码结果直接发布时，同一事务记录动态和通知事件。
		if err := s.recordPublicationChange(ctx, row, video{}); err != nil {
			return err
		}
		// 标签和稿件同时提交，关系通过标签 ID 保存。
		if input.Tags != nil {
			return s.replaceTags(ctx, row.ID, *input.Tags)
		}
		return nil
	})
	if err != nil {
		if promotedCoverKey != "" {
			s.discardUnusedCover(ctx, promotedCoverKey)
		}
		return videoDetail{}, err
	}

	// 3. 提交后生成缩略图、失效缓存并投递待转码分 P 消息。
	return s.finishWrite(ctx, video{}, row, parts)
}

// createRegistered 限制布隆预登记到主表插入的时间窗口，避免旧登记越过布隆重建扫描游标。
func (s *Service) createRegistered(ctx context.Context, row video, finish func(context.Context) error) error {
	// 1. 预登记可能多放行回滚编号，但不会把 Redis 网络等待带入持锁事务。
	start := time.Now()
	if err := s.bloom.RegisterCode(ctx, row.BVID); err != nil {
		return err
	}
	// 2. 超过重建等待窗口后不得提交，避免旧一批登记越过扫描游标。
	return s.repo.InTransaction(ctx, func(ctx context.Context) error {
		if err := s.repo.InsertVideo(ctx, row); err != nil {
			return err
		}
		if time.Since(start) >= registrationWindow {
			return fmt.Errorf("视频编号登记超时: %w", context.DeadlineExceeded)
		}
		return finish(ctx)
	})
}

// Edit 在事务外处理封面转正，在短事务中加行锁复核归属与状态并保存元数据、分 P 及标签变更。
func (s *Service) Edit(ctx context.Context, authorID int64, code string, input draftInput) (videoDetail, error) {
	var previous, row video
	var parts []part

	// 1. 只有变更封面才需提前核验权限，避免未授权的对象操作。
	var promotedCoverKey string
	if input.CoverURL != nil && *input.CoverURL != "" {
		current, err := s.repo.ByCode(ctx, code, false)
		if errors.Is(err, sql.ErrNoRows) {
			return videoDetail{}, httptransport.ErrVideoNotFound
		}
		if err != nil {
			return videoDetail{}, err
		}
		if current.AuthorID != authorID {
			return videoDetail{}, httptransport.ErrForbidden
		}
		if current.Status == statusWithdrawn {
			return videoDetail{}, httptransport.ErrInvalidVideoState
		}
		if *input.CoverURL == current.CoverURL {
			input.CoverURL = nil
		} else {
			promotedCoverKey, err = s.prepareCover(ctx, authorID, &input)
			if err != nil {
				return videoDetail{}, err
			}
		}
	}

	// 2. 在短事务内加排他锁读取最新稿件并提交编辑变更，与并发转码互斥。
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		// 编辑与转码状态更新使用同一稿件行锁。
		var err error
		row, err = s.ownedVideo(ctx, authorID, code)
		if err != nil {
			return err
		}
		if row.Status == statusWithdrawn {
			return httptransport.ErrInvalidVideoState
		}
		previous = row
		if err := s.applyMetadata(ctx, &row, input); err != nil {
			return err
		}
		if input.CoverURL != nil && *input.CoverURL != row.CoverURL {
			row.CoverURL = *input.CoverURL
			row.CoverThumbURL = ""
		}
		if input.Parts != nil {
			// 保留现有分 P 的转码结果，读取追加分 P 的上传任务。
			parts, err = s.replaceParts(ctx, row, *input.Parts)
			if err != nil {
				return err
			}
			summarize(&row, parts, time.Now().UTC())
		}
		if err := s.repo.UpdateVideo(ctx, row); err != nil {
			return err
		}
		// 编辑分 P 同样可能让稿件首次发布。
		if err := s.recordPublicationChange(ctx, row, previous); err != nil {
			return err
		}
		if input.Tags != nil {
			return s.replaceTags(ctx, row.ID, *input.Tags)
		}
		return nil
	})
	if err != nil {
		if promotedCoverKey != "" {
			s.discardUnusedCover(ctx, promotedCoverKey)
		}
		return videoDetail{}, err
	}

	// 3. 若旧封面不再被任何稿件引用则清理，随后失效缓存并投递新增分 P 转码任务。
	if oldCover := previous.CoverURL; oldCover != "" && oldCover != row.CoverURL {
		if oldKey, ok := media.PublicImageKey("covers", oldCover); ok {
			if refs, refErr := s.repo.CountCoverRefs(ctx, oldCover); refErr == nil && refs == 0 {
				s.removeCoverQuietly(ctx, oldKey, "删除旧封面失败")
			}
		}
	}
	return s.finishWrite(ctx, previous, row, parts)
}

// Withdraw 下架作者名下指定视频稿件、清空待转码调度并失效公开列表与详情缓存。
func (s *Service) Withdraw(ctx context.Context, authorID int64, code string) error {
	var previous video
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		// 按稿件归属加锁，提交后后台任务也不能改变下架状态。
		row, err := s.ownedVideo(ctx, authorID, code)
		if err != nil {
			return err
		}
		previous = row
		if row.Status == statusWithdrawn {
			return nil
		}
		row.Status = statusWithdrawn
		row.ScheduledPublishAt = nil
		if err := s.repo.UpdateVideoState(ctx, row); err != nil {
			return err
		}
		return s.repo.AbandonDispatch(ctx, row.ID)
	})
	if err != nil {
		return err
	}
	s.invalidatePublicLists(ctx, previous, video{})
	return s.invalidate(ctx, code, previous.ID)
}

// Retry 重置作者指定失败分 P 为待转码状态并签发新任务编号重新投递。
func (s *Service) Retry(ctx context.Context, authorID int64, code string, partID int64) (videoDetail, error) {
	var previous, row video
	var p part
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		// 仅作者可以重新安排本稿件中已失败的分 P。
		var err error
		row, err = s.ownedVideo(ctx, authorID, code)
		if err != nil {
			return err
		}
		p, err = s.repo.PartByID(ctx, row.ID, partID)
		if errors.Is(err, sql.ErrNoRows) {
			return httptransport.ErrVideoPartNotFound
		}
		if err != nil {
			return err
		}
		if row.Status == statusWithdrawn || p.Status != partFailed {
			return httptransport.ErrInvalidVideoState
		}
		now := time.Now().UTC()
		p.Status, p.Attempt, p.JobID, p.DispatchAt = partWaiting, 0, s.ids.Next(), &now
		if err := s.repo.SchedulePart(ctx, p); err != nil {
			return err
		}
		previous = row
		if row.Status != statusDraft {
			row.Status = statusTranscoding
		}
		return s.repo.UpdateVideoState(ctx, row)
	})
	if err != nil {
		return videoDetail{}, err
	}
	// 新消息使用新的任务标识，已过期的消息不会领取分 P。
	return s.finishWrite(ctx, previous, row, []part{p})
}

// finishWrite 在数据库写入提交后执行封面缩略图补齐、缓存失效、转码投递并返回最新详情。
func (s *Service) finishWrite(ctx context.Context, previous, row video, parts []part) (videoDetail, error) {
	// 1. 若稿件已有封面但尚未生成缩略图且 FFmpeg 可用，尝试补齐缩略图。
	if row.CoverURL != "" && row.CoverThumbURL == "" && s.ffmpeg != nil {
		if thumbURL, err := s.ensureCoverThumbnail(ctx, row); err != nil {
			s.logger.WarnContext(ctx, "生成封面缩略图失败", "video_id", row.ID, "error", err)
		} else if thumbURL != "" {
			row.CoverThumbURL = thumbURL
		}
	}

	// 2. 失效公开首屏与单条详情/摘要缓存。
	s.invalidatePublicLists(ctx, previous, row)
	if err := s.invalidate(ctx, row.BVID, row.ID); err != nil {
		return videoDetail{}, err
	}

	// 3. 投递待转码分 P 任务（失败时由后台定时扫描兜底补投）。
	for _, p := range parts {
		if p.Status != partWaiting || p.DispatchAt == nil {
			continue
		}
		if err := s.dispatch(ctx, row, p); err != nil {
			s.logger.WarnContext(ctx, "投递稿件转码任务", "part_id", p.ID, "error", err)
		}
	}
	return s.buildDetail(ctx, row)
}

// ensureCoverThumbnail 下载封面原图、生成缩略图并条件回写到视频主表。
func (s *Service) ensureCoverThumbnail(ctx context.Context, row video) (string, error) {
	coverKey, ok := media.PublicImageKey("covers", row.CoverURL)
	if !ok {
		return "", nil
	}
	dir, err := os.MkdirTemp(s.workDir, "cover-thumb-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	srcPath := filepath.Join(dir, "source")
	if err := s.objects.DownloadFile(ctx, coverKey, srcPath); err != nil {
		return "", err
	}
	thumbPath, ext, contentType, err := s.ffmpeg.GenerateThumbnail(ctx, srcPath, dir)
	if err != nil {
		return "", err
	}
	file, err := os.Open(thumbPath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	thumbKey := fmt.Sprintf("covers/%d/%d_%d_thumb.%s", row.AuthorID, row.ID, s.ids.Next(), ext)
	if err := s.objects.PutObject(ctx, thumbKey, file, info.Size(), contentType); err != nil {
		return "", err
	}
	thumbURL := "/storage/" + thumbKey
	if err := s.repo.SetCoverThumb(ctx, row.ID, row.CoverURL, thumbURL); err != nil {
		return "", err
	}
	if err := s.invalidate(ctx, row.BVID, row.ID); err != nil {
		return "", err
	}
	return thumbURL, nil
}

// ownedVideo 在事务中加排他行锁查询视频并校验操作者为该稿件作者。
func (s *Service) ownedVideo(ctx context.Context, authorID int64, code string) (video, error) {
	row, err := s.repo.ByCode(ctx, code, true)
	if errors.Is(err, sql.ErrNoRows) {
		return video{}, httptransport.ErrVideoNotFound
	}
	if err != nil {
		return video{}, err
	}
	if row.AuthorID != authorID {
		return video{}, httptransport.ErrForbidden
	}
	return row, nil
}

// applyMetadata 仅更新入参中显式指定的标题、简介与分区，并校验分区有效。
func (s *Service) applyMetadata(ctx context.Context, row *video, input draftInput) error {
	if input.Title != nil {
		row.Title = *input.Title
	}
	if input.Description != nil {
		row.Description = *input.Description
	}
	if input.CategoryID != nil {
		enabled, err := s.repo.CategoryEnabled(ctx, *input.CategoryID)
		if err != nil {
			return err
		}
		if !enabled {
			return httptransport.ErrCategoryNotFound
		}
		row.CategoryID = input.CategoryID
	}
	return nil
}

// prepareCover 校验或转存作者上传的封面，并返回回滚时需要清理的对象键。
func (s *Service) prepareCover(ctx context.Context, authorID int64, input *draftInput) (string, error) {
	if input.CoverURL == nil || *input.CoverURL == "" {
		return "", nil
	}
	url := *input.CoverURL
	var key string
	var err error
	if strings.HasPrefix(url, "/storage/tmp/covers/") {
		url, err = media.PromoteOwnedImage(ctx, s.objects, "covers", authorID, url)
		key, _ = media.PublicImageKey("covers", url)
	} else {
		err = media.VerifyOwnedImage(ctx, s.objects, "covers", authorID, url)
	}
	if errors.Is(err, media.ErrInvalidImage) {
		return "", httptransport.ErrInvalidVideoCover
	}
	if err != nil {
		return "", err
	}
	input.CoverURL = &url
	return key, nil
}

// discardUnusedCover 在提交结果不确定时先核对引用数，避免误删其他稿件正在使用的封面。
func (s *Service) discardUnusedCover(ctx context.Context, key string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	refs, err := s.repo.CountCoverRefs(cleanup, "/storage/"+key)
	if err != nil {
		s.logger.WarnContext(ctx, "核对封面引用失败", "error", err)
		return
	}
	if refs == 0 {
		s.removeCoverQuietly(ctx, key, "回滚删除已转正封面失败")
	}
}

// removeCoverQuietly 限时删除 MinIO 封面对象并静默记录非缺失类异常。
func (s *Service) removeCoverQuietly(ctx context.Context, key, msg string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := s.objects.RemoveObject(cleanupCtx, key); err != nil && !errors.Is(err, minio.ErrObjectNotFound) {
		s.logger.WarnContext(ctx, msg, "object_key", key, "error", err)
	}
}

// prepareParts 校验新增上传任务、复用已有转码结果并生成待写入的分 P 切片。
func (s *Service) prepareParts(ctx context.Context, row video, inputs []partInput, old map[int64]part) ([]part, error) {
	var ids []int64
	for _, item := range inputs {
		if item.UploadTaskID != 0 {
			ids = append(ids, item.UploadTaskID)
		}
	}
	uploads, err := s.uploads.GetCompletedTasks(ctx, row.AuthorID, ids)
	if err != nil {
		return nil, err
	}
	parts := make([]part, 0, len(inputs))
	now := time.Now().UTC()
	for i, item := range inputs {
		p := part{ID: s.ids.Next(), VideoID: row.ID}
		if item.ID != 0 {
			var found bool
			p, found = old[item.ID]
			if !found {
				return nil, httptransport.ErrVideoPartNotFound
			}
		} else {
			p.RawKey = uploads[item.UploadTaskID].ObjectKey
			reused, err := s.repo.ReusablePart(ctx, p.RawKey)
			if err == nil {
				p.Status, p.Duration = partSucceeded, reused.Duration
				p.HLSMaster, p.HLS1080, p.HLS720, p.HLS480, p.HLS360 = reused.HLSMaster, reused.HLS1080, reused.HLS720, reused.HLS480, reused.HLS360
			} else if errors.Is(err, sql.ErrNoRows) {
				p.JobID, p.DispatchAt = s.ids.Next(), &now
			} else {
				return nil, err
			}
		}
		p.Index, p.Title = i+1, item.Title
		parts = append(parts, p)
	}
	return parts, nil
}

// replaceParts 在事务内重排保留分 P、插入新增分 P 并清理已移除的旧分 P。
func (s *Service) replaceParts(ctx context.Context, row video, inputs []partInput) ([]part, error) {
	oldParts, err := s.repo.PartsByVideoIDs(ctx, []int64{row.ID})
	if err != nil {
		return nil, err
	}
	old := make(map[int64]part, len(oldParts))
	for _, p := range oldParts {
		old[p.ID] = p
	}
	parts, err := s.prepareParts(ctx, row, inputs, old)
	if err != nil {
		return nil, err
	}
	if err := s.repo.MovePartIndexes(ctx, row.ID); err != nil {
		return nil, err
	}
	for _, p := range parts {
		if _, exists := old[p.ID]; exists {
			if err := s.repo.UpdatePartPosition(ctx, p); err != nil {
				return nil, err
			}
		} else if err := s.repo.InsertPart(ctx, p); err != nil {
			return nil, err
		}
	}
	if err := s.repo.RemoveUnusedParts(ctx, row.ID); err != nil {
		return nil, err
	}
	return parts, nil
}

// replaceTags 在事务内重置视频关联标签，自动创建不存在的新标签并去重。
func (s *Service) replaceTags(ctx context.Context, videoID int64, tags []string) error {
	if err := s.repo.ClearTags(ctx, videoID); err != nil {
		return err
	}
	seen := make(map[int64]bool, len(tags))
	for _, tag := range tags {
		id, err := s.repo.EnsureTag(ctx, s.ids.Next(), tag)
		if err != nil {
			return fmt.Errorf("保存稿件标签: %w", err)
		}
		if seen[id] {
			continue
		}
		if err := s.repo.LinkTag(ctx, s.ids.Next(), videoID, id); err != nil {
			return err
		}
		seen[id] = true
	}
	return nil
}

// videoCode 将 64 位 Snowflake 主键编码为 Base62 形式的公开 BV 编号。
func videoCode(id int64) string {
	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	var buf [11]byte
	i := len(buf)
	for id > 0 {
		i--
		buf[i] = alphabet[id%62]
		id /= 62
	}
	return "BV" + string(buf[i:])
}
