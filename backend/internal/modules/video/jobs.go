package video

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	redisinfra "simple_bilibili/backend/internal/infra/redis"
)

// invalidate 删除单个视频的公开详情缓存与摘要缓存。
func (s *Service) invalidate(ctx context.Context, code string, id int64) error {
	if err := redisinfra.Delete(ctx, s.cache, detailCacheKey(code), summaryCacheKey(id)); err != nil {
		return fmt.Errorf("失效稿件缓存: %w", err)
	}
	return nil
}

// dispatch 将分 P 转码任务投递到 RocketMQ，成功后清除数据库中的待投递标记。
func (s *Service) dispatch(ctx context.Context, row video, p part) error {
	event := mq.VideoTranscodeTask{VideoID: row.ID, PartID: p.ID, AuthorID: row.AuthorID, RawObjectKey: p.RawKey, Attempt: p.Attempt, JobID: p.JobID}
	options := []mq.SendOption{mq.WithKeys(strconv.FormatInt(p.ID, 10), strconv.FormatInt(p.JobID, 10))}
	if delay := time.Until(*p.DispatchAt); delay > 0 {
		options = append(options, mq.WithDelay(delay))
	}
	if _, err := s.publisher.PublishJSON(ctx, mq.VideoTranscodeTopic, event, options...); err != nil {
		return err
	}
	return s.repo.MarkDispatched(ctx, p)
}

// dispatchDue 扫描到点未投递或租约已过期的分 P 并逐个触发恢复重投。
func (s *Service) dispatchDue(ctx context.Context) error {
	now := time.Now().UTC()
	parts, err := s.repo.DueParts(ctx, now)
	if err != nil {
		return err
	}
	var result error
	for _, p := range parts {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.recoverDispatch(ctx, p, now); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// recoverDispatch 在短事务内复核分 P 状态与租约并签发新 JobID，事务提交后再投递消息。
func (s *Service) recoverDispatch(ctx context.Context, p part, now time.Time) error {
	var row video
	var ready bool
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		var err error
		row, p, err = s.loadJob(ctx, p.VideoID, p.ID)
		if err != nil || row.ID == 0 {
			return err
		}
		switch {
		case p.Status == partRunning && p.LeaseUntil != nil && !p.LeaseUntil.After(now):
			// 执行期限已过，换一个任务标识后重新投递。
			p.JobID, p.DispatchAt = s.ids.Next(), &now
			if err := s.repo.SchedulePart(ctx, p); err != nil {
				return err
			}
			ready = true
		case p.Status == partWaiting && p.DispatchAt != nil && !p.DispatchAt.After(now):
			ready = true
		}
		return nil
	})
	if err != nil || !ready {
		return err
	}
	return s.dispatch(ctx, row, p)
}

// loadJob 在事务内加排他锁加载未下架稿件及其指定分 P 记录。
func (s *Service) loadJob(ctx context.Context, id, partID int64) (video, part, error) {
	row, err := s.repo.ByID(ctx, id, true)
	if errors.Is(err, sql.ErrNoRows) {
		return video{}, part{}, nil
	}
	if err != nil {
		return video{}, part{}, err
	}
	if row.Status == statusWithdrawn {
		return video{}, part{}, nil
	}
	p, err := s.repo.PartByID(ctx, id, partID)
	if errors.Is(err, sql.ErrNoRows) {
		return video{}, part{}, nil
	}
	return row, p, err
}

// claimJob 在短事务内校验消息任务编号并领取分 P 转码执行权，同时设置执行租约。
func (s *Service) claimJob(ctx context.Context, event mq.VideoTranscodeTask, timeout time.Duration) (video, part, error) {
	var row video
	var p part
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		current, selected, err := s.loadJob(ctx, event.VideoID, event.PartID)
		if err != nil {
			return err
		}
		if current.ID == 0 || selected.Status != partWaiting || selected.JobID != event.JobID ||
			selected.Attempt != event.Attempt || selected.RawKey != event.RawObjectKey || current.AuthorID != event.AuthorID {
			return nil
		}
		// 投递可能早于数据库写入确认，领取后同时清除待投递标记。
		if err := s.repo.StartPart(ctx, selected, time.Now().UTC().Add(timeout+30*time.Second)); err != nil {
			return err
		}
		row, p = current, selected
		return nil
	})
	return row, p, err
}

// completeJob 在短事务内结算分 P 转码结果（重试、失败或成功），同步刷新稿件状态、缓存与延迟重投。
func (s *Service) completeJob(ctx context.Context, row video, p part, workErr error, retryDelay time.Duration, canceled bool) error {
	// 1. 校验任务标识仍在执行中，写入重试计划或最终转码产物并汇总稿件发布状态。
	var retry part
	var changed bool
	var previous, updated video
	err := s.repo.InTransaction(ctx, func(ctx context.Context) error {
		current, saved, err := s.loadJob(ctx, row.ID, p.ID)
		if err != nil {
			return err
		}
		if current.ID == 0 || saved.JobID != p.JobID || saved.Status != partRunning {
			return nil
		}
		changed = true
		if canceled || retryDelay > 0 {
			now := time.Now().UTC().Add(retryDelay)
			saved.DispatchAt, saved.JobID = &now, s.ids.Next()
			if !canceled {
				saved.Attempt++
			}
			retry = saved
			return s.repo.SchedulePart(ctx, saved)
		}
		if workErr != nil {
			p.Status = partFailed
		} else {
			p.Status = partSucceeded
		}
		if err := s.repo.FinishPart(ctx, p); err != nil {
			return err
		}
		parts, err := s.repo.PartsByVideoIDs(ctx, []int64{row.ID})
		if err != nil {
			return err
		}
		previous = current
		summarize(&current, parts, time.Now().UTC())
		if err := s.repo.UpdateVideoState(ctx, current); err != nil {
			return err
		}
		updated = current
		// 记录本次状态变化引起的投稿动态和系统通知。
		return s.recordPublicationChange(ctx, current, previous)
	})
	if err != nil || !changed {
		return err
	}

	// 2. 提交后失效公开列表与详情缓存，并投递延迟重试消息。
	s.invalidatePublicLists(ctx, previous, updated)
	if err := s.invalidate(ctx, row.BVID, row.ID); err != nil {
		return err
	}
	if retry.ID != 0 && !canceled {
		if err := s.dispatch(ctx, row, retry); err != nil {
			// 延迟消息发送失败时，由数据库中的计划时间继续安排。
			s.logger.WarnContext(ctx, "重新投递转码任务", "part_id", p.ID, "error", err)
		}
	}
	return nil
}

// extendJobLease 为长视频转码延长分 P 执行租约截止时间。
func (s *Service) extendJobLease(ctx context.Context, p part, timeout time.Duration) error {
	return s.repo.ExtendPartLease(ctx, p, time.Now().UTC().Add(timeout+30*time.Second))
}
