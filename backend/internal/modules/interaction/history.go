package interaction

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"

	"simple_bilibili/backend/internal/infra/mq"
	httptransport "simple_bilibili/backend/internal/transport/http"
)

// Progress 上报观看进度：写入 Redis 热进度缓存供即时续播，并投递 RocketMQ 异步批量落库。
func (s *Service) Progress(ctx context.Context, userID int64, bvid string, partID int64, seconds int) (progressResponse, error) {
	part, err := s.videos.PublishedVideoPart(ctx, bvid, partID)
	if err != nil {
		return progressResponse{}, err
	}
	event := mq.WatchHistoryEvent{
		ID:        s.ids.Next(),
		UserID:    userID,
		VideoID:   part.VideoID,
		PartID:    part.PartID,
		Progress:  min(seconds, part.DurationSec),
		WatchedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	updated, err := s.historyStore.SaveHotProgress(ctx, event)
	if err != nil {
		return progressResponse{}, err
	}
	if !updated {
		return progressResponse{}, httptransport.ErrInvalidParams
	}
	if _, err := s.publisher.PublishJSON(ctx, mq.WatchHistorySyncTopic, event, mq.WithKeys(strconv.FormatInt(event.ID, 10))); err != nil {
		return progressResponse{}, err
	}
	return progressResponse{VideoID: event.VideoID, PartID: event.PartID, Progress: event.Progress, WatchedAt: event.WatchedAt}, nil
}

// History 合并数据库与 Redis 热进度，按标题关键词过滤并分页组装观看历史列表。
func (s *Service) History(ctx context.Context, userID int64, keyword string, p page) (historyPage, error) {
	// 1. 合并 MySQL 与 Redis 热进度并过滤已删除记录。
	rows, err := s.mergedHistory(ctx, userID, 0)
	if err != nil {
		return historyPage{}, err
	}

	// 2. 批量查询可见视频摘要与分 P 摘要。
	videos := make([]int64, 0, len(rows))
	parts := make([]int64, 0, len(rows))
	for _, row := range rows {
		videos = append(videos, row.VideoID)
		parts = append(parts, row.PartID)
	}
	videoInfo, err := s.videos.SummariesByIDs(ctx, videos)
	if err != nil {
		return historyPage{}, err
	}
	partInfo, err := s.videos.PartSummariesByIDs(ctx, parts)
	if err != nil {
		return historyPage{}, err
	}

	// 3. 在内存中按关键词筛选、组装并切片返回当前页。
	items := make([]historyItem, 0, len(rows))
	keyword = strings.ToLower(keyword)
	for _, row := range rows {
		summary, exists := videoInfo[row.VideoID]
		if !exists || (keyword != "" && !strings.Contains(strings.ToLower(summary.Title), keyword)) {
			continue
		}
		part, exists := partInfo[row.PartID]
		if !exists || part.VideoID != row.VideoID {
			continue
		}
		items = append(items, historyItem{
			Video:     summary,
			PartTitle: part.Title,
			watchProgress: watchProgress{
				PartID:    row.PartID,
				PartIndex: part.PartIndex,
				Progress:  row.Progress,
				WatchedAt: row.WatchedAt,
			},
		})
	}
	start, end := p.bounds(len(items))
	return historyPage{Items: items[start:end], Total: len(items), page: p}, nil
}

// progressForVideo 查询用户对单个视频的最新断点续播进度（合并热进度与删除标记）。
func (s *Service) progressForVideo(ctx context.Context, userID, videoID int64) (*watchProgress, error) {
	rows, err := s.mergedHistory(ctx, userID, videoID)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	row := rows[0]
	info, err := s.videos.PartSummariesByIDs(ctx, []int64{row.PartID})
	if err != nil {
		return nil, err
	}
	part, ok := info[row.PartID]
	if !ok || part.VideoID != videoID {
		return nil, nil
	}
	return &watchProgress{PartID: row.PartID, PartIndex: part.PartIndex, Progress: row.Progress, WatchedAt: row.WatchedAt}, nil
}

// DeleteHistory 记录微秒级删除截止时间并删除 MySQL 中单条或全部观看历史。
func (s *Service) DeleteHistory(ctx context.Context, userID int64, bvid string) error {
	var videoID int64
	if bvid != "" {
		published, err := s.videos.PublishedVideo(ctx, bvid)
		if err != nil {
			return err
		}
		videoID = published.ID
	}
	cutoff := time.Now().UTC().Truncate(time.Microsecond)
	// 先记录删除截止时间，让批量消费者过滤已删除的进度。
	if err := s.historyStore.MarkHistoryCutoff(ctx, userID, videoID, cutoff); err != nil {
		return err
	}
	return s.repo.DeleteHistoryRows(ctx, userID, videoID, cutoff)
}

// RecentWatchedVideoIDs 查询用户在指定时间窗口内已观看过的候选视频集合，供推荐流未看优先排序使用。
func (s *Service) RecentWatchedVideoIDs(ctx context.Context, userID int64, ids []int64, since time.Time) (map[int64]bool, error) {
	return s.repo.FindRecentWatchedVideoIDs(ctx, userID, ids, since)
}

// mergedHistory 合并 MySQL 历史与 Redis 热进度，排除早于删除截止时间的记录并按最新时间倒序排列。
func (s *Service) mergedHistory(ctx context.Context, userID, videoID int64) ([]mq.WatchHistoryEvent, error) {
	rows, err := s.repo.FindHistoryRows(ctx, userID, videoID)
	if err != nil {
		return nil, err
	}
	hot, err := s.historyStore.HotRows(ctx, userID, videoID)
	if err != nil {
		return nil, err
	}
	deleted, err := s.historyStore.Cutoffs(ctx, userID)
	if err != nil {
		return nil, err
	}
	latest := make(map[int64]mq.WatchHistoryEvent, len(rows)+len(hot))
	for _, row := range append(rows, hot...) {
		if !afterDelete(row, deleted) {
			continue
		}
		if old, ok := latest[row.VideoID]; !ok || newerProgress(row, old) {
			latest[row.VideoID] = row
		}
	}
	result := make([]mq.WatchHistoryEvent, 0, len(latest))
	for _, row := range latest {
		result = append(result, row)
	}
	sort.Slice(result, func(i, j int) bool { return newerProgress(result[i], result[j]) })
	return result, nil
}

// newerProgress 比较两条观看进度事件的新旧顺序（时间优先，同时间按事件 ID 倒序）。
func newerProgress(left, right mq.WatchHistoryEvent) bool {
	if left.WatchedAt.Equal(right.WatchedAt) {
		return left.ID > right.ID
	}
	return left.WatchedAt.After(right.WatchedAt)
}

// afterDelete 判断观看进度是否晚于全量或单视频删除截止时间。
func afterDelete(row mq.WatchHistoryEvent, marks map[string]int64) bool {
	return row.WatchedAt.UnixMicro() > max(marks["all"], marks[strconv.FormatInt(row.VideoID, 10)])
}

// persistHistory 批内折叠同用户同视频的最新观看进度，过滤已删除事件后批量幂等落库。
func (s *Service) persistHistory(ctx context.Context, batch []mq.Message) error {
	latest := make(map[[2]int64]mq.WatchHistoryEvent)
	for _, msg := range batch {
		var row mq.WatchHistoryEvent
		if err := msg.DecodeJSON(&row); err != nil || row.ID <= 0 || row.UserID <= 0 || row.VideoID <= 0 ||
			row.PartID <= 0 || row.Progress < 0 || row.WatchedAt.IsZero() {
			s.logger.WarnContext(ctx, "跳过无效的观看历史事件", "msg_id", msg.MsgID, "error", err)
			continue
		}
		key := [2]int64{row.UserID, row.VideoID}
		if prior, exists := latest[key]; !exists || newerProgress(row, prior) {
			latest[key] = row
		}
	}
	ordered := make([]mq.WatchHistoryEvent, 0, len(latest))
	for _, row := range latest {
		ordered = append(ordered, row)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].UserID == ordered[j].UserID {
			return ordered[i].VideoID < ordered[j].VideoID
		}
		return ordered[i].UserID < ordered[j].UserID
	})
	var currentUser int64
	var marks map[string]int64
	rows := make([]mq.WatchHistoryEvent, 0, len(ordered))
	for _, row := range ordered {
		if currentUser != row.UserID {
			currentUser = row.UserID
			var err error
			marks, err = s.historyStore.Cutoffs(ctx, currentUser)
			if err != nil {
				return err
			}
		}
		if afterDelete(row, marks) {
			rows = append(rows, row)
		}
	}
	return s.repo.UpsertHistoryBatch(ctx, rows)
}
