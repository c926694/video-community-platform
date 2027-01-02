package video

import (
	"cmp"
	"context"
	"math"
	"sort"

	"simple_bilibili/backend/internal/pkg/pagination"
)

// 已发布的旧记录若缺少发布时间，按 MySQL 降序规则放在有时间的记录之后。
const unpublishedTimeNS = math.MinInt64
const rankBatchSize = 64

// unfilteredPublic 判断当前查询是否为无附加过滤条件的全站公开列表。
func (f listFilter) unfilteredPublic() bool {
	return !f.Mine && f.CategoryID == 0 && f.AuthorID == 0 && f.Keyword == ""
}

// scanRankedVideos 沿统计表指标索引顺序分批扫描公开视频，直到凑齐当前页与下一页哨兵记录。
func (s *Service) scanRankedVideos(ctx context.Context, f listFilter) ([]video, int64, error) {
	// 1. 先统计符合条件的公开视频总数。
	total, err := s.repo.CountVideos(ctx, f)
	if err != nil {
		return nil, 0, err
	}

	// 2. 分批读取统计索引并回查视频主表过滤出已发布稿件。
	found := make([]video, 0, f.Size+1)
	position := f.Cursor
	for len(found) < f.Size+1 {
		stats, err := s.repo.RankBatch(ctx, f.Sort, position)
		if err != nil {
			return nil, 0, err
		}
		if len(stats) == 0 {
			break
		}
		ids := make([]int64, 0, len(stats))
		byVideoID := make(map[int64]statistic, len(stats))
		for _, stat := range stats {
			ids = append(ids, stat.VideoID)
			byVideoID[stat.VideoID] = stat
		}
		// 统计索引也包含未发布的视频，查回稿件后再纳入可见条目。
		rows, err := s.orderedVideos(ctx, ids, false)
		if err != nil {
			return nil, 0, err
		}
		for _, row := range rows[:min(len(rows), f.Size+1-len(found))] {
			row.rank = byVideoID[row.ID]
			found = append(found, row)
		}
		if len(stats) < rankBatchSize {
			break
		}
		// 用扫描到的末条统计记录推进；该记录可能没有进入公开列表。
		last := stats[len(stats)-1]
		next := statCursor(f.Sort, f.scope(), last.VideoID, last)
		position = &next
	}
	return found, total, nil
}

// rankedVideos 对带筛选条件的结果集先查匹配 ID、再批量查统计值在内存中排序并切片分页。
func (s *Service) rankedVideos(ctx context.Context, f listFilter) ([]video, int64, error) {
	// 1. 查出所有满足条件的视频 ID 并分批拉取对应统计记录。
	ids, err := s.repo.MatchingIDs(ctx, f)
	if err != nil {
		return nil, 0, err
	}
	total := int64(len(ids))
	stats := make(map[int64]statistic, len(ids))
	for start := 0; start < len(ids); start += 1000 {
		rows, err := s.repo.StatsByIDs(ctx, ids[start:min(start+1000, len(ids))])
		if err != nil {
			return nil, 0, err
		}
		for _, row := range rows {
			stats[row.VideoID] = row
		}
	}

	// 2. 按排序指标与 ID 降序排列并定位游标之后的首条记录。
	sort.Slice(ids, func(i, j int) bool {
		order := compareStats(f.Sort, stats[ids[i]], stats[ids[j]])
		if order == 0 {
			return ids[i] > ids[j]
		}
		return order > 0
	})
	if cursor := f.Cursor; cursor != nil {
		// 根据排序值和视频 ID 找到严格位于游标之后的第一条记录。
		boundary := statistic{}
		switch f.Sort {
		case pagination.Play:
			boundary.PlayCount = *cursor.Count
		case pagination.Danmaku:
			boundary.DanmakuCount = *cursor.Count
		case pagination.Hot:
			boundary.HotScore = *cursor.Score
		}
		start := sort.Search(len(ids), func(i int) bool {
			order := compareStats(f.Sort, stats[ids[i]], boundary)
			return order < 0 || (order == 0 && ids[i] < cursor.ID)
		})
		ids = ids[start:]
	}

	// 3. 回查当前页视频主体并附带排序快照供游标编码。
	rows, err := s.orderedVideos(ctx, ids[:min(len(ids), f.Size+1)], f.Mine)
	for i := range rows {
		rows[i].rank = stats[rows[i].ID]
	}
	return rows, total, err
}

// orderedVideos 按传入 ID 顺序批量读取视频主记录，非个人模式时仅保留已发布稿件。
func (s *Service) orderedVideos(ctx context.Context, ids []int64, mine bool) ([]video, error) {
	rows, err := s.repo.ListByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]video, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	result := make([]video, 0, len(ids))
	for _, id := range ids {
		if row, ok := byID[id]; ok && (mine || row.Status == statusPublished) {
			result = append(result, row)
		}
	}
	return result, nil
}

// compareStats 按目标排序维度比较两条统计记录的大小。
func compareStats(order string, left, right statistic) int {
	switch order {
	case pagination.Play:
		return cmp.Compare(left.PlayCount, right.PlayCount)
	case pagination.Danmaku:
		return cmp.Compare(left.DanmakuCount, right.DanmakuCount)
	default:
		return cmp.Compare(left.HotScore, right.HotScore)
	}
}

// pageCursor 根据当前排序维度与末条记录生成下一页分页游标。
func pageCursor(f listFilter, item video) pagination.VideoCursor {
	if f.Sort != pagination.Latest {
		return statCursor(f.Sort, f.scope(), item.ID, item.rank)
	}
	stamp := int64(unpublishedTimeNS)
	if f.Mine {
		stamp = item.CreatedAt.UnixNano()
	} else if item.PublishedAt != nil {
		stamp = item.PublishedAt.UnixNano()
	}
	return pagination.VideoCursor{Sort: f.Sort, Scope: f.scope(), ID: item.ID, TimeNS: &stamp}
}

// statCursor 根据统计排序维度与快照值构造统计排序游标。
func statCursor(order, scope string, id int64, stat statistic) pagination.VideoCursor {
	cursor := pagination.VideoCursor{Sort: order, Scope: scope, ID: id}
	switch order {
	case pagination.Play:
		cursor.Count = &stat.PlayCount
	case pagination.Danmaku:
		cursor.Count = &stat.DanmakuCount
	case pagination.Hot:
		cursor.Score = &stat.HotScore
	}
	return cursor
}
