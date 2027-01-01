package like

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"simple_bilibili/backend/internal/infra/rocketmq"
	"simple_bilibili/backend/internal/mq"
	"simple_bilibili/backend/internal/pkg/snowflake"
)

type memoryRepo struct {
	mu          sync.Mutex
	records     map[[3]int64]Record
	stats       map[[2]int64]int64
	statEvents  map[int64]bool
	statQueries atomic.Int64
	listQueries atomic.Int64
}

func newMemoryRepo() *memoryRepo {
	return &memoryRepo{
		records:    make(map[[3]int64]Record),
		stats:      make(map[[2]int64]int64),
		statEvents: make(map[int64]bool),
	}
}

func (r *memoryRepo) InTransaction(ctx context.Context, run func(context.Context) error) error {
	return run(ctx)
}

func (r *memoryRepo) ListRecentByUser(_ context.Context, bizType uint8, userID int64, limit int) ([]Record, error) {
	r.listQueries.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	rows := r.sortedUserRecordsLocked(bizType, userID)
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func (r *memoryRepo) ListPageByUser(_ context.Context, bizType uint8, userID int64, limit, offset int) ([]Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rows := r.sortedUserRecordsLocked(bizType, userID)
	if offset >= len(rows) {
		return nil, nil
	}
	end := min(len(rows), offset+limit)
	return rows[offset:end], nil
}

func (r *memoryRepo) CountByUser(_ context.Context, bizType uint8, userID int64) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for key := range r.records {
		if key[0] == int64(bizType) && key[1] == userID {
			total++
		}
	}
	return total, nil
}

func (r *memoryRepo) ExistsTargets(_ context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make(map[int64]bool, len(targetIDs))
	for _, targetID := range targetIDs {
		if _, ok := r.records[[3]int64{int64(bizType), userID, targetID}]; ok {
			result[targetID] = true
		}
	}
	return result, nil
}

func (r *memoryRepo) BatchInsertRecords(_ context.Context, records []Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, row := range records {
		key := [3]int64{int64(row.BizType), row.UserID, row.TargetID}
		if _, exists := r.records[key]; !exists {
			r.records[key] = row
		}
	}
	return nil
}

func (r *memoryRepo) BatchDeleteRecords(_ context.Context, bizType uint8, keys []RecordKey) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, key := range keys {
		delete(r.records, [3]int64{int64(bizType), key.UserID, key.TargetID})
	}
	return nil
}

func (r *memoryRepo) CountRecordsByTarget(_ context.Context, bizType uint8, targetID int64) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for key := range r.records {
		if key[0] == int64(bizType) && key[2] == targetID {
			total++
		}
	}
	return total, nil
}

func (r *memoryRepo) GetStatCounts(_ context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error) {
	r.statQueries.Add(1)
	time.Sleep(15 * time.Millisecond)
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make(map[int64]int64, len(targetIDs))
	for _, id := range targetIDs {
		if count, ok := r.stats[[2]int64{int64(bizType), id}]; ok {
			result[id] = count
		}
	}
	return result, nil
}

func (r *memoryRepo) InsertStatEvent(_ context.Context, eventID int64, _ uint8, _ int64) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.statEvents[eventID] {
		return false, nil
	}
	r.statEvents[eventID] = true
	return true, nil
}

func (r *memoryRepo) ApplyStatDelta(_ context.Context, bizType uint8, targetID, delta int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := [2]int64{int64(bizType), targetID}
	r.stats[key] = max(r.stats[key]+delta, 0)
	return nil
}

func (r *memoryRepo) SetStatCount(_ context.Context, bizType uint8, targetID, count int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats[[2]int64{int64(bizType), targetID}] = max(count, 0)
	return nil
}

func (r *memoryRepo) sortedUserRecordsLocked(bizType uint8, userID int64) []Record {
	rows := make([]Record, 0)
	for key, row := range r.records {
		if key[0] == int64(bizType) && key[1] == userID {
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].TargetID > rows[j].TargetID
		}
		return rows[i].CreatedAt.After(rows[j].CreatedAt)
	})
	return rows
}

type memoryUserSet struct {
	truncated bool
	items     map[int64]int64
}

type memoryLikeStore struct {
	mu             sync.Mutex
	users          map[[2]int64]*memoryUserSet
	counts         map[[2]int64]int64
	deltas         map[uint8]map[int64]int64
	pendingDeltas  map[uint8]map[int64]int64
	pendingIDs     map[uint8]map[int64]int64
	records        map[uint8]map[string]PendingRecord
	pendingRecords map[uint8]map[string]PendingRecord
}

func newMemoryLikeStore() *memoryLikeStore {
	return &memoryLikeStore{
		users:          make(map[[2]int64]*memoryUserSet),
		counts:         make(map[[2]int64]int64),
		deltas:         make(map[uint8]map[int64]int64),
		pendingDeltas:  make(map[uint8]map[int64]int64),
		pendingIDs:     make(map[uint8]map[int64]int64),
		records:        make(map[uint8]map[string]PendingRecord),
		pendingRecords: make(map[uint8]map[string]PendingRecord),
	}
}

func (s *memoryLikeStore) UserCacheMode(_ context.Context, bizType uint8, userID int64) (bool, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.users[[2]int64{int64(bizType), userID}]
	if !ok {
		return false, false, nil
	}
	return true, set.truncated, nil
}

func (s *memoryLikeStore) FillUserCache(_ context.Context, bizType uint8, userID int64, records []Record, truncated bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make(map[int64]int64, len(records))
	for _, row := range records {
		items[row.TargetID] = max(row.CreatedAt.UnixMilli(), 1)
	}
	s.users[[2]int64{int64(bizType), userID}] = &memoryUserSet{truncated: truncated, items: items}
	return nil
}

func (s *memoryLikeStore) BatchCheckUserCache(_ context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, bool, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.users[[2]int64{int64(bizType), userID}]
	if !ok {
		return nil, false, false, nil
	}
	liked := make(map[int64]bool, len(targetIDs))
	for _, id := range targetIDs {
		if _, exists := set.items[id]; exists {
			liked[id] = true
		}
	}
	return liked, true, set.truncated, nil
}

func (s *memoryLikeStore) ListUserCachePage(_ context.Context, bizType uint8, userID int64, offset, count int64) ([]int64, int64, bool, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.users[[2]int64{int64(bizType), userID}]
	if !ok {
		return nil, 0, false, false, nil
	}
	type pair struct {
		id int64
		ts int64
	}
	all := make([]pair, 0, len(set.items))
	for id, ts := range set.items {
		all = append(all, pair{id: id, ts: ts})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].ts == all[j].ts {
			return all[i].id > all[j].id
		}
		return all[i].ts > all[j].ts
	})
	total := int64(len(all))
	if offset >= total {
		return nil, total, true, set.truncated, nil
	}
	end := min(total, offset+count)
	ids := make([]int64, 0, end-offset)
	for _, item := range all[offset:end] {
		ids = append(ids, item.id)
	}
	return ids, total, true, set.truncated, nil
}

func (s *memoryLikeStore) PendingRecordState(_ context.Context, bizType uint8, userID, targetID int64) (bool, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	field := recordFieldName(userID, targetID)
	if rec, ok := s.records[bizType][field]; ok {
		return rec.Liked, true, nil
	}
	if rec, ok := s.pendingRecords[bizType][field]; ok {
		return rec.Liked, true, nil
	}
	return false, false, nil
}

func (s *memoryLikeStore) ApplyToggle(_ context.Context, bizType uint8, userID, targetID int64, wanted bool, nowMs int64, knownOld int) (toggleCacheStatus, int, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.users[[2]int64{int64(bizType), userID}]
	if !ok {
		return toggleUserCacheMiss, 0, -1, nil
	}
	wasLiked := false
	if _, exists := set.items[targetID]; exists {
		wasLiked = true
	} else if set.truncated {
		if knownOld == -1 {
			return toggleNeedOriginCheck, 0, -1, nil
		}
		wasLiked = knownOld == 1
	}
	countKey := [2]int64{int64(bizType), targetID}
	if wanted == wasLiked {
		if count, exists := s.counts[countKey]; exists {
			return toggleApplied, 0, count, nil
		}
		return toggleApplied, 0, -1, nil
	}
	delta := -1
	if wanted {
		delta = 1
		set.items[targetID] = nowMs
		if len(set.items) > userCacheLimit {
			// 裁剪最旧记录并将哨兵升级为截断态。
			var oldestID int64
			var oldestTS int64 = 1<<63 - 1
			for id, ts := range set.items {
				if ts < oldestTS || (ts == oldestTS && id < oldestID) {
					oldestID, oldestTS = id, ts
				}
			}
			delete(set.items, oldestID)
			set.truncated = true
		}
	} else {
		delete(set.items, targetID)
	}
	liveCount := int64(-1)
	if count, exists := s.counts[countKey]; exists {
		liveCount = max(count+int64(delta), 0)
		s.counts[countKey] = liveCount
	}
	if s.deltas[bizType] == nil {
		s.deltas[bizType] = make(map[int64]int64)
	}
	s.deltas[bizType][targetID] += int64(delta)
	if s.records[bizType] == nil {
		s.records[bizType] = make(map[string]PendingRecord)
	}
	field := recordFieldName(userID, targetID)
	s.records[bizType][field] = PendingRecord{
		Field: field, BizType: bizType, UserID: userID, TargetID: targetID, Liked: wanted, TimestampMs: nowMs,
	}
	return toggleApplied, delta, liveCount, nil
}

func (s *memoryLikeStore) GetCounts(_ context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[int64]int64, len(targetIDs))
	for _, id := range targetIDs {
		if count, ok := s.counts[[2]int64{int64(bizType), id}]; ok {
			result[id] = count
		}
	}
	return result, nil
}

func (s *memoryLikeStore) SetCount(_ context.Context, bizType uint8, targetID, count int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[[2]int64{int64(bizType), targetID}] = max(count, 0)
	return nil
}

func (s *memoryLikeStore) InFlightDelta(_ context.Context, bizType uint8, targetID int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deltas[bizType][targetID] + s.pendingDeltas[bizType][targetID], nil
}

func (s *memoryLikeStore) TakePendingDeltas(_ context.Context, bizType uint8, nextID func() int64) ([]PendingDelta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pendingDeltas[bizType]) == 0 && len(s.deltas[bizType]) > 0 {
		s.pendingDeltas[bizType] = s.deltas[bizType]
		s.deltas[bizType] = nil
	}
	if s.pendingIDs[bizType] == nil {
		s.pendingIDs[bizType] = make(map[int64]int64)
	}
	result := make([]PendingDelta, 0, len(s.pendingDeltas[bizType]))
	for targetID, delta := range s.pendingDeltas[bizType] {
		if delta == 0 {
			delete(s.pendingDeltas[bizType], targetID)
			delete(s.pendingIDs[bizType], targetID)
			continue
		}
		eventID := s.pendingIDs[bizType][targetID]
		if eventID == 0 {
			eventID = nextID()
			s.pendingIDs[bizType][targetID] = eventID
		}
		result = append(result, PendingDelta{EventID: eventID, BizType: bizType, TargetID: targetID, Delta: delta})
	}
	return result, nil
}

func (s *memoryLikeStore) AckPendingDelta(_ context.Context, bizType uint8, targetID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pendingDeltas[bizType], targetID)
	delete(s.pendingIDs[bizType], targetID)
	return nil
}

func (s *memoryLikeStore) TakePendingRecords(_ context.Context, bizType uint8) ([]PendingRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pendingRecords[bizType]) == 0 && len(s.records[bizType]) > 0 {
		s.pendingRecords[bizType] = s.records[bizType]
		s.records[bizType] = nil
	}
	result := make([]PendingRecord, 0, len(s.pendingRecords[bizType]))
	for _, rec := range s.pendingRecords[bizType] {
		result = append(result, rec)
	}
	return result, nil
}

func (s *memoryLikeStore) AckPendingRecords(_ context.Context, bizType uint8, fields []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, field := range fields {
		delete(s.pendingRecords[bizType], field)
	}
	return nil
}

func newTestService(t *testing.T) (*Service, *memoryRepo, *memoryLikeStore) {
	t.Helper()
	ids, err := snowflake.New(1)
	if err != nil {
		t.Fatal(err)
	}
	repo := newMemoryRepo()
	store := newMemoryLikeStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewService(repo, store, nil, ids, logger), repo, store
}

func TestToggleColdCountAndIdempotency(t *testing.T) {
	svc, repo, _ := newTestService(t)
	ctx := t.Context()

	// 假设视频 1001 在数据库已有 100 个历史赞，此时 Redis 计数键尚未预热。
	repo.stats[[2]int64{int64(BizVideo), 1001}] = 100

	res, err := svc.Toggle(ctx, BizVideo, 10, 1001, true)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Liked || res.Delta != 1 || res.LikeCount != 101 {
		t.Fatalf("冷计数首次点赞结果异常: %+v", res)
	}

	// 重复点赞幂等，计数不应继续递增。
	dup, err := svc.Toggle(ctx, BizVideo, 10, 1001, true)
	if err != nil {
		t.Fatal(err)
	}
	if !dup.Liked || dup.Delta != 0 || dup.LikeCount != 101 {
		t.Fatalf("重复点赞未保持幂等: %+v", dup)
	}

	// 取消点赞计数回落至 100，再次取消保持幂等。
	unlike, err := svc.Toggle(ctx, BizVideo, 10, 1001, false)
	if err != nil {
		t.Fatal(err)
	}
	if unlike.Liked || unlike.Delta != -1 || unlike.LikeCount != 100 {
		t.Fatalf("取消点赞结果异常: %+v", unlike)
	}
	unlikeDup, err := svc.Toggle(ctx, BizVideo, 10, 1001, false)
	if err != nil {
		t.Fatal(err)
	}
	if unlikeDup.Delta != 0 || unlikeDup.LikeCount != 100 {
		t.Fatalf("重复取消点赞未保持幂等: %+v", unlikeDup)
	}
}

func TestListLikedTargetsAndTruncatedFallback(t *testing.T) {
	svc, repo, _ := newTestService(t)
	ctx := t.Context()

	// 预置 1005 条历史有效点赞，触发 ZSet 1000 条上限与哨兵截断降级。
	base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 1005; i++ {
		repo.records[[3]int64{int64(BizVideo), 42, int64(i)}] = Record{
			ID:        int64(i),
			BizType:   BizVideo,
			TargetID:  int64(i),
			UserID:    42,
			CreatedAt: base.Add(time.Duration(i) * time.Millisecond),
		}
	}

	// 第 1 页走 ZSet 按最近点赞倒序返回（1005, 1004, 1003）。
	first, err := svc.ListLikedTargets(ctx, BizVideo, 42, 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(first.TargetIDs, []int64{1005, 1004, 1003}) || first.Total != 1005 || !first.HasMore {
		t.Fatalf("首页近期点赞分页异常: %+v", first)
	}

	// 超过 1000 条的深翻页降级查 MySQL，拿到最老的 5 条记录（5..1）。
	deep, err := svc.ListLikedTargets(ctx, BizVideo, 42, 201, 5)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(deep.TargetIDs, []int64{5, 4, 3, 2, 1}) || deep.HasMore {
		t.Fatalf("超上限深翻页降级异常: %+v", deep)
	}

	// 截断用户对第 1005 条（缓存命中）和第 1 条（回源 MySQL）都能准确识别已赞，对未赞目标 9999 返回 false。
	states, err := svc.BatchIsLiked(ctx, BizVideo, 42, []int64{1005, 1, 9999})
	if err != nil {
		t.Fatal(err)
	}
	if !states[1005] || !states[1] || states[9999] {
		t.Fatalf("截断用户批量判赞异常: %+v", states)
	}

	// 对已被截断的历史老赞（target=1）取消点赞，应准确识别老状态并产生 delta=-1。
	res, err := svc.Toggle(ctx, BizVideo, 42, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.Delta != -1 {
		t.Fatalf("截断用户取消老赞 delta=%d，期望 -1", res.Delta)
	}
	// 在落库窗口期内再次取消同一老赞，依靠写缓冲状态保持幂等。
	resDup, err := svc.Toggle(ctx, BizVideo, 42, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if resDup.Delta != 0 {
		t.Fatalf("截断用户重复取消老赞 delta=%d，期望 0", resDup.Delta)
	}
}

func TestCountSingleflightMergesHotOrigin(t *testing.T) {
	svc, repo, _ := newTestService(t)
	ctx := t.Context()
	repo.stats[[2]int64{int64(BizVideo), 888}] = 5000

	const workers = 30
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			count, err := svc.Count(ctx, BizVideo, 888)
			if err != nil {
				errs <- err
				return
			}
			if count != 5000 {
				errs <- context.DeadlineExceeded
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("并发读热点计数失败: %v", err)
	}
	if queries := repo.statQueries.Load(); queries != 1 {
		t.Fatalf("热点计数回源次数为 %d，期望 singleflight 合并为 1 次", queries)
	}
}

func TestConsumersIdempotentCountAndBatchRecords(t *testing.T) {
	svc, repo, _ := newTestService(t)
	ctx := t.Context()

	var commentDeltaSum int64
	var persistedCount int
	svc.SetHooks(DownstreamHooks{
		ApplyCommentDeltas: func(_ context.Context, deltas map[int64]int64) error {
			commentDeltaSum += deltas[2001]
			return nil
		},
		OnRecordsPersisted: func(_ context.Context, inserted []mq.LikeRecordChange) error {
			persistedCount += len(inserted)
			return nil
		},
	})

	// 1. 同一批评论点赞计数事件重复投递两次，like_stat 与下游评论增量均只能累加一次。
	payload, err := json.Marshal(mq.LikeCountDeltaEvent{
		EventID:  90001,
		BizType:  BizComment,
		TargetID: 2001,
		Delta:    7,
	})
	if err != nil {
		t.Fatal(err)
	}
	batch := []rocketmq.Message{{MsgID: "m1", Body: payload}}
	if err := svc.consumeCountBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := svc.consumeCountBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if got := repo.stats[[2]int64{int64(BizComment), 2001}]; got != 7 {
		t.Fatalf("重复消费后 like_stat=%d，期望 7", got)
	}
	if commentDeltaSum != 7 {
		t.Fatalf("重复消费后评论增量=%d，期望 7", commentDeltaSum)
	}

	// 2. 关系消费者按到达顺序折叠同一用户的点赞/取消，只保留有效点赞并删除取消点赞。
	makeMsg := func(change mq.LikeRecordChange) rocketmq.Message {
		raw, err := json.Marshal(change)
		if err != nil {
			t.Fatal(err)
		}
		return rocketmq.Message{Body: raw}
	}
	recordBatch := []rocketmq.Message{
		makeMsg(mq.LikeRecordChange{EventID: 1, BizType: BizVideo, UserID: 10, TargetID: 500, Liked: true, TimestampMs: 1000}),
		makeMsg(mq.LikeRecordChange{EventID: 2, BizType: BizVideo, UserID: 11, TargetID: 500, Liked: true, TimestampMs: 1001}),
		makeMsg(mq.LikeRecordChange{EventID: 3, BizType: BizVideo, UserID: 10, TargetID: 500, Liked: false, TimestampMs: 1002}),
	}
	if err := svc.consumeRecordBatch(ctx, recordBatch); err != nil {
		t.Fatal(err)
	}
	exists, err := repo.ExistsTargets(ctx, BizVideo, 10, []int64{500})
	if err != nil || exists[500] {
		t.Fatalf("用户 10 取消点赞后不应保留记录: exists=%v err=%v", exists, err)
	}
	exists11, err := repo.ExistsTargets(ctx, BizVideo, 11, []int64{500})
	if err != nil || !exists11[500] {
		t.Fatalf("用户 11 的有效点赞记录缺失: exists=%v err=%v", exists11, err)
	}
	if persistedCount != 1 {
		t.Fatalf("折叠后应只触发 1 次新增点赞通知，实际 %d", persistedCount)
	}

	// 3. 对账校准以 like_record 有效记录数为真源修正 like_stat。
	repo.stats[[2]int64{int64(BizVideo), 500}] = 99
	reconciled, err := svc.ReconcileCount(ctx, BizVideo, 500)
	if err != nil {
		t.Fatal(err)
	}
	if reconciled != 1 || repo.stats[[2]int64{int64(BizVideo), 500}] != 1 {
		t.Fatalf("对账校准结果异常: reconciled=%d stat=%d", reconciled, repo.stats[[2]int64{int64(BizVideo), 500}])
	}
}
