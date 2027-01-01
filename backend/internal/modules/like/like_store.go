package like

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// userCacheLimit 是单个用户在单个业务下 Redis ZSet 最多缓存的近期点赞条数。
	userCacheLimit = 1000
	// sentinelFull 标记该用户该业务的有效点赞已全量加载至 ZSet（含 0 条空用户）。
	sentinelFull = "-1"
	// sentinelTruncated 标记该用户该业务的有效点赞超过上限，ZSet 仅缓存最近 1000 条。
	sentinelTruncated = "-2"

	// userCacheBaseTTL 是用户点赞集合 ZSet 的基础过期时长。
	userCacheBaseTTL = 24 * time.Hour
	// countCacheBaseTTL 是目标点赞总数 String 的基础过期时长。
	countCacheBaseTTL = time.Hour
	// cacheTTLJitterSec 是为防雪崩叠加的最大随机抖动秒数。
	cacheTTLJitterSec = 600
)

// toggleCacheStatus 描述 Lua 点赞切换脚本的执行结果状态码。
type toggleCacheStatus int

const (
	// toggleApplied 表示点赞状态成功切换或幂等命中。
	toggleApplied toggleCacheStatus = 0
	// toggleUserCacheMiss 表示用户点赞集合未加载，需要回源 MySQL 后重试。
	toggleUserCacheMiss toggleCacheStatus = -1
	// toggleNeedOriginCheck 表示截断用户且目标不在 ZSet 中，需要先核实历史状态再重试。
	toggleNeedOriginCheck toggleCacheStatus = -2
)

// LikeStore 定义点赞模块专属复杂 Redis 数据结构（ZSet 状态集合、计数缓存与双缓冲聚合）操作接口。
type LikeStore interface {
	// UserCacheMode 检查用户点赞集合是否已加载以及是否截断（loaded=false 表示未加载）。
	UserCacheMode(ctx context.Context, bizType uint8, userID int64) (loaded bool, truncated bool, err error)
	// FillUserCache 将回源查到的近期点赞记录与对应哨兵写入用户 ZSet 缓存。
	FillUserCache(ctx context.Context, bizType uint8, userID int64, records []Record, truncated bool) error
	// BatchCheckUserCache 批量检查一组目标是否在用户点赞 ZSet 中，并返回缓存加载状态与截断标记。
	BatchCheckUserCache(ctx context.Context, bizType uint8, userID int64, targetIDs []int64) (liked map[int64]bool, loaded bool, truncated bool, err error)
	// ListUserCachePage 从用户点赞 ZSet 按点赞时间倒序读取指定偏移与数量的目标 ID，并返还集合内真实条数与截断标记。
	ListUserCachePage(ctx context.Context, bizType uint8, userID int64, offset, count int64) (targetIDs []int64, cachedTotal int64, loaded bool, truncated bool, err error)
	// PendingRecordState 查询单个 (user_id, target_id) 在写缓冲或待发送批次中是否存在未落库的状态覆盖。
	PendingRecordState(ctx context.Context, bizType uint8, userID, targetID int64) (liked bool, found bool, err error)
	// ApplyToggle 原子执行用户点赞状态切换、实时计数更新以及计数与关系聚合缓冲写入。
	ApplyToggle(ctx context.Context, bizType uint8, userID, targetID int64, wanted bool, nowMs int64, knownOld int) (status toggleCacheStatus, delta int, liveCount int64, err error)
	// GetCounts 批量读取目标实时点赞数缓存，未命中的 ID 不在返回 map 中。
	GetCounts(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error)
	// SetCount 写入单个目标的实时点赞数缓存并附加随机 TTL 抖动。
	SetCount(ctx context.Context, bizType uint8, targetID, count int64) error
	// InFlightDelta 读取目标在当前计数缓冲与待发送批次中尚未落库的在途净增量。
	InFlightDelta(ctx context.Context, bizType uint8, targetID int64) (int64, error)
	// TakePendingDeltas 原子切换计数缓冲为待发送批次，并读取全部待投递净增量（保留固化事件 ID）。
	TakePendingDeltas(ctx context.Context, bizType uint8, nextID func() int64) ([]PendingDelta, error)
	// AckPendingDelta 删除已成功投递至 RocketMQ 的单条计数待发送记录及其固化事件 ID。
	AckPendingDelta(ctx context.Context, bizType uint8, targetID int64) error
	// TakePendingRecords 原子切换关系缓冲为待发送批次，并读取全部待投递的关系变更。
	TakePendingRecords(ctx context.Context, bizType uint8) ([]PendingRecord, error)
	// AckPendingRecords 批量删除已成功投递至 RocketMQ 的关系待发送字段。
	AckPendingRecords(ctx context.Context, bizType uint8, fields []string) error
}

type redisLikeStore struct {
	// redis 是底层 Redis 客户端。
	redis *redis.Client
}

var _ LikeStore = (*redisLikeStore)(nil)

// NewLikeStore 创建基于 Redis 的点赞状态缓存与聚合缓冲存储实现。
func NewLikeStore(client *redis.Client) LikeStore {
	return &redisLikeStore{redis: client}
}

// toggleLikeScript 在单次 Lua 调用中原子完成老状态判重、ZSet 更新、实时计数更新以及双聚合缓冲写入。
var toggleLikeScript = redis.NewScript(`
local userKey = KEYS[1]
local countKey = KEYS[2]
local deltaKey = KEYS[3]
local recordKey = KEYS[4]

local targetID = ARGV[1]
local wanted = tonumber(ARGV[2])
local nowMs = tonumber(ARGV[3])
local recordField = ARGV[4]
local ttlSec = tonumber(ARGV[5])
local knownOld = tonumber(ARGV[6])
local limit = tonumber(ARGV[7])

local hasFull = redis.call('ZSCORE', userKey, '-1')
local hasTrunc = redis.call('ZSCORE', userKey, '-2')
if not hasFull and not hasTrunc then
	return {-1, 0, -1}
end

local wasLiked = 0
local existing = redis.call('ZSCORE', userKey, targetID)
if existing then
	wasLiked = 1
elseif hasTrunc then
	if knownOld == -1 then
		return {-2, 0, -1}
	end
	wasLiked = knownOld
end

if wanted == wasLiked then
	redis.call('EXPIRE', userKey, ttlSec)
	local currentCount = -1
	if redis.call('EXISTS', countKey) == 1 then
		currentCount = tonumber(redis.call('GET', countKey) or 0)
	end
	return {0, 0, currentCount}
end

local delta = -1
if wanted == 1 then
	delta = 1
	redis.call('ZADD', userKey, nowMs, targetID)
	local card = redis.call('ZCARD', userKey)
	if card > limit + 1 then
		-- rank 0 为 score=0 的哨兵成员，裁剪从 rank 1 开始移除最旧的真实点赞。
		redis.call('ZREMRANGEBYRANK', userKey, 1, card - limit - 1)
		if hasFull then
			redis.call('ZREM', userKey, '-1')
			redis.call('ZADD', userKey, 0, '-2')
		end
	end
else
	redis.call('ZREM', userKey, targetID)
end
redis.call('EXPIRE', userKey, ttlSec)

local liveCount = -1
if redis.call('EXISTS', countKey) == 1 then
	liveCount = redis.call('INCRBY', countKey, delta)
	if liveCount < 0 then
		redis.call('SET', countKey, 0, 'KEEPTTL')
		liveCount = 0
	end
end

redis.call('HINCRBY', deltaKey, targetID, delta)
redis.call('HSET', recordKey, recordField, ARGV[2] .. ':' .. ARGV[3])

return {0, delta, liveCount}
`)

// renameBufferScript 仅当待发送批次为空且当前缓冲存在时原子切换，避免覆盖尚未投递完成的旧批次。
var renameBufferScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 0 and redis.call('EXISTS', KEYS[1]) == 1 then
	redis.call('RENAME', KEYS[1], KEYS[2])
end
return 0
`)

// ensurePendingIDScript 为待发送计数项固化幂等事件 ID，已存在则沿用旧 ID 保证崩溃重试幂等。
var ensurePendingIDScript = redis.NewScript(`
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
	return existing
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return ARGV[2]
`)

// userLikesKey 构造用户点赞集合 ZSet 的 Redis 键名。
func userLikesKey(bizType uint8, userID int64) string {
	return fmt.Sprintf("like:user:%d:%d", bizType, userID)
}

// targetCountKey 构造目标实时总点赞数 String 的 Redis 键名。
func targetCountKey(bizType uint8, targetID int64) string {
	return fmt.Sprintf("like:count:%d:%d", bizType, targetID)
}

// deltaBufferKeys 构造同一 Hash Tag 下的计数缓冲、待发送批次与固化事件 ID 键名。
func deltaBufferKeys(bizType uint8) (buffer, pending, pendingIDs string) {
	prefix := fmt.Sprintf("like:{agg:%d}", bizType)
	return prefix + ":delta", prefix + ":delta:pending", prefix + ":delta:pending_ids"
}

// recordBufferKeys 构造同一 Hash Tag 下的关系变更缓冲与待发送批次键名。
func recordBufferKeys(bizType uint8) (buffer, pending string) {
	prefix := fmt.Sprintf("like:{agg:%d}", bizType)
	return prefix + ":records", prefix + ":records:pending"
}

// recordFieldName 构造关系变更缓冲中的 Hash 字段名。
func recordFieldName(userID, targetID int64) string {
	return strconv.FormatInt(userID, 10) + ":" + strconv.FormatInt(targetID, 10)
}

// jitterTTL 返回叠加随机抖动后的过期时间，避免大批量缓存同时失效。
func jitterTTL(base time.Duration) time.Duration {
	return base + time.Duration(rand.IntN(cacheTTLJitterSec))*time.Second
}

// UserCacheMode 检查用户点赞集合是否已加载以及是否截断（loaded=false 表示未加载）。
func (s *redisLikeStore) UserCacheMode(ctx context.Context, bizType uint8, userID int64) (bool, bool, error) {
	key := userLikesKey(bizType, userID)
	pipe := s.redis.Pipeline()
	fullCmd := pipe.ZScore(ctx, key, sentinelFull)
	truncCmd := pipe.ZScore(ctx, key, sentinelTruncated)
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return false, false, err
	}
	if truncCmd.Err() == nil {
		return true, true, nil
	}
	if fullCmd.Err() == nil {
		return true, false, nil
	}
	return false, false, nil
}

// FillUserCache 将回源查到的近期点赞记录与对应哨兵写入用户 ZSet 缓存。
func (s *redisLikeStore) FillUserCache(ctx context.Context, bizType uint8, userID int64, records []Record, truncated bool) error {
	key := userLikesKey(bizType, userID)
	members := make([]redis.Z, 0, len(records)+1)
	sentinel := sentinelFull
	removeSentinel := sentinelTruncated
	if truncated {
		sentinel = sentinelTruncated
		removeSentinel = sentinelFull
	}
	members = append(members, redis.Z{Score: 0, Member: sentinel})
	for _, row := range records {
		score := float64(max(row.CreatedAt.UnixMilli(), 1))
		members = append(members, redis.Z{Score: score, Member: strconv.FormatInt(row.TargetID, 10)})
	}
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.ZRem(ctx, key, removeSentinel)
		pipe.ZAdd(ctx, key, members...)
		pipe.Expire(ctx, key, jitterTTL(userCacheBaseTTL))
		return nil
	})
	return err
}

// BatchCheckUserCache 批量检查一组目标是否在用户点赞 ZSet 中，并返回缓存加载状态与截断标记。
func (s *redisLikeStore) BatchCheckUserCache(ctx context.Context, bizType uint8, userID int64, targetIDs []int64) (map[int64]bool, bool, bool, error) {
	key := userLikesKey(bizType, userID)
	pipe := s.redis.Pipeline()
	fullCmd := pipe.ZScore(ctx, key, sentinelFull)
	truncCmd := pipe.ZScore(ctx, key, sentinelTruncated)
	cmds := make([]*redis.FloatCmd, len(targetIDs))
	for i, id := range targetIDs {
		cmds[i] = pipe.ZScore(ctx, key, strconv.FormatInt(id, 10))
	}
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, false, false, err
	}
	truncated := truncCmd.Err() == nil
	loaded := truncated || fullCmd.Err() == nil
	if !loaded {
		return nil, false, false, nil
	}
	liked := make(map[int64]bool, len(targetIDs))
	for i, id := range targetIDs {
		if cmds[i].Err() == nil {
			liked[id] = true
		}
	}
	return liked, true, truncated, nil
}

// ListUserCachePage 从用户点赞 ZSet 按点赞时间倒序读取指定偏移与数量的目标 ID，并返还集合内真实条数与截断标记。
func (s *redisLikeStore) ListUserCachePage(ctx context.Context, bizType uint8, userID int64, offset, count int64) ([]int64, int64, bool, bool, error) {
	key := userLikesKey(bizType, userID)
	pipe := s.redis.Pipeline()
	fullCmd := pipe.ZScore(ctx, key, sentinelFull)
	truncCmd := pipe.ZScore(ctx, key, sentinelTruncated)
	countCmd := pipe.ZCount(ctx, key, "(0", "+inf")
	rangeCmd := pipe.ZRevRangeByScore(ctx, key, &redis.ZRangeBy{
		Min:    "(0",
		Max:    "+inf",
		Offset: offset,
		Count:  count,
	})
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, 0, false, false, err
	}
	truncated := truncCmd.Err() == nil
	loaded := truncated || fullCmd.Err() == nil
	if !loaded {
		return nil, 0, false, false, nil
	}
	raw, err := rangeCmd.Result()
	if err != nil {
		return nil, 0, true, truncated, err
	}
	ids := make([]int64, 0, len(raw))
	for _, value := range raw {
		id, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, 0, true, truncated, fmt.Errorf("解析用户点赞缓存目标 ID %q: %w", value, err)
		}
		ids = append(ids, id)
	}
	return ids, countCmd.Val(), true, truncated, nil
}

// PendingRecordState 查询单个 (user_id, target_id) 在写缓冲或待发送批次中是否存在未落库的状态覆盖。
func (s *redisLikeStore) PendingRecordState(ctx context.Context, bizType uint8, userID, targetID int64) (bool, bool, error) {
	bufKey, pendingKey := recordBufferKeys(bizType)
	field := recordFieldName(userID, targetID)
	pipe := s.redis.Pipeline()
	bufCmd := pipe.HGet(ctx, bufKey, field)
	pendingCmd := pipe.HGet(ctx, pendingKey, field)
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return false, false, err
	}
	if val, err := bufCmd.Result(); err == nil {
		liked, _, parseErr := parseRecordValue(val)
		return liked, parseErr == nil, parseErr
	}
	if val, err := pendingCmd.Result(); err == nil {
		liked, _, parseErr := parseRecordValue(val)
		return liked, parseErr == nil, parseErr
	}
	return false, false, nil
}

// ApplyToggle 原子执行用户点赞状态切换、实时计数更新以及计数与关系聚合缓冲写入。
func (s *redisLikeStore) ApplyToggle(ctx context.Context, bizType uint8, userID, targetID int64, wanted bool, nowMs int64, knownOld int) (toggleCacheStatus, int, int64, error) {
	deltaKey, _, _ := deltaBufferKeys(bizType)
	recordKey, _ := recordBufferKeys(bizType)
	wantedFlag := "0"
	if wanted {
		wantedFlag = "1"
	}
	ttlSec := int64(jitterTTL(userCacheBaseTTL).Seconds())
	values, err := toggleLikeScript.Run(ctx, s.redis,
		[]string{userLikesKey(bizType, userID), targetCountKey(bizType, targetID), deltaKey, recordKey},
		strconv.FormatInt(targetID, 10),
		wantedFlag,
		strconv.FormatInt(nowMs, 10),
		recordFieldName(userID, targetID),
		strconv.FormatInt(ttlSec, 10),
		strconv.Itoa(knownOld),
		strconv.Itoa(userCacheLimit),
	).Int64Slice()
	if err != nil {
		return 0, 0, 0, err
	}
	if len(values) != 3 {
		return 0, 0, 0, fmt.Errorf("点赞 Lua 返回值数量异常: %v", values)
	}
	return toggleCacheStatus(values[0]), int(values[1]), values[2], nil
}

// GetCounts 批量读取目标实时点赞数缓存，未命中的 ID 不在返回 map 中。
func (s *redisLikeStore) GetCounts(ctx context.Context, bizType uint8, targetIDs []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	keys := make([]string, len(targetIDs))
	for i, id := range targetIDs {
		keys[i] = targetCountKey(bizType, id)
	}
	values, err := s.redis.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	for i, value := range values {
		raw, ok := value.(string)
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue
		}
		result[targetIDs[i]] = max(n, 0)
	}
	return result, nil
}

// SetCount 写入单个目标的实时点赞数缓存并附加随机 TTL 抖动。
func (s *redisLikeStore) SetCount(ctx context.Context, bizType uint8, targetID, count int64) error {
	return s.redis.Set(ctx, targetCountKey(bizType, targetID), max(count, 0), jitterTTL(countCacheBaseTTL)).Err()
}

// InFlightDelta 读取目标在当前计数缓冲与待发送批次中尚未落库的在途净增量。
func (s *redisLikeStore) InFlightDelta(ctx context.Context, bizType uint8, targetID int64) (int64, error) {
	bufKey, pendingKey, _ := deltaBufferKeys(bizType)
	field := strconv.FormatInt(targetID, 10)
	pipe := s.redis.Pipeline()
	bufCmd := pipe.HGet(ctx, bufKey, field)
	pendingCmd := pipe.HGet(ctx, pendingKey, field)
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, err
	}
	var total int64
	if raw, err := bufCmd.Result(); err == nil {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			total += n
		}
	}
	if raw, err := pendingCmd.Result(); err == nil {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			total += n
		}
	}
	return total, nil
}

// TakePendingDeltas 原子切换计数缓冲为待发送批次，并读取全部待投递净增量（保留固化事件 ID）。
func (s *redisLikeStore) TakePendingDeltas(ctx context.Context, bizType uint8, nextID func() int64) ([]PendingDelta, error) {
	bufKey, pendingKey, pendingIDsKey := deltaBufferKeys(bizType)
	if err := renameBufferScript.Run(ctx, s.redis, []string{bufKey, pendingKey}).Err(); err != nil {
		return nil, err
	}
	entries, err := s.redis.HGetAll(ctx, pendingKey).Result()
	if err != nil {
		return nil, err
	}
	result := make([]PendingDelta, 0, len(entries))
	for field, rawDelta := range entries {
		targetID, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("解析待刷盘点赞计数目标 ID %q: %w", field, err)
		}
		delta, err := strconv.ParseInt(rawDelta, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("解析待刷盘点赞计数增量 %q: %w", rawDelta, err)
		}
		if delta == 0 {
			if err := s.AckPendingDelta(ctx, bizType, targetID); err != nil {
				return nil, err
			}
			continue
		}
		candidateID := strconv.FormatInt(nextID(), 10)
		rawEventID, err := ensurePendingIDScript.Run(ctx, s.redis, []string{pendingIDsKey}, field, candidateID).Text()
		if err != nil {
			return nil, err
		}
		eventID, err := strconv.ParseInt(rawEventID, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("解析固化点赞事件 ID %q: %w", rawEventID, err)
		}
		result = append(result, PendingDelta{
			EventID:  eventID,
			BizType:  bizType,
			TargetID: targetID,
			Delta:    delta,
		})
	}
	return result, nil
}

// AckPendingDelta 删除已成功投递至 RocketMQ 的单条计数待发送记录及其固化事件 ID。
func (s *redisLikeStore) AckPendingDelta(ctx context.Context, bizType uint8, targetID int64) error {
	_, pendingKey, pendingIDsKey := deltaBufferKeys(bizType)
	field := strconv.FormatInt(targetID, 10)
	_, err := s.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HDel(ctx, pendingKey, field)
		pipe.HDel(ctx, pendingIDsKey, field)
		return nil
	})
	return err
}

// TakePendingRecords 原子切换关系缓冲为待发送批次，并读取全部待投递的关系变更。
func (s *redisLikeStore) TakePendingRecords(ctx context.Context, bizType uint8) ([]PendingRecord, error) {
	bufKey, pendingKey := recordBufferKeys(bizType)
	if err := renameBufferScript.Run(ctx, s.redis, []string{bufKey, pendingKey}).Err(); err != nil {
		return nil, err
	}
	entries, err := s.redis.HGetAll(ctx, pendingKey).Result()
	if err != nil {
		return nil, err
	}
	result := make([]PendingRecord, 0, len(entries))
	for field, value := range entries {
		userID, targetID, err := parseRecordField(field)
		if err != nil {
			return nil, err
		}
		liked, tsMs, err := parseRecordValue(value)
		if err != nil {
			return nil, err
		}
		result = append(result, PendingRecord{
			Field:       field,
			BizType:     bizType,
			UserID:      userID,
			TargetID:    targetID,
			Liked:       liked,
			TimestampMs: tsMs,
		})
	}
	return result, nil
}

// AckPendingRecords 批量删除已成功投递至 RocketMQ 的关系待发送字段。
func (s *redisLikeStore) AckPendingRecords(ctx context.Context, bizType uint8, fields []string) error {
	if len(fields) == 0 {
		return nil
	}
	_, pendingKey := recordBufferKeys(bizType)
	return s.redis.HDel(ctx, pendingKey, fields...).Err()
}

// parseRecordField 解析 "{uid}:{target_id}" 格式的关系缓冲字段名。
func parseRecordField(field string) (int64, int64, error) {
	parts := strings.Split(field, ":")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("点赞关系缓冲字段格式无效: %q", field)
	}
	userID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("解析点赞关系缓冲用户 ID %q: %w", parts[0], err)
	}
	targetID, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("解析点赞关系缓冲目标 ID %q: %w", parts[1], err)
	}
	return userID, targetID, nil
}

// parseRecordValue 解析 "{0|1}:{unix_ms}" 格式的关系缓冲值。
func parseRecordValue(value string) (bool, int64, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 2 {
		return false, 0, fmt.Errorf("点赞关系缓冲值格式无效: %q", value)
	}
	tsMs, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return false, 0, fmt.Errorf("解析点赞关系缓冲时间戳 %q: %w", parts[1], err)
	}
	return parts[0] == "1", tsMs, nil
}
