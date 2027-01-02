package interaction

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"simple_bilibili/backend/internal/infra/mq"
)

// HistoryStore 定义用户观看热进度 Hash 与微秒级删除截止标记的专属 Redis 存储接口。
type HistoryStore interface {
	// SaveHotProgress 校验删除截止时间并以更新的观看进度覆盖写入热缓存，返回是否接受写入。
	SaveHotProgress(ctx context.Context, row mq.WatchHistoryEvent) (bool, error)
	// Cutoffs 读取指定用户的全部视频或单视频删除截止微秒时间戳映射。
	Cutoffs(ctx context.Context, userID int64) (map[string]int64, error)
	// HotRows 读取用户热缓存中的全部或单视频观看进度记录。
	HotRows(ctx context.Context, userID, videoID int64) ([]mq.WatchHistoryEvent, error)
	// MarkHistoryCutoff 原子推进删除截止时间并清理热缓存中早于截止时间的旧进度。
	MarkHistoryCutoff(ctx context.Context, userID, videoID int64, cutoff time.Time) error
}

type redisHistoryStore struct {
	redis *redis.Client // 底层 Redis 客户端
}

var _ HistoryStore = (*redisHistoryStore)(nil)

// NewHistoryStore 创建基于 Redis Hash 与 Lua 的观看历史热缓存存储实现。
func NewHistoryStore(client *redis.Client) HistoryStore {
	return &redisHistoryStore{redis: client}
}

type hotHistory struct {
	mq.WatchHistoryEvent
	Micros int64 `json:"watched_at_us"` // 精确到微秒的观看时间戳，供 Lua 脚本比较新旧
}

var storeProgressScript = redis.NewScript(`
local clock=tonumber(ARGV[2])
local all=tonumber(redis.call('HGET',KEYS[2],'all') or 0)
local one=tonumber(redis.call('HGET',KEYS[2],ARGV[1]) or 0)
if clock <= math.max(all,one) then return 0 end
local previous=redis.call('HGET',KEYS[1],ARGV[1])
if previous then
	local row=cjson.decode(previous)
	local newID=ARGV[4]
	local oldID=row.id
	if row.watched_at_us > clock or (row.watched_at_us == clock and (#oldID > #newID or (#oldID == #newID and oldID >= newID))) then return 1 end
end
redis.call('HSET',KEYS[1],ARGV[1],ARGV[3])
redis.call('EXPIRE',KEYS[1],86400)
return 1
`)

var deleteProgressScript = redis.NewScript(`
local field=ARGV[1]
local cutoff=tonumber(ARGV[2])
local previous=tonumber(redis.call('HGET',KEYS[2],field) or 0)
if cutoff > previous then redis.call('HSET',KEYS[2],field,ARGV[2]) end
if field == 'all' then
	local entries=redis.call('HGETALL',KEYS[1])
	for i=1,#entries,2 do
		if cjson.decode(entries[i+1]).watched_at_us <= cutoff then redis.call('HDEL',KEYS[1],entries[i]) end
	end
else
	local entry=redis.call('HGET',KEYS[1],field)
	if entry and cjson.decode(entry).watched_at_us <= cutoff then redis.call('HDEL',KEYS[1],field) end
end
return 0
`)

// historyKeys 构造同一 Hash Tag 下用户观看热进度与删除截止标记的 Redis 键名。
func historyKeys(userID int64) (hotKey, deletedKey string) {
	prefix := fmt.Sprintf("watch:{%d}", userID)
	return prefix + ":hot", prefix + ":deleted"
}

// SaveHotProgress 校验删除截止时间并以更新的观看进度覆盖写入热缓存，返回是否接受写入。
func (s *redisHistoryStore) SaveHotProgress(ctx context.Context, row mq.WatchHistoryEvent) (bool, error) {
	hot, deletes := historyKeys(row.UserID)
	payload, err := json.Marshal(hotHistory{WatchHistoryEvent: row, Micros: row.WatchedAt.UnixMicro()})
	if err != nil {
		return false, err
	}
	result, err := storeProgressScript.Run(ctx, s.redis, []string{hot, deletes}, row.VideoID, row.WatchedAt.UnixMicro(), string(payload), row.ID).Int()
	return result == 1, err
}

// Cutoffs 读取指定用户的全部视频或单视频删除截止微秒时间戳映射。
func (s *redisHistoryStore) Cutoffs(ctx context.Context, userID int64) (map[string]int64, error) {
	_, key := historyKeys(userID)
	values, err := s.redis.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	result := make(map[string]int64, len(values))
	for field, value := range values {
		stamp, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return nil, err
		}
		result[field] = stamp
	}
	return result, nil
}

// HotRows 读取用户热缓存中的全部或单视频观看进度记录。
func (s *redisHistoryStore) HotRows(ctx context.Context, userID, videoID int64) ([]mq.WatchHistoryEvent, error) {
	key, _ := historyKeys(userID)
	var entries []string
	if videoID == 0 {
		var err error
		entries, err = s.redis.HVals(ctx, key).Result()
		if err != nil {
			return nil, err
		}
	} else {
		data, err := s.redis.HGet(ctx, key, strconv.FormatInt(videoID, 10)).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		if err == nil {
			entries = []string{data}
		}
	}
	rows := make([]mq.WatchHistoryEvent, 0, len(entries))
	for _, value := range entries {
		var row hotHistory
		if err := json.Unmarshal([]byte(value), &row); err != nil {
			return nil, fmt.Errorf("读取观看历史热缓存: %w", err)
		}
		rows = append(rows, row.WatchHistoryEvent)
	}
	return rows, nil
}

// MarkHistoryCutoff 原子推进删除截止时间并清理热缓存中早于截止时间的旧进度。
func (s *redisHistoryStore) MarkHistoryCutoff(ctx context.Context, userID, videoID int64, cutoff time.Time) error {
	field := "all"
	if videoID != 0 {
		field = strconv.FormatInt(videoID, 10)
	}
	hot, deletes := historyKeys(userID)
	return deleteProgressScript.Run(ctx, s.redis, []string{hot, deletes}, field, cutoff.UnixMicro()).Err()
}
