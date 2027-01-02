package video

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// v1 的位图参数、哈希方式和头部布局一同版本化。两个键在同一 Redis 槽。
// 96M 位、7 个探测点，预计一千万个不同编号时误判率约 1%。
const (
	bloomLive   = "video:{bv-bloom}:v1:live"
	bloomNext   = "video:{bv-bloom}:v1:next"
	bloomBits   = 96_000_000
	bloomHeader = 40 + 16 // Redis run_id + 构建令牌
	bloomBytes  = bloomHeader + bloomBits/8
	bloomProbes = 7
	// 登记到 INSERT 的最长间隔。重建仅在开启双写时等一次，不影响读请求。
	registrationWindow = 2 * time.Second
)

var bloomKeys = []string{bloomLive, bloomNext}

// BloomStore 定义视频 BV 编号防穿透布隆过滤器的 Redis 位图存储接口。
type BloomStore interface {
	// DefinitelyMissing 仅在位图完整且确认编号绝对不存在时返回 true。
	DefinitelyMissing(ctx context.Context, code string) bool
	// RegisterCode 向生效版和构建中的位图同时登记视频 BV 编号。
	RegisterCode(ctx context.Context, code string) error
	// RunOp 执行同槽布隆位图 Lua 脚本命令并返回整型状态码。
	RunOp(ctx context.Context, args ...any) (int, error)
	// RunOwned 执行需要持有有效构建租约的位图写入或发布命令。
	RunOwned(ctx context.Context, args ...any) error
}

var _ BloomStore = (*redisBloomStore)(nil)

// redisBloomStore 是基于 Redis Bitmap + Lua 脚本的布隆过滤器实现。
type redisBloomStore struct {
	client *redis.Client // Redis 客户端连接
}

// NewBloomStore 创建基于 Redis 的视频编号布隆过滤器存储实例。
func NewBloomStore(client *redis.Client) BloomStore {
	return &redisBloomStore{client: client}
}

// bloomPositions 根据区分大小写的 BV 编号计算 7 个互不重复的位偏移位置。
func bloomPositions(dst []any, code string) []any {
	sum := sha256.Sum256([]byte(code))
	a := binary.BigEndian.Uint64(sum[:8]) % bloomBits
	step := binary.BigEndian.Uint64(sum[8:16]) % bloomBits
	// 96,000,000 仅含质因子 2、3、5，互质步长保证探测点不重复。
	for step%2 == 0 || step%3 == 0 || step%5 == 0 {
		step++
	}
	for i := 0; i < bloomProbes; i++ {
		dst = append(dst, bloomHeader*8+a)
		a = (a + step) % bloomBits
	}
	return dst
}

// 就绪标记与数据同键，避免位图被淘汰后把空位图当成完整索引。
// 重启后即使恢复了较旧的 RDB，也必须重新构建才能用于拒绝请求。
var bloomScript = redis.NewScript(`
local live, nextKey = KEYS[1], KEYS[2]
local op, size = ARGV[1], tonumber(ARGV[2])
local function valid(key)
 return redis.call('STRLEN',key) == size
end
local function current(key)
 if not valid(key) then return false end
 local run = string.match(redis.call('INFO','server'),'run_id:(%w+)')
 return run and redis.call('GETRANGE',key,0,39) == run
end
local function add(key, start)
 for i=start,#ARGV do redis.call('SETBIT',key,ARGV[i],1) end
end
if op == 'check' then
 if not current(live) then return -1 end
 for i=3,#ARGV do
  if redis.call('GETBIT',live,ARGV[i]) == 0 then return 0 end
 end
 return 1
elseif op == 'register' then
 -- 不重建缺失的键。首次构建之前提交的记录由锁定扫描读入。
 if valid(live) then add(live,3) end
 if valid(nextKey) then add(nextKey,3) end
 return 1
elseif op == 'begin' or op == 'rebuild' then
 if op == 'begin' and current(live) then return 0 end
 local run = string.match(redis.call('INFO','server'),'run_id:(%w+)')
 if not run or #run ~= 40 then return redis.error_reply('missing Redis run_id') end
 if not redis.call('SET',nextKey,run..ARGV[3],'NX','EX',120) then return 0 end
 redis.call('SETBIT',nextKey,size*8-1,0)
 return 1
end
if redis.call('GETRANGE',nextKey,40,55) ~= ARGV[3] then return 0 end
if op == 'abort' then return redis.call('DEL',nextKey) end
if not current(nextKey) then return 0 end
if op == 'batch' then
 add(nextKey,4)
 return redis.call('EXPIRE',nextKey,120)
elseif op == 'publish' then
 redis.call('RENAME',nextKey,live)
 redis.call('PERSIST',live)
 return 1
end
return redis.error_reply('invalid bloom operation')
`)

// RunOp 执行同槽布隆位图 Lua 脚本命令并返回整型状态码。
func (s *redisBloomStore) RunOp(ctx context.Context, args ...any) (int, error) {
	return bloomScript.Run(ctx, s.client, bloomKeys, args...).Int()
}

// DefinitelyMissing 仅在位图完整且确认编号绝对不存在时返回 true。
func (s *redisBloomStore) DefinitelyMissing(ctx context.Context, code string) bool {
	result, err := s.RunOp(ctx, bloomPositions([]any{"check", bloomBytes}, code)...)
	return err == nil && result == 0
}

// RegisterCode 向生效版和构建中的位图同时登记视频 BV 编号。
func (s *redisBloomStore) RegisterCode(ctx context.Context, code string) error {
	_, err := s.RunOp(ctx, bloomPositions([]any{"register", bloomBytes}, code)...)
	if err != nil {
		return fmt.Errorf("登记视频编号: %w", err)
	}
	return nil
}

// RunOwned 执行需要持有有效构建租约的位图写入或发布命令。
func (s *redisBloomStore) RunOwned(ctx context.Context, args ...any) error {
	ok, err := s.RunOp(ctx, args...)
	if err != nil {
		return err
	}
	if ok != 1 {
		return errors.New("视频布隆过滤器构建已过期")
	}
	return nil
}

// RegisterImportedCodes 为已提交的直写导入补登记编号，不改变正常查询路径。
func (s *Service) RegisterImportedCodes(ctx context.Context, codes ...string) error {
	for _, code := range codes {
		if err := s.bloom.RegisterCode(ctx, code); err != nil {
			return err
		}
	}
	return nil
}

// RunDetailBloom 周期巡检布隆过滤器可用性，仅在缺失或 Redis 重启时自动重建。
func (s *Service) RunDetailBloom(ctx context.Context) error {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		if err := s.rebuildBloom(ctx); err != nil && ctx.Err() == nil {
			s.logger.WarnContext(ctx, "重建详情布隆过滤器失败，稍后重试", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// rebuildBloom 按需重建共享布隆位图（位图健康时直接跳过）。
func (s *Service) rebuildBloom(ctx context.Context) error {
	return s.buildBloom(ctx, "begin")
}

// RebuildDetailBloom 供批量导入后显式全量重建使用，构建期间保留原有生效读路径。
func (s *Service) RebuildDetailBloom(ctx context.Context) error {
	return s.buildBloom(ctx, "rebuild")
}

// buildBloom 协调按需恢复与主动重建：抢占构建租约、等待双写窗口、分页锁定扫描并原子切换发布。
func (s *Service) buildBloom(ctx context.Context, op string) error {
	// 1. 原子创建临时位图并启用投稿双写。
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	token := hex.EncodeToString(nonce[:])
	acquired, err := s.bloom.RunOp(ctx, op, bloomBytes, token)
	if err == nil && acquired == 0 && op == "rebuild" {
		return errors.New("其他实例正在重建视频索引，请稍后重试")
	}
	if err != nil || acquired == 0 {
		return err
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, _ = s.bloom.RunOp(clean, "abort", bloomBytes, token)
	}()

	// 2. 双写开始前登记的请求必须在窗口内插入，否则投稿事务会回滚。
	// 已插入而尚未提交的行由后面的锁定读等待，不依赖事务提交耗时。
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(registrationWindow):
	}

	// 3. 分页带共享锁回填历史编号，只有当前构建租约持有者可以发布。
	const batchSize = 256
	var last int64
	for {
		rows, err := s.repo.ListCodesAfterForShare(ctx, last, batchSize)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			args := []any{"batch", bloomBytes, token}
			for _, row := range rows {
				args = bloomPositions(args, row.Code)
				last = row.ID
			}
			if err := s.bloom.RunOwned(ctx, args...); err != nil {
				return err
			}
		}
		if len(rows) < batchSize {
			break
		}
	}
	return s.bloom.RunOwned(ctx, "publish", bloomBytes, token)
}
