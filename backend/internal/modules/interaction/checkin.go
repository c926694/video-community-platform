package interaction

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const bitmapTTL = 93 * 24 * time.Hour

type checkinResponse struct {
	CheckedInToday bool   `json:"checked_in_today"`
	JustCheckedIn  bool   `json:"just_checked_in"`
	Month          string `json:"month"`
	MonthDays      int    `json:"month_days"`
	StreakDays     int    `json:"streak_days"`
	CheckedDates   []int  `json:"checked_dates"`
	CoinBalance    int    `json:"coin_balance"`
	RewardCoins    int    `json:"reward_coins,omitempty"`
}

var shanghaiLocation = sync.OnceValues(func() (*time.Location, error) {
	return time.LoadLocation("Asia/Shanghai")
})

type dailyCheckins struct {
	mu    sync.RWMutex
	date  string
	users map[int64]struct{}
}

func (d *dailyCheckins) contains(date string, userID int64) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, exists := d.users[userID]
	return d.date == date && exists
}

func (d *dailyCheckins) remember(date string, userID int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	// 跨日时保留当天记录，前一天启动的请求仍可能在午夜后返回。
	if date < d.date {
		return
	}
	if date != d.date {
		d.date = date
		d.users = make(map[int64]struct{})
	}
	d.users[userID] = struct{}{}
}

func shanghaiNow() (time.Time, error) {
	location, err := shanghaiLocation()
	if err != nil {
		return time.Time{}, err
	}
	return time.Now().In(location), nil
}

func bitmapKey(userID int64, month time.Time) string {
	return fmt.Sprintf("checkin:{%d}:%s", userID, month.Format("200601"))
}

func monthStart(day time.Time) time.Time {
	return time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, day.Location())
}

func (s *Service) CheckinStatus(ctx context.Context, userID int64) (checkinResponse, error) {
	day, err := shanghaiNow()
	if err != nil {
		return checkinResponse{}, err
	}
	balance, err := s.users.CoinBalance(ctx, userID)
	if err != nil {
		return checkinResponse{}, err
	}
	return s.checkinStatusAt(ctx, userID, day, balance)
}

// EnsureDailyCheckin 按上海日期为当天首次访问的用户发放硬币。
func (s *Service) EnsureDailyCheckin(ctx context.Context, userID int64) (justCheckedIn bool, balance int, err error) {
	day, err := shanghaiNow()
	if err != nil {
		return false, 0, err
	}
	date := day.Format("2006-01-02")
	if s.dailyCheckins.contains(date, userID) {
		return false, 0, nil
	}
	// 1. 月度位图只有四字节，一次读取即可区分缺键和当日未置位。
	month := monthStart(day)
	payload, err := s.monthBitmap(ctx, userID, month)
	if err != nil {
		return false, 0, err
	}
	if dayMask(payload, day.Day())&1 != 0 {
		s.dailyCheckins.remember(date, userID)
		return false, 0, nil
	}
	// 2. 并发首访由用户与日期唯一键裁决，只有首次写入者发奖。
	err = s.store.inTransaction(ctx, func(ctx context.Context) error {
		// 唯一日期记录负责去重，签到与奖励在同一事务提交。
		inserted, err := s.store.insertCheckin(ctx, s.ids.Next(), userID, date)
		if err != nil || !inserted {
			return err
		}
		balance, err = s.users.ChangeCoins(ctx, userID, 1)
		justCheckedIn = err == nil
		return err
	})
	if err != nil {
		return false, 0, err
	}

	// 3. 重试也修复缓存。若事务期间键被淘汰，先恢复完整月份，再原子置位。
	key := bitmapKey(userID, month)
	offset := int64(day.Day() - 1)
	_, err = s.store.redis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.SetNX(ctx, key, payload, bitmapTTL)
		pipe.SetBit(ctx, key, offset, 1)
		pipe.Expire(ctx, key, bitmapTTL)
		return nil
	})
	if err != nil {
		return false, 0, err
	}
	s.dailyCheckins.remember(date, userID)
	return justCheckedIn, balance, nil
}

// checkinStatusAt 组装签到日历、余额和连续天数。
func (s *Service) checkinStatusAt(ctx context.Context, userID int64, day time.Time, balance int) (checkinResponse, error) {
	month := monthStart(day)
	payload, err := s.monthBitmap(ctx, userID, month)
	if err != nil {
		return checkinResponse{}, err
	}
	mask := dayMask(payload, day.Day())
	today := mask & 1
	dates := make([]int, 0, bits.OnesCount64(mask))
	for date := 1; date <= day.Day(); date++ {
		if mask&(1<<uint(day.Day()-date)) != 0 {
			dates = append(dates, date)
		}
	}
	start := day.Day()
	if today == 0 {
		start--
		mask >>= 1
	}
	// 当前月前缀连续签到时接续计算上一个月。
	streak, err := s.checkinStreak(ctx, userID, month, mask, start)
	if err != nil {
		return checkinResponse{}, err
	}
	return checkinResponse{CheckedInToday: today == 1, Month: month.Format("2006-01"),
		MonthDays: month.AddDate(0, 1, -1).Day(), StreakDays: streak, CheckedDates: dates, CoinBalance: balance}, nil
}

// dayMask 按 Redis 高位在前的约定提取从月初至指定日期的签到位。
func dayMask(payload []byte, day int) uint64 {
	var month [4]byte
	copy(month[:], payload)
	return uint64(binary.BigEndian.Uint32(month[:]) >> uint(32-day))
}

// checkinStreak 仅在连续签到跨月时查询上个月。
func (s *Service) checkinStreak(ctx context.Context, userID int64, month time.Time, mask uint64, days int) (int, error) {
	streak := 0
	for {
		run := min(days, bits.TrailingZeros64(^mask))
		streak += run
		if run < days {
			return streak, nil
		}
		previous := month.AddDate(0, 0, -1)
		month = monthStart(previous)
		payload, err := s.monthBitmap(ctx, userID, month)
		if err != nil {
			return 0, err
		}
		days = previous.Day()
		mask = dayMask(payload, days)
	}
}

// monthBitmap 读取月度签到记录，缺失时用数据库恢复，避免覆盖其他实例的新签到。
func (s *Service) monthBitmap(ctx context.Context, userID int64, month time.Time) ([]byte, error) {
	key := bitmapKey(userID, month)
	data, err := s.store.redis.Get(ctx, key).Bytes()
	if !errors.Is(err, redis.Nil) {
		return data, err
	}
	// 仅冷启动查询 MySQL。
	days, err := s.store.checkinDays(ctx,
		userID, month.Format("2006-01-02"), month.AddDate(0, 1, 0).Format("2006-01-02"))
	if err != nil {
		return nil, err
	}
	payload := make([]byte, 4)
	for _, day := range days {
		offset := day - 1
		payload[offset/8] |= 1 << uint(7-offset%8)
	}
	stored, err := s.store.redis.SetNX(ctx, key, payload, bitmapTTL).Result()
	if err != nil {
		return nil, err
	}
	if !stored {
		return s.store.redis.Get(ctx, key).Bytes()
	}
	return payload, nil
}
