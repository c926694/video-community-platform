package interaction

import (
	"context"
	"encoding/binary"
	"math/bits"
	"sync"
	"time"
)

var shanghaiLocation = sync.OnceValues(func() (*time.Location, error) {
	return time.LoadLocation("Asia/Shanghai")
})

// dailyCheckins 保存当前进程内当日已完成签到的用户集合，避免重复访问 Redis。
type dailyCheckins struct {
	mu    sync.RWMutex       // 保护日期与用户集合的并发读写
	date  string             // 当前缓存对应的上海自然日（YYYY-MM-DD）
	users map[int64]struct{} // 当日已确认签到的用户 ID 集合
}

// contains 判断指定用户在当日进程内缓存中是否已标记签到。
func (d *dailyCheckins) contains(date string, userID int64) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, exists := d.users[userID]
	return d.date == date && exists
}

// remember 将用户记入当日进程内签到集合，跨日时整体切换为新集合。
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

// shanghaiNow 返回当前 Asia/Shanghai 时区时间。
func shanghaiNow() (time.Time, error) {
	location, err := shanghaiLocation()
	if err != nil {
		return time.Time{}, err
	}
	return time.Now().In(location), nil
}

// monthStart 返回指定日期所在自然月的月初零点时间。
func monthStart(day time.Time) time.Time {
	return time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, day.Location())
}

// CheckinStatus 查询用户的月度签到日历、累计天数、连续签到天数与当前硬币余额。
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

// EnsureDailyCheckin 按上海自然日执行惰性签到，当天首次访问时发放 1 枚硬币并置位月度 Bitmap。
func (s *Service) EnsureDailyCheckin(ctx context.Context, userID int64) (justCheckedIn bool, balance int, err error) {
	day, err := shanghaiNow()
	if err != nil {
		return false, 0, err
	}
	date := day.Format("2006-01-02")
	if s.dailyCheckins.contains(date, userID) {
		return false, 0, nil
	}

	// 1. 读取月度 4 字节位图，已置位时记入本地集合直接返回。
	month := monthStart(day)
	payload, err := s.monthBitmap(ctx, userID, month)
	if err != nil {
		return false, 0, err
	}
	if dayMask(payload, day.Day())&1 != 0 {
		s.dailyCheckins.remember(date, userID)
		return false, 0, nil
	}

	// 2. 并发首访由 (user_id, checkin_date) 唯一键裁决，只有首次写入者同事务发奖。
	err = s.repo.InTransaction(ctx, func(txCtx context.Context) error {
		inserted, err := s.repo.InsertCheckin(txCtx, s.ids.Next(), userID, date)
		if err != nil || !inserted {
			return err
		}
		balance, err = s.users.ChangeCoins(txCtx, userID, 1)
		justCheckedIn = err == nil
		return err
	})
	if err != nil {
		return false, 0, err
	}

	// 3. 事务提交后更新月度 Bitmap（键被淘汰时先回填整月再置位）并记入进程内集合。
	if err := s.checkinStore.MarkDayCheckedIn(ctx, userID, month, payload, int64(day.Day()-1)); err != nil {
		return false, 0, err
	}
	s.dailyCheckins.remember(date, userID)
	return justCheckedIn, balance, nil
}

// checkinStatusAt 基于月度位图组装指定日期的签到日历、余额与跨月连续天数。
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
	streak, err := s.checkinStreak(ctx, userID, month, mask, start)
	if err != nil {
		return checkinResponse{}, err
	}
	return checkinResponse{
		CheckedInToday: today == 1,
		Month:          month.Format("2006-01"),
		MonthDays:      month.AddDate(0, 1, -1).Day(),
		StreakDays:     streak,
		CheckedDates:   dates,
		CoinBalance:    balance,
	}, nil
}

// dayMask 按 Redis 高位在前的位序提取从月初至指定日期的有效签到位掩码。
func dayMask(payload []byte, day int) uint64 {
	var month [4]byte
	copy(month[:], payload)
	return uint64(binary.BigEndian.Uint32(month[:]) >> uint(32-day))
}

// checkinStreak 从最近有效签到日向前统计连续签到天数，仅在连续到月初时读取上月位图。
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

// monthBitmap 读取用户指定月份的签到位图，缓存缺失时从 MySQL 恢复整月记录并原子回填。
func (s *Service) monthBitmap(ctx context.Context, userID int64, month time.Time) ([]byte, error) {
	data, found, err := s.checkinStore.GetMonthBitmap(ctx, userID, month)
	if err != nil || found {
		return data, err
	}
	days, err := s.repo.FindCheckinDays(ctx, userID, month.Format("2006-01-02"), month.AddDate(0, 1, 0).Format("2006-01-02"))
	if err != nil {
		return nil, err
	}
	payload := make([]byte, 4)
	for _, day := range days {
		offset := day - 1
		payload[offset/8] |= 1 << uint(7-offset%8)
	}
	return s.checkinStore.InitMonthBitmap(ctx, userID, month, payload)
}
