package interaction

import "testing"

func TestDailyCheckinsAcrossDates(t *testing.T) {
	var remembered dailyCheckins
	remembered.remember("2026-11-29", 1)
	remembered.remember("2026-11-30", 2)
	remembered.remember("2026-11-29", 3)
	if remembered.contains("2026-11-30", 1) || remembered.contains("2026-11-29", 3) ||
		!remembered.contains("2026-11-30", 2) {
		t.Fatal("跨自然日后保留的签到记录不符")
	}
}

func TestEnsureDailyCheckinMemoryHit(t *testing.T) {
	day, err := shanghaiNow()
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{}
	service.dailyCheckins.remember(day.Format("2006-01-02"), 1)
	signed, balance, err := service.EnsureDailyCheckin(t.Context(), 1)
	if err != nil || signed || balance != 0 {
		t.Fatalf("当天重复签到为 %t、%d，错误 %v", signed, balance, err)
	}
}

// TestDayMask 校验跨字节、月底及月初位偏移，避免把未来日期算入今天。
func TestDayMask(t *testing.T) {
	// 1、8、9、31 日已签到，沿用 Redis 高位在前的布局。
	payload := []byte{0x81, 0x80, 0, 2}
	for day, want := range map[int]uint64{1: 1, 7: 64, 8: 129, 9: 259, 31: 0x40c00001} {
		if got := dayMask(payload, day); got != want {
			t.Errorf("第 %d 天的位图为 %x，预期 %x", day, got, want)
		}
	}
}
