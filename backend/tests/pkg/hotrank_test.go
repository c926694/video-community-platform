package pkg_test

import (
	"math"
	"testing"
	"time"

	"simple_bilibili/backend/internal/pkg/hotrank"
)

// TestInteractionHeat 验证半衰期热度累加与时间衰减排序一致性。
func TestInteractionHeat(t *testing.T) {
	monday := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	tuesday := monday.Add(hotrank.HalfLife)
	wednesday := tuesday.Add(hotrank.HalfLife)
	first := hotrank.Apply(0, 16, monday)
	second := hotrank.Apply(0, 6, tuesday)
	if first <= second {
		t.Fatal("8 分应排在 6 分之前")
	}
	first = hotrank.Apply(first, 6, tuesday)
	second = hotrank.Apply(0, 16, tuesday)
	if first >= second {
		t.Fatal("同一时刻的 16 分应排在 14 分之前")
	}
	for _, test := range []struct {
		score float64
		at    time.Time
		want  float64
	}{{first, tuesday, 14}, {second, tuesday, 16}, {first, wednesday, 7}, {second, wednesday, 8}} {
		if got := hotrank.Current(test.score, test.at); math.Abs(got-test.want) > 1e-9 {
			t.Fatalf("热度为 %g，期望 %g", got, test.want)
		}
	}
}

// TestNegativeDelta 验证取消互动扣减热度与归零下限保护。
func TestNegativeDelta(t *testing.T) {
	at := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	first := hotrank.Apply(0, 12, at)
	at = at.Add(hotrank.HalfLife)
	if got := hotrank.Current(hotrank.Apply(first, -4, at), at); math.Abs(got-2) > 1e-9 {
		t.Fatalf("扣减后的热度为 %g，期望 2", got)
	}
	for _, delta := range []float64{-6, -10} {
		if score := hotrank.Apply(first, delta, at); score != 0 {
			t.Fatalf("扣减到零后的排序分为 %g", score)
		}
	}
}
