package main

import (
	"context"
	"flag"
	"fmt"
	"runtime/metrics"
	"slices"
	"sync"
	"time"

	"simple_bilibili/backend/internal/bootstrap"
)

var scale = flag.String("scale", "", "detail、push、mixed 或 rank")
var duration = flag.Duration("duration", 60*time.Second, "每组详情请求持续时间")
var rounds = flag.Int("rounds", 3, "详情测试轮数")
var directMode func(bool)
var sourceReads func() int64

func (s *suite) scaleRun(ctx context.Context, app *bootstrap.App) error {
	if *scale == "rank" && applyBatch != nil {
		return s.scaleRanks(ctx, app)
	}
	if (*scale == "mixed" || *scale == "push") && fanoutDone != nil {
		return s.scaleSocial(ctx)
	}

	if *scale != "detail" || directMode == nil || *duration <= 0 || *rounds < 1 {
		return fmt.Errorf("请使用 build_scale.py 构建并检查参数")
	}
	var failures int
	for iteration := 1; iteration <= *rounds; iteration++ {
		for _, n := range []int{100, 500, 1000, 2000} {
			for _, mode := range []string{"mysql", "warm", "expire"} {
				failed, err := s.detailWindow(ctx, n, iteration, mode)
				if err != nil {
					return err
				}
				failures += failed
			}
		}
	}
	return verify(failures == 0, "详情请求失败 %d 次", failures)
}

func cpuSeconds() float64 {
	samples := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(samples)
	return samples[0].Value.Float64() - samples[1].Value.Float64()
}

func (s *suite) selects(ctx context.Context) (int, error) {
	var name string
	var count int
	err := s.db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Com_select'").Scan(&name, &count)
	return count, err
}

func (s *suite) detailWindow(ctx context.Context, n, iteration int, mode string) (int, error) {
	directMode(mode == "mysql")
	read := func() error {
		var d videoDetail
		if err := s.api.call(ctx, "GET", videoPath, "", "", nil, &d); err != nil {
			return err
		}
		return verify(d.ID == s.data.videoID && d.Title == originalTitle && len(d.Parts) == 1 && d.Parts[0].ID == s.data.partID, "详情不符")
	}
	key := "video:detail:{" + videoCode + "}"
	if err := s.redis.Del(ctx, key).Err(); err != nil {
		return 0, err
	}
	if err := read(); err != nil {
		return 0, err
	}
	before, err := s.selects(ctx)
	if err != nil {
		return 0, err
	}
	reads := sourceReads()
	cpu := cpuSeconds()
	type sample struct {
		times  []time.Duration
		failed int
		first  error
	}
	workers := make([]sample, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	var end time.Time
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := &workers[i]
			<-start
			for time.Now().Before(end) && ctx.Err() == nil {
				t := time.Now()
				if err := read(); err != nil {
					w.failed++
					if w.first == nil {
						w.first = err
					}
				} else {
					w.times = append(w.times, time.Since(t))
				}
			}
		}()
	}
	begin := time.Now()
	end = begin.Add(*duration)
	close(start)
	var perDeletion []int64
	lastOrigin := reads
	if mode == "expire" {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for tick := begin; tick.Before(end) && ctx.Err() == nil; tick = <-ticker.C {
			// 在 DEL 之前采样，避免把删除后立即发生的回源记到上一轮。
			boundary := sourceReads()
			deleted, e := s.redis.Del(ctx, key).Result()
			if e != nil {
				wg.Wait()
				return 0, e
			}
			if deleted == 1 {
				if len(perDeletion) > 0 {
					perDeletion[len(perDeletion)-1] = boundary - lastOrigin
				}
				lastOrigin = boundary
				perDeletion = append(perDeletion, 0)
			}
		}
	}
	wg.Wait()
	elapsed := time.Since(begin).Seconds()
	if len(perDeletion) > 0 {
		perDeletion[len(perDeletion)-1] = sourceReads() - lastOrigin
	}
	used := cpuSeconds() - cpu
	after, err := s.selects(ctx)
	if err != nil {
		return 0, err
	}
	var times []time.Duration
	failed := 0
	first := ""
	for _, w := range workers {
		times = append(times, w.times...)
		failed += w.failed
		if first == "" && w.first != nil {
			first = w.first.Error()
		}
	}
	if len(times) == 0 {
		return 0, fmt.Errorf("详情无成功响应 %s", first)
	}
	slices.Sort(times)
	return failed, s.report.Encode(map[string]any{
		"event":                "detail",
		"mode":                 mode,
		"round":                iteration,
		"concurrency":          n,
		"seconds":              round(elapsed),
		"ok":                   len(times),
		"fail":                 failed,
		"first_error":          first,
		"qps":                  round(float64(len(times)) / elapsed),
		"p99_ms":               percentile(times, .99),
		"selects":              after - before,
		"origin":               sourceReads() - reads,
		"deletions":            len(perDeletion),
		"origins_per_deletion": perDeletion,
		"go_busy_cores":        used / elapsed,
	})
}
