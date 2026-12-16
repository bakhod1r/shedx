package shedx

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// adaptiveHold admits n requests and returns their Done funcs.
func adaptiveHold(t *testing.T, a *Adaptive, n int) []Done {
	t.Helper()
	ds := make([]Done, 0, n)
	for i := 0; i < n; i++ {
		d, err := a.Acquire(context.Background())
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		ds = append(ds, d)
	}
	return ds
}

func adaptiveLimit(a *Adaptive) int { return a.Stats().Limit }

func TestAdaptiveDefaults(t *testing.T) {
	a := NewAdaptive()
	if a.cfg.initial != 20 || a.cfg.min != 1 || a.cfg.max != 1000 ||
		a.cfg.target != 100*time.Millisecond || a.cfg.ratio != 0.9 ||
		a.cfg.cooldown != 100*time.Millisecond {
		t.Fatalf("unexpected defaults: %+v", a.cfg)
	}
	if got := adaptiveLimit(a); got != 20 {
		t.Fatalf("limit = %d, want 20", got)
	}
}

func TestAdaptiveInitialClamped(t *testing.T) {
	tests := []struct {
		name string
		opts []AdaptiveOption
		want int
	}{
		{"below min", []AdaptiveOption{WithLimitRange(5, 50), WithInitialLimit(1)}, 5},
		{"above max", []AdaptiveOption{WithLimitRange(5, 50), WithInitialLimit(500)}, 50},
		{"inside", []AdaptiveOption{WithLimitRange(5, 50), WithInitialLimit(7)}, 7},
		{"default above max", []AdaptiveOption{WithLimitRange(1, 10)}, 10},
		{"negative", []AdaptiveOption{WithInitialLimit(-3)}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := adaptiveLimit(NewAdaptive(tt.opts...)); got != tt.want {
				t.Fatalf("limit = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestAdaptivePanics(t *testing.T) {
	tests := []struct {
		name string
		opt  AdaptiveOption
	}{
		{"min zero", WithLimitRange(0, 10)},
		{"min negative", WithLimitRange(-1, 10)},
		{"max below min", WithLimitRange(10, 5)},
		{"ratio zero", WithBackoffRatio(0)},
		{"ratio one", WithBackoffRatio(1)},
		{"ratio negative", WithBackoffRatio(-0.5)},
		{"ratio above one", WithBackoffRatio(1.5)},
		{"ratio NaN", WithBackoffRatio(math.NaN())},
		{"target zero", WithLatencyTarget(0)},
		{"target negative", WithLatencyTarget(-time.Second)},
		{"cooldown negative", WithCooldown(-time.Millisecond)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			NewAdaptive(tt.opt)
		})
	}
}

func TestAdaptiveShedAtLimit(t *testing.T) {
	a := NewAdaptive(WithInitialLimit(3), WithLimitRange(1, 3))
	ds := adaptiveHold(t, a, 3)
	d, err := a.Acquire(context.Background())
	if err == nil || d != nil {
		t.Fatalf("want shed, got done=%v err=%v", d != nil, err)
	}
	if !errors.Is(err, ErrShed) || !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrShed and ErrLimitExceeded", err)
	}
	ds[0](Ignored)
	d, err = a.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	d(Ignored)
	for _, d := range ds[1:] {
		d(Ignored)
	}
}

func TestAdaptiveGrowsUnderPressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(10), WithLimitRange(1, 1000))
		held := adaptiveHold(t, a, 5)
		for i := 0; i < 30; i++ {
			d, err := a.Acquire(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond) // fast, far below target
			d(Success)
		}
		// l^2 ~ 100 + 2n => ~12.65 after 30 successes.
		if got := adaptiveLimit(a); got < 11 || got > 13 {
			t.Fatalf("limit = %d, want about 12", got)
		}
		for _, d := range held {
			d(Ignored)
		}
	})
}

func TestAdaptiveNoGrowthAtLowUtilisation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(10))
		for i := 0; i < 200; i++ {
			d, err := a.Acquire(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond)
			d(Success)
		}
		if got := adaptiveLimit(a); got != 10 {
			t.Fatalf("limit = %d, want 10", got)
		}
	})
}

func TestAdaptiveShrinksOnDropped(t *testing.T) {
	a := NewAdaptive(WithInitialLimit(20))
	d, _ := a.Acquire(context.Background())
	d(Dropped)
	if got := adaptiveLimit(a); got != 18 {
		t.Fatalf("limit = %d, want 18", got)
	}
}

func TestAdaptiveShrinksOnSlowSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(20), WithLatencyTarget(100*time.Millisecond))
		d, _ := a.Acquire(context.Background())
		time.Sleep(100 * time.Millisecond) // exactly target: not slow
		d(Success)
		if got := adaptiveLimit(a); got != 20 {
			t.Fatalf("limit at target = %d, want 20", got)
		}
		d, _ = a.Acquire(context.Background())
		time.Sleep(101 * time.Millisecond)
		d(Success)
		if got := adaptiveLimit(a); got != 18 {
			t.Fatalf("limit = %d, want 18", got)
		}
	})
}

func TestAdaptiveCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(100), WithCooldown(100*time.Millisecond), WithBackoffRatio(0.5))
		ds := adaptiveHold(t, a, 4)
		ds[0](Dropped)
		if got := adaptiveLimit(a); got != 50 {
			t.Fatalf("after first drop = %d, want 50", got)
		}
		ds[1](Dropped) // same instant: suppressed
		time.Sleep(99 * time.Millisecond)
		ds[2](Dropped) // still inside window
		if got := adaptiveLimit(a); got != 50 {
			t.Fatalf("inside cooldown = %d, want 50", got)
		}
		time.Sleep(time.Millisecond)
		ds[3](Dropped) // window elapsed
		if got := adaptiveLimit(a); got != 25 {
			t.Fatalf("after cooldown = %d, want 25", got)
		}
	})
}

func TestAdaptiveZeroCooldown(t *testing.T) {
	a := NewAdaptive(WithInitialLimit(100), WithCooldown(0), WithBackoffRatio(0.5))
	ds := adaptiveHold(t, a, 3)
	want := []int{50, 25, 12}
	for i, d := range ds {
		d(Dropped)
		if got := adaptiveLimit(a); got != want[i] {
			t.Fatalf("step %d: limit = %d, want %d", i, got, want[i])
		}
	}
}

func TestAdaptiveBounds(t *testing.T) {
	t.Run("min", func(t *testing.T) {
		a := NewAdaptive(WithLimitRange(5, 50), WithInitialLimit(6), WithCooldown(0), WithBackoffRatio(0.5))
		for i := 0; i < 10; i++ {
			d, _ := a.Acquire(context.Background())
			d(Dropped)
			if got := adaptiveLimit(a); got < 5 {
				t.Fatalf("limit %d below min", got)
			}
		}
		if got := adaptiveLimit(a); got != 5 {
			t.Fatalf("limit = %d, want 5", got)
		}
	})
	t.Run("max", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := NewAdaptive(WithLimitRange(1, 3), WithInitialLimit(3))
			for i := 0; i < 500; i++ {
				d, _ := a.Acquire(context.Background())
				d(Success)
				if got := adaptiveLimit(a); got > 3 {
					t.Fatalf("limit %d above max", got)
				}
			}
			if got := adaptiveLimit(a); got != 3 {
				t.Fatalf("limit = %d, want 3", got)
			}
		})
	})
}

func TestAdaptiveIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(10))
		d, _ := a.Acquire(context.Background())
		time.Sleep(time.Second) // slow, but Ignored must not count
		d(Ignored)
		st := a.Stats()
		if st.Limit != 10 || st.InFlight != 0 {
			t.Fatalf("stats = %+v, want limit 10 inflight 0", st)
		}
	})
}

func TestAdaptiveDoneIdempotent(t *testing.T) {
	a := NewAdaptive(WithInitialLimit(20), WithCooldown(0))
	d1, _ := a.Acquire(context.Background())
	d2, _ := a.Acquire(context.Background())
	d1(Ignored)
	d1(Dropped)
	d1(Ignored)
	st := a.Stats()
	if st.InFlight != 1 || st.Limit != 20 {
		t.Fatalf("stats = %+v, want inflight 1 limit 20", st)
	}
	d2(Success)
	if got := a.Stats().InFlight; got != 0 {
		t.Fatalf("inflight = %d, want 0", got)
	}
}

func TestAdaptiveCancelledContext(t *testing.T) {
	a := NewAdaptive()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d, err := a.Acquire(ctx)
	if d != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("got done=%v err=%v, want nil, context.Canceled", d != nil, err)
	}
	if errors.Is(err, ErrShed) {
		t.Fatal("ctx error must not match ErrShed")
	}
	if st := a.Stats(); st.Shed != 0 || st.Admitted != 0 || st.InFlight != 0 {
		t.Fatalf("stats = %+v, want all zero", st)
	}
}

func TestAdaptiveStats(t *testing.T) {
	a := NewAdaptive(WithInitialLimit(2), WithLimitRange(1, 2))
	ds := adaptiveHold(t, a, 2)
	for i := 0; i < 3; i++ {
		if _, err := a.Acquire(context.Background()); !errors.Is(err, ErrShed) {
			t.Fatalf("err = %v", err)
		}
	}
	st := a.Stats()
	want := Stats{Limit: 2, InFlight: 2, Queued: 0, Admitted: 2, Shed: 3}
	if st != want {
		t.Fatalf("stats = %+v, want %+v", st, want)
	}
	ds[0](Ignored)
	ds[1](Ignored)
	if st := a.Stats(); st.InFlight != 0 || st.Queued != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestAdaptiveConvergence(t *testing.T) {
	const (
		knee    = 20
		workers = 80
		total   = 60 * time.Second
	)
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithInitialLimit(5), WithLimitRange(1, 500))
		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Since(start) < total {
					d, err := a.Acquire(context.Background())
					if err != nil {
						time.Sleep(10 * time.Millisecond)
						continue
					}
					lat := 50 * time.Millisecond
					if a.Stats().InFlight > knee {
						lat = 200 * time.Millisecond
					}
					time.Sleep(lat)
					d(Success)
				}
			}()
		}
		var samples []int
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Since(start) < total {
				time.Sleep(100 * time.Millisecond)
				if time.Since(start) > total/2 {
					samples = append(samples, adaptiveLimit(a))
				}
			}
		}()
		wg.Wait()
		if len(samples) == 0 {
			t.Fatal("no samples")
		}
		sum := 0
		for _, s := range samples {
			sum += s
		}
		mean := float64(sum) / float64(len(samples))
		t.Logf("mean limit over second half: %.1f (knee %d)", mean, knee)
		if mean < knee/2 || mean > 2*knee {
			t.Fatalf("mean limit %.1f outside [%d, %d]", mean, knee/2, 2*knee)
		}
		if got := a.Stats().InFlight; got != 0 {
			t.Fatalf("inflight = %d, want 0", got)
		}
	})
}

func TestAdaptiveStress(t *testing.T) {
	const (
		maxLimit = 8
		workers  = 64
		iters    = 300
	)
	synctest.Test(t, func(t *testing.T) {
		a := NewAdaptive(WithLimitRange(1, maxLimit), WithInitialLimit(maxLimit), WithCooldown(0))
		var cur, peak atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					d, err := a.Acquire(context.Background())
					if err != nil {
						if !errors.Is(err, ErrLimitExceeded) {
							t.Errorf("err = %v", err)
							return
						}
						time.Sleep(time.Millisecond)
						continue
					}
					n := cur.Add(1)
					for {
						p := peak.Load()
						if n <= p || peak.CompareAndSwap(p, n) {
							break
						}
					}
					time.Sleep(time.Duration(1+(w+i)%5) * time.Millisecond)
					cur.Add(-1)
					d([]Outcome{Success, Success, Dropped, Ignored}[(w+i)%4])
					if l := adaptiveLimit(a); l < 1 || l > maxLimit {
						t.Errorf("limit %d out of range", l)
					}
				}
			}()
		}
		wg.Wait()
		if p := peak.Load(); p > maxLimit {
			t.Fatalf("peak in-flight %d exceeds max %d", p, maxLimit)
		}
		if st := a.Stats(); st.InFlight != 0 {
			t.Fatalf("inflight = %d, want 0", st.InFlight)
		}
	})
}

func BenchmarkAdaptiveAcquire(b *testing.B) {
	a := NewAdaptive(WithInitialLimit(1000), WithLimitRange(1, 1000))
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d, err := a.Acquire(ctx)
			if err != nil {
				continue
			}
			d(Success)
		}
	})
}
