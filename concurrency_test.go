package shedx

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type concResult struct {
	done Done
	err  error
}

// concAsync runs Acquire in a goroutine and delivers the result on a channel.
func concAsync(c *Concurrency, ctx context.Context) <-chan concResult {
	ch := make(chan concResult, 1)
	go func() {
		d, err := c.Acquire(ctx)
		ch <- concResult{d, err}
	}()
	return ch
}

func concMustAcquire(t *testing.T, c *Concurrency) Done {
	t.Helper()
	d, err := c.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: unexpected error %v", err)
	}
	if d == nil {
		t.Fatal("Acquire: nil Done with nil error")
	}
	return d
}

func concWantStats(t *testing.T, c *Concurrency, want Stats) {
	t.Helper()
	if got := c.Stats(); got != want {
		t.Fatalf("Stats = %+v, want %+v", got, want)
	}
}

func concPending(t *testing.T, ch <-chan concResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("acquire returned early: %+v", r)
	default:
	}
}

func TestConcAdmitUpToLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(3)
		concWantStats(t, c, Stats{Limit: 3})
		var dones []Done
		for i := 1; i <= 3; i++ {
			dones = append(dones, concMustAcquire(t, c))
			concWantStats(t, c, Stats{Limit: 3, InFlight: i, Admitted: uint64(i)})
		}
		if _, err := c.Acquire(context.Background()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("err = %v, want ErrLimitExceeded", err)
		}
		concWantStats(t, c, Stats{Limit: 3, InFlight: 3, Admitted: 3, Shed: 1})
		dones[0](Success)
		concWantStats(t, c, Stats{Limit: 3, InFlight: 2, Admitted: 3, Shed: 1})
		concMustAcquire(t, c)
		concWantStats(t, c, Stats{Limit: 3, InFlight: 3, Admitted: 4, Shed: 1})
	})
}

func TestConcLimitExceededNoQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1)
		concMustAcquire(t, c)
		d, err := c.Acquire(context.Background())
		if d != nil {
			t.Fatal("Done must be nil on shed")
		}
		if err != ErrLimitExceeded {
			t.Fatalf("err = %v, want ErrLimitExceeded", err)
		}
	})
}

func TestConcNegativeQueueIsNoQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, size := range []int{-1, -100, 0} {
			c := NewConcurrency(1, WithQueue(size, time.Second))
			concMustAcquire(t, c)
			_, err := c.Acquire(context.Background())
			if err != ErrLimitExceeded {
				t.Fatalf("size %d: err = %v, want ErrLimitExceeded", size, err)
			}
			concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 1})
		}
	})
}

func TestConcPanicOnLimitBelowOne(t *testing.T) {
	for _, limit := range []int{0, -1, -50} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("limit %d: expected panic", limit)
				}
			}()
			NewConcurrency(limit)
		}()
	}
}

func TestConcFIFOOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 5
		c := NewConcurrency(1, WithQueue(n, 0))
		first := concMustAcquire(t, c)

		var mu sync.Mutex
		var order []int
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d, err := c.Acquire(context.Background())
				if err != nil {
					t.Errorf("waiter %d: %v", i, err)
					return
				}
				mu.Lock()
				order = append(order, i)
				mu.Unlock()
				d(Success)
			}()
			synctest.Wait() // ensure waiter i is queued before i+1 starts
			concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: i + 1, Admitted: 1})
		}
		first(Success)
		wg.Wait()
		for i, v := range order {
			if v != i {
				t.Fatalf("order = %v, want FIFO", order)
			}
		}
		if len(order) != n {
			t.Fatalf("order = %v, want %d entries", order, n)
		}
		concWantStats(t, c, Stats{Limit: 1, Admitted: n + 1})
	})
}

func TestConcQueueFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(2, 0))
		hold := concMustAcquire(t, c)
		w1 := concAsync(c, context.Background())
		synctest.Wait()
		w2 := concAsync(c, context.Background())
		synctest.Wait()
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 1})

		d, err := c.Acquire(context.Background())
		if d != nil || err != ErrQueueFull {
			t.Fatalf("got (%v, %v), want (nil, ErrQueueFull)", d != nil, err)
		}
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 1, Shed: 1})

		hold(Success)
		r1 := <-w1
		r1.done(Success)
		r2 := <-w2
		r2.done(Success)
		concWantStats(t, c, Stats{Limit: 1, Admitted: 3, Shed: 1})
	})
}

func TestConcQueueTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(1, 50*time.Millisecond))
		hold := concMustAcquire(t, c)
		w := concAsync(c, context.Background())
		synctest.Wait()
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		time.Sleep(49 * time.Millisecond)
		synctest.Wait()
		concPending(t, w)

		time.Sleep(time.Millisecond)
		synctest.Wait()
		r := <-w
		if r.done != nil || r.err != ErrQueueTimeout {
			t.Fatalf("got (%v, %v), want (nil, ErrQueueTimeout)", r.done != nil, r.err)
		}
		if !errors.Is(r.err, ErrShed) {
			t.Fatal("ErrQueueTimeout must match ErrShed")
		}
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 1})

		// Slot still usable after the timed-out waiter left.
		hold(Success)
		concWantStats(t, c, Stats{Limit: 1, Admitted: 1, Shed: 1})
		concMustAcquire(t, c)
	})
}

func TestConcGrantedBeforeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(1, 100*time.Millisecond))
		hold := concMustAcquire(t, c)
		w := concAsync(c, context.Background())
		synctest.Wait()
		time.Sleep(99 * time.Millisecond)
		hold(Success)
		synctest.Wait()
		r := <-w
		if r.err != nil || r.done == nil {
			t.Fatalf("got (%v, %v), want admitted", r.done != nil, r.err)
		}
		time.Sleep(time.Second) // stopped timer must not shed anything
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 2})
	})
}

func TestConcZeroMaxWaitWaitsForContext(t *testing.T) {
	for _, maxWait := range []time.Duration{0, -time.Second} {
		synctest.Test(t, func(t *testing.T) {
			c := NewConcurrency(1, WithQueue(1, maxWait))
			concMustAcquire(t, c)
			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			defer cancel()
			w := concAsync(c, ctx)
			synctest.Wait()
			time.Sleep(30 * time.Minute)
			synctest.Wait()
			concPending(t, w)
			concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

			time.Sleep(30 * time.Minute)
			synctest.Wait()
			r := <-w
			if !errors.Is(r.err, context.DeadlineExceeded) {
				t.Fatalf("maxWait %v: err = %v, want DeadlineExceeded", maxWait, r.err)
			}
			if errors.Is(r.err, ErrShed) {
				t.Fatal("ctx error must not match ErrShed")
			}
			concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1})
		})
	}
}

func TestConcZeroMaxWaitGrantedLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(1, 0))
		hold := concMustAcquire(t, c)
		w := concAsync(c, context.Background())
		synctest.Wait()
		time.Sleep(24 * time.Hour)
		synctest.Wait()
		concPending(t, w)
		hold(Success)
		r := <-w
		if r.err != nil || r.done == nil {
			t.Fatalf("got (%v, %v), want admitted", r.done != nil, r.err)
		}
	})
}

func TestConcCancelWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(1, time.Minute))
		hold := concMustAcquire(t, c)
		ctx, cancel := context.WithCancel(context.Background())
		w := concAsync(c, ctx)
		synctest.Wait()
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		cancel()
		synctest.Wait()
		r := <-w
		if r.done != nil || r.err != context.Canceled {
			t.Fatalf("got (%v, %v), want (nil, context.Canceled)", r.done != nil, r.err)
		}
		if errors.Is(r.err, ErrShed) {
			t.Fatal("ctx error must not match ErrShed")
		}
		// Not counted as shed; queue position freed.
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1})

		// Freed position is reusable: a new waiter fits and gets the slot.
		w2 := concAsync(c, context.Background())
		synctest.Wait()
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})
		hold(Success)
		r2 := <-w2
		if r2.err != nil {
			t.Fatalf("w2: %v", r2.err)
		}
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 2})
	})
}

func TestConcCancelledWaiterMiddleOfQueueKeepsOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(3, 0))
		hold := concMustAcquire(t, c)
		w1 := concAsync(c, context.Background())
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		w2 := concAsync(c, ctx)
		synctest.Wait()
		w3 := concAsync(c, context.Background())
		synctest.Wait()
		cancel()
		synctest.Wait()
		if r := <-w2; r.err != context.Canceled {
			t.Fatalf("w2 err = %v", r.err)
		}
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 1})

		hold(Success)
		r1 := <-w1
		if r1.err != nil {
			t.Fatalf("w1: %v", r1.err)
		}
		concPending(t, w3)
		r1.done(Success)
		r3 := <-w3
		if r3.err != nil {
			t.Fatalf("w3: %v", r3.err)
		}
		r3.done(Success)
		concWantStats(t, c, Stats{Limit: 1, Admitted: 3})
	})
}

func TestConcAlreadyCancelledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// Free capacity: still must not admit.
		c := NewConcurrency(2, WithQueue(2, time.Second))
		d, err := c.Acquire(ctx)
		if d != nil || err != context.Canceled {
			t.Fatalf("got (%v, %v), want (nil, context.Canceled)", d != nil, err)
		}
		if errors.Is(err, ErrShed) {
			t.Fatal("ctx error must not match ErrShed")
		}
		concWantStats(t, c, Stats{Limit: 2})

		// Full limiter with no queue: ctx error wins over ErrLimitExceeded.
		c2 := NewConcurrency(1)
		concMustAcquire(t, c2)
		if _, err := c2.Acquire(ctx); err != context.Canceled {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		concWantStats(t, c2, Stats{Limit: 1, InFlight: 1, Admitted: 1})

		// Expired deadline too.
		dctx, dcancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer dcancel()
		if _, err := c.Acquire(dctx); err != context.DeadlineExceeded {
			t.Fatalf("err = %v, want DeadlineExceeded", err)
		}
	})
}

func TestConcNoBarging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(2, 0))
		hold := concMustAcquire(t, c)
		w1 := concAsync(c, context.Background())
		synctest.Wait()
		w2 := concAsync(c, context.Background())
		synctest.Wait()

		// Slot frees: it must go to w1, not become free for newcomers.
		hold(Success)
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 2})

		// Newcomer cannot take a slot; it queues behind w2.
		nc := concAsync(c, context.Background())
		synctest.Wait()
		concPending(t, nc)
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 2})

		r1 := <-w1
		r1.done(Success)
		r2 := <-w2
		concPending(t, nc)
		r2.done(Success)
		rn := <-nc
		if rn.err != nil {
			t.Fatalf("newcomer: %v", rn.err)
		}
		rn.done(Success)
		concWantStats(t, c, Stats{Limit: 1, Admitted: 4})
	})
}

func TestConcNoBargingWhenQueueNonEmptyAndSlotFree(t *testing.T) {
	// With a queue and no limit headroom, a newcomer with no queue room is
	// shed rather than overtaking, even right after a release.
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(1, 0))
		hold := concMustAcquire(t, c)
		w := concAsync(c, context.Background())
		synctest.Wait()
		hold(Success)
		// w holds the slot now; newcomer sees limit reached and queue empty.
		nc := concAsync(c, context.Background())
		synctest.Wait()
		concPending(t, nc)
		rw := <-w
		rw.done(Success)
		rn := <-nc
		if rn.err != nil {
			t.Fatal(rn.err)
		}
	})
}

func TestConcDoneIdempotent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(2)
		d1 := concMustAcquire(t, c)
		d2 := concMustAcquire(t, c)
		d1(Success)
		d1(Dropped)
		d1(Ignored)
		concWantStats(t, c, Stats{Limit: 2, InFlight: 1, Admitted: 2})
		// d2 still holds its slot; a stray repeat of d1 must not have freed it.
		concMustAcquire(t, c)
		if _, err := c.Acquire(context.Background()); err != ErrLimitExceeded {
			t.Fatalf("err = %v, want ErrLimitExceeded", err)
		}
		d2(Success)
		d2(Success)
		concWantStats(t, c, Stats{Limit: 2, InFlight: 1, Admitted: 3, Shed: 1})
	})
}

func TestConcDoneIdempotentWithQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1, WithQueue(2, 0))
		hold := concMustAcquire(t, c)
		w1 := concAsync(c, context.Background())
		synctest.Wait()
		w2 := concAsync(c, context.Background())
		synctest.Wait()
		hold(Success)
		hold(Success) // must not hand the slot to w2
		synctest.Wait()
		concPending(t, w2)
		concWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 2})
		r1 := <-w1
		r1.done(Success)
		r2 := <-w2
		r2.done(Success)
		concWantStats(t, c, Stats{Limit: 1, Admitted: 3})
	})
}

func TestConcDoneOutcomesAllRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(1)
		for _, o := range []Outcome{Success, Dropped, Ignored} {
			concMustAcquire(t, c)(o)
		}
		concWantStats(t, c, Stats{Limit: 1, Admitted: 3})
	})
}

func TestConcErrorsIsShed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// ErrLimitExceeded
		c := NewConcurrency(1)
		concMustAcquire(t, c)
		_, e1 := c.Acquire(context.Background())

		// ErrQueueFull
		q := NewConcurrency(1, WithQueue(1, time.Second))
		concMustAcquire(t, q)
		w := concAsync(q, context.Background())
		synctest.Wait()
		_, e2 := q.Acquire(context.Background())

		// ErrQueueTimeout
		time.Sleep(2 * time.Second)
		synctest.Wait()
		e3 := (<-w).err

		for _, tc := range []struct {
			name string
			err  error
			want error
		}{
			{"limit", e1, ErrLimitExceeded},
			{"full", e2, ErrQueueFull},
			{"timeout", e3, ErrQueueTimeout},
		} {
			if !errors.Is(tc.err, tc.want) {
				t.Errorf("%s: err = %v, want %v", tc.name, tc.err, tc.want)
			}
			if !errors.Is(tc.err, ErrShed) {
				t.Errorf("%s: errors.Is(err, ErrShed) = false", tc.name)
			}
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, ce := c.Acquire(ctx)
		if errors.Is(ce, ErrShed) {
			t.Error("canceled ctx error matches ErrShed")
		}
		dctx, dcancel := context.WithTimeout(context.Background(), time.Second)
		defer dcancel()
		time.Sleep(2 * time.Second)
		_, de := c.Acquire(dctx)
		if errors.Is(de, ErrShed) {
			t.Error("deadline ctx error matches ErrShed")
		}
	})
}

func TestConcStatsStages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewConcurrency(2, WithQueue(1, 10*time.Millisecond))
		concWantStats(t, c, Stats{Limit: 2})
		a := concMustAcquire(t, c)
		b := concMustAcquire(t, c)
		concWantStats(t, c, Stats{Limit: 2, InFlight: 2, Admitted: 2})

		w := concAsync(c, context.Background())
		synctest.Wait()
		concWantStats(t, c, Stats{Limit: 2, InFlight: 2, Queued: 1, Admitted: 2})

		if _, err := c.Acquire(context.Background()); err != ErrQueueFull {
			t.Fatalf("err = %v", err)
		}
		concWantStats(t, c, Stats{Limit: 2, InFlight: 2, Queued: 1, Admitted: 2, Shed: 1})

		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if r := <-w; r.err != ErrQueueTimeout {
			t.Fatalf("err = %v", r.err)
		}
		concWantStats(t, c, Stats{Limit: 2, InFlight: 2, Admitted: 2, Shed: 2})

		w2 := concAsync(c, context.Background())
		synctest.Wait()
		a(Success)
		r2 := <-w2
		if r2.err != nil {
			t.Fatal(r2.err)
		}
		concWantStats(t, c, Stats{Limit: 2, InFlight: 2, Admitted: 3, Shed: 2})
		b(Success)
		r2.done(Success)
		concWantStats(t, c, Stats{Limit: 2, Admitted: 3, Shed: 2})
	})
}

func TestConcStress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			limit      = 4
			queue      = 16
			goroutines = 64
			iters      = 40
		)
		c := NewConcurrency(limit, WithQueue(queue, 5*time.Millisecond))
		var cur, maxSeen atomic.Int64
		var okCount, shedCount, otherErr atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					d, err := c.Acquire(context.Background())
					if err != nil {
						if errors.Is(err, ErrShed) {
							shedCount.Add(1)
						} else {
							otherErr.Add(1)
						}
						time.Sleep(time.Millisecond)
						continue
					}
					okCount.Add(1)
					n := cur.Add(1)
					for {
						m := maxSeen.Load()
						if n <= m || maxSeen.CompareAndSwap(m, n) {
							break
						}
					}
					if s := c.Stats(); s.InFlight > limit {
						t.Errorf("Stats.InFlight = %d > limit", s.InFlight)
					}
					time.Sleep(time.Duration(1+i%3) * time.Millisecond)
					cur.Add(-1)
					d(Success)
					d(Success)
				}
			}()
		}
		wg.Wait()
		if m := maxSeen.Load(); m > limit {
			t.Fatalf("observed in-flight %d exceeds limit %d", m, limit)
		}
		if otherErr.Load() != 0 {
			t.Fatalf("unexpected non-shed errors: %d", otherErr.Load())
		}
		if okCount.Load() == 0 || shedCount.Load() == 0 {
			t.Logf("ok=%d shed=%d (expected both nonzero)", okCount.Load(), shedCount.Load())
		}
		s := c.Stats()
		if s.InFlight != 0 || s.Queued != 0 {
			t.Fatalf("not drained: %+v", s)
		}
		if s.Admitted != uint64(okCount.Load()) || s.Shed != uint64(shedCount.Load()) {
			t.Fatalf("Stats %+v mismatch ok=%d shed=%d", s, okCount.Load(), shedCount.Load())
		}
		if got := okCount.Load() + shedCount.Load(); got != goroutines*iters {
			t.Fatalf("outcomes = %d, want %d", got, goroutines*iters)
		}
	})
}

func TestConcStressCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 2
		c := NewConcurrency(limit, WithQueue(8, 0))
		var cur atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 40; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					ctx, cancel := context.WithTimeout(context.Background(), time.Duration(1+(g+i)%4)*time.Millisecond)
					d, err := c.Acquire(ctx)
					cancel()
					if err != nil {
						time.Sleep(time.Millisecond)
						continue
					}
					if n := cur.Add(1); n > limit {
						t.Errorf("in-flight %d > limit", n)
					}
					time.Sleep(2 * time.Millisecond)
					cur.Add(-1)
					d(Success)
				}
			}()
		}
		wg.Wait()
		s := c.Stats()
		if s.InFlight != 0 || s.Queued != 0 {
			t.Fatalf("not drained: %+v", s)
		}
	})
}

func BenchmarkConcurrencyAcquire(b *testing.B) {
	c := NewConcurrency(1 << 20)
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d, err := c.Acquire(ctx)
			if err != nil {
				b.Error(err)
				return
			}
			d(Success)
		}
	})
}
