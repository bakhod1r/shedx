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

const (
	codelTestTarget   = 10 * time.Millisecond
	codelTestInterval = 100 * time.Millisecond
)

type codelRes struct {
	done Done
	err  error
}

// codelCall is an Acquire running in its own goroutine.
type codelCall struct{ ch chan codelRes }

// codelStart runs c.Acquire in a goroutine and waits until it is queued or finished.
func codelStart(ctx context.Context, c *CoDel) *codelCall {
	call := &codelCall{ch: make(chan codelRes, 1)}
	go func() {
		d, err := c.Acquire(ctx)
		call.ch <- codelRes{d, err}
	}()
	synctest.Wait()
	return call
}

func (k *codelCall) pending() bool {
	synctest.Wait()
	return len(k.ch) == 0
}

func (k *codelCall) result(t *testing.T) codelRes {
	t.Helper()
	synctest.Wait()
	select {
	case r := <-k.ch:
		return r
	default:
		t.Fatal("acquire still pending")
		return codelRes{}
	}
}

func (k *codelCall) wantAdmitted(t *testing.T) Done {
	t.Helper()
	r := k.result(t)
	if r.err != nil || r.done == nil {
		t.Fatalf("want admitted, got done=%v err=%v", r.done != nil, r.err)
	}
	return r.done
}

func (k *codelCall) wantErr(t *testing.T, want error) {
	t.Helper()
	r := k.result(t)
	if !errors.Is(r.err, want) || r.done != nil {
		t.Fatalf("want err %v with nil done, got done=%v err=%v", want, r.done != nil, r.err)
	}
}

func codelSleep(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func codelNew(limit int, queue int) *CoDel {
	return NewCoDel(limit,
		WithCoDelTarget(codelTestTarget),
		WithCoDelInterval(codelTestInterval),
		WithCoDelQueueSize(queue))
}

func codelMustAcquire(t *testing.T, c *CoDel) Done {
	t.Helper()
	d, err := c.Acquire(context.Background())
	if err != nil || d == nil {
		t.Fatalf("Acquire: done=%v err=%v", d != nil, err)
	}
	return d
}

func codelWantStats(t *testing.T, c *CoDel, want Stats) {
	t.Helper()
	if got := c.Stats(); got != want {
		t.Fatalf("Stats = %+v, want %+v", got, want)
	}
}

// codelOverload brings a limit-1 limiter to t=101ms overloaded: the slot is held
// (returned Done) and one waiter queued since t=50ms is still pending. The
// first waiter (t=0) has timed out. Stats: Admitted 1, Shed 1, Queued 1.
func codelOverload(t *testing.T, c *CoDel) (hold Done, w1 *codelCall) {
	t.Helper()
	hold = codelMustAcquire(t, c)
	w0 := codelStart(context.Background(), c)
	codelSleep(50 * time.Millisecond)
	w1 = codelStart(context.Background(), c)
	codelSleep(51 * time.Millisecond)
	w0.wantErr(t, ErrQueueTimeout)
	if !w1.pending() {
		t.Fatal("w1 should still be queued")
	}
	codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1, Shed: 1})
	return hold, w1
}

func TestCoDelImmediateAdmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(2, 4)
		codelWantStats(t, c, Stats{Limit: 2})
		d1 := codelMustAcquire(t, c)
		codelWantStats(t, c, Stats{Limit: 2, InFlight: 1, Admitted: 1})
		d2 := codelMustAcquire(t, c)
		codelWantStats(t, c, Stats{Limit: 2, InFlight: 2, Admitted: 2})
		d1(Success)
		codelWantStats(t, c, Stats{Limit: 2, InFlight: 1, Admitted: 2})
		d2(Dropped)
		codelWantStats(t, c, Stats{Limit: 2, Admitted: 2})
	})
}

func TestCoDelQueueFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 1)
		hold := codelMustAcquire(t, c)
		w := codelStart(context.Background(), c)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		_, err := c.Acquire(context.Background())
		if err != ErrQueueFull {
			t.Fatalf("err = %v, want ErrQueueFull", err)
		}
		if !errors.Is(err, ErrShed) {
			t.Fatal("ErrQueueFull must match ErrShed")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1, Shed: 1})

		hold(Success)
		d := w.wantAdmitted(t)
		d(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 2, Shed: 1})
	})
}

func TestCoDelHealthyTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		hold := codelMustAcquire(t, c)
		w := codelStart(context.Background(), c)

		codelSleep(codelTestInterval - time.Millisecond)
		if !w.pending() {
			t.Fatal("waiter gave up before interval")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		codelSleep(time.Millisecond)
		w.wantErr(t, ErrQueueTimeout)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 1})

		hold(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 1, Shed: 1})
	})
}

func TestCoDelHealthyFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 8)
		hold := codelMustAcquire(t, c)
		a := codelStart(context.Background(), c)
		codelSleep(time.Millisecond)
		b := codelStart(context.Background(), c)
		codelSleep(time.Millisecond)
		d := codelStart(context.Background(), c)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 3, Admitted: 1})

		hold(Success)
		doneA := a.wantAdmitted(t)
		if !b.pending() || !d.pending() {
			t.Fatal("only the oldest waiter may be admitted")
		}
		doneA(Success)
		doneB := b.wantAdmitted(t)
		if !d.pending() {
			t.Fatal("d admitted early")
		}
		doneB(Success)
		doneD := d.wantAdmitted(t)
		doneD(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 4})
	})
}

func TestCoDelOverloadedTargetTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 8)
		hold, w1 := codelOverload(t, c)

		w2 := codelStart(context.Background(), c)
		codelSleep(codelTestTarget - time.Millisecond)
		if !w2.pending() {
			t.Fatal("w2 timed out before target")
		}
		codelSleep(time.Millisecond)
		w2.wantErr(t, ErrQueueTimeout)
		if !w1.pending() {
			t.Fatal("w1 (interval timeout) should still be queued")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1, Shed: 2})
		hold(Success)
	})
}

func TestCoDelOverloadedLIFOAndStaleShed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 8)
		hold, w1 := codelOverload(t, c)

		w2 := codelStart(context.Background(), c)
		codelSleep(time.Millisecond)
		w3 := codelStart(context.Background(), c)
		codelSleep(time.Millisecond)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 3, Admitted: 1, Shed: 1})

		hold(Success) // newest (w3) first
		d3 := w3.wantAdmitted(t)
		if !w2.pending() || !w1.pending() {
			t.Fatal("LIFO: only newest waiter may be admitted")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 2, Shed: 1})

		d3(Success) // then w2
		d2 := w2.wantAdmitted(t)
		if !w1.pending() {
			t.Fatal("w1 admitted out of order")
		}

		d2(Success) // w1 waited ~53ms > target: shed at dequeue, not admitted
		w1.wantErr(t, ErrQueueTimeout)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 3, Shed: 2})
	})
}

func TestCoDelRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 8)
		hold, w1 := codelOverload(t, c)
		hold(Success)
		w1.wantErr(t, ErrQueueTimeout) // stale (51ms > target), shed at dequeue
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 1, Shed: 2})

		// Queue is empty again: healthy, interval timeout, FIFO.
		hold = codelMustAcquire(t, c)
		a := codelStart(context.Background(), c)
		codelSleep(codelTestInterval / 2) // well past target, still queued
		if !a.pending() {
			t.Fatal("healthy waiter must be allowed to wait up to interval")
		}
		b := codelStart(context.Background(), c)
		hold(Success)
		doneA := a.wantAdmitted(t) // FIFO, a is ~50ms old but within interval
		if !b.pending() {
			t.Fatal("b admitted out of order")
		}
		doneA(Success)
		b.wantAdmitted(t)(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 4, Shed: 2})

		// Interval timeout applies again.
		hold = codelMustAcquire(t, c)
		d := codelStart(context.Background(), c)
		codelSleep(codelTestInterval - time.Millisecond)
		if !d.pending() {
			t.Fatal("timed out before interval after recovery")
		}
		codelSleep(time.Millisecond)
		d.wantErr(t, ErrQueueTimeout)
		hold(Success)
	})
}

func TestCoDelContextCancelWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		hold := codelMustAcquire(t, c)
		ctx, cancel := context.WithCancel(context.Background())
		w := codelStart(ctx, c)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		cancel()
		synctest.Wait()
		r := w.result(t)
		if r.done != nil || r.err != context.Canceled {
			t.Fatalf("got done=%v err=%v, want nil, context.Canceled", r.done != nil, r.err)
		}
		if errors.Is(r.err, ErrShed) {
			t.Fatal("ctx error must not match ErrShed")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1})

		// Removed waiter must not receive the slot or fire a stale timer.
		hold(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 1})
		codelSleep(2 * codelTestInterval)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 1})
	})
}

func TestCoDelContextDeadlineWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		hold := codelMustAcquire(t, c)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		w := codelStart(ctx, c)
		codelSleep(20 * time.Millisecond)
		r := w.result(t)
		if !errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, ErrShed) {
			t.Fatalf("err = %v, want DeadlineExceeded not ErrShed", r.err)
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 1})
		hold(Success)
	})
}

func TestCoDelAlreadyCancelledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		d, err := c.Acquire(ctx) // free slot, still refused
		if d != nil || err != context.Canceled {
			t.Fatalf("got done=%v err=%v", d != nil, err)
		}
		codelWantStats(t, c, Stats{Limit: 1})
	})
}

func TestCoDelNoBarging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		hold := codelMustAcquire(t, c)
		a := codelStart(context.Background(), c)

		hold(Success)
		// Slot was handed to a directly, before a's goroutine even ran.
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 2})
		b := codelStart(context.Background(), c)
		if !b.pending() {
			t.Fatal("new arrival barged into a held slot")
		}
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 2})
		a.wantAdmitted(t)(Success)
		b.wantAdmitted(t)(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 3})
	})
}

func TestCoDelDoneIdempotent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := codelNew(1, 4)
		hold := codelMustAcquire(t, c)
		hold(Success)
		hold(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 1})

		hold = codelMustAcquire(t, c)
		w := codelStart(context.Background(), c)
		hold(Success)
		hold(Dropped) // must not free the slot now owned by w
		dw := w.wantAdmitted(t)
		codelWantStats(t, c, Stats{Limit: 1, InFlight: 1, Admitted: 3})
		x := codelStart(context.Background(), c)
		if !x.pending() {
			t.Fatal("double Done freed an extra slot")
		}
		dw(Success)
		x.wantAdmitted(t)(Success)
		codelWantStats(t, c, Stats{Limit: 1, Admitted: 4})
	})
}

func TestCoDelErrorsMatchShed(t *testing.T) {
	for _, e := range []error{ErrQueueFull, ErrQueueTimeout} {
		if !errors.Is(e, ErrShed) {
			t.Errorf("%v should match ErrShed", e)
		}
	}
	if errors.Is(context.Canceled, ErrShed) || errors.Is(context.DeadlineExceeded, ErrShed) {
		t.Error("ctx errors must not match ErrShed")
	}
}

func TestCoDelConstructorPanics(t *testing.T) {
	tests := []struct {
		name  string
		limit int
		opts  []CoDelOption
	}{
		{"limit zero", 0, nil},
		{"limit negative", -1, nil},
		{"target zero", 1, []CoDelOption{WithCoDelTarget(0)}},
		{"target negative", 1, []CoDelOption{WithCoDelTarget(-time.Millisecond)}},
		{"interval below target", 1, []CoDelOption{WithCoDelTarget(10 * time.Millisecond), WithCoDelInterval(9 * time.Millisecond)}},
		{"queue zero", 1, []CoDelOption{WithCoDelQueueSize(0)}},
		{"queue negative", 1, []CoDelOption{WithCoDelQueueSize(-3)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			NewCoDel(tt.limit, tt.opts...)
		})
	}
}

func TestCoDelIntervalEqualsTargetAccepted(t *testing.T) {
	c := NewCoDel(1,
		WithCoDelTarget(7*time.Millisecond),
		WithCoDelInterval(7*time.Millisecond),
		WithCoDelQueueSize(1))
	if c == nil || c.Stats().Limit != 1 {
		t.Fatal("constructor result invalid")
	}
}

func TestCoDelDefaults(t *testing.T) {
	c := NewCoDel(3)
	if c.target != 5*time.Millisecond || c.interval != 100*time.Millisecond || c.maxQueue != 1024 {
		t.Fatalf("defaults = %v %v %d", c.target, c.interval, c.maxQueue)
	}
}

func TestCoDelStress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			limit = 4
			total = 300
		)
		c := codelNew(limit, 50)
		var (
			cur, maxSeen          atomic.Int64
			ok, shed, ctxErr, bad atomic.Int64
			wg                    sync.WaitGroup
		)
		for i := range total {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx := context.Background()
				if i%3 == 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 2*time.Millisecond)
					defer cancel()
				}
				done, err := c.Acquire(ctx)
				switch {
				case err == nil:
					n := cur.Add(1)
					for {
						m := maxSeen.Load()
						if n <= m || maxSeen.CompareAndSwap(m, n) {
							break
						}
					}
					time.Sleep(time.Millisecond)
					cur.Add(-1)
					done(Success)
					done(Success)
					ok.Add(1)
				case errors.Is(err, ErrShed):
					shed.Add(1)
				case errors.Is(err, context.DeadlineExceeded):
					ctxErr.Add(1)
				default:
					bad.Add(1)
				}
			}()
		}
		wg.Wait()

		if bad.Load() != 0 {
			t.Errorf("%d unexpected errors", bad.Load())
		}
		if maxSeen.Load() > limit {
			t.Errorf("in-flight peaked at %d, limit %d", maxSeen.Load(), limit)
		}
		if ok.Load()+shed.Load()+ctxErr.Load() != total {
			t.Errorf("outcomes %d+%d+%d != %d", ok.Load(), shed.Load(), ctxErr.Load(), total)
		}
		st := c.Stats()
		if st.InFlight != 0 || st.Queued != 0 {
			t.Errorf("not drained: %+v", st)
		}
		if st.Admitted != uint64(ok.Load()) || st.Shed != uint64(shed.Load()) {
			t.Errorf("stats %+v disagree with ok=%d shed=%d", st, ok.Load(), shed.Load())
		}
		if ok.Load() == 0 || shed.Load() == 0 {
			t.Errorf("stress did not exercise both paths: ok=%d shed=%d", ok.Load(), shed.Load())
		}
	})
}

func BenchmarkCoDelAcquire(b *testing.B) {
	c := NewCoDel(1 << 20)
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			done, err := c.Acquire(ctx)
			if err != nil {
				b.Error(err)
				return
			}
			done(Success)
		}
	})
}
