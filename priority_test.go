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

// prioResult is the outcome of one Acquire call.
type prioResult struct {
	done Done
	err  error
}

// prioCall is an Acquire running in its own goroutine.
type prioCall struct {
	ch     chan prioResult
	cancel context.CancelFunc
	res    *prioResult
}

// prioStart launches Acquire at priority p and waits until it is either
// finished or durably blocked. It must run inside a synctest bubble.
func prioStart(t *testing.T, s *PriorityShedder, p Priority) *prioCall {
	ctx, cancel := context.WithCancel(WithPriority(context.Background(), p))
	c := &prioCall{ch: make(chan prioResult, 1), cancel: cancel}
	t.Cleanup(cancel)
	go func() {
		d, err := s.Acquire(ctx)
		c.ch <- prioResult{d, err}
	}()
	synctest.Wait()
	return c
}

// poll reports whether the call finished. It settles the bubble first.
func (c *prioCall) poll() bool {
	synctest.Wait()
	if c.res != nil {
		return true
	}
	select {
	case r := <-c.ch:
		c.res = &r
		return true
	default:
		return false
	}
}

func (c *prioCall) mustPend(t *testing.T, name string) {
	t.Helper()
	if c.poll() {
		t.Fatalf("%s: finished early (err=%v), want still queued", name, c.res.err)
	}
}

func (c *prioCall) mustDone(t *testing.T, name string) Done {
	t.Helper()
	if !c.poll() {
		t.Fatalf("%s: still queued, want admitted", name)
	}
	if c.res.err != nil {
		t.Fatalf("%s: err = %v, want admitted", name, c.res.err)
	}
	return c.res.done
}

func (c *prioCall) mustErr(t *testing.T, name string, want error) {
	t.Helper()
	if !c.poll() {
		t.Fatalf("%s: still queued, want error %v", name, want)
	}
	if !errors.Is(c.res.err, want) {
		t.Fatalf("%s: err = %v, want %v", name, c.res.err, want)
	}
	if c.res.done != nil {
		t.Fatalf("%s: non-nil Done returned with error", name)
	}
}

// prioAcq acquires synchronously at priority p (must not block).
func prioAcq(t *testing.T, s *PriorityShedder, p Priority) Done {
	t.Helper()
	d, err := s.Acquire(WithPriority(context.Background(), p))
	if err != nil {
		t.Fatalf("Acquire(%d): %v", p, err)
	}
	if d == nil {
		t.Fatalf("Acquire(%d): nil Done", p)
	}
	return d
}

func prioStats(t *testing.T, s *PriorityShedder, want Stats) {
	t.Helper()
	if got := s.Stats(); got != want {
		t.Fatalf("Stats = %+v, want %+v", got, want)
	}
}

func prioPanics(f func()) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	f()
	return false
}

func TestPrioPriorityFromDefault(t *testing.T) {
	if got := PriorityFrom(context.Background()); got != PriorityNormal {
		t.Fatalf("default = %d, want Normal", got)
	}
	for _, p := range []Priority{PriorityCritical, PriorityHigh, PriorityNormal, PriorityLow} {
		if got := PriorityFrom(WithPriority(context.Background(), p)); got != p {
			t.Fatalf("PriorityFrom = %d, want %d", got, p)
		}
	}
	// Innermost value wins.
	ctx := WithPriority(WithPriority(context.Background(), PriorityLow), PriorityHigh)
	if got := PriorityFrom(ctx); got != PriorityHigh {
		t.Fatalf("nested = %d, want High", got)
	}
}

func TestPrioNoPriorityIsNormal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// limit 3, reserve 1 for High: Normal may use 2 slots.
		s := NewPriority(3, WithReserved(PriorityHigh, 1), WithPriorityQueue(4, time.Hour))
		for range 2 {
			if _, err := s.Acquire(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		w := prioStart(t, s, PriorityNormal)
		w.mustPend(t, "normal")
		// An un-tagged context must behave exactly like Normal.
		d, err := s.Acquire(WithPriority(context.Background(), PriorityHigh))
		if err != nil || d == nil {
			t.Fatalf("high: %v", err)
		}
	})
}

func TestPrioImmediateAdmit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(2)
		prioStats(t, s, Stats{Limit: 2})
		d1 := prioAcq(t, s, PriorityLow)
		d2 := prioAcq(t, s, PriorityNormal)
		prioStats(t, s, Stats{Limit: 2, InFlight: 2, Admitted: 2})
		w := prioStart(t, s, PriorityCritical)
		w.mustPend(t, "third")
		prioStats(t, s, Stats{Limit: 2, InFlight: 2, Queued: 1, Admitted: 2})
		d1(Success)
		w.mustDone(t, "third")
		prioStats(t, s, Stats{Limit: 2, InFlight: 2, Admitted: 3})
		d2(Success)
	})
}

func TestPrioDequeueOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(16, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)

		arrivals := []struct {
			name string
			p    Priority
		}{
			{"low", PriorityLow},
			{"normal1", PriorityNormal},
			{"high", PriorityHigh},
			{"critical", PriorityCritical},
			{"normal2", PriorityNormal},
			{"low2", PriorityLow},
			{"critical2", PriorityCritical},
		}
		calls := make([]*prioCall, len(arrivals))
		for i, a := range arrivals {
			calls[i] = prioStart(t, s, a.p)
			calls[i].mustPend(t, a.name)
		}
		// Most important first, FIFO within a level.
		wantOrder := []int{3, 6, 2, 1, 4, 0, 5}
		cur := holder
		for step, idx := range wantOrder {
			cur(Success)
			synctest.Wait()
			var ready []int
			for i, c := range calls {
				if c.res == nil && c.poll() {
					ready = append(ready, i)
				}
			}
			if len(ready) != 1 || ready[0] != idx {
				t.Fatalf("step %d: granted %v, want [%d] (%s)", step, ready, idx, arrivals[idx].name)
			}
			cur = calls[idx].mustDone(t, arrivals[idx].name)
		}
		cur(Success)
		prioStats(t, s, Stats{Limit: 1, Admitted: 8})
	})
}

func TestPrioEvictsNewestOfLeastImportant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(3, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		low1 := prioStart(t, s, PriorityLow)
		low2 := prioStart(t, s, PriorityLow)
		norm := prioStart(t, s, PriorityNormal)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 3, Admitted: 1})

		// High is strictly more important than Low: evicts the newest Low.
		high := prioStart(t, s, PriorityHigh)
		low2.mustErr(t, "low2", ErrEvicted)
		low1.mustPend(t, "low1")
		norm.mustPend(t, "norm")
		high.mustPend(t, "high")
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 3, Admitted: 1, Shed: 1})

		// Critical evicts the remaining Low.
		crit := prioStart(t, s, PriorityCritical)
		low1.mustErr(t, "low1", ErrEvicted)
		// Now queue is Normal, High, Critical. Another Critical evicts Normal.
		crit2 := prioStart(t, s, PriorityCritical)
		norm.mustErr(t, "norm", ErrEvicted)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 3, Admitted: 1, Shed: 3})

		// Survivors drain in priority order.
		holder(Success)
		d := crit.mustDone(t, "crit")
		crit2.mustPend(t, "crit2")
		d(Success)
		d = crit2.mustDone(t, "crit2")
		high.mustPend(t, "high")
		d(Success)
		d = high.mustDone(t, "high")
		d(Success)
		prioStats(t, s, Stats{Limit: 1, Admitted: 4, Shed: 3})
	})
}

func TestPrioQueueFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(2, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		n := prioStart(t, s, PriorityNormal)
		h := prioStart(t, s, PriorityHigh)

		// Least important waiter is Normal. Normal and Low newcomers are not
		// strictly more important, so they are rejected.
		for _, p := range []Priority{PriorityNormal, PriorityLow, Priority(77)} {
			d, err := s.Acquire(WithPriority(context.Background(), p))
			if d != nil || !errors.Is(err, ErrQueueFull) || !errors.Is(err, ErrShed) {
				t.Fatalf("p=%d: got (%v, %v), want ErrQueueFull", p, d != nil, err)
			}
		}
		n.mustPend(t, "n")
		h.mustPend(t, "h")
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 1, Shed: 3})
		holder(Success)
		h.mustDone(t, "h")
	})
}

func TestPrioQueueFullAllCritical(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(1, time.Hour))
		holder := prioAcq(t, s, PriorityCritical)
		w := prioStart(t, s, PriorityCritical)
		_, err := s.Acquire(WithPriority(context.Background(), PriorityCritical))
		if !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v, want ErrQueueFull (equal priority never evicts)", err)
		}
		w.mustPend(t, "w")
		holder(Success)
		w.mustDone(t, "w")
	})
}

func TestPrioQueueTimeoutDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1)
		holder := prioAcq(t, s, PriorityNormal)
		w := prioStart(t, s, PriorityLow)
		time.Sleep(999 * time.Millisecond)
		w.mustPend(t, "before deadline")
		time.Sleep(time.Millisecond)
		w.mustErr(t, "at deadline", ErrQueueTimeout)
		if !errors.Is(w.res.err, ErrShed) {
			t.Fatalf("timeout does not match ErrShed: %v", w.res.err)
		}
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 1})
		holder(Success)
		prioStats(t, s, Stats{Limit: 1, Admitted: 1, Shed: 1})
	})
}

func TestPrioQueueTimeoutCustom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(4, 50*time.Millisecond))
		holder := prioAcq(t, s, PriorityNormal)
		a := prioStart(t, s, PriorityNormal)
		time.Sleep(30 * time.Millisecond)
		b := prioStart(t, s, PriorityNormal)
		time.Sleep(20 * time.Millisecond)
		a.mustErr(t, "a", ErrQueueTimeout)
		b.mustPend(t, "b")
		time.Sleep(30 * time.Millisecond)
		b.mustErr(t, "b", ErrQueueTimeout)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 2})
		holder(Success)
	})
}

func TestPrioQueueTimeoutLosesToGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(4, 50*time.Millisecond))
		holder := prioAcq(t, s, PriorityNormal)
		w := prioStart(t, s, PriorityNormal)
		time.Sleep(49 * time.Millisecond)
		holder(Success)
		d := w.mustDone(t, "w")
		time.Sleep(time.Second) // stale timer must not fire anything
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 2})
		d(Success)
	})
}

func TestPrioNoMaxWaitIsContextOnly(t *testing.T) {
	for _, mw := range []time.Duration{0, -time.Second} {
		t.Run(mw.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewPriority(1, WithPriorityQueue(4, mw))
				holder := prioAcq(t, s, PriorityNormal)
				w := prioStart(t, s, PriorityNormal)
				time.Sleep(24 * time.Hour)
				w.mustPend(t, "after 24h")
				w.cancel()
				w.mustErr(t, "cancel", context.Canceled)
				if errors.Is(w.res.err, ErrShed) {
					t.Fatal("ctx error must not match ErrShed")
				}
				prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1})
				holder(Success)
			})
		})
	}
}

func TestPrioReservedSlots(t *testing.T) {
	newS := func() *PriorityShedder {
		return NewPriority(10, WithReserved(PriorityHigh, 2), WithPriorityQueue(8, time.Hour))
	}

	t.Run("normal and low stop at 8", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newS()
			var held []Done
			for i := range 8 {
				p := PriorityNormal
				if i%2 == 1 {
					p = PriorityLow
				}
				held = append(held, prioAcq(t, s, p))
			}
			n := prioStart(t, s, PriorityNormal)
			l := prioStart(t, s, PriorityLow)
			n.mustPend(t, "normal")
			l.mustPend(t, "low")
			// High and Critical use the reserved slots.
			held = append(held, prioAcq(t, s, PriorityHigh), prioAcq(t, s, PriorityCritical))
			prioStats(t, s, Stats{Limit: 10, InFlight: 10, Queued: 2, Admitted: 10})
			// An 11th High has to wait for a slot.
			h := prioStart(t, s, PriorityHigh)
			h.mustPend(t, "high11")
			// Free a reserved-slot holder: the High waiter takes it, Normal/Low do not.
			held[8](Success)
			h.mustDone(t, "high11")
			n.mustPend(t, "normal")
			l.mustPend(t, "low")
		})
	})

	t.Run("low not granted reserved slot but critical admitted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newS()
			var norm []Done
			for range 8 {
				norm = append(norm, prioAcq(t, s, PriorityNormal))
			}
			h1 := prioAcq(t, s, PriorityHigh)
			h2 := prioAcq(t, s, PriorityHigh)
			low := prioStart(t, s, PriorityLow)
			low.mustPend(t, "low")

			h1(Success) // inflight 9: slot is reserved, Low must not take it.
			low.mustPend(t, "low after h1 done")
			prioStats(t, s, Stats{Limit: 10, InFlight: 9, Queued: 1, Admitted: 10})

			// A Critical arrival still gets the reserved slot immediately.
			crit := prioAcq(t, s, PriorityCritical)
			prioStats(t, s, Stats{Limit: 10, InFlight: 10, Queued: 1, Admitted: 11})
			low.mustPend(t, "low after critical")

			h2(Success)
			crit(Success)
			norm[0](Success) // inflight 7 < 8: Low granted
			low.mustDone(t, "low")
			prioStats(t, s, Stats{Limit: 10, InFlight: 8, Admitted: 12})
		})
	})

	t.Run("low granted only below eight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newS()
			var norm []Done
			for range 8 {
				norm = append(norm, prioAcq(t, s, PriorityNormal))
			}
			h1 := prioAcq(t, s, PriorityHigh)
			h2 := prioAcq(t, s, PriorityHigh)
			low := prioStart(t, s, PriorityLow)
			h1(Success)
			h2(Success)
			low.mustPend(t, "inflight 8")
			norm[0](Success) // inflight 7 < 8: Low granted
			low.mustDone(t, "inflight 7")
		})
	})
}

func TestPrioReservedHighPriorityWaiterBeatsLow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(3, WithReserved(PriorityHigh, 1), WithPriorityQueue(8, time.Hour))
		a := prioAcq(t, s, PriorityNormal)
		_ = prioAcq(t, s, PriorityNormal)
		_ = prioAcq(t, s, PriorityHigh) // takes the reserved slot
		low := prioStart(t, s, PriorityLow)
		high := prioStart(t, s, PriorityHigh)
		a(Success) // inflight 2: High may run (2 < 3), Low may not (2 < 2 false)
		high.mustDone(t, "high")
		low.mustPend(t, "low")
	})
}

func TestPrioReservedReplace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Only the last WithReserved counts: (High, 1), not (Critical, 2).
		s := NewPriority(3,
			WithReserved(PriorityCritical, 2),
			WithReserved(PriorityHigh, 1),
			WithPriorityQueue(4, time.Hour))
		prioAcq(t, s, PriorityNormal)
		prioAcq(t, s, PriorityNormal) // Normal may use 2 slots
		w := prioStart(t, s, PriorityNormal)
		w.mustPend(t, "third normal")
		prioAcq(t, s, PriorityHigh) // High reaches the full limit
		prioStats(t, s, Stats{Limit: 3, InFlight: 3, Queued: 1, Admitted: 3})
	})

	t.Run("later zero removes earlier reservation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewPriority(3, WithReserved(PriorityHigh, 2), WithReserved(PriorityHigh, 0))
			for range 3 {
				prioAcq(t, s, PriorityLow)
			}
			prioStats(t, s, Stats{Limit: 3, InFlight: 3, Admitted: 3})
		})
	})
}

func TestPrioPriorityClampedToLow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(2, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		wild := prioStart(t, s, Priority(200))
		low := prioStart(t, s, PriorityLow)
		// Same level as Low: FIFO, so wild is first.
		holder(Success)
		d := wild.mustDone(t, "wild")
		low.mustPend(t, "low")
		// Queue holds one Low; with another Low and a wild one the queue is full.
		extra := prioStart(t, s, PriorityLow)
		extra.mustPend(t, "extra")
		d2, err := s.Acquire(WithPriority(context.Background(), Priority(9)))
		if d2 != nil || !errors.Is(err, ErrQueueFull) {
			t.Fatalf("wild priority vs full Low queue: (%v, %v), want ErrQueueFull", d2 != nil, err)
		}
		// A Normal newcomer evicts a Low, proving the wild value sits at Low.
		norm := prioStart(t, s, PriorityNormal)
		extra.mustErr(t, "extra", ErrEvicted)
		d(Success)
		norm.mustDone(t, "norm")
	})

	t.Run("reserved priority clamped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Reserved priority above Low means everyone is eligible: no slot is held back.
			s := NewPriority(3, WithReserved(Priority(99), 1))
			for range 3 {
				prioAcq(t, s, PriorityLow)
			}
			prioStats(t, s, Stats{Limit: 3, InFlight: 3, Admitted: 3})
		})
	})
}

func TestPrioContextCancelWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(4, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		a := prioStart(t, s, PriorityNormal)
		b := prioStart(t, s, PriorityNormal)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 2, Admitted: 1})

		a.cancel()
		a.mustErr(t, "a", context.Canceled)
		if errors.Is(a.res.err, ErrShed) {
			t.Fatal("cancel matched ErrShed")
		}
		// Not counted as shed, waiter removed from the queue.
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		// Cancelled waiter must not consume the slot.
		holder(Success)
		b.mustDone(t, "b")
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 2})
	})
}

func TestPrioContextDeadlineWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(4, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		type res struct{ err error }
		ch := make(chan res, 1)
		go func() {
			_, err := s.Acquire(ctx)
			ch <- res{err}
		}()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		r := <-ch
		if !errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, ErrShed) {
			t.Fatalf("err = %v, want DeadlineExceeded and not ErrShed", r.err)
		}
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1})
		holder(Success)
	})
}

func TestPrioAlreadyCancelledContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(2)
		ctx, cancel := context.WithCancel(WithPriority(context.Background(), PriorityCritical))
		cancel()
		d, err := s.Acquire(ctx)
		if d != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("got (%v, %v), want (nil, Canceled)", d != nil, err)
		}
		if errors.Is(err, ErrShed) {
			t.Fatal("cancelled ctx matched ErrShed")
		}
		prioStats(t, s, Stats{Limit: 2})
	})
}

func TestPrioNoBarging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(8, time.Hour))
		holder := prioAcq(t, s, PriorityNormal)
		w1 := prioStart(t, s, PriorityNormal)
		w2 := prioStart(t, s, PriorityNormal) // equal priority, later: waits behind w1
		lowNew := prioStart(t, s, PriorityLow)
		w1.mustPend(t, "w1")
		w2.mustPend(t, "w2")
		lowNew.mustPend(t, "low")

		holder(Success)
		// The slot goes to the oldest waiter, atomically: a fresh arrival
		// of any priority sees a full limiter and queues.
		d1 := w1.mustDone(t, "w1")
		late := prioStart(t, s, PriorityNormal)
		late.mustPend(t, "late normal")
		w2.mustPend(t, "w2")
		d1(Success)
		d2 := w2.mustDone(t, "w2")
		late.mustPend(t, "late")
		d2(Success)
		d3 := late.mustDone(t, "late")
		lowNew.mustPend(t, "low")
		d3(Success)
		lowNew.mustDone(t, "low")
	})
}

func TestPrioDoneIdempotent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(2, WithPriorityQueue(4, time.Hour))
		d1 := prioAcq(t, s, PriorityNormal)
		d2 := prioAcq(t, s, PriorityNormal)
		d1(Success)
		d1(Dropped)
		d1(Ignored)
		prioStats(t, s, Stats{Limit: 2, InFlight: 1, Admitted: 2})
		// Extra Done calls must not free d2's slot.
		a := prioAcq(t, s, PriorityNormal)
		w := prioStart(t, s, PriorityNormal)
		w.mustPend(t, "w")
		d1(Success)
		w.mustPend(t, "w after stale done")
		d2(Success)
		w.mustDone(t, "w")
		a(Success)
	})
}

func TestPrioDoneConcurrentIdempotent(t *testing.T) {
	s := NewPriority(4)
	d := prioAcq(t, s, PriorityNormal)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d(Success)
		}()
	}
	wg.Wait()
	prioStats(t, s, Stats{Limit: 4, Admitted: 1})
}

func TestPrioErrShedMatching(t *testing.T) {
	for name, err := range map[string]error{
		"evicted": ErrEvicted,
		"full":    ErrQueueFull,
		"timeout": ErrQueueTimeout,
	} {
		if !errors.Is(err, ErrShed) {
			t.Errorf("%s: want errors.Is(err, ErrShed)", name)
		}
	}
	for name, err := range map[string]error{
		"canceled": context.Canceled,
		"deadline": context.DeadlineExceeded,
	} {
		if errors.Is(err, ErrShed) {
			t.Errorf("%s: must not match ErrShed", name)
		}
	}
	if errors.Is(ErrQueueFull, ErrEvicted) || errors.Is(ErrQueueTimeout, ErrQueueFull) {
		t.Error("distinct shed reasons must not match each other")
	}
}

func TestPrioPanics(t *testing.T) {
	tests := []struct {
		name string
		f    func()
		want bool
	}{
		{"limit 0", func() { NewPriority(0) }, true},
		{"limit negative", func() { NewPriority(-3) }, true},
		{"queue size 0", func() { NewPriority(2, WithPriorityQueue(0, time.Second)) }, true},
		{"queue size negative", func() { NewPriority(2, WithPriorityQueue(-1, time.Second)) }, true},
		{"reserved negative", func() { NewPriority(2, WithReserved(PriorityHigh, -1)) }, true},
		{"reserved == limit", func() { NewPriority(2, WithReserved(PriorityHigh, 2)) }, true},
		{"reserved > limit", func() { NewPriority(2, WithReserved(PriorityHigh, 5)) }, true},
		{"valid minimal", func() { NewPriority(1) }, false},
		{"reserved limit-1", func() { NewPriority(2, WithReserved(PriorityHigh, 1)) }, false},
		{"reserved 0", func() { NewPriority(1, WithReserved(PriorityHigh, 0)) }, false},
		{"queue size 1", func() { NewPriority(1, WithPriorityQueue(1, 0)) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := prioPanics(tt.f); got != tt.want {
				t.Fatalf("panicked = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPrioStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewPriority(1, WithPriorityQueue(1, time.Hour))
		prioStats(t, s, Stats{Limit: 1})
		holder := prioAcq(t, s, PriorityNormal)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1})

		a := prioStart(t, s, PriorityLow)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1})

		// Queue full, not more important: shed.
		if _, err := s.Acquire(WithPriority(context.Background(), PriorityLow)); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v", err)
		}
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1, Shed: 1})

		// Eviction counts as shed (once, for the victim).
		c := prioStart(t, s, PriorityNormal)
		a.mustErr(t, "a", ErrEvicted)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Queued: 1, Admitted: 1, Shed: 2})

		// Cancel is not shed.
		c.cancel()
		c.mustErr(t, "c", context.Canceled)
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 1, Shed: 2})

		// Grant from queue counts as admitted.
		d := prioStart(t, s, PriorityHigh)
		holder(Success)
		d.mustDone(t, "d")
		prioStats(t, s, Stats{Limit: 1, InFlight: 1, Admitted: 2, Shed: 2})
	})
}

func TestPrioStress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			limit = 4
			iters = 60
		)
		s := NewPriority(limit, WithPriorityQueue(8, 40*time.Millisecond))

		type counts struct{ total, shed, ok atomic.Int64 }
		var perPrio [prioLevels]counts
		workers := [prioLevels]int{PriorityCritical: 3, PriorityHigh: 6, PriorityNormal: 10, PriorityLow: 24}

		var inflight, maxInflight, unexpected atomic.Int64
		var wg sync.WaitGroup
		for p := range prioLevels {
			for range workers[p] {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ctx := WithPriority(context.Background(), Priority(p))
					for range iters {
						perPrio[p].total.Add(1)
						done, err := s.Acquire(ctx)
						if err != nil {
							if errors.Is(err, ErrShed) {
								perPrio[p].shed.Add(1)
							} else {
								unexpected.Add(1)
							}
							time.Sleep(time.Millisecond)
							continue
						}
						perPrio[p].ok.Add(1)
						n := inflight.Add(1)
						for {
							m := maxInflight.Load()
							if n <= m || maxInflight.CompareAndSwap(m, n) {
								break
							}
						}
						time.Sleep(10 * time.Millisecond)
						inflight.Add(-1)
						done(Success)
					}
				}()
			}
		}
		wg.Wait()

		if unexpected.Load() != 0 {
			t.Fatalf("%d non-shed errors", unexpected.Load())
		}
		if m := maxInflight.Load(); m > limit {
			t.Fatalf("max in-flight %d exceeds limit %d", m, limit)
		}
		st := s.Stats()
		if st.InFlight != 0 || st.Queued != 0 {
			t.Fatalf("did not drain: %+v", st)
		}
		var ok, shed int64
		for p := range prioLevels {
			ok += perPrio[p].ok.Load()
			shed += perPrio[p].shed.Load()
		}
		if int64(st.Admitted) != ok || int64(st.Shed) != shed {
			t.Fatalf("stats %+v disagree with observed ok=%d shed=%d", st, ok, shed)
		}
		rate := func(p Priority) float64 {
			c := &perPrio[p]
			return float64(c.shed.Load()) / float64(c.total.Load())
		}
		crit, low := rate(PriorityCritical), rate(PriorityLow)
		t.Logf("shed rate: critical=%.3f high=%.3f normal=%.3f low=%.3f",
			crit, rate(PriorityHigh), rate(PriorityNormal), low)
		if low == 0 {
			t.Fatal("no overload: low priority never shed")
		}
		if crit >= low {
			t.Fatalf("critical shed rate %.3f not lower than low %.3f", crit, low)
		}
	})
}

// TestPrioStressRealTime runs the limiter on the real clock and scheduler
// with random-ish interleavings to give the race detector something to chew.
func TestPrioStressRealTime(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	const limit = 3
	s := NewPriority(limit, WithPriorityQueue(4, 5*time.Millisecond))
	var inflight, over atomic.Int64
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := WithPriority(context.Background(), Priority(i%prioLevels))
			for j := range 100 {
				cctx := ctx
				var cancel context.CancelFunc = func() {}
				if j%7 == 0 {
					cctx, cancel = context.WithTimeout(ctx, time.Duration(j%3)*time.Millisecond)
				}
				d, err := s.Acquire(cctx)
				cancel()
				if err != nil {
					continue
				}
				if inflight.Add(1) > limit {
					over.Add(1)
				}
				inflight.Add(-1)
				d(Success)
			}
		}()
	}
	wg.Wait()
	if over.Load() != 0 {
		t.Fatalf("in-flight exceeded limit %d times", over.Load())
	}
	if st := s.Stats(); st.InFlight != 0 || st.Queued != 0 {
		t.Fatalf("did not drain: %+v", st)
	}
}

func BenchmarkPriorityAcquire(b *testing.B) {
	s := NewPriority(1 << 20)
	ctx := WithPriority(context.Background(), PriorityNormal)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d, err := s.Acquire(ctx)
			if err != nil {
				b.Error(err)
				return
			}
			d(Success)
		}
	})
}
