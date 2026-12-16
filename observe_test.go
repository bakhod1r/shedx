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

type obsFake struct {
	done  atomic.Int32
	err   error
	stats Stats
}

func (f *obsFake) Acquire(context.Context) (Done, error) {
	if f.err != nil {
		return nil, f.err
	}
	return func(Outcome) { f.done.Add(1) }, nil
}
func (f *obsFake) Stats() Stats { return f.stats }

type obsRec struct {
	mu  sync.Mutex
	evs map[string][]Event
}

func newObsRec() *obsRec { return &obsRec{evs: map[string][]Event{}} }
func (r *obsRec) hook(name string) func(Event) {
	return func(e Event) {
		r.mu.Lock()
		r.evs[name] = append(r.evs[name], e)
		r.mu.Unlock()
	}
}
func (r *obsRec) hooks() Hooks {
	return Hooks{OnAdmit: r.hook("admit"), OnShed: r.hook("shed"), OnCancel: r.hook("cancel"), OnDone: r.hook("done")}
}
func (r *obsRec) get(n string) []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.evs[n]...)
}

func TestObserveHooksRealLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := newObsRec()
		c := NewConcurrency(1, WithQueue(1, time.Second))
		o := Observe(c, rec.hooks())
		ctx := WithPriority(context.Background(), PriorityHigh)

		d1, err := o.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if a := rec.get("admit"); len(a) != 1 || a[0].Wait != 0 || a[0].Priority != PriorityHigh {
			t.Fatalf("admit: %+v", a)
		}

		// Second waits in queue 300ms, then admitted.
		var d2 Done
		var err2 error
		fin := make(chan struct{})
		go func() { d2, err2 = o.Acquire(ctx); close(fin) }()
		synctest.Wait()
		// Third: queue full -> shed immediately.
		_, err3 := o.Acquire(ctx)
		if !errors.Is(err3, ErrShed) {
			t.Fatalf("want shed, got %v", err3)
		}
		if s := rec.get("shed"); len(s) != 1 || s[0].Err != err3 || s[0].Wait != 0 || s[0].Priority != PriorityHigh {
			t.Fatalf("shed: %+v", s)
		}

		time.Sleep(300 * time.Millisecond)
		time.Sleep(200 * time.Millisecond)
		d1(Success)
		<-fin
		if err2 != nil {
			t.Fatal(err2)
		}
		dn := rec.get("done")
		if len(dn) != 1 || dn[0].Latency != 500*time.Millisecond || dn[0].Outcome != Success {
			t.Fatalf("done1: %+v", dn)
		}
		if a := rec.get("admit"); len(a) != 2 || a[1].Wait != 500*time.Millisecond {
			t.Fatalf("admit2: %+v", a)
		}
		time.Sleep(7 * time.Millisecond)
		d2(Dropped)
		dn = rec.get("done")
		if len(dn) != 2 || dn[1].Latency != 7*time.Millisecond || dn[1].Wait != 500*time.Millisecond || dn[1].Outcome != Dropped {
			t.Fatalf("done2: %+v", dn)
		}

		// Cancel: occupy slot, wait with ctx that times out.
		d3, _ := o.Acquire(ctx)
		cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, err4 := o.Acquire(cctx)
		if err4 == nil || errors.Is(err4, ErrShed) {
			t.Fatalf("want cancel err, got %v", err4)
		}
		cv := rec.get("cancel")
		if len(cv) != 1 || cv[0].Err != err4 || cv[0].Wait != 100*time.Millisecond || cv[0].Priority != PriorityHigh {
			t.Fatalf("cancel: %+v", cv)
		}
		if len(rec.get("shed")) != 1 {
			t.Fatal("cancel counted as shed")
		}
		d3(Ignored)
	})
}

func TestObserveDoneOnce(t *testing.T) {
	f := &obsFake{}
	rec := newObsRec()
	o := Observe(f, rec.hooks())
	d, err := o.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
	d(Dropped)
	d(Ignored)
	if n := len(rec.get("done")); n != 1 {
		t.Fatalf("OnDone %d", n)
	}
	if n := f.done.Load(); n != 1 {
		t.Fatalf("inner done %d", n)
	}
	if rec.get("done")[0].Outcome != Success {
		t.Fatal("outcome")
	}
}

func TestObserveDoneOrder(t *testing.T) {
	c := NewConcurrency(1)
	var inFlight int
	o := Observe(c, Hooks{OnDone: func(Event) { inFlight = c.Stats().InFlight }})
	d, _ := o.Acquire(context.Background())
	d(Success)
	if inFlight != 0 {
		t.Fatalf("slot not freed before OnDone: %d", inFlight)
	}
}

func TestObserveNilHookCombinations(t *testing.T) {
	noop := func(Event) {}
	for mask := 0; mask < 16; mask++ {
		var h Hooks
		if mask&1 != 0 {
			h.OnAdmit = noop
		}
		if mask&2 != 0 {
			h.OnShed = noop
		}
		if mask&4 != 0 {
			h.OnCancel = noop
		}
		if mask&8 != 0 {
			h.OnDone = noop
		}
		for _, e := range []error{nil, ErrLimitExceeded, context.Canceled} {
			f := &obsFake{err: e}
			o := Observe(f, h)
			d, err := o.Acquire(context.Background())
			if err != e {
				t.Fatalf("mask %d: err %v want %v", mask, err, e)
			}
			if e == nil {
				d(Success)
				d(Success)
				if want := int32(1); mask&8 == 0 {
					want = 2 // unwrapped: inner Done is called directly
					if f.done.Load() != want {
						t.Fatalf("mask %d: inner done %d", mask, f.done.Load())
					}
				} else if f.done.Load() != want {
					t.Fatalf("mask %d: inner done %d", mask, f.done.Load())
				}
			}
		}
	}
}

func TestObserveOnlyDoneHasWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ev Event
		var mu sync.Mutex
		c := NewConcurrency(1, WithQueue(1, time.Second))
		o := Observe(c, Hooks{OnDone: func(e Event) {
			if e.Priority == PriorityLow {
				mu.Lock()
				ev = e
				mu.Unlock()
			}
		}})
		d1, _ := o.Acquire(context.Background())
		go func() { time.Sleep(40 * time.Millisecond); d1(Success) }()
		d2, err := o.Acquire(WithPriority(context.Background(), PriorityLow))
		if err != nil {
			t.Fatal(err)
		}
		d2(Success)
		mu.Lock()
		defer mu.Unlock()
		if ev.Wait != 40*time.Millisecond || ev.Priority != PriorityLow {
			t.Fatalf("%+v", ev)
		}
	})
}

func TestObserveNoHooksReturnsSame(t *testing.T) {
	f := &obsFake{}
	if got := Observe(f, Hooks{}); got != Shedder(f) {
		t.Fatal("not same value")
	}
}

func TestObserveNilShedderPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	Observe(nil, Hooks{})
}

func TestObserveOnDoneNilReturnsInnerDone(t *testing.T) {
	f := &obsFake{}
	o := Observe(f, Hooks{OnAdmit: func(Event) {}})
	d, _ := o.Acquire(context.Background())
	d(Success)
	d(Success) // inner Done semantics are the inner's own; fake counts raw calls
	if f.done.Load() != 2 {
		t.Fatalf("inner Done was wrapped: %d", f.done.Load())
	}
}

func TestObserveStatsPassthrough(t *testing.T) {
	want := Stats{Limit: 3, InFlight: 2, Queued: 1, Admitted: 9, Shed: 4}
	o := Observe(&obsFake{stats: want}, Hooks{OnDone: func(Event) {}})
	if got := o.Stats(); got != want {
		t.Fatalf("%+v", got)
	}
}

func TestObservePriorityFromContext(t *testing.T) {
	for _, p := range []Priority{PriorityCritical, PriorityHigh, PriorityNormal, PriorityLow} {
		rec := newObsRec()
		o := Observe(&obsFake{}, rec.hooks())
		d, _ := o.Acquire(WithPriority(context.Background(), p))
		d(Success)
		if rec.get("admit")[0].Priority != p || rec.get("done")[0].Priority != p {
			t.Fatalf("priority %d", p)
		}
	}
	rec := newObsRec()
	o := Observe(&obsFake{}, rec.hooks())
	d, _ := o.Acquire(context.Background())
	d(Success)
	if rec.get("admit")[0].Priority != PriorityNormal {
		t.Fatal("default priority")
	}
}

func TestObserveNested(t *testing.T) {
	f := &obsFake{}
	a, b := newObsRec(), newObsRec()
	o := Observe(Observe(f, a.hooks()), b.hooks())
	d, _ := o.Acquire(context.Background())
	d(Dropped)
	d(Dropped)
	for _, r := range []*obsRec{a, b} {
		if len(r.get("admit")) != 1 || len(r.get("done")) != 1 {
			t.Fatalf("hooks: %+v", r.evs)
		}
	}
	if f.done.Load() != 1 {
		t.Fatalf("inner done %d", f.done.Load())
	}
}

func TestObserveStress(t *testing.T) {
	var admits, dones, sheds atomic.Int64
	c := NewConcurrency(4, WithQueue(4, time.Second))
	o := Observe(c, Hooks{
		OnAdmit: func(Event) { admits.Add(1) },
		OnShed:  func(Event) { sheds.Add(1) },
		OnDone:  func(Event) { dones.Add(1) },
	})
	var wg sync.WaitGroup
	var calls atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				d, err := o.Acquire(context.Background())
				calls.Add(1)
				if err != nil {
					continue
				}
				d(Success)
				d(Success)
			}
		}()
	}
	wg.Wait()
	if admits.Load() != dones.Load() {
		t.Fatalf("admits %d dones %d", admits.Load(), dones.Load())
	}
	if admits.Load()+sheds.Load() != calls.Load() {
		t.Fatalf("admits %d + sheds %d != calls %d", admits.Load(), sheds.Load(), calls.Load())
	}
	if st := o.Stats(); st.InFlight != 0 {
		t.Fatalf("inflight %d", st.InFlight)
	}
}

func BenchmarkObserveAcquire(b *testing.B) {
	ctx := context.Background()
	run := func(b *testing.B, s Shedder) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			d, err := s.Acquire(ctx)
			if err == nil {
				d(Success)
			}
		}
	}
	noop := func(Event) {}
	b.Run("baseline", func(b *testing.B) { run(b, NewConcurrency(1024)) })
	b.Run("admit", func(b *testing.B) { run(b, Observe(NewConcurrency(1024), Hooks{OnAdmit: noop})) })
	b.Run("done", func(b *testing.B) { run(b, Observe(NewConcurrency(1024), Hooks{OnDone: noop})) })
	b.Run("all", func(b *testing.B) {
		run(b, Observe(NewConcurrency(1024), Hooks{OnAdmit: noop, OnShed: noop, OnCancel: noop, OnDone: noop}))
	})
}
