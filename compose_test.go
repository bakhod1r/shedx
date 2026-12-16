package shedx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type chainEvent struct {
	name string
	out  Outcome
}

type chainLog struct {
	mu sync.Mutex
	ev []chainEvent
}

func (l *chainLog) add(n string, o Outcome) {
	l.mu.Lock()
	l.ev = append(l.ev, chainEvent{n, o})
	l.mu.Unlock()
}

type chainFake struct {
	name string
	err  error
	log  *chainLog
}

func (f *chainFake) Acquire(context.Context) (Done, error) {
	if f.err != nil {
		return nil, f.err
	}
	return func(o Outcome) { f.log.add(f.name, o) }, nil
}
func (f *chainFake) Stats() Stats { return Stats{} }

type chainStatFake struct {
	chainFake
	st Stats
}

func (f *chainStatFake) Stats() Stats { return f.st }

func chainMustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s: expected panic", name)
		}
	}()
	f()
}

func TestChainPanicsAndSingle(t *testing.T) {
	chainMustPanic(t, "empty", func() { Chain() })
	chainMustPanic(t, "nil", func() { Chain(NewConcurrency(1), nil) })
	c := NewConcurrency(1)
	if Chain(c) != Shedder(c) {
		t.Fatal("single member not returned as is")
	}
}

func TestChainAllAdmitReverseDone(t *testing.T) {
	l := &chainLog{}
	ch := Chain(&chainFake{name: "a", log: l}, &chainFake{name: "b", log: l}, &chainFake{name: "c", log: l})
	d, err := ch.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d(Dropped)
	d(Success) // idempotent
	want := []chainEvent{{"c", Dropped}, {"b", Dropped}, {"a", Dropped}}
	if fmt.Sprint(l.ev) != fmt.Sprint(want) {
		t.Fatalf("got %v want %v", l.ev, want)
	}
	if s := ch.Stats(); s.Admitted != 1 || s.Shed != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestChainFailingPositionReleasesEarlier(t *testing.T) {
	for pos := 0; pos < 3; pos++ {
		t.Run(fmt.Sprint(pos), func(t *testing.T) {
			l := &chainLog{}
			ms := make([]Shedder, 3)
			names := []string{"a", "b", "c"}
			for i := range ms {
				f := &chainFake{name: names[i], log: l}
				if i == pos {
					f.err = ErrQueueFull
				}
				ms[i] = f
			}
			ch := Chain(ms...)
			d, err := ch.Acquire(context.Background())
			if d != nil || err != ErrQueueFull {
				t.Fatalf("d=%v err=%v", d != nil, err)
			}
			var want []chainEvent
			for i := pos - 1; i >= 0; i-- {
				want = append(want, chainEvent{names[i], Ignored})
			}
			if fmt.Sprint(l.ev) != fmt.Sprint(want) {
				t.Fatalf("got %v want %v", l.ev, want)
			}
			if s := ch.Stats(); s.Shed != 1 || s.Admitted != 0 {
				t.Fatalf("stats %+v", s)
			}
		})
	}
}

func TestChainContextErrorNotShed(t *testing.T) {
	l := &chainLog{}
	ch := Chain(&chainFake{name: "a", log: l}, &chainFake{name: "b", err: context.Canceled, log: l})
	_, err := ch.Acquire(context.Background())
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrShed) {
		t.Fatal(err)
	}
	if s := ch.Stats(); s.Shed != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestChainStatsRules(t *testing.T) {
	a := &chainStatFake{st: Stats{Limit: 10, InFlight: 3, Queued: 1}}
	b := &chainStatFake{st: Stats{Limit: 4, InFlight: 5, Queued: 2}}
	s := Chain(a, b).Stats()
	if s.Limit != 4 || s.InFlight != 5 || s.Queued != 3 {
		t.Fatalf("stats %+v", s)
	}
}

func TestChainRealLimiters(t *testing.T) {
	ad := NewAdaptive(WithInitialLimit(5))
	co := NewConcurrency(2)
	ch := Chain(ad, co)
	ctx := context.Background()
	d1, err := ch.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := ch.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ch.Acquire(ctx)
	if !errors.Is(err, ErrShed) {
		t.Fatalf("err %v", err)
	}
	if st := ad.Stats(); st.InFlight != 2 {
		t.Fatalf("adaptive leaked slot: %+v", st)
	}
	d1(Success)
	d2(Success)
	if st := ch.Stats(); st.InFlight != 0 || st.Admitted != 2 || st.Shed != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// ---- Keyed ----

func keyedConc(limit int) func(string) Shedder {
	return func(string) Shedder { return NewConcurrency(limit) }
}

func TestKeyedPanics(t *testing.T) {
	chainMustPanic(t, "nil factory", func() { NewKeyed(nil) })
	chainMustPanic(t, "max keys", func() { NewKeyed(keyedConc(1), WithMaxKeys(0)) })
	k := NewKeyed(func(string) Shedder { return nil })
	defer func() {
		r := recover()
		if s, ok := r.(string); !ok || !strings.Contains(s, "returned nil") {
			t.Fatalf("recover %v", r)
		}
		if k.Len() != 0 {
			t.Fatal("entry registered")
		}
		// mutex must not be left locked
		k.Stats()
	}()
	k.Acquire(context.Background())
}

func TestKeyedIsolationAndSharing(t *testing.T) {
	var calls atomic.Int32
	k := NewKeyed(func(string) Shedder { calls.Add(1); return NewConcurrency(1) })
	a, b := WithKey(context.Background(), "a"), WithKey(context.Background(), "b")
	da, err := k.Acquire(a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.Acquire(a); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("same key should share limiter: %v", err)
	}
	db, err := k.Acquire(b)
	if err != nil {
		t.Fatalf("key b affected by a: %v", err)
	}
	da(Success)
	db(Success)
	if calls.Load() != 2 || k.Len() != 2 {
		t.Fatalf("calls=%d len=%d", calls.Load(), k.Len())
	}
}

func TestKeyedDefaultAndCustomKey(t *testing.T) {
	var keys []string
	var mu sync.Mutex
	k := NewKeyed(func(key string) Shedder {
		mu.Lock()
		keys = append(keys, key)
		mu.Unlock()
		return NewConcurrency(1)
	})
	d, err := k.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
	if _, ok := k.StatsFor(""); !ok || KeyFrom(context.Background()) != "" {
		t.Fatal("default bucket missing")
	}

	type ck struct{}
	k2 := NewKeyed(keyedConc(1), WithKeyFunc(func(ctx context.Context) string {
		s, _ := ctx.Value(ck{}).(string)
		return s
	}))
	d, err = k2.Acquire(context.WithValue(context.Background(), ck{}, "x"))
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
	if _, ok := k2.StatsFor("x"); !ok {
		t.Fatal("custom key not used")
	}
}

func TestKeyedFactoryOncePerKeyConcurrent(t *testing.T) {
	var calls atomic.Int32
	k := NewKeyed(func(string) Shedder { calls.Add(1); return NewConcurrency(1000) })
	ctx := WithKey(context.Background(), "k")
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, err := k.Acquire(ctx)
			if err == nil {
				d(Success)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("factory calls %d", calls.Load())
	}
}

func TestKeyedLRUEvictionAndTotals(t *testing.T) {
	k := NewKeyed(keyedConc(1), WithMaxKeys(2))
	ctxOf := func(s string) context.Context { return WithKey(context.Background(), s) }
	for _, key := range []string{"a", "b"} {
		d, err := k.Acquire(ctxOf(key))
		if err != nil {
			t.Fatal(err)
		}
		d(Success)
	}
	// touch a so b is least recently used
	d, _ := k.Acquire(ctxOf("a"))
	d(Success)
	d, err := k.Acquire(ctxOf("c"))
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
	if _, ok := k.StatsFor("b"); ok {
		t.Fatal("b should be evicted")
	}
	if _, ok := k.StatsFor("a"); !ok {
		t.Fatal("a should survive")
	}
	if k.Len() != 2 {
		t.Fatalf("len %d", k.Len())
	}
	// a:2, b:1 (dropped), c:1
	if s := k.Stats(); s.Admitted != 4 || s.Shed != 0 || s.InFlight != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestKeyedNoEvictionOfBusyErrKeyLimit(t *testing.T) {
	k := NewKeyed(keyedConc(1), WithMaxKeys(2))
	ctxOf := func(s string) context.Context { return WithKey(context.Background(), s) }
	da, _ := k.Acquire(ctxOf("a"))
	db, _ := k.Acquire(ctxOf("b"))
	_, err := k.Acquire(ctxOf("c"))
	if err != ErrKeyLimit || !errors.Is(err, ErrShed) {
		t.Fatalf("err %v", err)
	}
	if k.Len() != 2 {
		t.Fatalf("len %d", k.Len())
	}
	s := k.Stats()
	if s.Shed != 1 || s.Admitted != 2 || s.InFlight != 2 {
		t.Fatalf("stats %+v", s)
	}
	da(Success)
	if _, err := k.Acquire(ctxOf("c")); err != nil {
		t.Fatalf("a idle now, expected eviction: %v", err)
	}
	if _, ok := k.StatsFor("a"); ok {
		t.Fatal("a should be evicted")
	}
	db(Success)
}

// chainBlocker blocks in Acquire until released, to hold a key as pending.
type chainBlocker struct {
	entered chan struct{}
	release chan struct{}
}

func (b *chainBlocker) Acquire(context.Context) (Done, error) {
	close(b.entered)
	<-b.release
	return func(Outcome) {}, nil
}
func (b *chainBlocker) Stats() Stats { return Stats{} } // looks idle

func TestKeyedPendingNotEvicted(t *testing.T) {
	blk := &chainBlocker{entered: make(chan struct{}), release: make(chan struct{})}
	k := NewKeyed(func(key string) Shedder {
		if key == "slow" {
			return blk
		}
		return NewConcurrency(1)
	}, WithMaxKeys(1))
	done := make(chan error, 1)
	go func() {
		_, err := k.Acquire(WithKey(context.Background(), "slow"))
		done <- err
	}()
	<-blk.entered
	_, err := k.Acquire(WithKey(context.Background(), "other"))
	if err != ErrKeyLimit {
		t.Fatalf("pending limiter evicted or wrong err: %v", err)
	}
	close(blk.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := k.Acquire(WithKey(context.Background(), "other")); err != nil {
		t.Fatalf("expected eviction after pending done: %v", err)
	}
}

func TestKeyedStress(t *testing.T) {
	const limit = 3
	var over atomic.Int32
	k := NewKeyed(func(string) Shedder {
		return NewConcurrency(limit, WithQueue(2, 0))
	}, WithMaxKeys(4))
	var inside sync.Map // key -> *atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				key := fmt.Sprint((g + i) % 9)
				ctx := WithKey(context.Background(), key)
				d, err := k.Acquire(ctx)
				if err != nil {
					continue
				}
				v, _ := inside.LoadOrStore(key, new(atomic.Int32))
				c := v.(*atomic.Int32)
				if c.Add(1) > limit {
					over.Add(1)
				}
				c.Add(-1)
				d(Success)
			}
		}()
	}
	wg.Wait()
	if over.Load() != 0 {
		t.Fatalf("limit exceeded %d times", over.Load())
	}
	s := k.Stats()
	if s.InFlight != 0 || s.Queued != 0 {
		t.Fatalf("not drained: %+v", s)
	}
	if k.Len() > 4 {
		t.Fatalf("len %d", k.Len())
	}
	if s.Admitted+s.Shed != 32*300 {
		t.Fatalf("accounting: %+v", s)
	}
}
