package shedx

import (
	"context"
	"net/http"
	"testing"
	"time"
)

type covRT func(*http.Request) (*http.Response, error)

func (f covRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func covStats(t *testing.T, c *CoDel) (inFlight, n int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inFlight, c.n
}

func TestCovShedErrorError(t *testing.T) {
	if got := ErrQueueFull.Error(); got != "shedx: queue full" {
		t.Fatalf("got %q", got)
	}
}

func TestCovRetryAfterSecondsNonPositive(t *testing.T) {
	if RetryAfterSeconds(0) != "" || RetryAfterSeconds(-time.Second) != "" {
		t.Fatal("want empty")
	}
	if RetryAfterSeconds(1500*time.Millisecond) != "2" {
		t.Fatal("want 2")
	}
}

func TestCovNewKeyedNilKeyFunc(t *testing.T) {
	k := NewKeyed(func(string) Shedder { return NewConcurrency(1) }, WithKeyFunc(nil))
	d, err := k.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
}

func covPanics(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	f()
}

func TestCovKeyedFactoryPanics(t *testing.T) {
	bad := true
	k := NewKeyed(func(string) Shedder {
		if bad {
			panic("boom")
		}
		return NewConcurrency(1)
	})
	covPanics(t, func() { _, _ = k.Acquire(context.Background()) })
	bad = false
	// The mutex must have been released.
	d, err := k.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	d(Success)
}

func TestCovKeyedFactoryNil(t *testing.T) {
	k := NewKeyed(func(string) Shedder { return nil })
	covPanics(t, func() { _, _ = k.Acquire(context.Background()) })
	if !k.mu.TryLock() {
		t.Fatal("mutex left locked")
	}
	k.mu.Unlock()
}

func TestCovTransportNilResponse(t *testing.T) {
	s := NewConcurrency(1)
	rt := Transport(s, covRT(func(*http.Request) (*http.Response, error) { return nil, nil }))
	req, _ := http.NewRequest(http.MethodGet, "http://x.invalid/", nil)
	resp, err := rt.RoundTrip(req)
	if resp != nil || err != nil {
		t.Fatalf("got %v %v", resp, err)
	}
	if st := s.Stats(); st.InFlight != 0 {
		t.Fatalf("inflight %d", st.InFlight)
	}
}

// covCoDelQueued returns a limiter with its single slot held and one waiter
// started and queued.
func covCoDelQueued(t *testing.T, ctx context.Context) (*CoDel, Done, chan covRes, *codelWaiter) {
	t.Helper()
	c := NewCoDel(1, WithCoDelTarget(time.Second), WithCoDelInterval(time.Minute))
	hold, err := c.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan covRes, 1)
	go func() {
		d, err := c.Acquire(ctx)
		ch <- covRes{d, err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, n := covStats(t, c); n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiter never queued")
		}
		time.Sleep(time.Millisecond)
	}
	c.mu.Lock()
	w := c.head
	c.mu.Unlock()
	return c, hold, ch, w
}

type covRes struct {
	d   Done
	err error
}

func TestCovCoDelLostRaceCancelThenGranted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, hold, ch, w := covCoDelQueued(t, ctx)

	c.mu.Lock()
	cancel()
	time.Sleep(20 * time.Millisecond)
	c.inFlight--
	c.dispatch(time.Now())
	c.mu.Unlock()

	r := <-ch
	if r.err != nil || r.d == nil {
		t.Fatalf("want admission, got %v", r.err)
	}
	// Timer callback arriving after the grant is a no-op.
	c.expire(w)
	r.d(Success)
	_ = hold // its slot was released by hand above
	if in, n := covStats(t, c); in != 0 || n != 0 {
		t.Fatalf("not drained: inflight=%d queued=%d", in, n)
	}
}
