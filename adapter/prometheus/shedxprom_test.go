package shedxprom

import (
	"context"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// val sums the values (counter/gauge) or sample count (histogram) of the
// series with name and exactly the given labels (plus any others present).
func val(t *testing.T, reg *prometheus.Registry, name string, want map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	found := false
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
	next:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			for k, v := range want {
				if got[k] != v {
					continue next
				}
			}
			switch {
			case m.Gauge != nil:
				sum += m.Gauge.GetValue()
			case m.Counter != nil:
				sum += m.Counter.GetValue()
			case m.Histogram != nil:
				sum += float64(m.Histogram.GetSampleCount())
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("series %s%v not found", name, want)
	}
	return sum
}

func expect(t *testing.T, reg *prometheus.Registry, name string, l map[string]string, want float64) {
	t.Helper()
	if got := val(t, reg, name, l); got != want {
		t.Fatalf("%s%v = %v, want %v", name, l, got, want)
	}
}

func eventually(t *testing.T, f func() bool) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

func TestGauges(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := shedx.NewConcurrency(2, shedx.WithQueue(1, 5*time.Second))
	s := MustInstrument(reg, "a", c)
	l := map[string]string{"limiter": "a"}
	expect(t, reg, "shedx_limit", l, 2)
	d1, _ := s.Acquire(context.Background())
	d2, _ := s.Acquire(context.Background())
	expect(t, reg, "shedx_in_flight", l, 2)
	type res struct {
		d   shedx.Done
		err error
	}
	ch := make(chan res, 1)
	go func() { d, err := s.Acquire(context.Background()); ch <- res{d, err} }()
	eventually(t, func() bool { return val(t, reg, "shedx_queued", l) == 1 })
	d1(shedx.Success)
	r := <-ch
	if r.err != nil {
		t.Fatal(r.err)
	}
	expect(t, reg, "shedx_queued", l, 0)
	expect(t, reg, "shedx_in_flight", l, 2)
	d2(shedx.Success)
	r.d(shedx.Success)
	expect(t, reg, "shedx_in_flight", l, 0)
}

func TestShedReasonsAndCounters(t *testing.T) {
	ctx := context.Background()
	l := map[string]string{"limiter": "x"}

	t.Run("limit_exceeded", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		s := MustInstrument(reg, "x", shedx.NewConcurrency(1))
		d, _ := s.Acquire(ctx)
		if _, err := s.Acquire(ctx); err == nil {
			t.Fatal("want shed")
		}
		d(shedx.Success)
		expect(t, reg, "shedx_requests_total", map[string]string{"result": "admitted", "priority": "normal"}, 1)
		expect(t, reg, "shedx_requests_total", map[string]string{"result": "shed", "priority": "normal"}, 1)
		expect(t, reg, "shedx_shed_total", map[string]string{"reason": "limit_exceeded"}, 1)
		expect(t, reg, "shedx_queue_wait_seconds", map[string]string{"result": "shed"}, 1)
		expect(t, reg, "shedx_queue_wait_seconds", map[string]string{"result": "admitted"}, 1)
	})
	t.Run("queue_full", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		s := MustInstrument(reg, "x", shedx.NewConcurrency(1, shedx.WithQueue(1, 5*time.Second)))
		d, _ := s.Acquire(ctx)
		go func() { s.Acquire(ctx) }() //nolint:errcheck
		eventually(t, func() bool { return val(t, reg, "shedx_queued", l) == 1 })
		if _, err := s.Acquire(ctx); err == nil {
			t.Fatal("want shed")
		}
		expect(t, reg, "shedx_shed_total", map[string]string{"reason": "queue_full"}, 1)
		d(shedx.Success)
	})
	t.Run("queue_timeout", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		s := MustInstrument(reg, "x", shedx.NewConcurrency(1, shedx.WithQueue(1, 20*time.Millisecond)))
		d, _ := s.Acquire(ctx)
		if _, err := s.Acquire(ctx); err == nil {
			t.Fatal("want shed")
		}
		expect(t, reg, "shedx_shed_total", map[string]string{"reason": "queue_timeout"}, 1)
		d(shedx.Success)
	})
	t.Run("evicted", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		s := MustInstrument(reg, "x", shedx.NewPriority(1, shedx.WithPriorityQueue(1, 5*time.Second)))
		d, _ := s.Acquire(ctx)
		errc := make(chan error, 1)
		go func() {
			_, err := s.Acquire(shedx.WithPriority(ctx, shedx.PriorityLow))
			errc <- err
		}()
		eventually(t, func() bool { return val(t, reg, "shedx_queued", l) == 1 })
		go func() { s.Acquire(shedx.WithPriority(ctx, shedx.PriorityCritical)) }() //nolint:errcheck
		if err := <-errc; err == nil {
			t.Fatal("want evicted")
		}
		expect(t, reg, "shedx_shed_total", map[string]string{"reason": "evicted", "priority": "low"}, 1)
		d(shedx.Success)
	})
	t.Run("cancelled", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		s := MustInstrument(reg, "x", shedx.NewConcurrency(1, shedx.WithQueue(1, 5*time.Second)))
		d, _ := s.Acquire(ctx)
		cctx, cancel := context.WithCancel(ctx)
		errc := make(chan error, 1)
		go func() { _, err := s.Acquire(cctx); errc <- err }()
		eventually(t, func() bool { return val(t, reg, "shedx_queued", l) == 1 })
		cancel()
		if err := <-errc; err == nil {
			t.Fatal("want cancel")
		}
		expect(t, reg, "shedx_requests_total", map[string]string{"result": "cancelled"}, 1)
		expect(t, reg, "shedx_requests_total", map[string]string{"result": "shed"}, 0)
		d(shedx.Success)
	})
}

type errOther struct{}

func (errOther) Error() string { return "other" }

func TestOtherReason(t *testing.T) {
	if reasonIdx(errOther{}) != 4 || reasonIdx(shedx.ErrEvicted) != 3 {
		t.Fatal("reasonIdx")
	}
}

func TestDoneOutcomesAndLatency(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := MustInstrument(reg, "x", shedx.NewConcurrency(5))
	for _, o := range []shedx.Outcome{shedx.Success, shedx.Success, shedx.Dropped, shedx.Ignored} {
		d, err := s.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		d(o)
		d(o) // second call must not double count
	}
	expect(t, reg, "shedx_done_total", map[string]string{"outcome": "success"}, 2)
	expect(t, reg, "shedx_done_total", map[string]string{"outcome": "dropped"}, 1)
	expect(t, reg, "shedx_done_total", map[string]string{"outcome": "ignored"}, 1)
	expect(t, reg, "shedx_latency_seconds", map[string]string{"outcome": "success"}, 2)
	expect(t, reg, "shedx_latency_seconds", map[string]string{"outcome": "dropped"}, 1)
}

func TestPriorityLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := MustInstrument(reg, "x", shedx.NewConcurrency(10))
	for _, p := range []shedx.Priority{shedx.PriorityCritical, shedx.PriorityHigh, shedx.PriorityNormal, shedx.PriorityLow, 9} {
		d, _ := s.Acquire(shedx.WithPriority(context.Background(), p))
		d(shedx.Success)
	}
	for p, want := range map[string]float64{"critical": 1, "high": 1, "normal": 1, "low": 2} {
		expect(t, reg, "shedx_requests_total", map[string]string{"result": "admitted", "priority": p}, want)
	}
}

func TestTwoLimiters(t *testing.T) {
	reg := prometheus.NewRegistry()
	a := MustInstrument(reg, "a", shedx.NewConcurrency(1))
	MustInstrument(reg, "b", shedx.NewConcurrency(7))
	d, _ := a.Acquire(context.Background())
	d(shedx.Success)
	expect(t, reg, "shedx_limit", map[string]string{"limiter": "a"}, 1)
	expect(t, reg, "shedx_limit", map[string]string{"limiter": "b"}, 7)
	expect(t, reg, "shedx_done_total", map[string]string{"limiter": "a", "outcome": "success"}, 1)
	expect(t, reg, "shedx_done_total", map[string]string{"limiter": "b", "outcome": "success"}, 0)
}

func TestDuplicateAndInvalid(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := shedx.NewConcurrency(1)
	if _, err := Instrument(reg, "a", c); err != nil {
		t.Fatal(err)
	}
	if _, err := Instrument(reg, "a", c); err == nil {
		t.Fatal("want duplicate error")
	}
	// A failed attempt must not leave half-registered metrics behind.
	if _, err := Instrument(reg, "b", c); err != nil {
		t.Fatal(err)
	}
	if _, err := Instrument(nil, "a", c); err == nil {
		t.Fatal("nil registerer")
	}
	if _, err := Instrument(reg, "z", nil); err == nil {
		t.Fatal("nil shedder")
	}
	if _, err := Instrument(reg, "", c); err == nil {
		t.Fatal("empty name")
	}
	if _, err := Instrument(reg, "q", c, WithConstLabels(prometheus.Labels{"limiter": "x"})); err == nil {
		t.Fatal("reserved label")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustInstrument should panic")
		}
	}()
	MustInstrument(reg, "a", c)
}

func TestOptions(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := MustInstrument(reg, "x", shedx.NewConcurrency(3),
		WithNamespace("svc"),
		WithConstLabels(prometheus.Labels{"env": "test"}),
		WithBuckets([]float64{0.5, 1}))
	d, _ := s.Acquire(context.Background())
	d(shedx.Success)
	expect(t, reg, "svc_limit", map[string]string{"limiter": "x", "env": "test"}, 3)
	expect(t, reg, "svc_done_total", map[string]string{"env": "test"}, 1)
	fams, _ := reg.Gather()
	for _, f := range fams {
		if f.GetName() == "svc_latency_seconds" {
			b := f.GetMetric()[0].GetHistogram().GetBucket()
			if len(b) != 2 || b[0].GetUpperBound() != 0.5 {
				t.Fatalf("buckets = %v", b)
			}
			return
		}
	}
	t.Fatal("latency histogram missing")
}

func TestLint(t *testing.T) {
	reg := prometheus.NewRegistry()
	s := MustInstrument(reg, "x", shedx.NewConcurrency(1))
	d, _ := s.Acquire(context.Background())
	d(shedx.Success)
	probs, err := testutil.GatherAndLint(reg)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range probs {
		t.Errorf("lint: %s: %s", p.Metric, p.Text)
	}
}
