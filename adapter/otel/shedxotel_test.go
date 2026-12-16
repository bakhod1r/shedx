package shedxotel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bakhod1r/shedx"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newProvider() (*sdkmetric.ManualReader, *sdkmetric.MeterProvider) {
	r := sdkmetric.NewManualReader()
	return r, sdkmetric.NewMeterProvider(sdkmetric.WithReader(r))
}

func collect(t *testing.T, r *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != meterName {
			t.Fatalf("scope %q", sm.Scope.Name)
		}
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func hasAttrs(s attribute.Set, kv ...attribute.KeyValue) bool {
	for _, a := range kv {
		v, ok := s.Value(a.Key)
		if !ok || v != a.Value {
			return false
		}
	}
	return true
}

func sumFor(t *testing.T, ms map[string]metricdata.Metrics, name string, kv ...attribute.KeyValue) int64 {
	t.Helper()
	m, ok := ms[name]
	if !ok {
		return 0
	}
	var n int64
	for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
		if hasAttrs(dp.Attributes, kv...) {
			n += dp.Value
		}
	}
	return n
}

func gaugeFor(t *testing.T, ms map[string]metricdata.Metrics, name string, kv ...attribute.KeyValue) (int64, bool) {
	t.Helper()
	m, ok := ms[name]
	if !ok {
		return 0, false
	}
	for _, dp := range m.Data.(metricdata.Gauge[int64]).DataPoints {
		if hasAttrs(dp.Attributes, kv...) {
			return dp.Value, true
		}
	}
	return 0, false
}

func histCount(t *testing.T, ms map[string]metricdata.Metrics, name string, kv ...attribute.KeyValue) uint64 {
	t.Helper()
	m, ok := ms[name]
	if !ok {
		return 0
	}
	var n uint64
	for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
		if hasAttrs(dp.Attributes, kv...) {
			n += dp.Count
		}
	}
	return n
}

func lim(n string) attribute.KeyValue { return attribute.String("shedx.limiter", n) }
func res(v string) attribute.KeyValue { return attribute.String("shedx.result", v) }

func TestGauges(t *testing.T) {
	r, mp := newProvider()
	c := shedx.NewConcurrency(1, shedx.WithQueue(2, time.Minute))
	s, unreg, err := Instrument("g", c, WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()
	d, err := s.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fin := make(chan struct{})
	go func() {
		defer close(fin)
		if d2, err := s.Acquire(ctx); err == nil {
			d2(shedx.Success)
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for c.Stats().Queued != 1 {
		if time.Now().After(deadline) {
			t.Fatal("waiter not queued")
		}
		time.Sleep(time.Millisecond)
	}
	ms := collect(t, r)
	for name, want := range map[string]int64{"shedx.limit": 1, "shedx.in_flight": 1, "shedx.queued": 1} {
		got, ok := gaugeFor(t, ms, name, lim("g"))
		if !ok || got != want {
			t.Errorf("%s = %d,%v want %d", name, got, ok, want)
		}
		if ms[name].Unit != "{request}" {
			t.Errorf("%s unit %q", name, ms[name].Unit)
		}
	}
	cancel()
	<-fin
	d(shedx.Success)
}

func TestCountersAndHistograms(t *testing.T) {
	r, mp := newProvider()
	c := shedx.NewConcurrency(1)
	s, unreg, err := Instrument("c", c, WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()
	d, err := s.Acquire(shedx.WithPriority(context.Background(), shedx.PriorityHigh))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Acquire(shedx.WithPriority(context.Background(), shedx.PriorityLow)); !errors.Is(err, shedx.ErrLimitExceeded) {
		t.Fatalf("err %v", err)
	}
	time.Sleep(2 * time.Millisecond)
	d(shedx.Dropped)
	d(shedx.Success) // no-op

	ms := collect(t, r)
	pri := func(v string) attribute.KeyValue { return attribute.String("shedx.priority", v) }
	if n := sumFor(t, ms, "shedx.requests", lim("c"), res("admitted"), pri("high")); n != 1 {
		t.Errorf("admitted high %d", n)
	}
	if n := sumFor(t, ms, "shedx.requests", lim("c"), res("shed"), pri("low"),
		attribute.String("shedx.shed.reason", "limit_exceeded")); n != 1 {
		t.Errorf("shed %d", n)
	}
	if n := sumFor(t, ms, "shedx.done", lim("c"), attribute.String("shedx.outcome", "dropped")); n != 1 {
		t.Errorf("done dropped %d", n)
	}
	if n := sumFor(t, ms, "shedx.done", attribute.String("shedx.outcome", "success")); n != 0 {
		t.Errorf("done success %d", n)
	}
	for _, rr := range []string{"admitted", "shed"} {
		if n := histCount(t, ms, "shedx.queue.wait", lim("c"), res(rr)); n != 1 {
			t.Errorf("wait %s %d", rr, n)
		}
	}
	if n := histCount(t, ms, "shedx.latency", lim("c"), attribute.String("shedx.outcome", "dropped")); n != 1 {
		t.Errorf("latency %d", n)
	}
	if ms["shedx.latency"].Unit != "s" || ms["shedx.queue.wait"].Unit != "s" {
		t.Error("histogram unit")
	}
}

func TestShedReasons(t *testing.T) {
	r, mp := newProvider()
	reason := func(v string) attribute.KeyValue { return attribute.String("shedx.shed.reason", v) }

	// queue_full and queue_timeout via Concurrency.
	c := shedx.NewConcurrency(1, shedx.WithQueue(1, 30*time.Millisecond))
	s, unreg, err := Instrument("q", c, WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()
	d, _ := s.Acquire(context.Background())
	errc := make(chan error, 1)
	go func() { _, err := s.Acquire(context.Background()); errc <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for c.Stats().Queued != 1 {
		if time.Now().After(deadline) {
			t.Fatal("not queued")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := s.Acquire(context.Background()); !errors.Is(err, shedx.ErrQueueFull) {
		t.Fatalf("want queue full, got %v", err)
	}
	if err := <-errc; !errors.Is(err, shedx.ErrQueueTimeout) {
		t.Fatalf("want queue timeout, got %v", err)
	}
	d(shedx.Success)

	// evicted via Priority.
	p := shedx.NewPriority(1, shedx.WithPriorityQueue(1, time.Minute))
	ps, unreg2, err := Instrument("p", p, WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg2()
	pd, _ := ps.Acquire(context.Background())
	ev := make(chan error, 1)
	go func() {
		_, err := ps.Acquire(shedx.WithPriority(context.Background(), shedx.PriorityLow))
		ev <- err
	}()
	deadline = time.Now().Add(5 * time.Second)
	for p.Stats().Queued != 1 {
		if time.Now().After(deadline) {
			t.Fatal("not queued")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithCancel(shedx.WithPriority(context.Background(), shedx.PriorityCritical))
	hi := make(chan struct{})
	go func() {
		defer close(hi)
		if d, err := ps.Acquire(ctx); err == nil {
			d(shedx.Success)
		}
	}()
	if err := <-ev; !errors.Is(err, shedx.ErrEvicted) {
		t.Fatalf("want evicted, got %v", err)
	}
	pd(shedx.Success)
	<-hi
	cancel()

	// cancelled.
	cctx, ccancel := context.WithCancel(context.Background())
	c2 := shedx.NewConcurrency(1, shedx.WithQueue(1, time.Minute))
	cs, unreg3, err := Instrument("x", c2, WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg3()
	xd, _ := cs.Acquire(context.Background())
	go func() {
		for c2.Stats().Queued != 1 {
			time.Sleep(time.Millisecond)
		}
		ccancel()
	}()
	if _, err := cs.Acquire(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("want canceled, got %v", err)
	}
	xd(shedx.Ignored)

	ms := collect(t, r)
	for _, tc := range []struct {
		l, rs string
	}{{"q", "queue_full"}, {"q", "queue_timeout"}, {"p", "evicted"}} {
		if n := sumFor(t, ms, "shedx.requests", lim(tc.l), res("shed"), reason(tc.rs)); n != 1 {
			t.Errorf("%s/%s = %d", tc.l, tc.rs, n)
		}
	}
	if n := sumFor(t, ms, "shedx.requests", lim("p"), res("shed"),
		attribute.String("shedx.priority", "low")); n != 1 {
		t.Errorf("evicted priority low = %d", n)
	}
	if n := sumFor(t, ms, "shedx.requests", lim("x"), res("cancelled")); n != 1 {
		t.Errorf("cancelled %d", n)
	}
	if n := histCount(t, ms, "shedx.queue.wait", lim("x"), res("cancelled")); n != 1 {
		t.Errorf("cancelled wait %d", n)
	}
	if n := sumFor(t, ms, "shedx.done", lim("x"), attribute.String("shedx.outcome", "ignored")); n != 1 {
		t.Errorf("done ignored %d", n)
	}
	if n := sumFor(t, ms, "shedx.done", lim("q"), attribute.String("shedx.outcome", "success")); n != 1 {
		t.Errorf("done success %d", n)
	}
}

func TestReasonOther(t *testing.T) {
	if reasonIndex(errors.New("x")) != 4 || reasonIndex(shedx.ErrShed) != 4 {
		t.Fatal("other")
	}
}

func TestExtraAttributesAndTwoLimiters(t *testing.T) {
	r, mp := newProvider()
	extra := attribute.String("svc", "api")
	a, ua, err := Instrument("a", shedx.NewConcurrency(3), WithMeterProvider(mp), WithAttributes(extra))
	if err != nil {
		t.Fatal(err)
	}
	defer ua()
	b, ub, err := Instrument("b", shedx.NewConcurrency(5), WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer ub()
	da, _ := a.Acquire(context.Background())
	db, _ := b.Acquire(context.Background())
	da(shedx.Success)
	db(shedx.Success)
	ms := collect(t, r)
	if v, ok := gaugeFor(t, ms, "shedx.limit", lim("a"), extra); !ok || v != 3 {
		t.Errorf("a limit %d %v", v, ok)
	}
	if v, ok := gaugeFor(t, ms, "shedx.limit", lim("b")); !ok || v != 5 {
		t.Errorf("b limit %d %v", v, ok)
	}
	if _, ok := gaugeFor(t, ms, "shedx.limit", lim("b"), extra); ok {
		t.Error("b has extra attr")
	}
	if n := sumFor(t, ms, "shedx.requests", lim("a"), extra, res("admitted")); n != 1 {
		t.Errorf("a admitted %d", n)
	}
	if n := sumFor(t, ms, "shedx.requests", lim("b"), res("admitted")); n != 1 {
		t.Errorf("b admitted %d", n)
	}
	if n := histCount(t, ms, "shedx.latency", lim("a"), extra); n != 1 {
		t.Errorf("a latency %d", n)
	}
}

func TestUnregister(t *testing.T) {
	r, mp := newProvider()
	_, unreg, err := Instrument("u", shedx.NewConcurrency(2), WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := gaugeFor(t, collect(t, r), "shedx.limit", lim("u")); !ok {
		t.Fatal("no gauge before unregister")
	}
	if err := unreg(); err != nil {
		t.Fatal(err)
	}
	if err := unreg(); err != nil {
		t.Fatal(err)
	}
	if _, ok := gaugeFor(t, collect(t, r), "shedx.limit", lim("u")); ok {
		t.Fatal("gauge still reported")
	}
}

func TestErrors(t *testing.T) {
	if _, _, err := Instrument("", shedx.NewConcurrency(1)); err == nil {
		t.Error("empty name")
	}
	if _, _, err := Instrument("n", nil); err == nil {
		t.Error("nil shedder")
	}
}

func TestDefaultProvider(t *testing.T) {
	s, unreg, err := Instrument("d", shedx.NewConcurrency(1))
	if err != nil || s == nil {
		t.Fatal(err)
	}
	if err := unreg(); err != nil {
		t.Fatal(err)
	}
}
