package shedxotel

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/bakhod1r/shedx"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

var errBoom = errors.New("boom")

// failMeter fails creation of the named instrument (or the callback
// registration when name is "callback").
type failMeter struct {
	noop.Meter
	name string
}

func (m failMeter) Int64ObservableGauge(n string, o ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	if n == m.name {
		return nil, errBoom
	}
	return m.Meter.Int64ObservableGauge(n, o...)
}

func (m failMeter) Int64Counter(n string, o ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if n == m.name {
		return nil, errBoom
	}
	return m.Meter.Int64Counter(n, o...)
}

func (m failMeter) Float64Histogram(n string, o ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	if n == m.name {
		return nil, errBoom
	}
	return m.Meter.Float64Histogram(n, o...)
}

func (m failMeter) RegisterCallback(f metric.Callback, i ...metric.Observable) (metric.Registration, error) {
	if m.name == "callback" {
		return nil, errBoom
	}
	return m.Meter.RegisterCallback(f, i...)
}

type failProvider struct {
	noop.MeterProvider
	name string
}

func (p failProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failMeter{name: p.name}
}

func TestInstrumentCreationErrors(t *testing.T) {
	for _, name := range []string{
		"shedx.limit", "shedx.in_flight", "shedx.queued", "shedx.requests",
		"shedx.done", "shedx.queue.wait", "shedx.latency", "callback",
	} {
		t.Run(name, func(t *testing.T) {
			s, unreg, err := Instrument("x", shedx.NewConcurrency(1), WithMeterProvider(failProvider{name: name}))
			if !errors.Is(err, errBoom) || !strings.HasPrefix(err.Error(), "shedxotel: ") {
				t.Fatalf("err = %v", err)
			}
			if s != nil || unreg != nil {
				t.Fatal("expected nil results on error")
			}
		})
	}
}

func TestOutOfRangePriorityAndOutcome(t *testing.T) {
	r, mp := newProvider()
	s, unreg, err := Instrument("o", shedx.NewConcurrency(1), WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()
	done, err := s.Acquire(shedx.WithPriority(context.Background(), shedx.Priority(200)))
	if err != nil {
		t.Fatal(err)
	}
	done(shedx.Outcome(200))
	m := collect(t, r)
	if _, ok := m["shedx.requests"]; !ok {
		t.Fatal("no requests metric")
	}
	if _, ok := m["shedx.done"]; !ok {
		t.Fatal("no done metric")
	}
}
