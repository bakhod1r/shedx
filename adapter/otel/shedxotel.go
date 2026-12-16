// Package shedxotel records shedx metrics through OpenTelemetry.
package shedxotel

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/bakhod1r/shedx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const meterName = "github.com/bakhod1r/shedx/adapter/otel"

type config struct {
	mp    metric.MeterProvider
	attrs []attribute.KeyValue
}

// Option configures Instrument.
type Option func(*config)

// WithMeterProvider sets the MeterProvider. Default: otel.GetMeterProvider().
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) { c.mp = mp }
}

// WithAttributes adds attributes to every measurement.
func WithAttributes(attrs ...attribute.KeyValue) Option {
	return func(c *config) { c.attrs = append(c.attrs, attrs...) }
}

var (
	priorityNames = [...]string{"critical", "high", "normal", "low"}
	outcomeNames  = [...]string{"success", "dropped", "ignored"}
	reasonNames   = [...]string{"limit_exceeded", "queue_full", "queue_timeout", "evicted", "other"}
	resultNames   = [...]string{"admitted", "shed", "cancelled"}
)

const (
	resAdmitted = iota
	resShed
	resCancelled
)

func idx(n, max int) int {
	if n < 0 || n >= max {
		return max - 1
	}
	return n
}

func reasonIndex(err error) int {
	switch {
	case errors.Is(err, shedx.ErrLimitExceeded):
		return 0
	case errors.Is(err, shedx.ErrQueueFull):
		return 1
	case errors.Is(err, shedx.ErrQueueTimeout):
		return 2
	case errors.Is(err, shedx.ErrEvicted):
		return 3
	}
	return 4
}

// Instrument records metrics for s under the given limiter name and returns a
// Shedder to use in place of s, plus a function that unregisters the
// observable callback.
func Instrument(name string, s shedx.Shedder, opts ...Option) (shedx.Shedder, func() error, error) {
	if name == "" {
		return nil, nil, errors.New("shedxotel: empty limiter name")
	}
	if s == nil {
		return nil, nil, errors.New("shedxotel: nil Shedder")
	}
	c := &config{}
	for _, o := range opts {
		o(c)
	}
	if c.mp == nil {
		c.mp = otel.GetMeterProvider()
	}
	m := c.mp.Meter(meterName)

	base := make([]attribute.KeyValue, 0, len(c.attrs)+2)
	base = append(base, attribute.String("shedx.limiter", name))
	base = append(base, c.attrs...)
	set := func(extra ...attribute.KeyValue) metric.MeasurementOption {
		kv := make([]attribute.KeyValue, 0, len(base)+len(extra))
		kv = append(kv, base...)
		kv = append(kv, extra...)
		return metric.WithAttributeSet(attribute.NewSet(kv...))
	}

	limit, err := m.Int64ObservableGauge("shedx.limit", metric.WithUnit("{request}"),
		metric.WithDescription("Current in-flight limit."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	inFlight, err := m.Int64ObservableGauge("shedx.in_flight", metric.WithUnit("{request}"),
		metric.WithDescription("Requests admitted and not yet done."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	queued, err := m.Int64ObservableGauge("shedx.queued", metric.WithUnit("{request}"),
		metric.WithDescription("Requests waiting for admission."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	requests, err := m.Int64Counter("shedx.requests", metric.WithUnit("{request}"),
		metric.WithDescription("Acquire calls by result."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	done, err := m.Int64Counter("shedx.done", metric.WithUnit("{request}"),
		metric.WithDescription("Admitted requests finished, by outcome."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	wait, err := m.Float64Histogram("shedx.queue.wait", metric.WithUnit("s"),
		metric.WithDescription("Time spent inside Acquire."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}
	latency, err := m.Float64Histogram("shedx.latency", metric.WithUnit("s"),
		metric.WithDescription("Time between admission and Done."))
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}

	gaugeOpt := set()
	reg, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		st := s.Stats()
		o.ObserveInt64(limit, int64(st.Limit), gaugeOpt)
		o.ObserveInt64(inFlight, int64(st.InFlight), gaugeOpt)
		o.ObserveInt64(queued, int64(st.Queued), gaugeOpt)
		return nil
	}, limit, inFlight, queued)
	if err != nil {
		return nil, nil, fmt.Errorf("shedxotel: %w", err)
	}

	// Precomputed attribute sets.
	var (
		admit, cancel [len(priorityNames)]metric.MeasurementOption
		shed          [len(priorityNames)][len(reasonNames)]metric.MeasurementOption
		doneOpt       [len(outcomeNames)]metric.MeasurementOption
		waitOpt       [len(resultNames)]metric.MeasurementOption
	)
	for p, pn := range priorityNames {
		pa := attribute.String("shedx.priority", pn)
		admit[p] = set(attribute.String("shedx.result", resultNames[resAdmitted]), pa)
		cancel[p] = set(attribute.String("shedx.result", resultNames[resCancelled]), pa)
		for r, rn := range reasonNames {
			shed[p][r] = set(attribute.String("shedx.result", resultNames[resShed]), pa,
				attribute.String("shedx.shed.reason", rn))
		}
	}
	for i, on := range outcomeNames {
		doneOpt[i] = set(attribute.String("shedx.outcome", on))
	}
	for i, rn := range resultNames {
		waitOpt[i] = set(attribute.String("shedx.result", rn))
	}
	latOpt := doneOpt

	bg := context.Background()
	h := shedx.Hooks{
		OnAdmit: func(e shedx.Event) {
			requests.Add(bg, 1, admit[idx(int(e.Priority), len(priorityNames))])
			wait.Record(bg, e.Wait.Seconds(), waitOpt[resAdmitted])
		},
		OnShed: func(e shedx.Event) {
			requests.Add(bg, 1, shed[idx(int(e.Priority), len(priorityNames))][reasonIndex(e.Err)])
			wait.Record(bg, e.Wait.Seconds(), waitOpt[resShed])
		},
		OnCancel: func(e shedx.Event) {
			requests.Add(bg, 1, cancel[idx(int(e.Priority), len(priorityNames))])
			wait.Record(bg, e.Wait.Seconds(), waitOpt[resCancelled])
		},
		OnDone: func(e shedx.Event) {
			i := idx(int(e.Outcome), len(outcomeNames))
			done.Add(bg, 1, doneOpt[i])
			latency.Record(bg, e.Latency.Seconds(), latOpt[i])
		},
	}

	var once sync.Once
	var unregErr error
	unregister := func() error {
		once.Do(func() { unregErr = reg.Unregister() })
		return unregErr
	}
	return shedx.Observe(s, h), unregister, nil
}
