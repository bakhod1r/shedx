// Package shedxprom exports shedx limiter metrics to Prometheus.
package shedxprom

import (
	"errors"
	"fmt"

	"github.com/bakhod1r/shedx"
	"github.com/prometheus/client_golang/prometheus"
)

type config struct {
	namespace   string
	constLabels prometheus.Labels
	buckets     []float64
}

// Option configures Instrument.
type Option func(*config)

// WithNamespace sets the metric name prefix. Default "shedx".
func WithNamespace(ns string) Option { return func(c *config) { c.namespace = ns } }

// WithConstLabels adds constant labels to every metric. The key "limiter" is reserved.
func WithConstLabels(l prometheus.Labels) Option {
	return func(c *config) {
		c.constLabels = make(prometheus.Labels, len(l))
		for k, v := range l {
			c.constLabels[k] = v
		}
	}
}

// WithBuckets sets histogram buckets in seconds. Default spans 1ms to 10s.
func WithBuckets(b []float64) Option {
	return func(c *config) { c.buckets = append([]float64(nil), b...) }
}

var (
	priorities = [4]string{"critical", "high", "normal", "low"}
	results    = [3]string{"admitted", "shed", "cancelled"}
	reasons    = [5]string{"limit_exceeded", "queue_full", "queue_timeout", "evicted", "other"}
	outcomes   = [3]string{"success", "dropped", "ignored"}
)

const (
	resAdmitted = iota
	resShed
	resCancelled
)

// statsCollector exposes Stats() gauges at scrape time.
type statsCollector struct {
	s                       shedx.Shedder
	limit, inFlight, queued *prometheus.Desc
}

func (c *statsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.limit
	ch <- c.inFlight
	ch <- c.queued
}

func (c *statsCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.s.Stats()
	ch <- prometheus.MustNewConstMetric(c.limit, prometheus.GaugeValue, float64(st.Limit))
	ch <- prometheus.MustNewConstMetric(c.inFlight, prometheus.GaugeValue, float64(st.InFlight))
	ch <- prometheus.MustNewConstMetric(c.queued, prometheus.GaugeValue, float64(st.Queued))
}

type metrics struct {
	requests [3][4]prometheus.Counter
	shed     [5][4]prometheus.Counter
	done     [3]prometheus.Counter
	waitAdm  prometheus.Observer
	waitShed prometheus.Observer
	latency  [3]prometheus.Observer
}

func prioIdx(p shedx.Priority) int {
	if p > shedx.PriorityLow {
		return int(shedx.PriorityLow)
	}
	return int(p)
}

func reasonIdx(err error) int {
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

func outcomeIdx(o shedx.Outcome) int {
	if o > shedx.Ignored {
		return int(shedx.Ignored)
	}
	return int(o)
}

// Instrument registers metrics for s under the given limiter name on reg and
// returns a Shedder to use in place of s.
func Instrument(reg prometheus.Registerer, name string, s shedx.Shedder, opts ...Option) (shedx.Shedder, error) {
	if reg == nil {
		return nil, errors.New("shedxprom: nil registerer")
	}
	if s == nil {
		return nil, errors.New("shedxprom: nil shedder")
	}
	if name == "" {
		return nil, errors.New("shedxprom: empty limiter name")
	}
	cfg := config{
		namespace: "shedx",
		buckets:   []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}
	for _, o := range opts {
		o(&cfg)
	}
	cl := prometheus.Labels{}
	for k, v := range cfg.constLabels {
		cl[k] = v
	}
	if _, ok := cl["limiter"]; ok {
		return nil, errors.New(`shedxprom: const label "limiter" is reserved`)
	}
	cl["limiter"] = name

	// Metric names keep the "shedx_" style under the namespace.
	fq := func(n string) string { return prometheus.BuildFQName(cfg.namespace, "", n) }

	col := &statsCollector{
		s:        s,
		limit:    prometheus.NewDesc(fq("limit"), "Current in-flight limit.", nil, cl),
		inFlight: prometheus.NewDesc(fq("in_flight"), "Requests admitted and not yet done.", nil, cl),
		queued:   prometheus.NewDesc(fq("queued"), "Requests waiting for admission.", nil, cl),
	}
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: fq("requests_total"), Help: "Requests by result and priority.", ConstLabels: cl,
	}, []string{"result", "priority"})
	shed := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: fq("shed_total"), Help: "Shed requests by reason and priority.", ConstLabels: cl,
	}, []string{"reason", "priority"})
	done := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: fq("done_total"), Help: "Finished requests by outcome.", ConstLabels: cl,
	}, []string{"outcome"})
	wait := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: fq("queue_wait_seconds"), Help: "Time spent in Acquire.", ConstLabels: cl, Buckets: cfg.buckets,
	}, []string{"result"})
	lat := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: fq("latency_seconds"), Help: "Time from admission to Done.", ConstLabels: cl, Buckets: cfg.buckets,
	}, []string{"outcome"})

	cs := []prometheus.Collector{col, requests, shed, done, wait, lat}
	var registered []prometheus.Collector
	for _, c := range cs {
		if err := reg.Register(c); err != nil {
			for _, r := range registered {
				reg.Unregister(r)
			}
			return nil, fmt.Errorf("shedxprom: register %q: %w", name, err)
		}
		registered = append(registered, c)
	}

	m := &metrics{
		waitAdm:  wait.WithLabelValues("admitted"),
		waitShed: wait.WithLabelValues("shed"),
	}
	for pi, p := range priorities {
		for ri, r := range results {
			m.requests[ri][pi] = requests.WithLabelValues(r, p)
		}
		for ri, r := range reasons {
			m.shed[ri][pi] = shed.WithLabelValues(r, p)
		}
	}
	for i, o := range outcomes {
		m.done[i] = done.WithLabelValues(o)
		m.latency[i] = lat.WithLabelValues(o)
	}

	return shedx.Observe(s, shedx.Hooks{
		OnAdmit: func(e shedx.Event) {
			m.requests[resAdmitted][prioIdx(e.Priority)].Inc()
			m.waitAdm.Observe(e.Wait.Seconds())
		},
		OnShed: func(e shedx.Event) {
			p := prioIdx(e.Priority)
			m.requests[resShed][p].Inc()
			m.shed[reasonIdx(e.Err)][p].Inc()
			m.waitShed.Observe(e.Wait.Seconds())
		},
		OnCancel: func(e shedx.Event) {
			m.requests[resCancelled][prioIdx(e.Priority)].Inc()
		},
		OnDone: func(e shedx.Event) {
			i := outcomeIdx(e.Outcome)
			m.done[i].Inc()
			m.latency[i].Observe(e.Latency.Seconds())
		},
	}), nil
}

// MustInstrument is Instrument that panics on error.
func MustInstrument(reg prometheus.Registerer, name string, s shedx.Shedder, opts ...Option) shedx.Shedder {
	r, err := Instrument(reg, name, s, opts...)
	if err != nil {
		panic(err)
	}
	return r
}
