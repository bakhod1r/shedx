package shedx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// adaptiveConfig holds the settings collected from AdaptiveOption values.
type adaptiveConfig struct {
	initial  int
	min, max int
	target   time.Duration
	ratio    float64
	cooldown time.Duration
}

// AdaptiveOption configures an [Adaptive] limiter.
type AdaptiveOption func(*adaptiveConfig)

// WithInitialLimit sets the starting limit (default 20). It is clamped into
// the limit range.
func WithInitialLimit(n int) AdaptiveOption {
	return func(c *adaptiveConfig) { c.initial = n }
}

// WithLimitRange sets the smallest and largest limit (default 1 and 1000).
// NewAdaptive panics if min < 1 or max < min.
func WithLimitRange(min, max int) AdaptiveOption {
	return func(c *adaptiveConfig) { c.min, c.max = min, max }
}

// WithLatencyTarget sets the latency above which a successful request counts
// as a congestion signal (default 100ms). NewAdaptive panics if d <= 0.
func WithLatencyTarget(d time.Duration) AdaptiveOption {
	return func(c *adaptiveConfig) { c.target = d }
}

// WithBackoffRatio sets the factor the limit is multiplied by on a decrease
// (default 0.9). NewAdaptive panics unless r is in (0, 1).
func WithBackoffRatio(r float64) AdaptiveOption {
	return func(c *adaptiveConfig) { c.ratio = r }
}

// WithCooldown sets the minimum time between two decreases (default 100ms).
// NewAdaptive panics if d is negative.
func WithCooldown(d time.Duration) AdaptiveOption {
	return func(c *adaptiveConfig) { c.cooldown = d }
}

// Adaptive is a concurrency limiter whose limit follows AIMD: it grows by
// about one per limit good responses and shrinks multiplicatively on Dropped
// outcomes or slow successes. It has no queue; requests over the limit are
// shed at once with [ErrLimitExceeded].
type Adaptive struct {
	cfg adaptiveConfig

	// Sync design: one mutex guards all mutable state. Every critical section
	// is a handful of arithmetic operations with no allocation, no blocking
	// call and no callback, so contention cost is tiny, and a single lock keeps
	// the invariants (in-flight vs limit, cooldown timestamp) trivially
	// consistent. Atomics would need several coordinated words for no gain.
	mu           sync.Mutex
	limit        float64
	inflight     int
	decreased    bool
	lastDecrease time.Time
	admitted     uint64
	shed         uint64
}

var _ Shedder = (*Adaptive)(nil)

// NewAdaptive returns an Adaptive limiter. It panics on invalid options.
func NewAdaptive(opts ...AdaptiveOption) *Adaptive {
	cfg := adaptiveConfig{
		initial:  20,
		min:      1,
		max:      1000,
		target:   100 * time.Millisecond,
		ratio:    0.9,
		cooldown: 100 * time.Millisecond,
	}
	for _, o := range opts {
		o(&cfg)
	}
	switch {
	case cfg.min < 1:
		panic(fmt.Sprintf("shedx: adaptive min limit must be >= 1, got %d", cfg.min))
	case cfg.max < cfg.min:
		panic(fmt.Sprintf("shedx: adaptive max limit %d is below min %d", cfg.max, cfg.min))
	case !(cfg.ratio > 0 && cfg.ratio < 1):
		panic(fmt.Sprintf("shedx: adaptive backoff ratio must be in (0,1), got %v", cfg.ratio))
	case cfg.target <= 0:
		panic(fmt.Sprintf("shedx: adaptive latency target must be > 0, got %v", cfg.target))
	case cfg.cooldown < 0:
		panic(fmt.Sprintf("shedx: adaptive cooldown must be >= 0, got %v", cfg.cooldown))
	}
	cfg.initial = min(max(cfg.initial, cfg.min), cfg.max)
	return &Adaptive{cfg: cfg, limit: float64(cfg.initial)}
}

// intLimit returns the current limit as an int. The caller holds a.mu.
func (a *Adaptive) intLimit() int {
	return max(int(a.limit), a.cfg.min)
}

// Acquire admits the request or sheds it with [ErrLimitExceeded] when the
// in-flight count has reached the limit. It never blocks.
func (a *Adaptive) Acquire(ctx context.Context) (Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.mu.Lock()
	lim := a.intLimit()
	if a.inflight >= lim {
		a.shed++
		a.mu.Unlock()
		return nil, ErrLimitExceeded
	}
	a.inflight++
	a.admitted++
	pressure := a.inflight*2 >= lim
	a.mu.Unlock()

	start := time.Now()
	var once atomic.Bool
	return func(o Outcome) {
		if !once.CompareAndSwap(false, true) {
			return
		}
		a.release(o, pressure, time.Since(start))
	}, nil
}

// release frees a slot and applies the AIMD rule for the outcome.
func (a *Adaptive) release(o Outcome, pressure bool, latency time.Duration) {
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.inflight--
	switch {
	case o == Ignored:
	case o == Dropped || (o == Success && latency > a.cfg.target):
		if a.decreased && now.Sub(a.lastDecrease) < a.cfg.cooldown {
			return
		}
		a.decreased, a.lastDecrease = true, now
		a.limit = max(float64(a.cfg.min), a.limit*a.cfg.ratio)
	case o == Success && pressure:
		a.limit = min(float64(a.cfg.max), a.limit+1/a.limit)
	}
}

// Stats returns a snapshot of the limiter. Queued is always 0.
func (a *Adaptive) Stats() Stats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return Stats{
		Limit:    a.intLimit(),
		InFlight: a.inflight,
		Admitted: a.admitted,
		Shed:     a.shed,
	}
}
