package shedx

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const (
	codelDefaultTarget    = 5 * time.Millisecond
	codelDefaultInterval  = 100 * time.Millisecond
	codelDefaultQueueSize = 1024
)

type codelConfig struct {
	target    time.Duration
	interval  time.Duration
	queueSize int
}

// CoDelOption configures a [CoDel] limiter.
type CoDelOption func(*codelConfig)

// WithCoDelTarget sets the queue wait allowed while the limiter is overloaded.
// The default is 5ms. It must be positive.
func WithCoDelTarget(d time.Duration) CoDelOption {
	return func(c *codelConfig) { c.target = d }
}

// WithCoDelInterval sets the queue wait allowed while the limiter is healthy,
// which is also the window the queue must stay non-empty before the limiter
// counts as overloaded. The default is 100ms. It must be at least the target.
func WithCoDelInterval(d time.Duration) CoDelOption {
	return func(c *codelConfig) { c.interval = d }
}

// WithCoDelQueueSize sets the hard cap on waiters. The default is 1024.
// It must be at least 1.
func WithCoDelQueueSize(n int) CoDelOption {
	return func(c *codelConfig) { c.queueSize = n }
}

const (
	codelQueued = iota
	codelGranted
	codelTimedOut
)

// codelWaiter is an intrusive doubly linked list node. All fields are guarded
// by CoDel.mu; ch is closed once state leaves codelQueued.
type codelWaiter struct {
	prev, next *codelWaiter
	ch         chan struct{}
	enq        time.Time
	timer      *time.Timer
	state      int
}

// CoDel is a concurrency limiter whose wait queue is governed by controlled
// delay (CoDel) and adaptive LIFO, the scheme described in Facebook's "Fail at
// Scale" for its Thrift servers.
//
// Up to limit requests run at once; others wait in a bounded queue. The
// limiter records the last time the queue was empty. If the queue has stayed
// non-empty for longer than the interval, it is overloaded. A healthy limiter
// lets a waiter queue for up to the interval and serves the oldest waiter
// first. An overloaded limiter lets a waiter queue only for the (short)
// target and serves the newest waiter first, since the oldest requests are
// the ones whose clients most likely gave up. Waiters that exceed the
// applicable timeout are shed with [ErrQueueTimeout]. A full queue sheds with
// [ErrQueueFull]. Release hands the slot directly to a waiter, so new arrivals
// cannot barge ahead of the queue.
type CoDel struct {
	limit    int
	target   time.Duration
	interval time.Duration
	maxQueue int

	mu        sync.Mutex
	inFlight  int
	head      *codelWaiter // oldest
	tail      *codelWaiter // newest
	n         int
	lastEmpty time.Time
	admitted  uint64
	shed      uint64
}

var _ Shedder = (*CoDel)(nil)

// NewCoDel returns a CoDel limiter allowing limit concurrent requests. It
// panics if limit < 1, target <= 0, interval < target or queue size < 1.
func NewCoDel(limit int, opts ...CoDelOption) *CoDel {
	cfg := codelConfig{
		target:    codelDefaultTarget,
		interval:  codelDefaultInterval,
		queueSize: codelDefaultQueueSize,
	}
	for _, o := range opts {
		o(&cfg)
	}
	switch {
	case limit < 1:
		panic("shedx: NewCoDel limit must be >= 1")
	case cfg.target <= 0:
		panic("shedx: CoDel target must be > 0")
	case cfg.interval < cfg.target:
		panic("shedx: CoDel interval must be >= target")
	case cfg.queueSize < 1:
		panic("shedx: CoDel queue size must be >= 1")
	}
	return &CoDel{
		limit:     limit,
		target:    cfg.target,
		interval:  cfg.interval,
		maxQueue:  cfg.queueSize,
		lastEmpty: time.Now(),
	}
}

// overloaded reports whether the queue has been non-empty for longer than the
// interval. Caller holds mu.
func (c *CoDel) overloaded(now time.Time) bool {
	return c.n > 0 && now.Sub(c.lastEmpty) > c.interval
}

func (c *CoDel) pushBack(w *codelWaiter) {
	w.prev, w.next = c.tail, nil
	if c.tail != nil {
		c.tail.next = w
	} else {
		c.head = w
	}
	c.tail = w
	c.n++
}

// unlink removes w from the queue. Caller holds mu.
func (c *CoDel) unlink(w *codelWaiter, now time.Time) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		c.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		c.tail = w.prev
	}
	w.prev, w.next = nil, nil
	c.n--
	if c.n == 0 {
		c.lastEmpty = now
	}
}

// Acquire admits the request, queues it, or sheds it. See [Shedder].
func (c *CoDel) Acquire(ctx context.Context) (Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	now := time.Now()
	if c.inFlight < c.limit && c.n == 0 {
		c.inFlight++
		c.admitted++
		c.mu.Unlock()
		return c.doneFunc(), nil
	}
	if c.n >= c.maxQueue {
		c.shed++
		c.mu.Unlock()
		return nil, ErrQueueFull
	}
	if c.n == 0 {
		c.lastEmpty = now
	}
	timeout := c.interval
	if c.overloaded(now) {
		timeout = c.target
	}
	w := &codelWaiter{ch: make(chan struct{}), enq: now}
	c.pushBack(w)
	w.timer = time.AfterFunc(timeout, func() { c.expire(w) })
	c.mu.Unlock()

	select {
	case <-w.ch:
	case <-ctx.Done():
		c.mu.Lock()
		if w.state == codelQueued {
			c.unlink(w, time.Now())
			w.timer.Stop()
			c.mu.Unlock()
			return nil, ctx.Err()
		}
		c.mu.Unlock()
		// Lost the race: the grant or timeout already happened. Honour it
		// so a granted slot is never leaked.
	}
	// state is final once ch is closed or the race above was observed.
	c.mu.Lock()
	st := w.state
	c.mu.Unlock()
	if st == codelGranted {
		return c.doneFunc(), nil
	}
	return nil, ErrQueueTimeout
}

// expire is the waiter timer callback.
func (c *CoDel) expire(w *codelWaiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w.state != codelQueued {
		return
	}
	c.unlink(w, time.Now())
	c.shed++
	w.state = codelTimedOut
	close(w.ch)
}

func (c *CoDel) doneFunc() Done {
	var once atomic.Bool
	return func(Outcome) {
		if !once.CompareAndSwap(false, true) {
			return
		}
		c.mu.Lock()
		c.inFlight--
		c.dispatch(time.Now())
		c.mu.Unlock()
	}
}

// dispatch hands free slots to waiters, shedding stale ones. Caller holds mu.
func (c *CoDel) dispatch(now time.Time) {
	for c.inFlight < c.limit && c.n > 0 {
		over := c.overloaded(now)
		w, timeout := c.head, c.interval
		if over {
			w, timeout = c.tail, c.target
		}
		c.unlink(w, now)
		w.timer.Stop()
		if now.Sub(w.enq) > timeout {
			w.state = codelTimedOut
			c.shed++
		} else {
			w.state = codelGranted
			c.inFlight++
			c.admitted++
		}
		close(w.ch)
	}
}

// Stats returns a point-in-time snapshot.
func (c *CoDel) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{
		Limit:    c.limit,
		InFlight: c.inFlight,
		Queued:   c.n,
		Admitted: c.admitted,
		Shed:     c.shed,
	}
}
