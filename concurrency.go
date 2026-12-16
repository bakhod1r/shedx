package shedx

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// concConfig holds the settings built by ConcurrencyOption values.
type concConfig struct {
	queueSize int
	maxWait   time.Duration
}

// ConcurrencyOption configures a Concurrency limiter.
type ConcurrencyOption func(*concConfig)

// WithQueue lets up to size requests wait in FIFO order when the limit is
// reached. A request that waits longer than maxWait is shed with
// ErrQueueTimeout. A size <= 0 means no queue; a maxWait <= 0 means the wait
// is bounded only by the context.
func WithQueue(size int, maxWait time.Duration) ConcurrencyOption {
	return func(c *concConfig) {
		c.queueSize = size
		c.maxWait = maxWait
	}
}

// concWaiter is one queued request. granted is guarded by Concurrency.mu.
type concWaiter struct {
	ch      chan struct{}
	elem    *list.Element
	granted bool
}

// Concurrency is a static concurrency limiter (bulkhead) with an optional
// bounded FIFO queue. It implements Shedder and is safe for concurrent use.
type Concurrency struct {
	limit     int
	queueSize int
	maxWait   time.Duration

	mu       sync.Mutex
	inFlight int
	waiters  list.List // of *concWaiter, oldest at front
	admitted uint64
	shed     uint64
}

var _ Shedder = (*Concurrency)(nil)

// NewConcurrency returns a limiter that admits at most limit concurrent
// requests. It panics if limit < 1.
func NewConcurrency(limit int, opts ...ConcurrencyOption) *Concurrency {
	if limit < 1 {
		panic("shedx: NewConcurrency limit must be >= 1")
	}
	var cfg concConfig
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.queueSize < 0 {
		cfg.queueSize = 0
	}
	return &Concurrency{limit: limit, queueSize: cfg.queueSize, maxWait: cfg.maxWait}
}

// concSlot is an admitted request; release is idempotent.
type concSlot struct {
	c        *Concurrency
	released atomic.Bool
}

func (s *concSlot) done(Outcome) {
	if s.released.CompareAndSwap(false, true) {
		s.c.release()
	}
}

// release hands the slot to the oldest waiter, or frees it.
func (c *Concurrency) release() {
	c.mu.Lock()
	if front := c.waiters.Front(); front != nil {
		w := c.waiters.Remove(front).(*concWaiter)
		w.elem = nil
		w.granted = true
		c.admitted++
		c.mu.Unlock()
		w.ch <- struct{}{} // buffered, never blocks
		return
	}
	c.inFlight--
	c.mu.Unlock()
}

// Acquire admits the request, queues it, or sheds it. See Shedder.
func (c *Concurrency) Acquire(ctx context.Context) (Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.inFlight < c.limit && c.waiters.Len() == 0 {
		c.inFlight++
		c.admitted++
		c.mu.Unlock()
		return (&concSlot{c: c}).done, nil
	}
	if c.queueSize == 0 {
		c.shed++
		c.mu.Unlock()
		return nil, ErrLimitExceeded
	}
	if c.waiters.Len() >= c.queueSize {
		c.shed++
		c.mu.Unlock()
		return nil, ErrQueueFull
	}
	w := &concWaiter{ch: make(chan struct{}, 1)}
	w.elem = c.waiters.PushBack(w)
	c.mu.Unlock()

	var timeout <-chan time.Time
	if c.maxWait > 0 {
		t := time.NewTimer(c.maxWait)
		defer t.Stop()
		timeout = t.C
	}

	var err error
	select {
	case <-w.ch:
		return (&concSlot{c: c}).done, nil
	case <-timeout:
		err = ErrQueueTimeout
	case <-ctx.Done():
		err = ctx.Err()
	}

	c.mu.Lock()
	if w.granted {
		// Slot was handed over at the same instant; use it rather than leak it.
		c.mu.Unlock()
		return (&concSlot{c: c}).done, nil
	}
	c.waiters.Remove(w.elem)
	w.elem = nil
	if err == ErrQueueTimeout {
		c.shed++
	}
	c.mu.Unlock()
	return nil, err
}

// Stats returns a point-in-time snapshot.
func (c *Concurrency) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{
		Limit:    c.limit,
		InFlight: c.inFlight,
		Queued:   c.waiters.Len(),
		Admitted: c.admitted,
		Shed:     c.shed,
	}
}
