package shedx

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const prioLevels = 4

type prioConfig struct {
	queueSize int
	maxWait   time.Duration
	reserved  int
	reservedP Priority
}

// PriorityOption configures a [PriorityShedder].
type PriorityOption func(*prioConfig)

// WithPriorityQueue sets the wait queue size and the longest a request may
// wait in it. The defaults are 128 and 1s. A maxWait <= 0 means the wait is
// bounded only by the request context.
func WithPriorityQueue(size int, maxWait time.Duration) PriorityOption {
	return func(c *prioConfig) {
		c.queueSize = size
		c.maxWait = maxWait
	}
}

// WithReserved keeps slots in-flight slots usable only by requests of
// priority p or more important. A later call replaces an earlier one.
func WithReserved(p Priority, slots int) PriorityOption {
	return func(c *prioConfig) {
		c.reserved = slots
		c.reservedP = p
	}
}

// prioWaiter is an intrusive list node for one queued request.
type prioWaiter struct {
	prev, next *prioWaiter
	level      int
	queued     bool // in a list; guarded by PriorityShedder.mu
	err        error
	ready      chan struct{} // closed when granted or evicted
}

type prioList struct{ head, tail *prioWaiter }

func (l *prioList) pushBack(w *prioWaiter) {
	w.prev, w.next = l.tail, nil
	if l.tail != nil {
		l.tail.next = w
	} else {
		l.head = w
	}
	l.tail = w
}

func (l *prioList) remove(w *prioWaiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		l.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		l.tail = w.prev
	}
	w.prev, w.next = nil, nil
}

// PriorityShedder is a criticality-aware limiter: a concurrency limit, a
// bounded wait queue ordered by priority, and eviction of the least
// important waiter when the queue is full. It is safe for concurrent use.
type PriorityShedder struct {
	limit int
	cfg   prioConfig

	mu       sync.Mutex
	lists    [prioLevels]prioList
	inflight int
	queued   int
	admitted uint64
	shed     uint64
}

var _ Shedder = (*PriorityShedder)(nil)

// NewPriority returns a PriorityShedder allowing limit concurrent requests.
// It panics if limit < 1, the queue size < 1, reserved slots are negative or
// reserved slots >= limit.
func NewPriority(limit int, opts ...PriorityOption) *PriorityShedder {
	cfg := prioConfig{queueSize: 128, maxWait: time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	switch {
	case limit < 1:
		panic(fmt.Sprintf("shedx: NewPriority limit must be >= 1, got %d", limit))
	case cfg.queueSize < 1:
		panic(fmt.Sprintf("shedx: WithPriorityQueue size must be >= 1, got %d", cfg.queueSize))
	case cfg.reserved < 0:
		panic(fmt.Sprintf("shedx: WithReserved slots must be >= 0, got %d", cfg.reserved))
	case cfg.reserved >= limit:
		panic(fmt.Sprintf("shedx: WithReserved slots (%d) must be < limit (%d)", cfg.reserved, limit))
	}
	cfg.reservedP = prioClamp(cfg.reservedP)
	return &PriorityShedder{limit: limit, cfg: cfg}
}

func prioLevel(p Priority) int { return int(prioClamp(p)) }

func prioClamp(p Priority) Priority {
	if p > PriorityLow {
		return PriorityLow
	}
	return p
}

// canRun reports whether a request of the given level may start now.
// Caller holds mu.
func (s *PriorityShedder) canRun(level int) bool {
	eff := s.limit
	if s.cfg.reserved > 0 && level > int(s.cfg.reservedP) {
		eff -= s.cfg.reserved
	}
	return s.inflight < eff
}

// dispatch hands free slots to waiters in queue order. Caller holds mu.
func (s *PriorityShedder) dispatch() {
	for lvl := 0; lvl < prioLevels && s.queued > 0; {
		w := s.lists[lvl].head
		if w == nil {
			lvl++
			continue
		}
		if !s.canRun(lvl) {
			// Less important waiters have a smaller or equal effective limit.
			return
		}
		s.lists[lvl].remove(w)
		w.queued = false
		s.queued--
		s.inflight++
		s.admitted++
		close(w.ready)
	}
}

// blocked reports whether a waiter of level or more important is queued.
func (s *PriorityShedder) blocked(level int) bool {
	for i := 0; i <= level; i++ {
		if s.lists[i].head != nil {
			return true
		}
	}
	return false
}

func (s *PriorityShedder) doneFunc() Done {
	var once sync.Once
	return func(Outcome) {
		once.Do(func() {
			s.mu.Lock()
			s.inflight--
			s.dispatch()
			s.mu.Unlock()
		})
	}
}

// Acquire admits the request, queues it by priority, or sheds it. The
// priority comes from [PriorityFrom]; values above PriorityLow count as Low.
func (s *PriorityShedder) Acquire(ctx context.Context) (Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lvl := prioLevel(PriorityFrom(ctx))

	s.mu.Lock()
	if s.canRun(lvl) && !s.blocked(lvl) {
		s.inflight++
		s.admitted++
		s.mu.Unlock()
		return s.doneFunc(), nil
	}
	if s.queued >= s.cfg.queueSize {
		low := prioLevels - 1
		for low >= 0 && s.lists[low].head == nil {
			low--
		}
		if low < 0 || lvl >= low {
			s.shed++
			s.mu.Unlock()
			return nil, ErrQueueFull
		}
		v := s.lists[low].tail
		s.lists[low].remove(v)
		v.queued = false
		v.err = ErrEvicted
		s.queued--
		s.shed++
		close(v.ready)
	}
	w := &prioWaiter{level: lvl, queued: true, ready: make(chan struct{})}
	s.lists[lvl].pushBack(w)
	s.queued++
	s.mu.Unlock()

	var timeout <-chan time.Time
	if s.cfg.maxWait > 0 {
		t := time.NewTimer(s.cfg.maxWait)
		defer t.Stop()
		timeout = t.C
	}

	var cause error
	select {
	case <-w.ready:
	case <-ctx.Done():
		cause = ctx.Err()
	case <-timeout:
		cause = ErrQueueTimeout
	}
	if cause != nil {
		s.mu.Lock()
		if w.queued {
			s.lists[w.level].remove(w)
			w.queued = false
			s.queued--
			if cause == ErrQueueTimeout {
				s.shed++
			}
			s.mu.Unlock()
			return nil, cause
		}
		s.mu.Unlock()
		// Lost the race: already granted or evicted; honour that result.
		<-w.ready
	}
	if w.err != nil {
		return nil, w.err
	}
	return s.doneFunc(), nil
}

// Stats returns a point-in-time snapshot. Limit is the full limit.
func (s *PriorityShedder) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{
		Limit:    s.limit,
		InFlight: s.inflight,
		Queued:   s.queued,
		Admitted: s.admitted,
		Shed:     s.shed,
	}
}
