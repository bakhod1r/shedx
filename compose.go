package shedx

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// chainShedder admits a request only when every member does.
type chainShedder struct {
	members  []Shedder
	admitted atomic.Uint64
	shed     atomic.Uint64
}

// Chain returns a Shedder that admits a request only when every member admits it.
//
// Acquire asks the members in order. If member i fails, members 0..i-1 are
// released in reverse order with [Ignored], because their slots were never
// used and must not count as load signals, and the error of member i is
// returned unchanged. The Done of an admitted request releases all members in
// reverse order with the caller's Outcome and is idempotent.
//
// Stats: Limit is the smallest member Limit, InFlight the largest member
// InFlight, and Queued the sum of member Queued. Admitted counts requests
// admitted by the whole chain and Shed counts requests shed by any member;
// context errors are not sheds.
//
// Put the cheapest, non-queueing member first (for example a global Adaptive
// before a per-route Concurrency with a queue): a request keeps the slots of
// earlier members while it waits in a later queue.
//
// Chain panics if there are no members or any member is nil. With one member
// it returns that member unchanged.
func Chain(members ...Shedder) Shedder {
	if len(members) == 0 {
		panic("shedx: Chain needs at least one member")
	}
	for _, m := range members {
		if m == nil {
			panic("shedx: Chain member is nil")
		}
	}
	if len(members) == 1 {
		return members[0]
	}
	return &chainShedder{members: append([]Shedder(nil), members...)}
}

func (c *chainShedder) Acquire(ctx context.Context) (Done, error) {
	dones := make([]Done, 0, len(c.members))
	for _, m := range c.members {
		d, err := m.Acquire(ctx)
		if err != nil {
			for i := len(dones) - 1; i >= 0; i-- {
				dones[i](Ignored)
			}
			if errors.Is(err, ErrShed) {
				c.shed.Add(1)
			}
			return nil, err
		}
		dones = append(dones, d)
	}
	c.admitted.Add(1)
	var once atomic.Bool
	return func(o Outcome) {
		if !once.CompareAndSwap(false, true) {
			return
		}
		for i := len(dones) - 1; i >= 0; i-- {
			dones[i](o)
		}
	}, nil
}

func (c *chainShedder) Stats() Stats {
	var s Stats
	for i, m := range c.members {
		ms := m.Stats()
		if i == 0 || ms.Limit < s.Limit {
			s.Limit = ms.Limit
		}
		if ms.InFlight > s.InFlight {
			s.InFlight = ms.InFlight
		}
		s.Queued += ms.Queued
	}
	s.Admitted = c.admitted.Load()
	s.Shed = c.shed.Load()
	return s
}

// ErrKeyLimit: the per-key limiter cap is reached and no limiter is idle.
var ErrKeyLimit error = &shedError{"shedx: key limit reached"}

type keyedKey struct{}

// WithKey returns a context that carries the key read by [Keyed].
func WithKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, keyedKey{}, key)
}

// KeyFrom returns the key carried by ctx, or "" when unset.
func KeyFrom(ctx context.Context) string {
	s, _ := ctx.Value(keyedKey{}).(string)
	return s
}

type keyedConfig struct {
	maxKeys int
	keyFunc func(context.Context) string
}

// KeyedOption configures a Keyed shedder.
type KeyedOption func(*keyedConfig)

// WithMaxKeys caps the number of live per-key limiters (default 10000). When
// the cap is reached, the least recently used idle limiter (InFlight == 0 and
// Queued == 0) is dropped. If none is idle, the request is shed with
// [ErrKeyLimit]. It panics in [NewKeyed] if n < 1.
func WithMaxKeys(n int) KeyedOption {
	return func(c *keyedConfig) { c.maxKeys = n }
}

// WithKeyFunc sets how the key is read from the context (default: [KeyFrom]).
func WithKeyFunc(f func(context.Context) string) KeyedOption {
	return func(c *keyedConfig) { c.keyFunc = f }
}

// keyedEntry is one live limiter. pending and elem are guarded by Keyed.mu.
type keyedEntry struct {
	key     string
	s       Shedder
	elem    *list.Element
	pending int // goroutines that looked this entry up and have not returned from Acquire
}

// Keyed keeps one limiter per key. It implements Shedder and is safe for
// concurrent use.
type Keyed struct {
	factory func(string) Shedder
	maxKeys int
	keyFunc func(context.Context) string

	mu            sync.Mutex
	entries       map[string]*keyedEntry
	lru           list.List // of *keyedEntry, most recently used at front
	droppedAdm    uint64
	droppedShed   uint64
	keyLimitSheds uint64
}

var _ Shedder = (*Keyed)(nil)

// NewKeyed returns a Shedder that keeps one limiter per key, created on first
// use by factory. It isolates tenants, users or routes from each other.
//
// It panics if factory is nil or maxKeys < 1. Acquire panics if factory
// returns nil.
func NewKeyed(factory func(key string) Shedder, opts ...KeyedOption) *Keyed {
	if factory == nil {
		panic("shedx: NewKeyed factory is nil")
	}
	cfg := keyedConfig{maxKeys: 10000, keyFunc: KeyFrom}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.maxKeys < 1 {
		panic("shedx: WithMaxKeys must be >= 1")
	}
	if cfg.keyFunc == nil {
		cfg.keyFunc = KeyFrom
	}
	return &Keyed{
		factory: factory,
		maxKeys: cfg.maxKeys,
		keyFunc: cfg.keyFunc,
		entries: make(map[string]*keyedEntry),
	}
}

// Acquire admits or sheds a request using the limiter of the context's key.
func (k *Keyed) Acquire(ctx context.Context) (Done, error) {
	key := k.keyFunc(ctx)

	k.mu.Lock()
	e, ok := k.entries[key]
	if ok {
		k.lru.MoveToFront(e.elem)
	} else {
		if len(k.entries) >= k.maxKeys && !k.evictLocked() {
			k.keyLimitSheds++
			k.mu.Unlock()
			return nil, ErrKeyLimit
		}
		s := k.newLocked(key)
		if s == nil {
			panic("shedx: NewKeyed factory returned nil for key " + key)
		}
		e = &keyedEntry{key: key, s: s}
		e.elem = k.lru.PushFront(e)
		k.entries[key] = e
	}
	e.pending++
	k.mu.Unlock()

	d, err := e.s.Acquire(ctx)

	k.mu.Lock()
	e.pending--
	k.mu.Unlock()
	return d, err
}

// newLocked calls the factory with k.mu held. If the factory panics or
// returns nil it releases k.mu, so a faulty factory cannot leave the Keyed
// locked for every other key.
func (k *Keyed) newLocked(key string) (s Shedder) {
	defer func() {
		if s == nil {
			k.mu.Unlock()
		}
	}()
	return k.factory(key)
}

// evictLocked drops the least recently used idle limiter. k.mu must be held.
func (k *Keyed) evictLocked() bool {
	for el := k.lru.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*keyedEntry)
		if e.pending > 0 {
			continue
		}
		st := e.s.Stats()
		if st.InFlight != 0 || st.Queued != 0 {
			continue
		}
		k.droppedAdm += st.Admitted
		k.droppedShed += st.Shed
		k.lru.Remove(el)
		delete(k.entries, e.key)
		return true
	}
	return false
}

// Stats sums the stats of all live limiters. Admitted and Shed also include
// the totals of dropped limiters and the requests shed with [ErrKeyLimit].
func (k *Keyed) Stats() Stats {
	k.mu.Lock()
	live := make([]Shedder, 0, len(k.entries))
	for _, e := range k.entries {
		live = append(live, e.s)
	}
	s := Stats{Admitted: k.droppedAdm, Shed: k.droppedShed + k.keyLimitSheds}
	k.mu.Unlock()

	for _, m := range live {
		ms := m.Stats()
		s.Limit += ms.Limit
		s.InFlight += ms.InFlight
		s.Queued += ms.Queued
		s.Admitted += ms.Admitted
		s.Shed += ms.Shed
	}
	return s
}

// StatsFor returns the stats of the live limiter for key, if there is one.
func (k *Keyed) StatsFor(key string) (Stats, bool) {
	k.mu.Lock()
	e, ok := k.entries[key]
	k.mu.Unlock()
	if !ok {
		return Stats{}, false
	}
	return e.s.Stats(), true
}

// Len returns the number of live keys.
func (k *Keyed) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.entries)
}
