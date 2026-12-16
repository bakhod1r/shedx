package shedx

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

type obsShedder struct {
	s Shedder
	h Hooks
	// pre is true when a hook other than OnDone needs the Acquire result.
	pre bool
}

// Observe wraps s so that h is called for each request. Stats is passed through.
// It panics if s is nil. If every hook is nil it returns s unchanged.
func Observe(s Shedder, h Hooks) Shedder {
	if s == nil {
		panic("shedx: Observe called with nil Shedder")
	}
	if h.OnAdmit == nil && h.OnShed == nil && h.OnCancel == nil && h.OnDone == nil {
		return s
	}
	return &obsShedder{s: s, h: h, pre: h.OnAdmit != nil || h.OnShed != nil || h.OnCancel != nil}
}

// Stats returns the wrapped Shedder's snapshot.
func (o *obsShedder) Stats() Stats { return o.s.Stats() }

// Acquire calls the wrapped Shedder and reports the result to the hooks.
func (o *obsShedder) Acquire(ctx context.Context) (Done, error) {
	start := time.Now()
	done, err := o.s.Acquire(ctx)
	admitted := time.Now()
	wait := admitted.Sub(start)
	prio := PriorityFrom(ctx)

	if err != nil {
		if o.pre {
			ev := Event{Priority: prio, Wait: wait, Err: err}
			if errors.Is(err, ErrShed) {
				if o.h.OnShed != nil {
					o.h.OnShed(ev)
				}
			} else if o.h.OnCancel != nil {
				o.h.OnCancel(ev)
			}
		}
		return done, err
	}

	if o.h.OnAdmit != nil {
		o.h.OnAdmit(Event{Priority: prio, Wait: wait})
	}
	onDone := o.h.OnDone
	if onDone == nil {
		return done, nil
	}
	var fired atomic.Bool
	return func(out Outcome) {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		if done != nil {
			done(out)
		}
		onDone(Event{Priority: prio, Wait: wait, Outcome: out, Latency: time.Since(admitted)})
	}, nil
}
