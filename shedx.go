// Package shedx provides load shedding primitives for Go services.
//
// Four strategies share one interface, [Shedder]:
//
//   - [NewConcurrency]: static in-flight limit with an optional bounded FIFO queue.
//   - [NewAdaptive]: AIMD limit that follows observed latency and failures.
//   - [NewCoDel]: controlled-delay queue with adaptive LIFO.
//   - [NewPriority]: priority queue that evicts the least important waiter first.
//
// Every strategy is safe for concurrent use and has no dependencies outside
// the standard library.
package shedx

import (
	"context"
	"errors"
)

// Outcome tells a Shedder how an admitted request ended.
type Outcome uint8

const (
	// Success means the request completed normally. Its latency is a valid sample.
	Success Outcome = iota
	// Dropped means the request failed because of overload downstream
	// (timeout, 503, connection refused). Adaptive strategies back off.
	Dropped
	// Ignored means the result says nothing about load (client cancel,
	// validation error). Adaptive strategies skip the sample.
	Ignored
)

// Done releases an admitted request. It must be called exactly once;
// further calls are no-ops.
type Done func(Outcome)

// Shedder decides whether a request may run.
type Shedder interface {
	// Acquire admits or sheds a request.
	//
	// On admission it returns a non-nil Done and a nil error; the caller must
	// call Done when the request ends. When the request is shed the error
	// matches [ErrShed] with errors.Is. When ctx ends before admission the
	// error is ctx.Err() and does not match ErrShed.
	Acquire(ctx context.Context) (Done, error)

	// Stats returns a point-in-time snapshot.
	Stats() Stats
}

// Stats is a snapshot of a Shedder.
type Stats struct {
	Limit    int    // current in-flight limit
	InFlight int    // requests admitted and not yet done
	Queued   int    // requests waiting for admission
	Admitted uint64 // total requests admitted
	Shed     uint64 // total requests shed
}

// ErrShed matches every shed error with errors.Is.
var ErrShed = errors.New("shedx: request shed")

// Specific shed reasons. Each one matches ErrShed with errors.Is.
var (
	// ErrLimitExceeded: the in-flight limit is reached and there is no queue.
	ErrLimitExceeded error = &shedError{"shedx: limit exceeded"}
	// ErrQueueFull: the wait queue has no room.
	ErrQueueFull error = &shedError{"shedx: queue full"}
	// ErrQueueTimeout: the request waited in the queue longer than allowed.
	ErrQueueTimeout error = &shedError{"shedx: queue timeout"}
	// ErrEvicted: a more important request took this request's queue slot.
	ErrEvicted error = &shedError{"shedx: evicted by higher priority"}
)

type shedError struct{ msg string }

func (e *shedError) Error() string        { return e.msg }
func (e *shedError) Is(target error) bool { return target == ErrShed }

// Priority ranks a request. A lower value is more important.
type Priority uint8

const (
	PriorityCritical Priority = iota
	PriorityHigh
	PriorityNormal
	PriorityLow
)

type priorityKey struct{}

// WithPriority returns a context that carries p.
func WithPriority(ctx context.Context, p Priority) context.Context {
	return context.WithValue(ctx, priorityKey{}, p)
}

// PriorityFrom returns the priority carried by ctx, or PriorityNormal.
func PriorityFrom(ctx context.Context) Priority {
	if p, ok := ctx.Value(priorityKey{}).(Priority); ok {
		return p
	}
	return PriorityNormal
}
