package shedx

import "time"

// Event describes one step in the life of a request passing through an
// observed [Shedder]. Which fields are set depends on the hook.
type Event struct {
	// Priority is the request priority from the context ([PriorityFrom]).
	Priority Priority
	// Wait is the time spent inside Acquire. Set for every hook.
	Wait time.Duration
	// Err is the error Acquire returned. Set for OnShed and OnCancel.
	Err error
	// Outcome is the value passed to Done. Set for OnDone.
	Outcome Outcome
	// Latency is the time between admission and Done. Set for OnDone.
	Latency time.Duration
}

// Hooks are callbacks invoked by a Shedder wrapped with [Observe]. Any field
// may be nil. Hooks run on the request's goroutine, outside the limiter's
// lock, so they must be fast and safe for concurrent use.
type Hooks struct {
	// OnAdmit runs when Acquire admits a request.
	OnAdmit func(Event)
	// OnShed runs when Acquire sheds a request (the error matches [ErrShed]).
	OnShed func(Event)
	// OnCancel runs when Acquire returns because the context ended.
	OnCancel func(Event)
	// OnDone runs on the first call of Done for an admitted request.
	OnDone func(Event)
}
