# shedx

[![Go Reference](https://pkg.go.dev/badge/github.com/bakhod1r/shedx.svg)](https://pkg.go.dev/github.com/bakhod1r/shedx)
[![ci](https://github.com/bakhod1r/shedx/actions/workflows/ci.yml/badge.svg)](https://github.com/bakhod1r/shedx/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

shedx is a load-shedding library for Go services. It decides, per request, whether to run now, wait briefly, or fail fast, so that an overloaded service keeps answering the requests it accepts instead of slowing down for everyone. It offers four strategies behind one small interface (a static limit, an adaptive limit, a controlled-delay queue and a priority queue) and a `net/http` middleware. It uses only the standard library.

## Install

```
go get github.com/bakhod1r/shedx
```

Requires Go 1.27 or later.

## Quick start

```go
var limiter = shedx.NewConcurrency(100, shedx.WithQueue(50, 200*time.Millisecond))

func handle(ctx context.Context) error {
	done, err := limiter.Acquire(ctx)
	if err != nil {
		if errors.Is(err, shedx.ErrShed) {
			return errOverloaded // tell the caller to back off
		}
		return err // ctx was cancelled or timed out
	}
	defer done(shedx.Success)

	return doWork(ctx)
}
```

Every strategy implements `shedx.Shedder`:

```go
type Shedder interface {
	Acquire(ctx context.Context) (Done, error)
	Stats() Stats
}
```

`Acquire` returns a `Done` function on admission. Call it exactly once when the request ends, passing an `Outcome`. Further calls do nothing.

## Which strategy when

| Strategy | What it does | Pick it when | Main options |
|---|---|---|---|
| `NewConcurrency` | Fixed in-flight limit, optional bounded FIFO queue with a maximum wait. | You know the capacity of the thing you protect (a connection pool, a bulkhead around one dependency). | `WithQueue(size, maxWait)` |
| `NewAdaptive` | Limit changes at run time: grows slowly on healthy traffic, shrinks multiplicatively on `Dropped` outcomes or slow successes. No queue. | Capacity is unknown or changes, and you want the limit to follow latency. | `WithInitialLimit`, `WithLimitRange`, `WithLatencyTarget`, `WithBackoffRatio`, `WithCooldown` |
| `NewCoDel` | Fixed limit with a wait queue controlled by queue delay. When the queue stays non-empty it switches to short waits and newest-first service. | Traffic is bursty and you would rather serve fresh requests than ones whose clients likely gave up. | `WithCoDelTarget`, `WithCoDelInterval`, `WithCoDelQueueSize` |
| `NewPriority` | Fixed limit with a priority-ordered queue. A full queue evicts the least important waiter for a more important arrival. Slots can be reserved for important requests. | Requests differ in importance (health checks, user-facing vs batch). | `WithPriorityQueue(size, maxWait)`, `WithReserved(p, slots)` |

### Concurrency

```go
limiter := shedx.NewConcurrency(100, shedx.WithQueue(50, 200*time.Millisecond))
```

At most `limit` requests run at once. Without `WithQueue`, a request over the limit is shed at once with `ErrLimitExceeded`. With a queue, requests wait in FIFO order; a full queue sheds with `ErrQueueFull`, and a wait longer than `maxWait` sheds with `ErrQueueTimeout`. Defaults: no queue; if a queue is set with `maxWait <= 0`, the wait is bounded only by the context. `NewConcurrency` panics if `limit < 1`.

### Adaptive

```go
limiter := shedx.NewAdaptive(
	shedx.WithInitialLimit(20),
	shedx.WithLimitRange(5, 500),
	shedx.WithLatencyTarget(100*time.Millisecond),
)
```

The limit grows by about one per `limit` good responses and is multiplied by the backoff ratio on a `Dropped` outcome or on a `Success` slower than the latency target. Decreases are at least one cooldown apart. The limit only grows while the limiter is under pressure (in-flight at least half the limit). Requests over the limit are shed immediately with `ErrLimitExceeded`; there is no queue.

Defaults: initial limit 20, range 1 to 1000, latency target 100ms, backoff ratio 0.9, cooldown 100ms. The initial limit is clamped into the range. `NewAdaptive` panics on invalid options (min < 1, max < min, ratio outside (0, 1), target <= 0, negative cooldown).

### CoDel

```go
limiter := shedx.NewCoDel(100,
	shedx.WithCoDelTarget(5*time.Millisecond),
	shedx.WithCoDelInterval(100*time.Millisecond),
	shedx.WithCoDelQueueSize(1024),
)
```

Up to `limit` requests run at once; the rest wait in a bounded queue. While the queue has been non-empty for longer than the interval, the limiter counts as overloaded: waiters may queue only for the target duration and the newest waiter is served first. Otherwise waiters may queue up to the interval and the oldest is served first. A waiter over its allowance is shed with `ErrQueueTimeout`; a full queue sheds with `ErrQueueFull`.

Defaults: target 5ms, interval 100ms, queue size 1024. `NewCoDel` panics if `limit < 1`, target <= 0, interval < target or queue size < 1.

### Priority

```go
limiter := shedx.NewPriority(100,
	shedx.WithPriorityQueue(128, time.Second),
	shedx.WithReserved(shedx.PriorityHigh, 10),
)

ctx := shedx.WithPriority(r.Context(), shedx.PriorityCritical)
done, err := limiter.Acquire(ctx)
```

The priority comes from the context (`shedx.WithPriority`, read with `shedx.PriorityFrom`; the default is `PriorityNormal`). The levels are `PriorityCritical`, `PriorityHigh`, `PriorityNormal` and `PriorityLow`; a lower value is more important. Waiters are served by priority, then FIFO within a level. When the queue is full, a new request evicts the newest waiter of the least important level, if that level is less important than the new request; the evicted caller gets `ErrEvicted`. Otherwise the new request is shed with `ErrQueueFull`. `WithReserved(p, n)` keeps `n` slots for requests of priority `p` or more important.

Defaults: queue size 128, max wait 1s, no reserved slots. `NewPriority` panics if `limit < 1`, queue size < 1, reserved < 0 or reserved >= limit.

## HTTP middleware

```go
limiter := shedx.NewAdaptive()

mw := shedx.Middleware(limiter,
	shedx.WithPriorityFunc(shedx.HeaderPriority("X-Priority")),
	shedx.WithRetryAfter(2*time.Second),
)

http.ListenAndServe(":8080", mw(mux))
```

Behaviour:

- The priority function (if set) puts a priority on the request context before `Acquire`; the next handler sees the same context.
- A shed request gets `503 Service Unavailable`, a `Retry-After` header and a short plain-text body. `WithRetryAfter` sets the value (default 1s; whole seconds, rounded up, minimum 1; `d <= 0` omits the header). `WithShedHandler` replaces the whole response, including the header.
- If the request context ends before admission, the middleware answers 503 without `Retry-After`, does not call the shed handler and does not call the next handler.
- On admission the handler runs with a `ResponseWriter` wrapper that records the status. It implements `Unwrap`, so `http.ResponseController` (flush, hijack, deadlines) still works.
- `Done` is called once when the handler returns. If the handler panics, `Done(Dropped)` is called and the panic continues unchanged, so `net/http` recovery and `http.ErrAbortHandler` behave as without the middleware.
- The default classifier returns `Ignored` if the request context ended, `Dropped` for status 5xx or 429, and `Success` otherwise. Replace it with `WithClassifier(func(status int, err error) shedx.Outcome)`. `err` is the request context error.
- `HeaderPriority(name)` reads `critical`, `high`, `normal` or `low` (case-insensitive); anything else, or a missing header, is `PriorityNormal`.

The helpers `ClassifyHTTP`, `ParsePriority` and `RetryAfterSeconds` are exported for use in your own middleware.

Routers built on `net/http` handlers (the standard `http.ServeMux`, chi, gorilla/mux) use `shedx.Middleware` directly.

## Framework adapters

Each adapter is its own Go module, so the core keeps zero dependencies. They behave like the `net/http` middleware: 503 with `Retry-After` on shed, priority from a function, outcome from the response status.

| Framework | Module | Package |
|---|---|---|
| Gin | `github.com/bakhod1r/shedx/adapter/gin` | `shedxgin` |
| Echo v5 | `github.com/bakhod1r/shedx/adapter/echo` | `shedxecho` |
| Fiber v3 | `github.com/bakhod1r/shedx/adapter/fiber` | `shedxfiber` |
| fasthttp | `github.com/bakhod1r/shedx/adapter/fasthttp` | `shedxfasthttp` |
| gRPC (unary and stream interceptors) | `github.com/bakhod1r/shedx/adapter/grpc` | `shedxgrpc` |
| Iris v12 | `github.com/bakhod1r/shedx/adapter/iris` | `shedxiris` |
| Beego v2 | `github.com/bakhod1r/shedx/adapter/beego` | `shedxbeego` |

```go
r := gin.New()
r.Use(shedxgin.New(limiter, shedxgin.Config{
	Priority: shedxgin.HeaderPriority("X-Priority"),
}))
```

See the README in each adapter directory for its options.

## Errors

`errors.Is(err, shedx.ErrShed)` is true for every shed. Four specific reasons also match `ErrShed`:

| Error | Meaning |
|---|---|
| `ErrLimitExceeded` | Limit reached and there is no queue. |
| `ErrQueueFull` | The wait queue has no room. |
| `ErrQueueTimeout` | The request waited longer than allowed. |
| `ErrEvicted` | A more important request took the queue slot (`NewPriority` only). |

If the context ends before admission, `Acquire` returns `ctx.Err()` (`context.Canceled` or `context.DeadlineExceeded`). That is not a shed: it does not match `ErrShed` and is not counted in `Stats.Shed`. Check for `ErrShed` first, and treat other errors as the caller going away. A context that is already done when `Acquire` is called returns its error without consuming a slot.

## Outcomes

The argument to `Done` tells the strategy how the request ended:

- `Success`: finished normally. Its latency is a valid sample.
- `Dropped`: failed because of overload downstream (timeout, 503, connection refused). `NewAdaptive` backs off.
- `Ignored`: says nothing about load (client cancel, validation error). `NewAdaptive` skips the sample.

Only `NewAdaptive` uses the outcome. The other strategies release the slot whatever you pass, but pass the right value so you can switch strategies later.

## Stats

`Stats()` returns a snapshot:

```go
type Stats struct {
	Limit    int    // current in-flight limit
	InFlight int    // requests admitted and not yet done
	Queued   int    // requests waiting for admission
	Admitted uint64 // total requests admitted
	Shed     uint64 // total requests shed
}
```

`NewAdaptive` always reports `Queued` as 0 and reports its current limit as an int. `NewPriority` reports the full limit, without reservations subtracted.

## Design notes

- No dependencies outside the standard library.
- Each limiter guards its state with one `sync.Mutex`. Critical sections are short and do no blocking calls.
- The limiters start no background goroutines and need no `Close`. `NewCoDel` creates one `time.AfterFunc` timer for each waiting request; the timer is stopped when the waiter is granted or leaves, and its callback runs on a runtime-managed goroutine only when it fires.
- Waiting `Acquire` calls block on the caller's goroutine and return when granted, shed or cancelled.

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). Report security problems as described in [SECURITY.md](SECURITY.md).

## License

MIT. See `LICENSE`.
