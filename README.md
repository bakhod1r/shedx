<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.png">
    <img src="docs/assets/logo.png" alt="shedx" width="300">
  </picture>
</p>

# shedx

[![Go Reference](https://pkg.go.dev/badge/github.com/bakhod1r/shedx.svg)](https://pkg.go.dev/github.com/bakhod1r/shedx)
[![ci](https://github.com/bakhod1r/shedx/actions/workflows/ci.yml/badge.svg)](https://github.com/bakhod1r/shedx/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Load shedding for Go.** When more work arrives than your service can finish in time, shedx refuses the excess straight away so the requests you do accept stay fast.

A service that accepts everything under overload does not fail gracefully. Queues grow, every request waits longer than the one before, callers time out and retry, and the retries add to the load. Shedding breaks that loop: a fast `503` costs almost nothing, and the caller can back off or go elsewhere.

```go
limiter := shedx.NewAdaptive() // finds the limit on its own

http.ListenAndServe(":8080", shedx.Middleware(limiter)(mux))
```

That is a complete setup. Requests over the limit get `503 Service Unavailable` with a `Retry-After` header; slow or failing responses pull the limit down, healthy ones let it grow.

- **Four strategies, one interface.** Static limit, adaptive (AIMD), CoDel, and priority queue.
- **Standard library only.** The core module has no dependencies.
- **Server and client side.** Middleware for incoming requests, a `RoundTripper` for outgoing ones.
- **Adapters** for Gin, Echo, Fiber, fasthttp, gRPC, Iris and Beego, plus Prometheus and OpenTelemetry metrics.
- **Cheap.** About 200 to 320 ns per admitted request ([numbers](#performance)).

[Interactive demo and overview](https://bakhod1r.github.io/shedx/) · [API reference](https://pkg.go.dev/github.com/bakhod1r/shedx)

## Contents

- [Install](#install)
- [The model in one minute](#the-model-in-one-minute)
- [Choosing a strategy](#choosing-a-strategy)
- [Strategies](#strategies)
- [HTTP middleware](#http-middleware)
- [Framework adapters](#framework-adapters)
- [Protecting what you call](#protecting-what-you-call)
- [Combining limiters](#combining-limiters)
- [Metrics and hooks](#metrics-and-hooks)
- [Errors](#errors)
- [Performance](#performance)
- [FAQ](#faq)

## Install

```
go get github.com/bakhod1r/shedx
```

Requires Go 1.27 or later.

## The model in one minute

Every strategy implements one interface:

```go
type Shedder interface {
	Acquire(ctx context.Context) (Done, error)
	Stats() Stats
}
```

You call `Acquire` before the work and `done` after it:

```go
var limiter = shedx.NewConcurrency(100)

func handle(ctx context.Context) error {
	done, err := limiter.Acquire(ctx)
	if errors.Is(err, shedx.ErrShed) {
		return errOverloaded // refused: tell the caller to back off
	}
	if err != nil {
		return err // the caller's context ended while waiting
	}
	defer done(shedx.Success)

	return doWork(ctx)
}
```

Three things to know:

1. **`Acquire` either admits, waits, or refuses.** Strategies with a queue may block until a slot frees or the wait limit passes. Strategies without one return at once.
2. **Call `done` exactly once** when the work ends. Extra calls do nothing. Forgetting it leaks a slot.
3. **The argument to `done` is a signal.** It tells the limiter how the request went:

| Outcome | Meaning | Example |
|---|---|---|
| `Success` | Finished normally. Its latency is a valid sample. | A 200 response. |
| `Dropped` | Failed because something downstream is overloaded. | A timeout, a 503 from a dependency. |
| `Ignored` | Says nothing about load. | The client disconnected; a validation error. |

Only `NewAdaptive` acts on the outcome today. Pass the right value anyway, so that switching strategy later is a one-line change.

## Choosing a strategy

| If this describes you | Use | Why |
|---|---|---|
| You are not sure, or capacity changes (autoscaling, shared hosts, a slow dependency) | [`NewAdaptive`](#adaptive) | It measures latency and finds the limit itself. A good default. |
| You know the capacity exactly (a pool of 50 connections, 8 workers) | [`NewConcurrency`](#concurrency) | A fixed limit is simple and predictable. |
| Traffic is bursty and you want to absorb short spikes without building a standing queue | [`NewCoDel`](#codel) | It allows a long wait when healthy and a very short one under sustained backlog. |
| Some requests matter more than others | [`NewPriority`](#priority) | Important requests jump the queue and evict unimportant ones. |

You can also [combine them](#combining-limiters), for example an adaptive limit for the whole service with a fixed limit per tenant.

## Strategies

### Concurrency

A fixed number of requests in flight, with an optional bounded FIFO queue.

```go
limiter := shedx.NewConcurrency(100,
	shedx.WithQueue(50, 200*time.Millisecond), // up to 50 waiting, 200ms each at most
)
```

Without `WithQueue`, a request over the limit is refused immediately with `ErrLimitExceeded`. With a queue, requests wait in arrival order; a full queue refuses with `ErrQueueFull` and a wait longer than `maxWait` with `ErrQueueTimeout`. A `maxWait` of zero or less means the wait is bounded only by the context.

### Adaptive

A limit that follows the service's real capacity, using additive increase and multiplicative decrease (AIMD), the same idea TCP uses for congestion control.

```go
limiter := shedx.NewAdaptive(
	shedx.WithLatencyTarget(100*time.Millisecond),
	shedx.WithLimitRange(5, 500),
)
```

- **Grows slowly.** Each successful response faster than the latency target raises the limit by `1/limit`, so it gains about one slot per full round of good responses. It grows only while at least half the limit is in use, so an idle service does not drift upward.
- **Shrinks fast.** A `Dropped` outcome, or a success slower than the target, multiplies the limit by the backoff ratio. Decreases are at least one cooldown apart, so a burst of slow responses counts once.
- **No queue.** Requests over the limit are refused at once with `ErrLimitExceeded`.

| Option | Default | Meaning |
|---|---|---|
| `WithInitialLimit(n)` | 20 | Starting limit, clamped into the range. |
| `WithLimitRange(min, max)` | 1, 1000 | The limit never leaves this range. |
| `WithLatencyTarget(d)` | 100ms | Slower successes count as congestion. Set it near the latency you consider healthy. |
| `WithBackoffRatio(r)` | 0.9 | Multiplier on decrease, in (0, 1). |
| `WithCooldown(d)` | 100ms | Minimum time between two decreases. |

### CoDel

A fixed limit with a queue controlled by *how long requests wait*, not by how many are waiting. This is the controlled-delay scheme with adaptive LIFO described in Facebook's [Fail at Scale](https://queue.acm.org/detail.cfm?id=2839461).

```go
limiter := shedx.NewCoDel(100,
	shedx.WithCoDelInterval(100*time.Millisecond), // wait allowed when healthy
	shedx.WithCoDelTarget(5*time.Millisecond),     // wait allowed under backlog
)
```

The limiter watches whether the queue ever empties. If it has been non-empty for longer than the interval, there is a standing backlog, and two things change:

- New waiters may queue only for the short **target**, so the queue drains instead of growing.
- Waiters are served **newest first**. The oldest caller has most likely given up already; the newest one is still listening.

When the queue empties, it returns to oldest-first with the longer wait. Defaults: target 5ms, interval 100ms, queue size 1024 (`WithCoDelQueueSize`).

### Priority

A fixed limit with a queue ordered by importance.

```go
limiter := shedx.NewPriority(100,
	shedx.WithPriorityQueue(128, time.Second),  // 128 waiting, 1s each at most
	shedx.WithReserved(shedx.PriorityHigh, 10), // keep 10 slots for High and Critical
)

ctx = shedx.WithPriority(ctx, shedx.PriorityCritical)
done, err := limiter.Acquire(ctx)
```

The priority travels in the context. There are four levels: `PriorityCritical`, `PriorityHigh`, `PriorityNormal` (the default) and `PriorityLow`.

- Waiters are served most important first, and in arrival order within a level.
- When the queue is full, a more important arrival **evicts** the newest waiter of the least important level, who gets `ErrEvicted`. If nobody less important is waiting, the arrival gets `ErrQueueFull`.
- `WithReserved(p, n)` keeps `n` slots usable only by priority `p` and above, so background traffic can never fill the service completely.

## HTTP middleware

```go
mw := shedx.Middleware(limiter,
	shedx.WithPriorityFunc(shedx.HeaderPriority("X-Priority")),
	shedx.WithRetryAfter(2*time.Second),
)

http.ListenAndServe(":8080", mw(mux))
```

What it does for each request:

| Situation | Response | Outcome reported |
|---|---|---|
| Admitted, handler returns 2xx–4xx | The handler's response | `Success` |
| Admitted, handler returns 5xx or 429 | The handler's response | `Dropped` |
| Admitted, client goes away | n/a | `Ignored` |
| Admitted, handler panics | The panic continues unchanged | `Dropped` |
| Shed | `503` with `Retry-After` | none |
| Context ends while queued | `503` without `Retry-After` | none |

Options: `WithPriorityFunc` (rank a request; `HeaderPriority` reads `critical`, `high`, `normal`, `low` from a header), `WithRetryAfter` (default 1s; zero or less omits the header), `WithShedHandler` (write your own shed response), and `WithClassifier` (change how a status maps to an outcome).

The response writer wrapper implements `Unwrap`, so `http.ResponseController` (flush, hijack, deadlines) keeps working. Routers built on `net/http` handlers, such as the standard `http.ServeMux`, chi and gorilla/mux, use this middleware directly.

## Framework adapters

Each adapter is a separate Go module, so the core stays dependency-free and you pull in only the framework you use. They behave like the `net/http` middleware.

| Framework | Module | Package |
|---|---|---|
| Gin | `github.com/bakhod1r/shedx/adapter/gin` | `shedxgin` |
| Echo v5 | `github.com/bakhod1r/shedx/adapter/echo` | `shedxecho` |
| Fiber v3 | `github.com/bakhod1r/shedx/adapter/fiber` | `shedxfiber` |
| fasthttp | `github.com/bakhod1r/shedx/adapter/fasthttp` | `shedxfasthttp` |
| gRPC (server and client, unary and stream) | `github.com/bakhod1r/shedx/adapter/grpc` | `shedxgrpc` |
| Iris v12 | `github.com/bakhod1r/shedx/adapter/iris` | `shedxiris` |
| Beego v2 | `github.com/bakhod1r/shedx/adapter/beego` | `shedxbeego` |

```go
r := gin.New()
r.Use(shedxgin.New(limiter, shedxgin.Config{
	Priority: shedxgin.HeaderPriority("X-Priority"),
}))
```

```go
srv := grpc.NewServer(
	grpc.ChainUnaryInterceptor(shedxgrpc.UnaryServerInterceptor(limiter)),
	grpc.ChainStreamInterceptor(shedxgrpc.StreamServerInterceptor(limiter)),
)
```

A shed gRPC call returns `codes.ResourceExhausted`. Each adapter directory has a README with its options.

## Protecting what you call

Shedding is not only for incoming traffic. Wrap an HTTP client so that calls to a struggling dependency are refused locally instead of piling up:

```go
limiter := shedx.NewAdaptive()

client := &http.Client{
	Transport: shedx.Transport(limiter, nil), // nil means http.DefaultTransport
}

resp, err := client.Get(url)
if errors.Is(err, shedx.ErrShed) {
	// not sent: the dependency is at its limit
}
```

A 5xx or 429 response, a timeout or a connection error counts as `Dropped`, so an adaptive limiter backs off when the dependency is in trouble and recovers when it is healthy again. The slot is held until the response body is closed or fully read, because the call is still using the dependency while the body streams.

For gRPC clients, use `shedxgrpc.UnaryClientInterceptor` and `shedxgrpc.StreamClientInterceptor`.

## Combining limiters

**`Chain`** admits a request only when every member admits it:

```go
global := shedx.NewAdaptive()
reports := shedx.NewConcurrency(5) // the reports endpoint is expensive

limiter := shedx.Chain(global, reports)
```

Members are asked in order. If a later one refuses, the earlier slots are released with `Ignored`, so a refusal elsewhere never looks like a load signal. Put the cheap, non-queueing member first.

**`NewKeyed`** keeps one limiter per key, so one tenant, user or route cannot use up everyone's capacity:

```go
perTenant := shedx.NewKeyed(
	func(tenant string) shedx.Shedder { return shedx.NewConcurrency(20) },
	shedx.WithMaxKeys(10_000),
)

ctx = shedx.WithKey(ctx, tenantID)
done, err := perTenant.Acquire(ctx)
```

Limiters are created on first use. At the key cap, the least recently used idle limiter is dropped; if none is idle the request is refused with `ErrKeyLimit`.

## Metrics and hooks

A limiter you cannot see is hard to trust. `Stats()` gives a snapshot at any time:

```go
type Stats struct {
	Limit    int    // current in-flight limit
	InFlight int    // requests admitted and not yet done
	Queued   int    // requests waiting for admission
	Admitted uint64 // total requests admitted
	Shed     uint64 // total requests shed
}
```

For Prometheus, one call registers gauges, counters and histograms and returns the limiter to use:

```go
limiter := shedxprom.MustInstrument(prometheus.DefaultRegisterer, "api",
	shedx.NewAdaptive())
```

| Metric | Type | Labels |
|---|---|---|
| `shedx_limit`, `shedx_in_flight`, `shedx_queued` | gauge | `limiter` |
| `shedx_requests_total` | counter | `limiter`, `result`, `priority` |
| `shedx_shed_total` | counter | `limiter`, `reason`, `priority` |
| `shedx_done_total` | counter | `limiter`, `outcome` |
| `shedx_queue_wait_seconds` | histogram | `limiter`, `result` |
| `shedx_latency_seconds` | histogram | `limiter`, `outcome` |

Module `github.com/bakhod1r/shedx/adapter/prometheus`. For OpenTelemetry, `github.com/bakhod1r/shedx/adapter/otel` offers the same through `shedxotel.Instrument`.

For anything else (logs, your own metrics, tracing), `Observe` wraps any limiter with callbacks:

```go
limiter := shedx.Observe(shedx.NewAdaptive(), shedx.Hooks{
	OnShed: func(e shedx.Event) {
		slog.Warn("request shed", "reason", e.Err, "waited", e.Wait)
	},
})
```

Hooks are `OnAdmit`, `OnShed`, `OnCancel` and `OnDone`. They run on the request's goroutine, outside the limiter's lock.

## Errors

`errors.Is(err, shedx.ErrShed)` is true for every refusal. When you need the reason:

| Error | Meaning | Returned by |
|---|---|---|
| `ErrLimitExceeded` | The limit is reached and there is no queue. | Concurrency, Adaptive |
| `ErrQueueFull` | The wait queue has no room. | Concurrency, CoDel, Priority |
| `ErrQueueTimeout` | The request waited longer than allowed. | Concurrency, CoDel, Priority |
| `ErrEvicted` | A more important request took the queue place. | Priority |
| `ErrKeyLimit` | Too many live keys and none idle. | Keyed |

If the caller's context ends before admission, `Acquire` returns `ctx.Err()`. **That is not a shed**: it does not match `ErrShed` and is not counted in `Stats.Shed`. Check for `ErrShed` first and treat any other error as the caller having gone away.

## Performance

`Acquire` plus `done`, with all goroutines sharing one limiter, on Apple Silicon (darwin/arm64, 12 threads), measured with `go test -bench . -benchmem`:

| Strategy | Time | Allocations |
|---|---|---|
| Concurrency | 206 ns/op | 2 |
| Priority | 223 ns/op | 2 |
| CoDel | 295 ns/op | 2 |
| Adaptive | 319 ns/op | 2 |

Run `make bench` to measure on your hardware.

Design choices behind those numbers:

- Each limiter guards its state with one mutex and holds it only for a few arithmetic operations.
- No limiter starts a background goroutine, and none needs a `Close`. A waiting `Acquire` blocks on the caller's goroutine.
- CoDel uses one timer per waiting request and stops it when the waiter leaves.

## FAQ

**How is this different from rate limiting?**
A rate limiter enforces a policy: this client may make 100 requests a minute, whether or not the service is busy. A load shedder protects capacity: it refuses work only when the service cannot keep up, whoever is asking. They answer different questions and are often used together.

**How is this different from a circuit breaker?**
A circuit breaker is all-or-nothing: after enough failures it stops all calls for a while. A load shedder is proportional: it keeps admitting as much as the system can handle and refuses only the excess.

**What should the limit be?**
If you can measure it, use the highest concurrency at which latency is still acceptable under a load test. If you cannot, use `NewAdaptive` and set the latency target to what you consider a healthy response time.

**What should callers do with a 503?**
Back off and retry later with jitter, honouring `Retry-After`. A caller that retries immediately turns shedding into a retry storm. Client-side shedding with [`Transport`](#protecting-what-you-call) helps here too: a caller that is itself limited cannot amplify an overload.

**Should health checks go through the limiter?**
Usually not. A liveness probe that gets shed makes the orchestrator restart a pod that is merely busy, which removes capacity exactly when you need it. Mount health endpoints outside the middleware, or give them `PriorityCritical` with reserved slots.

**Is the API stable?**
The project is at v0. The interface is small and unlikely to change, but until v1 a minor release may contain breaking changes; they are listed in the [changelog](CHANGELOG.md).

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). Please report security problems privately, as described in [SECURITY.md](SECURITY.md).

## License

MIT. See [LICENSE](LICENSE).
