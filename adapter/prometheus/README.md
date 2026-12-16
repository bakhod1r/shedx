# shedxprom

Prometheus metrics for [shedx](https://github.com/bakhod1r/shedx) limiters.

## Install

```
go get github.com/bakhod1r/shedx/adapter/prometheus
```

## Use

```go
reg := prometheus.NewRegistry()
lim := shedxprom.MustInstrument(reg, "api", shedx.NewConcurrency(100, shedx.WithQueue(50, time.Second)))
// use lim wherever you used the original Shedder
done, err := lim.Acquire(ctx)
```

Options: `WithNamespace(ns)` (default `shedx`), `WithConstLabels(labels)`, `WithBuckets(seconds)` (default 1ms to 10s).

## Metrics

All carry the constant label `limiter="<name>"`.

| Metric | Type | Labels | Source |
|---|---|---|---|
| `shedx_limit` | gauge | | `Stats().Limit`, read at scrape |
| `shedx_in_flight` | gauge | | `Stats().InFlight`, read at scrape |
| `shedx_queued` | gauge | | `Stats().Queued`, read at scrape |
| `shedx_requests_total` | counter | `result` (admitted, shed, cancelled), `priority` | hooks |
| `shedx_shed_total` | counter | `reason` (limit_exceeded, queue_full, queue_timeout, evicted, other), `priority` | hooks |
| `shedx_done_total` | counter | `outcome` (success, dropped, ignored) | hooks |
| `shedx_queue_wait_seconds` | histogram | `result` (admitted, shed) | hooks |
| `shedx_latency_seconds` | histogram | `outcome` | hooks |

`priority` is one of `critical`, `high`, `normal`, `low`; values above Low count as `low`.

## Release note

The `replace` line in `go.mod` is for development inside this repository. For a release: tag the core, set the `require` to that version, drop the `replace`, and tag this module as `adapter/prometheus/v0.x.y`.
