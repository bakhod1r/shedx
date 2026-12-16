# shedxotel

OpenTelemetry metrics for [shedx](https://github.com/bakhod1r/shedx). Separate module; the core stays stdlib only.

## Install

```
go get github.com/bakhod1r/shedx/adapter/otel
```

## Usage

```go
limiter := shedx.NewConcurrency(100, shedx.WithQueue(50, time.Second))

s, unregister, err := shedxotel.Instrument("api", limiter,
	shedxotel.WithMeterProvider(mp),                       // default: otel.GetMeterProvider()
	shedxotel.WithAttributes(attribute.String("svc", "x")), // extra attributes
)
if err != nil {
	log.Fatal(err)
}
defer unregister()

done, err := s.Acquire(ctx) // use s instead of limiter
```

## Instruments

Meter name `github.com/bakhod1r/shedx/adapter/otel`. Every measurement carries `shedx.limiter=<name>` plus any `WithAttributes`.

| Name | Kind | Unit | Attributes |
|---|---|---|---|
| `shedx.limit` | observable gauge | `{request}` | |
| `shedx.in_flight` | observable gauge | `{request}` | |
| `shedx.queued` | observable gauge | `{request}` | |
| `shedx.requests` | counter | `{request}` | `shedx.result` (`admitted`/`shed`/`cancelled`), `shedx.priority` (`critical`/`high`/`normal`/`low`), `shedx.shed.reason` for sheds (`limit_exceeded`/`queue_full`/`queue_timeout`/`evicted`/`other`) |
| `shedx.done` | counter | `{request}` | `shedx.outcome` (`success`/`dropped`/`ignored`) |
| `shedx.queue.wait` | histogram | `s` | `shedx.result` |
| `shedx.latency` | histogram | `s` | `shedx.outcome` |

Gauges come from `Stats()` in one callback run at collection time (no goroutine). The unregister function stops it.

## Notes

shedx hooks carry no context, so measurements are recorded with `context.Background()`. Exemplars and trace correlation are therefore not attached.

## Release

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core, set the `require` to that version, drop the `replace`, and tag this module as `adapter/otel/v0.x.y`.
