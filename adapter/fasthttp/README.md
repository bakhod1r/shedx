# shedxfasthttp

fasthttp middleware for [shedx](https://github.com/bakhod1r/shedx) load shedding.

```
go get github.com/bakhod1r/shedx/adapter/fasthttp
```

```go
s := shedx.NewConcurrency(100)
mw := shedxfasthttp.New(s, shedxfasthttp.Config{
	Priority:   shedxfasthttp.HeaderPriority("X-Priority"),
	RetryAfter: 2 * time.Second,
})
fasthttp.ListenAndServe(":8080", mw(handler))
```

Handlers read the request priority with `shedxfasthttp.PriorityFrom(ctx)`.

## Config

- `Priority func(*fasthttp.RequestCtx) shedx.Priority`: ranks the request; nil means `PriorityNormal`.
- `RetryAfter time.Duration`: Retry-After on shed, whole seconds rounded up. Zero means 1s; negative omits the header.
- `OnShed func(ctx *fasthttp.RequestCtx, err error)`: writes the shed response; nil means 503 + Retry-After + short text body.
- `Classify func(status int, err error) shedx.Outcome`: nil means `shedx.ClassifyHTTP`.

## Client disconnects

`*fasthttp.RequestCtx` implements `context.Context`, but its `Done`/`Err` only
fire when the server shuts down, not when the client disconnects (fasthttp
does not allocate a per-request channel). `Deadline` never reports a deadline.
So the `Ignored` outcome does not occur for client disconnects; it only
appears on server shutdown or from a custom `Classify`. `Value` reads the
request user values; the priority for `Acquire` is wrapped with
`shedx.WithPriority`, and stored with `SetUserValue` for `PriorityFrom`.

## Release

The `replace` line in `go.mod` points at the core in this repository for development. Go ignores it when you import this module, so you get the released core version named in `require`.
a release, tag the core (`v0.x.y`), set the `require` to that version, drop
the `replace`, and tag this module as `adapter/fasthttp/v0.x.y`.
