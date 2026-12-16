# shedxiris

Iris adapter for [shedx](https://github.com/bakhod1r/shedx) load shedding. It mirrors `shedx.Middleware` for `net/http`.

```
go get github.com/bakhod1r/shedx/adapter/iris
```

```go
s := shedx.NewConcurrency(100)

app := iris.New()
app.Use(recover.New()) // register before the adapter so panics are still reported as Dropped
app.Use(shedxiris.New(s, shedxiris.Config{
    Priority:   shedxiris.HeaderPriority("X-Priority"),
    RetryAfter: 2 * time.Second,
}))
```

## Config

All fields are optional.

- `Priority func(iris.Context) shedx.Priority`: ranks the request; nil means `PriorityNormal`. The result is put on the request context, so later handlers can read it with `shedx.PriorityFrom(ctx.Request().Context())`.
- `RetryAfter time.Duration`: Retry-After value on shed, rounded up to whole seconds. Zero means 1s; negative omits the header.
- `OnShed func(ctx iris.Context, err error)`: writes the response for a shed request; nil means 503 + Retry-After + short text body. The chain is stopped afterwards.
- `Classify func(status int, err error) shedx.Outcome`: maps the finished response to an Outcome; nil means `shedx.ClassifyHTTP`.

A request whose context ends before admission gets 503 without Retry-After; `OnShed` is not called. If a later handler panics, `Done(shedx.Dropped)` is called and the panic continues.

## Release note

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/iris/v0.x.y`.

Requires Go 1.27 or later.
