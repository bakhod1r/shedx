# shedxgin

Gin middleware for [shedx](https://github.com/bakhod1r/shedx) load shedding.

```
go get github.com/bakhod1r/shedx/adapter/gin
```

```go
r := gin.New()
r.Use(gin.Recovery())
r.Use(shedxgin.New(shedx.NewConcurrency(100), shedxgin.Config{
    Priority:   shedxgin.HeaderPriority("X-Priority"),
    RetryAfter: 2 * time.Second,
}))
```

## Config

- `Priority func(*gin.Context) shedx.Priority`: ranks the request; nil means `PriorityNormal`.
- `RetryAfter time.Duration`: Retry-After on shed, rounded up to whole seconds. Zero means 1s; negative omits the header.
- `OnShed func(c *gin.Context, err error)`: writes the shed response; nil means 503 + Retry-After + short text body.
- `Classify func(status int, err error) shedx.Outcome`: maps the finished response to an Outcome; nil means `shedx.ClassifyHTTP`.

A request whose context ends before admission gets 503 without Retry-After; `OnShed` is not called. If a later handler panics, `Done(Dropped)` is reported and the panic continues (install `gin.Recovery()` outside).

## Release

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/gin/v0.x.y`.
