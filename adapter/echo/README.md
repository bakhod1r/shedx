# shedxecho

[Echo](https://echo.labstack.com) v5 middleware for [shedx](https://github.com/bakhod1r/shedx) load shedding.

```
go get github.com/bakhod1r/shedx/adapter/echo
```

```go
s := shedx.NewConcurrency(100)

e := echo.New()
e.Use(shedxecho.New(s, shedxecho.Config{
	Priority:   shedxecho.HeaderPriority("X-Priority"),
	RetryAfter: 2 * time.Second,
}))
```

Place it after `middleware.Recover()` is fine: a panicking handler reports `Dropped` and the panic continues unchanged.

## Config

- `Priority func(*echo.Context) shedx.Priority`: ranks the request; nil means `PriorityNormal`.
- `RetryAfter time.Duration`: Retry-After on shed, rounded up to whole seconds. Zero means 1s; negative omits the header.
- `OnShed func(c *echo.Context, err error) error`: response for a shed request; nil means 503 + Retry-After + text body. Its return value is returned from the middleware.
- `Classify func(status int, err error) shedx.Outcome`: nil means `shedx.ClassifyHTTP`. For a returned error, status is the `*echo.HTTPError` code, or 500 for any other error.

## Releasing

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/echo/v0.x.y`.
