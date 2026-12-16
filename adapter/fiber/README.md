# shedxfiber

Fiber v3 adapter for [shedx](https://github.com/bakhod1r/shedx) load shedding. Separate module, so the core stays dependency-free.

```
go get github.com/bakhod1r/shedx/adapter/fiber
```

```go
s := shedx.NewConcurrency(100)

app := fiber.New()
app.Use(recover.New()) // register before shedxfiber so panics are still handled
app.Use(shedxfiber.New(s, shedxfiber.Config{
    Priority:   shedxfiber.HeaderPriority("X-Priority"),
    RetryAfter: 2 * time.Second,
}))
```

## Config

| Field | Meaning |
|---|---|
| `Priority func(fiber.Ctx) shedx.Priority` | Ranks the request; nil means `PriorityNormal`. Stored on the user context, so later handlers read it with `shedx.PriorityFrom(c.Context())`. |
| `RetryAfter time.Duration` | `Retry-After` on shed, whole seconds rounded up. Zero means 1s; negative omits the header. |
| `OnShed func(c fiber.Ctx, err error) error` | Builds the response for a shed request; nil means 503 + `Retry-After` + short text body. Its return value is returned from the middleware. |
| `Classify func(status int, err error) shedx.Outcome` | Maps the finished response to an outcome; nil means `shedx.ClassifyHTTP`. |

The status passed to `Classify` is the response status if the handler returned nil, the code of a returned `*fiber.Error`, or 500 for any other error. A panic in a later handler reports `Dropped` and is not recovered.

Fiber runs on fasthttp, where the user context is not cancelled when the client disconnects. The `Ignored` outcome therefore only appears if the application sets a cancellable context itself.

## Releasing

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/fiber/v0.x.y`.
