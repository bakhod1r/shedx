# shedxbeego

Beego v2 filter chain for [shedx](https://github.com/bakhod1r/shedx) load shedding.

```
go get github.com/bakhod1r/shedx/adapter/beego
```

```go
limiter := shedx.NewConcurrency(100)
web.InsertFilterChain("/*", shedxbeego.New(limiter))
```

Shed requests get 503 with `Retry-After`; admitted requests call `Done` once with the classified outcome.

## Config

Pass one optional `Config` to `New`:

- `Priority func(*beecontext.Context) shedx.Priority`: ranks the request; nil means `PriorityNormal`. `HeaderPriority(name)` reads it from a header.
- `RetryAfter time.Duration`: `Retry-After` on shed. Zero means 1s; negative omits the header.
- `OnShed func(ctx *beecontext.Context, err error)`: writes the shed response; nil means 503 + `Retry-After` + short text body.
- `Classify func(status int, err error) shedx.Outcome`: maps the response to an outcome; nil means `shedx.ClassifyHTTP`.

Note: Beego recovers controller panics inside the chain, so they surface as a 500 and count as `Dropped`.

## Release note

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/beego/v0.x.y`.
