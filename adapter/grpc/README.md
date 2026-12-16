# shedxgrpc

gRPC server interceptors for [shedx](https://github.com/bakhod1r/shedx) load shedding. Separate module; the core stays stdlib-only.

```
go get github.com/bakhod1r/shedx/adapter/grpc
```

```go
s := shedx.NewConcurrency(100)
opts := []shedxgrpc.Option{
	shedxgrpc.WithPriorityFunc(shedxgrpc.MetadataPriority("x-priority")),
	shedxgrpc.WithSkip(func(_ context.Context, m string) bool {
		return strings.HasPrefix(m, "/grpc.health.v1.Health/")
	}),
}
srv := grpc.NewServer(
	grpc.ChainUnaryInterceptor(shedxgrpc.UnaryServerInterceptor(s, opts...)),
	grpc.ChainStreamInterceptor(shedxgrpc.StreamServerInterceptor(s, opts...)),
)
```

Frameworks built on grpc-go that accept standard server interceptors, such as go-zero (zrpc) and Kratos, can use these interceptors too; see their documentation for how to register one.

## Options

- `WithPriorityFunc(f)`: rank a call from its context and full method name. Default: `shedx.PriorityNormal`.
- `WithShedCode(c)`: status code for a shed call. Default: `codes.ResourceExhausted`.
- `WithClassifier(f)`: map handler error to `shedx.Outcome`. Default: `ClassifyError` (Canceled: Ignored; ResourceExhausted, Unavailable, DeadlineExceeded: Dropped; else Success).
- `WithSkip(f)`: exempt calls (health checks) from shedding.
- `MetadataPriority(key)`: priority func reading incoming metadata (`critical`, `high`, `normal`, `low`).

A stream holds its slot for the whole stream. A handler panic reports `Dropped` and the panic continues.

## Release

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/grpc/v0.x.y`.
