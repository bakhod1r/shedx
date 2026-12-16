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

## Client

Limit outgoing calls to a dependency. With an `Adaptive` limiter, the limit backs off when the dependency is overloaded (`ResourceExhausted`, `Unavailable`, `DeadlineExceeded` count as `Dropped`).

```go
lim := shedx.NewConcurrency(50) // or an Adaptive limiter
conn, err := grpc.NewClient(target,
	grpc.WithChainUnaryInterceptor(shedxgrpc.UnaryClientInterceptor(lim)),
	grpc.WithChainStreamInterceptor(shedxgrpc.StreamClientInterceptor(lim)),
)
```

A shed call returns `status.Error(code, err.Error())` locally (default `ResourceExhausted`) and never reaches the server. If the context is done while waiting, the error is `status.FromContextError`. The default priority is the one already on the context (`shedx.PriorityFrom(ctx)`).

A client stream holds its slot until it ends: `RecvMsg` returns an error (`io.EOF` is a normal end), `Header` or `SendMsg` returns an error (`SendMsg` returning `io.EOF` does not end it; the status comes from `RecvMsg`), or the stream's context is done. Cancel the context or drain the stream, or the slot is held until the context ends. A panic in the invoker reports `Dropped` and continues.

Options on the client: `WithClassifier`, `WithSkip`, `WithPriorityFunc`, `WithShedCode`. `MetadataPriority` reads incoming metadata, so it is for servers.

## Options

Each applies to both server and client interceptors unless noted.

- `WithPriorityFunc(f)`: rank a call from its context and full method name. Default: `shedx.PriorityNormal` on the server, `shedx.PriorityFrom(ctx)` on the client.
- `WithShedCode(c)`: status code for a shed call (on the client, returned locally). Default: `codes.ResourceExhausted`.
- `WithClassifier(f)`: map handler error to `shedx.Outcome`. Default: `ClassifyError` (Canceled: Ignored; ResourceExhausted, Unavailable, DeadlineExceeded: Dropped; else Success).
- `WithSkip(f)`: exempt calls (health checks) from shedding.
- `MetadataPriority(key)` (server only): priority func reading incoming metadata (`critical`, `high`, `normal`, `low`).

A stream holds its slot for the whole stream. A handler panic reports `Dropped` and the panic continues.

## Release

The `replace` line in `go.mod` is for development inside this repository. For a release, tag the core (`v0.x.y`), set the `require` to that version, drop the `replace`, and tag this module as `adapter/grpc/v0.x.y`.
