# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-16

### Added

- `Shedder` interface with `Acquire`, `Done`, `Outcome` and `Stats`.
- `NewConcurrency`: static in-flight limit with an optional bounded FIFO queue.
- `NewAdaptive`: AIMD limit driven by latency and `Dropped` outcomes.
- `NewCoDel`: controlled-delay queue with adaptive LIFO.
- `NewPriority`: priority-ordered queue with eviction and reserved slots.
- `Middleware` for `net/http`, with `HeaderPriority`, `ClassifyHTTP`,
  `ParsePriority` and `RetryAfterSeconds` helpers.
- Adapters as separate modules: `adapter/gin`, `adapter/echo`, `adapter/fiber`,
  `adapter/fasthttp`, `adapter/grpc`, `adapter/iris`, `adapter/beego`.
- `Observe` and `Hooks` (`OnAdmit`, `OnShed`, `OnCancel`, `OnDone`) for any
  Shedder.
- `Chain` to require admission by several limiters, and `NewKeyed` for one
  limiter per key (tenant, user, route) with an LRU cap.
- `Transport`: an `http.RoundTripper` that limits outgoing calls.
- gRPC client interceptors in `adapter/grpc`.
- Metrics modules `adapter/prometheus` and `adapter/otel`.
- Project page with an interactive simulator under `docs/`.

[Unreleased]: https://github.com/bakhod1r/shedx/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/bakhod1r/shedx/releases/tag/v0.1.0
