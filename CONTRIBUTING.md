# Contributing to shedx

Thanks for taking the time to contribute.

## Reporting a bug

Open an issue with the shedx version, the Go version, which strategy and
options you use, what you expected and what happened. A failing test or a
small program that shows the problem helps most.

Do not open a public issue for a security problem; see
[SECURITY.md](SECURITY.md).

## Proposing a change

For anything larger than a bug fix, open an issue first so the design can be
agreed before you write the code. New strategies and new exported API need a
clear use case.

## Development

The repository holds several Go modules: the core at the root and one module
per adapter under `adapter/`. Each adapter `go.mod` has a `replace` line that
points at the local core, so you can work on both at once.

```
make check   # gofmt, go vet and race tests in every module
make test    # race tests in every module
make bench   # core benchmarks
```

Without `make`, run this in the module you changed:

```
gofmt -l .
go vet ./...
go test -race -count=1 ./...
```

## Rules for a pull request

- The core module uses only the standard library. Dependencies belong in an
  adapter module.
- Add or update tests for every behaviour change. Use `testing/synctest` for
  anything that depends on time; do not sleep on the real clock.
- Every exported identifier has a doc comment.
- Run `make check` before you push. CI runs the same checks on the minimum
  and the current Go version.
- Add a line to the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md).
- Keep one logical change per pull request.

## Releasing (maintainers)

Every module is released with the same version number.

1. Move the `Unreleased` entries in `CHANGELOG.md` under the new version.
2. In each adapter `go.mod`, set `require github.com/bakhod1r/shedx vX.Y.Z`.
   Keep the `replace` line: Go ignores it when the adapter is used as a
   dependency, and it keeps development and CI building against the local
   core.
3. Commit, then tag that commit `vX.Y.Z` for the core and
   `adapter/<name>/vX.Y.Z` for each adapter, and push the tags.
4. Publish a GitHub release for `vX.Y.Z` with the changelog section.

## License

By contributing you agree that your work is released under the
[MIT License](LICENSE).
