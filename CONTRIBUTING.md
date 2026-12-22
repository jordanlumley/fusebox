# Contributing to Fusebox

Thanks for your interest in contributing to Fusebox!

## Core Principles
1. **Zero external dependencies in `go.mod`:** The open-source Data Plane (`fusebox-proxy`) stays Go 1.24 standard library only so it builds into a small (`<10 MB`), easily auditable static binary.
2. **Sub-millisecond hot path:** Changes to `internal/proxy` or `pkg/fuses` should keep proxy overhead well under `1 ms/op` (`make bench`).
3. **Race-free concurrency:** Every PR must pass `go vet ./...` and `go test -v -race -count=1 ./...`.

## Local Development
```bash
git clone https://github.com/jordanlumley/fusebox.git
cd fusebox
make test
make bench
make demo
```

## Opening a Pull Request
- Keep PRs focused on one clear change with unit tests covering failure and edge cases.
- Run `make test` and `make bench` before pushing.
- Describe the problem, what changed, and how you verified it.
