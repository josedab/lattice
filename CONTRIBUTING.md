# Contributing to Lattice

Thank you for your interest in contributing to Lattice! This guide will help you get started.

## Getting Started

### Prerequisites

- Go 1.25 or later
- Make
- [golangci-lint](https://golangci-lint.run/welcome/install/) (for linting)

### Building

```bash
make build
```

### Running Tests

```bash
# Run all tests
make test

# Run tests for a specific package
make test PKG=./internal/router

# Run a quick test pass (no race detector, no verbose)
make test-quick

# Run tests with coverage
make test-coverage

# Run benchmarks
make bench
```

### Linting

```bash
# Run linter
make lint

# Format code
make fmt

# Run go vet
make vet
```

### All Makefile Targets

| Target | Description |
|--------|-------------|
| `make build` | Build the `lattice` binary to `./bin/` |
| `make build-all` | Cross-compile for linux/darwin (amd64 + arm64) |
| `make test` | Run all tests with race detector. Use `PKG=./internal/router` for a specific package |
| `make test-quick` | Run tests without race detector (faster) |
| `make test-coverage` | Generate HTML coverage report (`coverage.html`) |
| `make bench` | Run benchmarks with memory stats |
| `make bench-baseline` | Save benchmark output to `old.txt` for later comparison |
| `make bench-compare` | Re-run benchmarks and compare against `old.txt` baseline using `benchstat` |
| `make lint` | Run `golangci-lint` |
| `make fmt` | Format code with `gofmt` and `goimports` |
| `make vet` | Run `go vet` |
| `make run` | Run Lattice with default configuration |
| `make run-example` | Run Lattice with `configs/example.yaml` |
| `make clean` | Remove build artifacts and coverage files |
| `make tidy` | Run `go mod tidy` |
| `make deps` | Download Go module dependencies |
| `make generate` | Run `go generate ./...` |
| `make docker` | Build Docker image tagged `lattice:<version>` |
| `make docker-run` | Run the Docker image exposing ports 8080 and 15000 |
| `make tools` | Install development tools (`golangci-lint`, `goimports`) |
| `make dev` | Auto-rebuild on file changes (requires [`air`](https://github.com/air-verse/air) or `watchexec`) |
| `make check` | Run `fmt`, `vet`, `lint`, and `test` in sequence |
| `make install-hooks` | Install a git pre-commit hook that runs `fmt` and `vet` |
| `make help` | List all available targets |

### Running Locally

```bash
# Run with default config
make run

# Run with example config
make run-example
```

## Development Workflow

1. Fork the repository and create your branch from `main`.
2. Make your changes following the code style guidelines below.
3. Add or update tests as needed.
4. Run `make check` to verify formatting, vet, lint, and tests all pass.
5. Submit a pull request.

## Code Style

- Follow standard Go conventions (`gofmt`, `goimports`).
- Use meaningful variable names; avoid single-letter names except in loops.
- Document all exported functions with godoc-style comments.
- Keep functions focused and small (<50 lines preferred).
- Handle all errors explicitly — do not discard errors with `_` unless intentional.

### Error Handling

```go
// Use sentinel errors
var ErrNotFound = errors.New("not found")

// Wrap errors with context
return fmt.Errorf("getting user %s: %w", id, err)

// Check errors
if errors.Is(err, ErrNotFound) { ... }
```

### Testing

- Use table-driven tests.
- Place test files next to implementation (`*_test.go`).
- Benchmark files use `benchmark_test.go`.

```go
tests := []struct {
    name    string
    input   string
    want    string
    wantErr bool
}{
    {"valid", "input", "expected", false},
}
for _, tt := range tests {
    t.Run(tt.name, func(t *testing.T) { ... })
}
```

## Submitting a Pull Request

1. Ensure your PR description clearly describes the problem and solution.
2. Reference any related issues (e.g., `Fixes #123`).
3. Make sure all CI checks pass.
4. Keep PRs focused — one feature or fix per PR.

## Reporting Issues

- Use GitHub Issues to report bugs or request features.
- Include steps to reproduce, expected behavior, and actual behavior for bugs.
- Include Go version (`go version`) and OS information.

## License

By contributing to Lattice, you agree that your contributions will be licensed under the Apache License 2.0.
