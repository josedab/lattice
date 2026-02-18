# Lattice - Claude Code Guide

This file provides context for Claude Code to work effectively with the Lattice codebase.

## Project Overview

Lattice is a high-performance service mesh data plane written in Go. It functions as an Envoy-compatible proxy that handles HTTP/HTTPS traffic routing, load balancing, health checking, and observability. The project targets <0.5ms P50 latency and 50K+ RPS throughput.

**Module**: `github.com/lattice-proxy/lattice`
**Go Version**: 1.25+

## Quick Commands

```bash
# Build
go build ./...
make build

# Test
go test ./...
make test

# Test with coverage
make test-coverage

# Run benchmarks
go test -bench=. -benchmem ./...
make bench

# Lint and vet
go vet ./...
make lint

# Run locally
go run ./cmd/lattice -c configs/example.yaml

# Docker
docker build -t lattice:latest .
docker-compose up
```

## Directory Structure

```
lattice/
├── cmd/lattice/          # Application entry point (keep minimal)
├── internal/             # Private packages (not importable externally)
│   ├── admin/           # Admin API handlers (/clusters, /routes, /stats)
│   ├── cluster/         # Cluster management, load balancing, connection pooling
│   ├── config/          # YAML configuration loading and validation
│   ├── devmode/         # Developer mode (record/replay/mock traffic)
│   ├── filter/          # Filter chain (rate limit, auth, CORS, retry, size limit)
│   ├── health/          # Active/passive health checking
│   ├── llm/             # AI/LLM Gateway with semantic caching
│   ├── observability/   # Metrics (Prometheus), tracing (OpenTelemetry), logging
│   ├── proxy/           # HTTP proxy server, request handling
│   ├── quic/            # HTTP/3 QUIC transport (server, client, connection pool)
│   ├── router/          # Route matching, virtual hosts, weighted routing
│   ├── tls/             # TLS/mTLS, certificate rotation, SPIFFE
│   ├── tui/             # Interactive terminal dashboard (bubbletea)
│   ├── wasm/            # WebAssembly plugin runtime and filter integration
│   └── xds/             # xDS client for control plane communication
├── pkg/types/           # Public types (ClusterConfig, RouteConfig, etc.)
├── sdk/wasm/            # Wasm plugin SDKs (Rust, AssemblyScript)
├── examples/wasm-plugins/ # Example Wasm plugins (auth, rate-limit)
├── configs/             # Example configuration files
├── api/                 # API definitions (OpenAPI, proto)
└── test/testdata/       # Test fixtures
```

## Key Architectural Patterns

### 1. Request Flow
```
Client → Listener → Protocol Detection → Filter Chain → Router → Load Balancer → Upstream
                                                                         ↓
Client ← Filter Chain (reverse) ← Response ←──────────────────────────────
```

### 2. Configuration Pattern
- Use environment variables with `getEnv()` helpers
- YAML config loaded at startup via `internal/config`
- Dynamic updates via xDS (control plane) or Admin API

### 3. Interface Pattern
Interfaces are defined at the consumer, not provider:
```go
// In service package (consumer)
type Repository interface {
    Find(ctx context.Context, id string) (*Entity, error)
}

type Service struct {
    repo Repository  // Accept interface
}
```

### 4. Error Handling
```go
// Sentinel errors
var ErrNotFound = errors.New("not found")

// Wrap with context
return fmt.Errorf("getting user %s: %w", id, err)

// Check errors
if errors.Is(err, ErrNotFound) { ... }
```

### 5. Concurrency Patterns
- Use `sync.RWMutex` for read-heavy data (clusters, routes)
- Use `sync/atomic` for counters and flags
- Use `sync.Map` for concurrent map access (rate limiters)
- Always use `context.Context` for cancellation

## Package-Specific Notes

### internal/cluster
- `Manager`: Thread-safe cluster registry
- `Cluster`: Endpoint list + load balancer + connection pool
- Load balancers: RoundRobin, LeastRequest, Random, WeightedRoundRobin
- `Endpoint.healthy` uses atomic int32 (1=healthy, 0=unhealthy)

### internal/filter
- `Chain`: Executes filters in order (request) and reverse (response)
- `Manager`: Filter factory registry, creates chains from config
- Built-in filters: `rate_limit`, `auth`, `retry`, `timeout`, `header`, `size_limit`
- Filters return `types.FilterContinue` or `types.FilterStop`

### internal/health
- `Checker`: Active health checks (HTTP, gRPC, TCP)
- `PassiveChecker`: Tracks request failures, ejects endpoints
- Runs in background goroutine with configurable interval

### internal/proxy
- `Server`: Main HTTP handler, implements `http.Handler`
- Tracks active connections for graceful shutdown
- `forwardRequest()`: Creates upstream request, copies headers

### internal/router
- `RouteTable`: Thread-safe route configuration (uses `atomic.Pointer`)
- Matches: PathExact, PathPrefix, Headers
- Supports weighted cluster selection

### internal/tls
- `CertificateManager`: Loads certs, handles rotation
- Supports mTLS with client CA verification
- SPIFFE ID pattern matching for service identity

## Testing Conventions

- Test files: `*_test.go` next to implementation
- Benchmark files: `benchmark_test.go`
- Use table-driven tests:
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

## Common Tasks

### Adding a New Filter
1. Create `internal/filter/myfilter.go`
2. Implement `types.Filter` interface (`Name()`, `OnRequest()`, `OnResponse()`)
3. Add factory function `NewMyFilterFromConfig(map[string]any) (types.Filter, error)`
4. Register in `Manager.registerBuiltinFactories()`

### Adding a New Load Balancer
1. Add to `internal/cluster/manager.go`
2. Implement `LoadBalancer` interface (`Select([]*Endpoint) *Endpoint`)
3. Add case in `NewCluster()` switch

### Adding New Metrics
1. Define in `internal/observability/metrics.go`
2. Register with Prometheus in `NewMetrics()`
3. Record via `metrics.RecordXxx()` methods

### Adding xDS Resource Type
1. Add resource type constant in `internal/xds/client.go`
2. Add handler in `handleDiscoveryResponse()`
3. Update `ResourceCache` structure

### Creating a WebAssembly (Wasm) Plugin
1. Use the Rust SDK at `sdk/wasm/rust/` or create AssemblyScript/TinyGo module
2. Implement `on_request()` and/or `on_response()` exported functions
3. Use host functions to access request/response data:
   - `get_request_header`, `set_request_header`
   - `get_request_path`, `get_request_method`
   - `set_response_status`, `set_response_header`
   - `get_shared_data`, `set_shared_data` (cross-request state)
   - `log` (with levels: TRACE=0, DEBUG=1, INFO=2, WARN=3, ERROR=4)
4. Return `0` to continue processing, `1` to stop
5. Compile to `.wasm` and load via plugin manager

Example plugin structure (Rust):
```rust
use lattice_wasm_sdk::*;

#[no_mangle]
pub extern "C" fn on_request() -> i32 {
    if get_request_header("Authorization").is_none() {
        set_response_status(401);
        return FILTER_STOP;  // 1
    }
    FILTER_CONTINUE  // 0
}
```

## Performance Considerations

- Hot paths (routing, LB selection) should be lock-free or use RWMutex
- Avoid allocations in request path (use sync.Pool for buffers)
- Current benchmarks: ~20ns for routing, ~8ns for round-robin selection
- Run `make bench` to verify performance after changes

## Dependencies

| Package | Purpose |
|---------|---------|
| `prometheus/client_golang` | Prometheus metrics |
| `go.opentelemetry.io/otel` | Distributed tracing |
| `golang.org/x/time/rate` | Rate limiting |
| `google.golang.org/grpc` | gRPC client (xDS, health checks) |
| `gopkg.in/yaml.v3` | Configuration parsing |
| `tetratelabs/wazero` | WebAssembly runtime (pure Go, no CGO) |
| `charmbracelet/bubbletea` | TUI framework for dashboard |
| `charmbracelet/lipgloss` | Terminal styling |
| `quic-go/quic-go` | HTTP/3 QUIC transport |

## Important Files

- `cmd/lattice/main.go` - Entry point (keep minimal)
- `internal/proxy/server.go` - Main proxy server
- `internal/cluster/manager.go` - Cluster/endpoint management
- `internal/router/router.go` - Route matching logic
- `pkg/types/types.go` - Shared type definitions

## Debugging Tips

- Admin API at `:15000` - `/clusters`, `/routes`, `/stats`, `/config_dump`
- Structured JSON logging to stdout
- Set log level via config: `logging.level: debug`
- Enable pprof via config: `admin.pprof: true`

## Code Style

- Follow standard Go conventions (gofmt, goimports)
- Use meaningful variable names, avoid single letters except loops
- Document exported functions with godoc comments
- Keep functions focused and small (<50 lines preferred)
- Handle all errors explicitly (no `_` for errors unless intentional)

## Next-Gen Features

### WebAssembly Plugin System (`internal/wasm/`)
Extend Lattice with custom filters written in any language that compiles to WebAssembly.

**Components:**
- `runtime.go` - Wazero-based Wasm runtime with host functions
- `filter.go` - WasmFilter implementation with instance pooling
- `manager.go` - Plugin manager with hot-reload support
- `host.go` - Host functions (get/set headers, logging, shared state)

**SDK:** `sdk/wasm/rust/` provides a Rust SDK for plugin development.

### AI/LLM Gateway (`internal/llm/`)
Intelligent proxy for LLM APIs (OpenAI, Anthropic, etc.) with cost optimization.

**Features:**
- Semantic caching using embedding similarity (reduces API costs)
- Token counting and cost tracking per provider/model
- Rate limiting per model with budget enforcement
- Automatic fallback between providers
- Multi-provider load balancing

**Key files:**
- `gateway.go` - Main gateway with provider routing
- `cache.go` - Semantic cache with cosine similarity matching
- `cost.go` - Token counter, cost tracker, rate limiter

### Interactive TUI Dashboard (`internal/tui/`)
Real-time terminal dashboard using bubbletea.

**Views:**
- Overview - Active connections, RPS, latency, error rate
- Clusters - Endpoint health, load balancer type, active requests
- Routes - Path matching, request counts
- Metrics - CPU, memory, goroutines, connections
- Plugins - Loaded Wasm plugins
- LLM - Gateway metrics, cache hit rate, costs

**Run:** `lattice dashboard` or integrate via `tui.Run(adminClient)`

### Developer Mode (`internal/devmode/`)
Record, replay, and mock HTTP traffic for testing and debugging.

**Modes:**
- `ModeRecord` - Capture all request/response pairs
- `ModeReplay` - Serve responses from recordings
- `ModeMock` - Return mock responses for pattern matches

**Features:**
- Configurable matching strategies (exact, URL, path prefix, fuzzy)
- Header filtering (exclude sensitive headers like Authorization)
- Compressed storage with automatic cleanup
- Filter integration for seamless operation

**Example:**
```go
recorder, _ := devmode.NewRecorder(config)
recorder.SetMode(devmode.ModeRecord)
// Traffic is recorded...

recorder.SetMode(devmode.ModeReplay)
// Same requests return recorded responses
```

### HTTP/3 QUIC Support (`internal/quic/`)
HTTP/3 transport using QUIC for faster connection establishment and improved performance.

**Features:**
- HTTP/3 server with 0-RTT connection resumption
- HTTP/3 client with connection pooling
- Automatic HTTP/2 fallback when HTTP/3 unavailable
- Alt-Svc header support for protocol discovery
- Latency histogram tracking
- Dual-protocol listener (HTTP/2 + HTTP/3 on same port)

**Components:**
- `server.go` - HTTP/3 server using quic-go
- `transport.go` - Transport layer with fallback logic
- `quic_test.go` - Comprehensive tests

**Configuration:**
```go
config := &quic.ServerConfig{
    Address:            ":443",
    TLSConfig:          tlsConfig,
    MaxIdleTimeout:     30 * time.Second,
    MaxIncomingStreams: 100,
    Enable0RTT:         true,  // Fast reconnection
}

server, _ := quic.NewServer(config, handler)
server.Start(ctx)
```

**Dual-Protocol Listener:**
```go
listener, _ := quic.NewListener(&quic.ListenerConfig{
    Address:       ":443",
    TLSConfig:     tlsConfig,
    Handler:       handler,
    AltSvcEnabled: true,  // Advertise HTTP/3 to HTTP/2 clients
})
listener.Start(ctx)
```
