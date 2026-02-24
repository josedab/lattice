# Lattice

[![CI](https://github.com/lattice-proxy/lattice/actions/workflows/ci.yml/badge.svg)](https://github.com/lattice-proxy/lattice/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/lattice-proxy/lattice)](https://goreportcard.com/report/github.com/lattice-proxy/lattice)
[![codecov](https://codecov.io/gh/lattice-proxy/lattice/branch/main/graph/badge.svg)](https://codecov.io/gh/lattice-proxy/lattice)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Go Version](https://img.shields.io/github/go-mod/go-version/lattice-proxy/lattice)](https://go.dev/)

**Lattice** is a next-generation service mesh data plane written in Go, designed as an operationally simpler alternative to Envoy.

## Features

- **Go-Native**: Written entirely in Go for easy debugging, profiling (pprof), and extension
- **xDS Compatible**: Drop-in replacement for Envoy in Istio deployments
- **Protocol Support**: HTTP/1.1, HTTP/2, gRPC with automatic protocol detection
- **mTLS**: Full mutual TLS support with automatic certificate rotation
- **Traffic Management**: Path/header/weighted routing, traffic splitting, canary deployments
- **Resilience**: Circuit breakers, retries, timeouts, health checking
- **Observability**: Prometheus metrics, OpenTelemetry tracing, structured logging

## Prerequisites

| Tool | Version | Required |
|------|---------|----------|
| [Go](https://go.dev/dl/) | 1.25+ | Yes |
| [Make](https://www.gnu.org/software/make/) | 3.81+ | Yes |
| [Docker](https://docs.docker.com/get-docker/) | 20.10+ | For containerized deployment |
| [golangci-lint](https://golangci-lint.run/welcome/install/) | latest | For linting (`make lint`) |

## CLI Usage

```bash
lattice [flags]
```

| Flag | Default | Description |
|------|---------|-------------|
| `-c <path>` | *(none)* | Path to YAML configuration file. If omitted, Lattice starts with built-in defaults. |
| `-version` | `false` | Print version, git commit, and build date, then exit. |
| `-validate` | `false` | Validate the configuration file and exit. Requires `-c`. |
| `-admin <addr>` | `:15000` | Override the admin server listen address. |

### Examples

```bash
# Start with default configuration
./bin/lattice

# Start with a config file
./bin/lattice -c configs/example.yaml

# Print version information
./bin/lattice -version

# Validate a configuration file without starting the server
./bin/lattice -validate -c configs/example.yaml

# Start with a custom admin address
./bin/lattice -c configs/example.yaml -admin :9901
```

## Quick Start

### Build

```bash
make build
```

### Run

```bash
# Run with default configuration
./bin/lattice

# Run with custom configuration
./bin/lattice -c configs/example.yaml

# View admin interface
curl http://localhost:15000/server_info
```

### Verify It's Working

```bash
# Health check
curl http://localhost:15000/health
# Expected: {"status":"ok"}

# Server info
curl http://localhost:15000/server_info
# Expected:
# {
#   "version": "0.1.0",
#   "state": "LIVE",
#   "uptime": "10s",
#   "node": {
#     "id": "lattice-node-1",
#     "cluster": "my-cluster"
#   }
# }

# Cluster status
curl http://localhost:15000/clusters
# Expected:
# {
#   "clusters": [
#     {
#       "name": "backend_service",
#       "type": "STATIC",
#       "lb_policy": "ROUND_ROBIN",
#       "endpoints": [
#         {"address": "127.0.0.1:9001", "healthy": true, "weight": 100}
#       ]
#     }
#   ]
# }
```

### Configuration

Lattice uses YAML configuration compatible with Envoy's configuration format:

```yaml
node:
  id: lattice-node-1
  cluster: my-cluster

admin:
  address: ":15000"

static_resources:
  listeners:
    - name: http_listener
      address: "0.0.0.0"
      port: 8080

  clusters:
    - name: backend_service
      type: STATIC
      lb_policy: ROUND_ROBIN
      load_assignment:
        endpoints:
          - address: "127.0.0.1"
            port: 9001

  virtual_hosts:
    - name: default
      domains: ["*"]
      routes:
        - name: default_route
          match:
            prefix: /
          route:
            cluster: backend_service
          retry_policy:
            num_retries: 3
            retry_on: ["5xx", "gateway-error"]
```

### Environment Variables

Lattice reads the following environment variables (see `.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `LATTICE_LOG_LEVEL` | `info` | Log verbosity: `trace`, `debug`, `info`, `warn`, `error` |
| `LATTICE_LOG_FORMAT` | `json` | Log output format: `json` or `text` |
| `LATTICE_HOT_RESTART` | `0` | Enable hot restart mode (`0` = disabled, `1` = enabled). Allows zero-downtime binary upgrades. |
| `LATTICE_SECRET_*` | — | Prefix-based secrets injected into configuration. For example, `LATTICE_SECRET_API_KEY` resolves `${SECRET:API_KEY}` in config files. |

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                           LATTICE                                    │
├─────────────────────────────────────────────────────────────────────┤
│  Listener Manager         Router Engine          Filter Chain        │
│  ├── HTTP/1.1            ├── Path matching      ├── Rate Limiting   │
│  ├── HTTP/2              ├── Header matching    ├── Authentication  │
│  └── gRPC                └── Weighted routing   └── Retry           │
├─────────────────────────────────────────────────────────────────────┤
│  Cluster Manager          Health Checker         xDS Client          │
│  ├── Load Balancing      ├── Active checks      ├── LDS, RDS        │
│  ├── Connection Pool     ├── Passive checks     ├── CDS, EDS        │
│  └── Circuit Breaker     └── Outlier detection  └── ADS             │
├─────────────────────────────────────────────────────────────────────┤
│  Observability: Prometheus | OpenTelemetry | Structured Logging      │
└─────────────────────────────────────────────────────────────────────┘
```

## Admin API

The admin API provides runtime introspection and management. All endpoints are available under the `/v1/` prefix (e.g., `/v1/clusters`). Legacy un-prefixed paths (e.g., `/clusters`) are also supported for backward compatibility.

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check (unauthenticated) |
| `/ready` | GET | Readiness check (unauthenticated) |
| `/server_info` | GET | Server version, state, and uptime |
| `/config_dump` | GET | Full runtime configuration dump |
| `/clusters` | GET | Cluster and endpoint information (paginated) |
| `/routes` | GET | Route configuration |
| `/listeners` | GET | Listener information |
| `/stats` | GET | Server and memory statistics |
| `/stats/prometheus` | GET | Statistics in Prometheus exposition format |
| `/metrics` | GET | Prometheus metrics endpoint |
| `/runtime` | GET | Go runtime info (CPU, goroutines, memory) |
| `/logging` | GET | Current log level |
| `/logging` | POST | Dynamically change log level |
| `/debug/pprof/*` | GET | Go pprof endpoints (requires `admin.pprof: true`) |

### Next-Gen Admin Endpoints

When next-gen components are enabled via configuration, additional admin endpoints are registered under `/v1/nextgen/`. All next-gen endpoints require authentication when admin auth is enabled.

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/v1/nextgen/health` | GET | Aggregated health status of all enabled next-gen components |
| `/v1/nextgen/edge/cache/stats` | GET | Edge cache hit/miss statistics |
| `/v1/nextgen/edge/cache/health` | GET | Edge cache health status |
| `/v1/nextgen/edge/geo/regions` | GET | List configured geo-routing regions |
| `/v1/nextgen/edge/geo/stats` | GET | Geo-routing statistics |
| `/v1/nextgen/edge/geo/health` | GET | Geo-router health status |
| `/v1/nextgen/edge/functions` | GET | List deployed edge functions |
| `/v1/nextgen/edge/functions/stats` | GET | Edge function execution statistics |
| `/v1/nextgen/edge/functions/health` | GET | Edge function runtime health |
| `/v1/nextgen/grpcweb/stats` | GET | gRPC-Web gateway statistics |
| `/v1/nextgen/grpcweb/health` | GET | gRPC-Web gateway health |
| `/v1/nextgen/protocol/stats` | GET | Protocol detection statistics |
| `/v1/nextgen/protocol/health` | GET | Protocol detector health |
| `/v1/nextgen/gitops/status` | GET | GitOps sync status and last sync time |
| `/v1/nextgen/gitops/health` | GET | GitOps controller health |
| `/v1/nextgen/graphql/stats` | GET | GraphQL gateway query/mutation statistics |
| `/v1/nextgen/graphql/health` | GET | GraphQL gateway health |

## Next-Gen Features

Beyond the core proxy, Lattice includes an extensible set of next-generation capabilities. These features are enabled individually through the `nextgen` section of the configuration file.

| Feature | Package | Description |
|---------|---------|-------------|
| **WebAssembly Plugins** | `internal/wasm` | Extend Lattice with custom filters written in Rust, AssemblyScript, or TinyGo via a Wazero-based runtime with instance pooling and hot-reload |
| **HTTP/3 QUIC** | `internal/quic` | HTTP/3 transport with 0-RTT connection resumption, connection pooling, and automatic HTTP/2 fallback |
| **AI/LLM Gateway** | `internal/llm` | Intelligent proxy for LLM APIs with semantic caching, token counting, cost tracking, rate limiting per model, and multi-provider fallback |
| **GraphQL Federation** | `internal/graphql` | GraphQL gateway with schema stitching, query batching, persisted queries, depth/complexity limiting, and caching |
| **gRPC-Web Gateway** | `internal/grpcweb` | Browser-to-gRPC translation with streaming, compression, and CORS support |
| **gRPC Proxy** | `internal/grpcproxy` | Native gRPC proxying with streaming support |
| **Edge Computing** | `internal/edge` | Edge caching, geo-routing, and serverless edge functions |
| **Canary Deployments** | `internal/canary` | Canary deployment orchestration with automated analysis and progressive rollout |
| **Chaos Engineering** | `internal/chaos` | Fault injection (latency, errors, aborts) for resilience testing |
| **eBPF Acceleration** | `internal/ebpf` | eBPF-based network acceleration for reduced overhead |
| **Adaptive Routing** | `internal/adaptive` | Adaptive load balancing that adjusts based on real-time endpoint performance |
| **Traffic Mirroring** | `internal/mirror` | Request shadowing and traffic mirroring to secondary clusters |
| **Hot Restart** | `internal/hotrestart` | Zero-downtime binary upgrades with connection draining |
| **Developer Mode** | `internal/devmode` | Record, replay, and mock HTTP traffic for testing and debugging |
| **Interactive TUI** | `internal/tui` | Real-time terminal dashboard showing connections, clusters, routes, and metrics |
| **GitOps** | `internal/gitops` | Git-based configuration sync with drift detection and auto-remediation |
| **Protocol Detection** | `internal/protocol` | Automatic protocol detection and routing (HTTP/1.1, HTTP/2, gRPC, TLS) |
| **WebSocket Proxy** | `internal/websocket` | WebSocket connection proxying and management |
| **Request Hedging** | `internal/hedging` | Parallel speculative requests to reduce tail latency |
| **Distributed Rate Limiting** | `internal/ratelimit` | Distributed rate limiting with token bucket and sliding window algorithms |
| **Resilience Patterns** | `internal/resilience` | Circuit breakers, bulkheads, and adaptive concurrency control |
| **Multi-Cluster Federation** | `internal/federation` | Service mesh federation across multiple clusters |
| **Request Transformation** | `internal/transform` | Request/response header and body transformation |
| **Service Topology** | `internal/topology` | Service dependency graph discovery and visualization |
| **Embedded OTel Collector** | `internal/collector` | Embedded OpenTelemetry collector for metrics, traces, and logs |
| **API Contract Testing** | `internal/contract` | Contract testing for upstream API compatibility |
| **Security & Audit** | `internal/security` | Audit logging, policy enforcement, and compliance reporting |
| **Autopilot** | `internal/autopilot` | ML-driven auto-tuning of proxy configuration parameters |
| **FinOps** | `internal/finops` | Per-request cost attribution across compute, network, and upstream APIs |
| **API Monetization** | `internal/monetization` | API key management, usage metering, and billing integration |
| **Kubernetes Operator** | `operator/` | CRDs for traffic policies, traffic splitting, mirroring, and rate limiting |

## Performance Targets

| Metric | Target |
|--------|--------|
| P99 Latency Overhead | <1ms |
| Memory per Instance | <50MB |
| Config Reload | <100ms |
| Startup Time | <500ms |

## Development

### Docker

The Docker Compose setup mounts a `certs/` directory for TLS certificates. Create it before running:

```bash
# Create the certs directory
mkdir -p certs

# (Optional) Generate self-signed certificates for development
openssl req -x509 -newkey rsa:4096 -keyout certs/server.key -out certs/server.crt \
  -days 365 -nodes -subj '/CN=localhost'

# Start all services
docker-compose up
```

```bash
# Install development tools
make tools

# Run tests
make test

# Run linter
make lint

# Run all checks
make check

# Build for all platforms
make build-all
```

## Troubleshooting

### Port already in use

```
Error starting server: listen tcp :8080: bind: address already in use
```

Another process is using the port. Find and stop it, or change the port:

```bash
lsof -i :8080          # find the process
kill <PID>             # stop it
# Or change port in your config YAML:
#   listeners:
#     - port: 9090
```

### TLS certificate errors

```
Error loading config: failed to load TLS certificate
```

Ensure your certificate and key files exist and are readable:

```bash
ls -la certs/server.crt certs/server.key
# Generate self-signed certs for development:
openssl req -x509 -newkey rsa:4096 -keyout certs/server.key -out certs/server.crt \
  -days 365 -nodes -subj '/CN=localhost'
```

### Upstream connection refused

```
upstream connection error: dial tcp 127.0.0.1:9001: connect: connection refused
```

The backend service is not running or is listening on a different address. Verify your cluster endpoints match the actual backend:

```bash
curl -s http://localhost:15000/clusters | jq '.clusters[].endpoints'
```

### Admin API not responding

If `curl http://localhost:15000/health` times out, the admin server may have failed to start. Check for port conflicts on the admin port (default `:15000`) and review log output for startup errors.

```bash
lsof -i :15000
```

### High memory usage

If memory exceeds expected limits, inspect goroutine and heap profiles via the admin pprof endpoints:

```bash
# Enable pprof in config: admin.pprof: true
go tool pprof http://localhost:15000/debug/pprof/heap
go tool pprof http://localhost:15000/debug/pprof/goroutine
```

### Configuration validation fails

Validate your configuration file before starting:

```bash
./bin/lattice -validate -c configs/your-config.yaml
```

Common issues: invalid YAML indentation, unknown fields, or missing required values (e.g., cluster endpoints without addresses).

## License

Apache 2.0
