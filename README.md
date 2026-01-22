# Lattice

[![CI](https://github.com/lattice-proxy/lattice/actions/workflows/ci.yml/badge.svg)](https://github.com/lattice-proxy/lattice/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/lattice-proxy/lattice)](https://goreportcard.com/report/github.com/lattice-proxy/lattice)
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

The admin API provides runtime introspection and management:

| Endpoint | Description |
|----------|-------------|
| `/health` | Health check |
| `/ready` | Readiness check |
| `/server_info` | Server information |
| `/config_dump` | Full configuration dump |
| `/clusters` | Cluster information |
| `/listeners` | Listener information |
| `/stats` | Statistics |
| `/metrics` | Prometheus metrics |
| `/debug/pprof/*` | Go pprof endpoints |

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

## License

Apache 2.0
