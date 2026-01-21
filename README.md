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
