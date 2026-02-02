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
