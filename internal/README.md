# Internal Packages

This directory contains all internal packages for Lattice. Packages are organized by maturity level to help contributors understand stability expectations.

## Core (Stable)

These packages form the production-ready foundation of Lattice. APIs are stable and changes follow semantic versioning.

| Package | Description |
|---------|-------------|
| `admin` | Admin API handlers (`/clusters`, `/routes`, `/stats`) |
| `cluster` | Cluster management, load balancing, connection pooling |
| `config` | YAML configuration loading and validation |
| `filter` | Filter chain (rate limit, auth, CORS, retry, size limit) |
| `health` | Active/passive health checking |
| `observability` | Metrics (Prometheus), tracing (OpenTelemetry), logging |
| `proxy` | HTTP proxy server, request handling |
| `router` | Route matching, virtual hosts, weighted routing |
| `tls` | TLS/mTLS, certificate rotation, SPIFFE |
| `xds` | xDS client for control plane communication |

## Mature (Production-Ready)

These packages are well-tested and used in production but may see API refinements.

| Package | Description |
|---------|-------------|
| `grpcproxy` | gRPC proxying and load balancing |
| `ratelimit` | Advanced rate limiting with Redis support |
| `resilience` | Circuit breakers, bulkheads, fallbacks |
| `security` | Security filter, JWT validation, mTLS enforcement |
| `websocket` | WebSocket connection proxying |

## Next-Gen (Beta)

Feature-complete but still undergoing stabilization. Expect potential API changes.

| Package | Description |
|---------|-------------|
| `devmode` | Developer mode (record/replay/mock traffic) |
| `edge` | Edge computing: cache, geo-routing, functions |
| `gitops` | GitOps configuration sync and drift detection |
| `graphql` | GraphQL gateway with federation |
| `grpcweb` | gRPC-Web browser gateway |
| `hotrestart` | Zero-downtime binary upgrades |
| `llm` | AI/LLM gateway with semantic caching |
| `nextgen` | NextGen component bootstrap and admin endpoints |
| `protocol` | Automatic protocol detection |
| `quic` | HTTP/3 QUIC transport |
| `tui` | Interactive terminal dashboard |
| `wasm` | WebAssembly plugin runtime |

## Experimental (Alpha)

Early-stage packages under active development. APIs will change. Not recommended for production.

| Package | Description |
|---------|-------------|
| `adaptive` | Adaptive load balancing |
| `autopilot` | Auto-scaling and self-tuning |
| `canary` | Canary deployment controller |
| `chaos` | Chaos engineering (fault injection) |
| `collector` | Telemetry collection and sampling |
| `contract` | API contract testing |
| `ebpf` | eBPF-based network observability |
| `federation` | Multi-cluster federation |
| `finops` | Cloud cost optimization |
| `hedging` | Hedged request strategies |
| `mirror` | Traffic mirroring |
| `monetization` | API monetization and billing |
| `telemetry` | Extended telemetry pipeline |
| `topology` | Service topology awareness |
| `transform` | Request/response transformation |
