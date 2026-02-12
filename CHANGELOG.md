# Changelog

All notable changes to Lattice will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0]

### Added

- **Admin API Authentication**: Protected endpoints now require API key authentication via `X-API-Key` header. IP allowlisting available for additional security.
- **Ring Hash Load Balancer**: Consistent hashing using Ketama-style virtual nodes with FNV-1a hashing. Provides session affinity with minimal redistribution on endpoint changes.
- **Incremental xDS Support**: Added Delta xDS (DeltaDiscoveryService) support with subscription tracking for efficient resource updates.
- **OCSP Stapling**: TLS certificate manager now supports OCSP stapling for improved TLS handshake performance and revocation checking.
- **OpenAPI 3.0 Specification**: Complete API documentation in `api/openapi.yaml` with schemas, examples, and security definitions.
- **REST API Pagination**: Admin API list endpoints now support `limit` and `offset` parameters with standardized `ListResponse` format.
- **Centralized Configuration Defaults**: All hardcoded values moved to `internal/config/defaults.go` with named constants and `ApplyDefaults()` helper.
- **Secret Resolution**: Support for `${SECRET:name}` syntax in configuration with pluggable resolvers:
  - Environment variable resolver with configurable prefix
  - File-based resolver for Kubernetes secrets
  - Composite resolver for fallback chains
- **Extended Observability Metrics**:
  - Connection pool metrics (size, active, idle, waits)
  - DNS resolution duration histograms
  - TLS session reuse counters
  - Per-route request metrics
  - Load balancer selection metrics
  - Filter execution metrics
- **Distributed Tracing Spans**:
  - Route matching spans
  - Load balancer selection spans
  - Filter execution spans
  - DNS resolution spans
  - Connection pool operation spans
  - Retry attempt spans
  - Circuit breaker check spans
- **API Versioning**: All admin endpoints now available under `/v1/` prefix
- **Trusted Proxy Configuration**: Rate limiter validates X-Forwarded-For against trusted proxy list
- **Package Documentation**: Added `doc.go` files for key packages

### Changed

- **pprof Disabled by Default**: Debug profiling endpoints require explicit `EnablePprof: true` in admin config. Security improvement for production deployments.
- **Rate Limit Key Extraction**: Now validates client IP from X-Forwarded-For only when request originates from trusted proxies
- **Context Propagation**: Filter interface updated to accept `context.Context` for cancellation and timeout support
- **Buffer Pooling**: Response body handling in compression filter now uses `sync.Pool` for reduced allocations
- **Lock-free Random LB**: Random load balancer no longer uses mutex, improving concurrent throughput

### Fixed

- **Race Condition in Rate Limiter Cleanup**: Cleanup goroutine now collects keys to delete before iterating, fixing concurrent map modification panic
- **Health Checker Race Conditions**: Added proper synchronization for `lastCheck` and `lastError` fields
- **Circuit Breaker State Transitions**: Now uses atomic compare-and-swap for thread-safe state changes
- **Header Injection Prevention**: Header values are sanitized to remove CRLF characters before setting

### Security

- **Admin API Authentication**: Unauthenticated access to sensitive endpoints is now blocked by default
- **X-Forwarded-For Spoofing**: Rate limiter no longer trusts X-Forwarded-For from untrusted sources
- **Header Injection**: CRLF injection via header manipulation is now prevented
- **pprof Protection**: Profiling endpoints disabled by default to prevent information disclosure

### Test Coverage Improvements

- WASM plugin tests increased from 3% to 31%
- Added comprehensive tests for:
  - Ring Hash load balancer consistency and distribution
  - Secret resolution (env, file, composite resolvers)
  - Configuration defaults application
  - Connection pool operations
  - Filter chain execution order

## [0.1.0] - Initial Release

### Added

- HTTP/HTTPS proxy with TLS termination and mTLS support
- Filter chain with built-in filters:
  - Authentication (JWT, API key)
  - Rate limiting (token bucket)
  - Circuit breaker
  - Retry with exponential backoff
  - Compression (gzip, deflate)
  - CORS handling
  - Request timeout
  - Header manipulation
  - Request body size limiting
- Load balancing algorithms:
  - Round-robin
  - Least request
  - Random
  - Weighted round-robin
- Active health checking (HTTP, gRPC, TCP)
- Passive health checking with endpoint ejection
- xDS client for control plane integration
- Admin API for runtime inspection
- Prometheus metrics export
- OpenTelemetry distributed tracing
- WebAssembly plugin support
- HTTP/3 QUIC transport (experimental)
- Interactive TUI dashboard
- Developer mode (record/replay/mock)
