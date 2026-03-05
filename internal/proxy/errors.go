// Package proxy implements the core proxy functionality.
package proxy

import (
	"errors"
	"fmt"
)

// Sentinel errors for common cases.
var (
	ErrNotFound            = errors.New("not found")
	ErrAlreadyExists       = errors.New("already exists")
	ErrInvalidConfig       = errors.New("invalid configuration")
	ErrUpstreamUnavailable = errors.New("upstream unavailable")
	ErrCircuitOpen         = errors.New("circuit breaker open")
	ErrRateLimited         = errors.New("rate limited")
	ErrTimeout             = errors.New("timeout")
	ErrNoHealthyUpstreams  = errors.New("no healthy upstreams available")
	ErrInvalidProtocol     = errors.New("invalid protocol")
	ErrTLSHandshake        = errors.New("TLS handshake failed")
	ErrConnectionRefused   = errors.New("connection refused")
)

// ProxyError wraps errors with additional context.
type ProxyError struct {
	Op      string
	Cluster string
	Err     error
	Hint    string // Actionable remediation hint
}

// Error returns a human-readable representation of the proxy error.
func (e *ProxyError) Error() string {
	msg := ""
	if e.Cluster != "" {
		msg = fmt.Sprintf("%s [cluster=%s]: %v", e.Op, e.Cluster, e.Err)
	} else {
		msg = fmt.Sprintf("%s: %v", e.Op, e.Err)
	}
	if e.Hint != "" {
		msg += " (hint: " + e.Hint + ")"
	}
	return msg
}

// Unwrap returns the underlying error for use with errors.Is/As.
func (e *ProxyError) Unwrap() error {
	return e.Err
}

// RouteError represents a routing error.
type RouteError struct {
	Path   string
	Host   string
	Reason string
}

// Error returns a human-readable representation of the route error.
func (e *RouteError) Error() string {
	return fmt.Sprintf("no route for %s%s: %s", e.Host, e.Path, e.Reason)
}

// HealthCheckError represents a health check failure.
type HealthCheckError struct {
	Endpoint string
	Reason   string
}

// Error returns a human-readable representation of the health check error.
func (e *HealthCheckError) Error() string {
	return fmt.Sprintf("health check failed for %s: %s", e.Endpoint, e.Reason)
}

// WrapError wraps an error with additional context.
func WrapError(op string, err error) error {
	return &ProxyError{Op: op, Err: err}
}

// WrapClusterError wraps an error with cluster context.
func WrapClusterError(op, cluster string, err error) error {
	return &ProxyError{Op: op, Cluster: cluster, Err: err, Hint: ErrorHint(err)}
}

// ErrorHint returns an actionable remediation hint for known error types.
func ErrorHint(err error) string {
	switch {
	case errors.Is(err, ErrNoHealthyUpstreams):
		return "check endpoint health at GET /v1/clusters"
	case errors.Is(err, ErrCircuitOpen):
		return "circuit breaker tripped — review error rates and thresholds"
	case errors.Is(err, ErrRateLimited):
		return "request rate exceeded — adjust rate_limit filter config"
	case errors.Is(err, ErrUpstreamUnavailable):
		return "verify upstream service is running and cluster endpoints are correct"
	case errors.Is(err, ErrTimeout):
		return "increase request_timeout or check upstream latency"
	case errors.Is(err, ErrTLSHandshake):
		return "check TLS certificates and CA configuration"
	case errors.Is(err, ErrConnectionRefused):
		return "verify upstream is listening on the configured address:port"
	default:
		return ""
	}
}

// HTTPStatusFromError maps a proxy error to the appropriate HTTP status code.
func HTTPStatusFromError(err error) int {
	if err == nil {
		return 200
	}
	switch {
	case errors.Is(err, ErrTimeout):
		return 504 // Gateway Timeout
	case errors.Is(err, ErrCircuitOpen):
		return 503 // Service Unavailable
	case errors.Is(err, ErrNoHealthyUpstreams):
		return 503
	case errors.Is(err, ErrRateLimited):
		return 429 // Too Many Requests
	case errors.Is(err, ErrNotFound):
		return 404
	case errors.Is(err, ErrInvalidConfig):
		return 500
	case errors.Is(err, ErrUpstreamUnavailable):
		return 502 // Bad Gateway
	case errors.Is(err, ErrConnectionRefused):
		return 502
	case errors.Is(err, ErrTLSHandshake):
		return 502
	case errors.Is(err, ErrInvalidProtocol):
		return 400
	default:
		return 502 // Default to Bad Gateway for unknown upstream errors
	}
}
