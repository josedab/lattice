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
}

// Error returns a human-readable representation of the proxy error.
func (e *ProxyError) Error() string {
	if e.Cluster != "" {
		return fmt.Sprintf("%s [cluster=%s]: %v", e.Op, e.Cluster, e.Err)
	}
	return fmt.Sprintf("%s: %v", e.Op, e.Err)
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
	return &ProxyError{Op: op, Cluster: cluster, Err: err}
}
