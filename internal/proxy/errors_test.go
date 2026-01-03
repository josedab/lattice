package proxy

import (
	"errors"
	"testing"
)

func TestProxyError_Error(t *testing.T) {
	tests := []struct {
		name     string
		err      *ProxyError
		expected string
	}{
		{
			name: "with cluster",
			err: &ProxyError{
				Op:      "forward",
				Cluster: "my-cluster",
				Err:     errors.New("connection refused"),
			},
			expected: "forward [cluster=my-cluster]: connection refused",
		},
		{
			name: "without cluster",
			err: &ProxyError{
				Op:  "listen",
				Err: errors.New("address in use"),
			},
			expected: "listen: address in use",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

func TestProxyError_Unwrap(t *testing.T) {
	innerErr := errors.New("inner error")
	err := &ProxyError{
		Op:  "test",
		Err: innerErr,
	}

	if unwrapped := err.Unwrap(); unwrapped != innerErr {
		t.Errorf("expected inner error, got %v", unwrapped)
	}

	// Check errors.Is works
	if !errors.Is(err, innerErr) {
		t.Error("errors.Is should find inner error")
	}
}

func TestRouteError_Error(t *testing.T) {
	err := &RouteError{
		Path:   "/api/users",
		Host:   "example.com",
		Reason: "no matching route",
	}

	expected := "no route for example.com/api/users: no matching route"
	if got := err.Error(); got != expected {
		t.Errorf("expected %q, got %q", expected, got)
	}
}

func TestHealthCheckError_Error(t *testing.T) {
	err := &HealthCheckError{
		Endpoint: "10.0.0.1:8080",
		Reason:   "connection timeout",
	}

	expected := "health check failed for 10.0.0.1:8080: connection timeout"
	if got := err.Error(); got != expected {
		t.Errorf("expected %q, got %q", expected, got)
	}
}

func TestWrapError(t *testing.T) {
	innerErr := errors.New("network error")
	err := WrapError("connect", innerErr)

	proxyErr, ok := err.(*ProxyError)
	if !ok {
		t.Fatalf("expected *ProxyError, got %T", err)
	}

	if proxyErr.Op != "connect" {
		t.Errorf("expected op 'connect', got %q", proxyErr.Op)
	}

	if proxyErr.Err != innerErr {
		t.Error("expected inner error to be preserved")
	}
}

func TestWrapClusterError(t *testing.T) {
	innerErr := errors.New("no healthy endpoints")
	err := WrapClusterError("forward", "backend-cluster", innerErr)

	proxyErr, ok := err.(*ProxyError)
	if !ok {
		t.Fatalf("expected *ProxyError, got %T", err)
	}

	if proxyErr.Op != "forward" {
		t.Errorf("expected op 'forward', got %q", proxyErr.Op)
	}

	if proxyErr.Cluster != "backend-cluster" {
		t.Errorf("expected cluster 'backend-cluster', got %q", proxyErr.Cluster)
	}

	if proxyErr.Err != innerErr {
		t.Error("expected inner error to be preserved")
	}
}

func TestSentinelErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"ErrNotFound", ErrNotFound},
		{"ErrAlreadyExists", ErrAlreadyExists},
		{"ErrInvalidConfig", ErrInvalidConfig},
		{"ErrUpstreamUnavailable", ErrUpstreamUnavailable},
		{"ErrCircuitOpen", ErrCircuitOpen},
		{"ErrRateLimited", ErrRateLimited},
		{"ErrTimeout", ErrTimeout},
		{"ErrNoHealthyUpstreams", ErrNoHealthyUpstreams},
		{"ErrInvalidProtocol", ErrInvalidProtocol},
		{"ErrTLSHandshake", ErrTLSHandshake},
		{"ErrConnectionRefused", ErrConnectionRefused},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.err == nil {
				t.Error("expected error to be defined")
			}

			// Check that errors can be wrapped and unwrapped
			wrapped := WrapError("test", tt.err)
			if !errors.Is(wrapped, tt.err) {
				t.Errorf("errors.Is should find %v in wrapped error", tt.name)
			}
		})
	}
}
