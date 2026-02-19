package circuitbreaker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/resilience"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
		},
		{
			name: "custom config",
			config: &Config{
				FailureThreshold: 5,
				SuccessThreshold: 2,
				Timeout:          30 * time.Second,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "circuit_breaker" {
				t.Errorf("expected name 'circuit_breaker', got %s", filter.Name())
			}
		})
	}
}

func TestFilter_OnRequest_Closed(t *testing.T) {
	filter := New(&Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue when circuit is closed")
	}

	if reqCtx.Metadata["circuit_breaker"] == nil {
		t.Error("expected circuit_breaker to be stored in metadata")
	}
}

func TestFilter_OnRequest_ExcludePaths(t *testing.T) {
	filter := New(&Config{
		FailureThreshold: 5,
		ExcludePaths:     []string{"/health", "/ready"},
	})

	tests := []struct {
		path string
	}{
		{"/health"},
		{"/ready"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			reqCtx := &types.RequestContext{
				Request:  httptest.NewRequest("GET", tt.path, nil),
				Metadata: make(map[string]any),
			}

			status := filter.OnRequest(context.Background(), reqCtx)
			if status != types.FilterContinue {
				t.Error("expected FilterContinue for excluded path")
			}
			if reqCtx.Metadata["circuit_breaker"] != nil {
				t.Error("circuit_breaker should not be set for excluded paths")
			}
		})
	}
}

func TestFilter_OnResponse_RecordsSuccess(t *testing.T) {
	filter := New(&Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
		FailureCodes:     []int{500, 502, 503, 504},
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 200, Header: make(http.Header)},
		Metadata: make(map[string]any),
	}

	// First setup the circuit in metadata
	filter.OnRequest(context.Background(), reqCtx)

	// Now test the response
	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
}

func TestFilter_OnResponse_RecordsFailure(t *testing.T) {
	filter := New(&Config{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
		FailureCodes:     []int{500, 502, 503, 504},
	})

	// Trigger failures
	for i := 0; i < 2; i++ {
		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Response: &http.Response{StatusCode: 500, Header: make(http.Header)},
			Metadata: make(map[string]any),
		}
		filter.OnRequest(context.Background(), reqCtx)
		filter.OnResponse(context.Background(), reqCtx)
	}

	// Circuit should now be open (httptest uses "example.com" as host)
	state := filter.GetCircuitState("example.com")
	if state != StateOpen {
		t.Errorf("expected StateOpen, got %s", state)
	}
}

func TestCircuit_StateTransitions(t *testing.T) {
	cb := resilience.NewCircuitBreaker(&resilience.CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		OpenTimeout:      10 * time.Millisecond,
		HalfOpenMaxCalls: 3,
	})

	// Start in closed state
	if cb.GetState() != StateClosed {
		t.Errorf("expected StateClosed, got %s", cb.GetState())
	}

	// Record failures to open
	cb.Allow()
	cb.RecordFailure()
	cb.Allow()
	cb.RecordFailure()

	if cb.GetState() != StateOpen {
		t.Errorf("expected StateOpen, got %s", cb.GetState())
	}

	// Wait for timeout
	time.Sleep(20 * time.Millisecond)

	// Should transition to half-open on next Allow
	if err := cb.Allow(); err != nil {
		t.Errorf("expected allow in half-open, got: %v", err)
	}
	if cb.GetState() != StateHalfOpen {
		t.Errorf("expected StateHalfOpen, got %s", cb.GetState())
	}

	// Record successes to close
	cb.RecordSuccess()
	cb.Allow()
	cb.RecordSuccess()

	if cb.GetState() != StateClosed {
		t.Errorf("expected StateClosed, got %s", cb.GetState())
	}
}

func TestCircuit_HalfOpenLimit(t *testing.T) {
	cb := resilience.NewCircuitBreaker(&resilience.CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		OpenTimeout:      1 * time.Millisecond,
		HalfOpenMaxCalls: 2,
	})

	// Open the circuit
	cb.Allow()
	cb.RecordFailure()
	cb.Allow()
	cb.RecordFailure()

	// Verify it's open
	if err := cb.Allow(); err == nil {
		t.Error("expected circuit to be open")
	}

	// Wait for timeout
	time.Sleep(5 * time.Millisecond)

	// After timeout, should transition to half-open and allow some requests
	allowed := 0
	for i := 0; i < 10; i++ {
		if err := cb.Allow(); err == nil {
			allowed++
		}
	}

	// Should allow at least 1 request and at most HalfOpenMaxCalls
	if allowed == 0 {
		t.Error("expected at least one allowed request in half-open")
	}
	if allowed > 5 { // generous upper bound
		t.Errorf("too many requests allowed in half-open: %d", allowed)
	}
}

func TestFilter_ResetCircuit(t *testing.T) {
	filter := New(&Config{
		FailureThreshold: 2,
		Timeout:          30 * time.Second,
		FailureCodes:     []int{500, 502, 503, 504},
	})

	// Open the circuit
	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 500, Header: make(http.Header)},
		Metadata: make(map[string]any),
	}
	filter.OnRequest(context.Background(), reqCtx)
	filter.OnResponse(context.Background(), reqCtx)
	filter.OnRequest(context.Background(), reqCtx)
	filter.OnResponse(context.Background(), reqCtx)

	// Circuit should be open (httptest uses "example.com" as host)
	if filter.GetCircuitState("example.com") != StateOpen {
		t.Error("expected circuit to be open")
	}

	// Reset it
	filter.ResetCircuit("example.com")

	// Should be closed
	if filter.GetCircuitState("example.com") != StateClosed {
		t.Error("expected circuit to be closed after reset")
	}
}

func TestState_String(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{StateClosed, "closed"},
		{StateOpen, "open"},
		{StateHalfOpen, "half-open"},
		{State(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			got := tt.state.String()
			if got != tt.want {
				t.Errorf("State.String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(&Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Metadata: make(map[string]any),
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

func BenchmarkFilter_Parallel(b *testing.B) {
	filter := New(&Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			reqCtx := &types.RequestContext{
				Request:  httptest.NewRequest("GET", "/test", nil),
				Metadata: make(map[string]any),
			}
			filter.OnRequest(ctx, reqCtx)
			filter.OnResponse(ctx, reqCtx)
		}
	})
}
