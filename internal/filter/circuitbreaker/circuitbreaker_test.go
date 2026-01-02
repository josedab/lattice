package circuitbreaker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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
	config := &Config{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          10 * time.Millisecond,
		HalfOpenRequests: 3,
	}
	circuit := NewCircuit(config)

	// Start in closed state
	if circuit.State() != StateClosed {
		t.Errorf("expected StateClosed, got %s", circuit.State())
	}

	// Record failures to open
	circuit.RecordFailure()
	circuit.RecordFailure()

	if circuit.State() != StateOpen {
		t.Errorf("expected StateOpen, got %s", circuit.State())
	}

	// Wait for timeout
	time.Sleep(20 * time.Millisecond)

	// Should transition to half-open
	if circuit.State() != StateHalfOpen {
		t.Errorf("expected StateHalfOpen, got %s", circuit.State())
	}

	// Record successes to close
	circuit.RecordSuccess()
	circuit.RecordSuccess()

	if circuit.State() != StateClosed {
		t.Errorf("expected StateClosed, got %s", circuit.State())
	}
}

func TestCircuit_HalfOpenLimit(t *testing.T) {
	config := &Config{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          1 * time.Millisecond,
		HalfOpenRequests: 2,
	}
	circuit := NewCircuit(config)

	// Open the circuit
	circuit.RecordFailure()
	circuit.RecordFailure()

	// Wait for timeout to transition to half-open
	time.Sleep(5 * time.Millisecond)
	circuit.State() // Trigger state check

	// Should allow limited requests in half-open
	if !circuit.AllowRequest() {
		t.Error("first request should be allowed in half-open")
	}
	if !circuit.AllowRequest() {
		t.Error("second request should be allowed in half-open")
	}
	if circuit.AllowRequest() {
		t.Error("third request should be denied in half-open")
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
