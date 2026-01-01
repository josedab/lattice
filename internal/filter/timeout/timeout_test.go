package timeout

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name          string
		config        *Config
		expectTimeout time.Duration
	}{
		{
			name:          "nil config uses defaults",
			config:        nil,
			expectTimeout: 30 * time.Second,
		},
		{
			name:          "zero timeout uses default",
			config:        &Config{Timeout: 0},
			expectTimeout: 30 * time.Second,
		},
		{
			name:          "custom timeout",
			config:        &Config{Timeout: 5 * time.Second},
			expectTimeout: 5 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "timeout" {
				t.Errorf("expected name 'timeout', got %s", filter.Name())
			}
			if filter.config.Timeout != tt.expectTimeout {
				t.Errorf("expected timeout %v, got %v", tt.expectTimeout, filter.config.Timeout)
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"timeout": "5s",
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	timeoutFilter := filter.(*Filter)
	if timeoutFilter.config.Timeout != 5*time.Second {
		t.Errorf("expected 5s timeout, got %v", timeoutFilter.config.Timeout)
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{Timeout: 100 * time.Millisecond})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	// Context should have deadline
	deadline, ok := reqCtx.Request.Context().Deadline()
	if !ok {
		t.Error("expected context to have deadline")
	}

	if time.Until(deadline) > 100*time.Millisecond {
		t.Error("deadline should be within 100ms")
	}

	// Cancel function should be stored
	if reqCtx.Metadata["timeout_cancel"] == nil {
		t.Error("expected timeout_cancel to be stored in metadata")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{Timeout: 100 * time.Millisecond})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	// First set up the timeout
	filter.OnRequest(context.Background(), reqCtx)

	// Verify cancel function exists
	cancel, ok := reqCtx.Metadata["timeout_cancel"].(context.CancelFunc)
	if !ok || cancel == nil {
		t.Fatal("expected timeout_cancel to be set")
	}

	// Test OnResponse cleans up
	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
}

func TestFilter_OnResponse_NoCancel(t *testing.T) {
	filter := New(&Config{Timeout: 100 * time.Millisecond})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	// Test OnResponse when no cancel function is present
	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
}

func TestFilter_TimeoutExpires(t *testing.T) {
	filter := New(&Config{Timeout: 10 * time.Millisecond})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	filter.OnRequest(context.Background(), reqCtx)

	// Wait for timeout
	time.Sleep(20 * time.Millisecond)

	// Context should be done
	select {
	case <-reqCtx.Request.Context().Done():
		// Expected
	default:
		t.Error("context should be done after timeout")
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(&Config{Timeout: 30 * time.Second})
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
