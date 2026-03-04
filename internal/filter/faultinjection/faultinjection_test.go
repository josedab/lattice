package faultinjection

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestFilter_Name(t *testing.T) {
	f := New(nil)
	if f.Name() != "fault_injection" {
		t.Errorf("expected fault_injection, got %s", f.Name())
	}
}

func TestFilter_DelayInjection(t *testing.T) {
	f := New(&Config{
		Delay: &DelayConfig{
			Duration:   50 * time.Millisecond,
			Percentage: 1.0, // always inject
		},
	})

	reqCtx := &types.RequestContext{
		Request:  &http.Request{},
		Metadata: make(map[string]any),
	}

	start := time.Now()
	status := f.OnRequest(context.Background(), reqCtx)
	elapsed := time.Since(start)

	if status != types.FilterContinue {
		t.Error("expected FilterContinue after delay")
	}
	if elapsed < 40*time.Millisecond {
		t.Errorf("delay too short: %v", elapsed)
	}
}

func TestFilter_DelayInjection_ContextCanceled(t *testing.T) {
	f := New(&Config{
		Delay: &DelayConfig{
			Duration:   5 * time.Second,
			Percentage: 1.0,
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	reqCtx := &types.RequestContext{
		Request:  &http.Request{},
		Metadata: make(map[string]any),
	}

	start := time.Now()
	status := f.OnRequest(ctx, reqCtx)
	elapsed := time.Since(start)

	if status != types.FilterStop {
		t.Error("expected FilterStop when context canceled")
	}
	if elapsed > 1*time.Second {
		t.Errorf("should have stopped quickly, took %v", elapsed)
	}
}

func TestFilter_AbortInjection(t *testing.T) {
	f := New(&Config{
		Abort: &AbortConfig{
			StatusCode: http.StatusServiceUnavailable,
			Percentage: 1.0, // always abort
		},
	})

	reqCtx := &types.RequestContext{
		Request:  &http.Request{},
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop on abort")
	}
	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}
	if reqCtx.Response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_NoFault(t *testing.T) {
	f := New(&Config{})

	reqCtx := &types.RequestContext{
		Request:  &http.Request{},
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue with no config")
	}
}

func TestFilter_ZeroPercentage(t *testing.T) {
	f := New(&Config{
		Abort: &AbortConfig{
			StatusCode: 500,
			Percentage: 0.0, // never inject
		},
	})

	reqCtx := &types.RequestContext{
		Request:  &http.Request{},
		Metadata: make(map[string]any),
	}

	// Run many iterations — none should abort
	for i := 0; i < 100; i++ {
		status := f.OnRequest(context.Background(), reqCtx)
		if status != types.FilterContinue {
			t.Fatalf("iteration %d: expected FilterContinue with 0%% percentage", i)
		}
	}
}

func TestFilter_OnResponse(t *testing.T) {
	f := New(nil)
	status := f.OnResponse(context.Background(), &types.RequestContext{})
	if status != types.FilterContinue {
		t.Error("expected FilterContinue from OnResponse")
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"delay": map[string]any{
			"duration":   "100ms",
			"percentage": 0.5,
		},
		"abort": map[string]any{
			"status_code": float64(503),
			"percentage":  0.25,
		},
	}

	f, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("NewFromConfig failed: %v", err)
	}
	if f.Name() != "fault_injection" {
		t.Errorf("expected fault_injection, got %s", f.Name())
	}
}

func TestShouldInject(t *testing.T) {
	// Always inject
	if !shouldInject(1.0) {
		t.Error("shouldInject(1.0) should always return true")
	}
	// Never inject
	if shouldInject(0.0) {
		t.Error("shouldInject(0.0) should always return false")
	}
	// Above 1.0
	if !shouldInject(1.5) {
		t.Error("shouldInject(1.5) should return true")
	}
	// Negative
	if shouldInject(-0.5) {
		t.Error("shouldInject(-0.5) should return false")
	}
}
