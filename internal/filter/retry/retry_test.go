package retry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestDefaultBackoffConfig(t *testing.T) {
	cfg := DefaultBackoffConfig()
	if cfg.BaseInterval != 25*time.Millisecond {
		t.Errorf("expected 25ms base, got %v", cfg.BaseInterval)
	}
	if cfg.MaxInterval != 250*time.Millisecond {
		t.Errorf("expected 250ms max, got %v", cfg.MaxInterval)
	}
	if cfg.Multiplier != 2.0 {
		t.Errorf("expected 2.0 multiplier, got %v", cfg.Multiplier)
	}
	if cfg.Jitter != 0.25 {
		t.Errorf("expected 0.25 jitter, got %v", cfg.Jitter)
	}
}

func TestNew(t *testing.T) {
	tests := []struct {
		name          string
		config        *Config
		expectRetries int
		expectBackoff bool
	}{
		{
			name:          "zero retries defaults to 1",
			config:        &Config{MaxRetries: 0},
			expectRetries: 1,
			expectBackoff: true,
		},
		{
			name:          "negative retries defaults to 1",
			config:        &Config{MaxRetries: -5},
			expectRetries: 1,
			expectBackoff: true,
		},
		{
			name:          "custom retries",
			config:        &Config{MaxRetries: 5},
			expectRetries: 5,
			expectBackoff: true,
		},
		{
			name: "custom backoff",
			config: &Config{
				MaxRetries: 3,
				Backoff:    &BackoffConfig{BaseInterval: 100 * time.Millisecond},
			},
			expectRetries: 3,
			expectBackoff: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter.config.MaxRetries != tt.expectRetries {
				t.Errorf("expected %d retries, got %d", tt.expectRetries, filter.config.MaxRetries)
			}
			if (filter.config.Backoff != nil) != tt.expectBackoff {
				t.Errorf("backoff expectation mismatch")
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"max_retries": 5,
		"retry_on":    []any{"5xx", "gateway-error"},
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	retryFilter := filter.(*Filter)
	if retryFilter.config.MaxRetries != 5 {
		t.Errorf("expected 5 retries, got %d", retryFilter.config.MaxRetries)
	}
	if len(retryFilter.config.RetryOn) != 2 {
		t.Errorf("expected 2 retry conditions, got %d", len(retryFilter.config.RetryOn))
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{MaxRetries: 3})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
	if reqCtx.Metadata["retry_count"] != 0 {
		t.Error("expected retry_count to be 0")
	}
	if reqCtx.Metadata["retry_config"] == nil {
		t.Error("expected retry_config to be set")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{MaxRetries: 3})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
}

func TestFilter_ShouldRetry(t *testing.T) {
	filter := New(&Config{
		MaxRetries: 3,
		RetryOn:    []Condition{Condition5xx, ConditionGatewayError, ConditionConnectFailure},
	})

	tests := []struct {
		name    string
		resp    *http.Response
		err     error
		attempt int
		want    bool
	}{
		{
			name:    "max retries exceeded",
			resp:    &http.Response{StatusCode: 500},
			attempt: 3,
			want:    false,
		},
		{
			name:    "500 error on first attempt",
			resp:    &http.Response{StatusCode: 500},
			attempt: 0,
			want:    true,
		},
		{
			name:    "502 gateway error",
			resp:    &http.Response{StatusCode: 502},
			attempt: 0,
			want:    true,
		},
		{
			name:    "503 service unavailable",
			resp:    &http.Response{StatusCode: 503},
			attempt: 0,
			want:    true,
		},
		{
			name:    "504 gateway timeout",
			resp:    &http.Response{StatusCode: 504},
			attempt: 0,
			want:    true,
		},
		{
			name:    "200 OK - no retry",
			resp:    &http.Response{StatusCode: 200},
			attempt: 0,
			want:    false,
		},
		{
			name:    "connection error",
			err:     errors.New("connection refused"),
			attempt: 0,
			want:    true,
		},
		{
			name:    "nil response",
			resp:    nil,
			attempt: 0,
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := filter.ShouldRetry(tt.resp, tt.err, tt.attempt)
			if got != tt.want {
				t.Errorf("ShouldRetry() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFilter_MatchCondition(t *testing.T) {
	filter := New(&Config{MaxRetries: 3})

	tests := []struct {
		cond   Condition
		status int
		want   bool
	}{
		{Condition5xx, 500, true},
		{Condition5xx, 501, true},
		{Condition5xx, 503, true},
		{Condition5xx, 599, true},
		{Condition5xx, 400, false},
		{Condition5xx, 200, false},
		{ConditionGatewayError, 502, true},
		{ConditionGatewayError, 503, true},
		{ConditionGatewayError, 504, true},
		{ConditionGatewayError, 500, false},
		{ConditionRetriable4xx, 409, true},
		{ConditionRetriable4xx, 400, false},
		{Condition("unknown"), 500, false},
	}

	for _, tt := range tests {
		t.Run(string(tt.cond)+"_"+string(rune(tt.status)), func(t *testing.T) {
			resp := &http.Response{StatusCode: tt.status}
			got := filter.matchCondition(tt.cond, resp)
			if got != tt.want {
				t.Errorf("matchCondition(%s, %d) = %v, want %v", tt.cond, tt.status, got, tt.want)
			}
		})
	}
}

func TestFilter_GetBackoff(t *testing.T) {
	filter := New(&Config{
		MaxRetries: 3,
		Backoff: &BackoffConfig{
			BaseInterval: 100 * time.Millisecond,
			MaxInterval:  1 * time.Second,
			Multiplier:   2.0,
			Jitter:       0.0, // No jitter for predictable tests
		},
	})

	// First attempt: 100ms
	b0 := filter.GetBackoff(0)
	if b0 != 100*time.Millisecond {
		t.Errorf("attempt 0: expected 100ms, got %v", b0)
	}

	// Second attempt: 200ms (100 * 2^1)
	b1 := filter.GetBackoff(1)
	if b1 != 200*time.Millisecond {
		t.Errorf("attempt 1: expected 200ms, got %v", b1)
	}

	// Third attempt: 400ms (100 * 2^2)
	b2 := filter.GetBackoff(2)
	if b2 != 400*time.Millisecond {
		t.Errorf("attempt 2: expected 400ms, got %v", b2)
	}
}

func TestFilter_GetBackoff_MaxCap(t *testing.T) {
	filter := New(&Config{
		MaxRetries: 10,
		Backoff: &BackoffConfig{
			BaseInterval: 100 * time.Millisecond,
			MaxInterval:  500 * time.Millisecond,
			Multiplier:   2.0,
			Jitter:       0.0,
		},
	})

	// Attempt 5: should be capped at 500ms
	b5 := filter.GetBackoff(5)
	if b5 > 500*time.Millisecond {
		t.Errorf("attempt 5: expected max 500ms, got %v", b5)
	}
}

func TestRetryableError(t *testing.T) {
	origErr := errors.New("connection refused")
	err := &RetryableError{Err: origErr}

	if err.Error() != "connection refused" {
		t.Errorf("expected 'connection refused', got %q", err.Error())
	}
	if err.Unwrap() != origErr {
		t.Error("Unwrap should return original error")
	}
}

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"RetryableError", &RetryableError{Err: errors.New("test")}, true},
		{"connection refused", errors.New("connection refused"), true},
		{"connection reset", errors.New("connection reset by peer"), true},
		{"no such host", errors.New("no such host"), true},
		{"timeout", errors.New("i/o timeout"), true},
		{"other error", errors.New("unknown error"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := IsRetryable(tt.err)
			if got != tt.want {
				t.Errorf("IsRetryable(%q) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// mockBudget implements RetryBudget for testing.
type mockBudget struct {
	allowed bool
}

func (m *mockBudget) AllowRetry() bool { return m.allowed }
func (m *mockBudget) RecordRetry()     {}
func (m *mockBudget) RecordRequest()   {}

func TestShouldRetryWithBudget_Denied(t *testing.T) {
	f := New(&Config{
		MaxRetries:    3,
		RetryOn:       []Condition{Condition5xx},
		BudgetEnabled: true,
	})

	resp := &http.Response{StatusCode: 500}

	// Budget exhausted - should deny
	budget := &mockBudget{allowed: false}
	if f.ShouldRetryWithBudget(resp, nil, 0, budget) {
		t.Error("expected retry to be denied when budget exhausted")
	}

	// Budget available - should allow
	budget.allowed = true
	if !f.ShouldRetryWithBudget(resp, nil, 0, budget) {
		t.Error("expected retry to be allowed when budget available")
	}
}

func TestShouldRetryWithBudget_DisabledIgnoresBudget(t *testing.T) {
	f := New(&Config{
		MaxRetries:    3,
		RetryOn:       []Condition{Condition5xx},
		BudgetEnabled: false,
	})

	resp := &http.Response{StatusCode: 500}
	budget := &mockBudget{allowed: false}

	// Budget disabled - should ignore budget and allow
	if !f.ShouldRetryWithBudget(resp, nil, 0, budget) {
		t.Error("expected retry to be allowed when budget disabled")
	}
}

func TestShouldRetryWithBudget_NilBudget(t *testing.T) {
	f := New(&Config{
		MaxRetries:    3,
		RetryOn:       []Condition{Condition5xx},
		BudgetEnabled: true,
	})

	resp := &http.Response{StatusCode: 500}

	// Nil budget with budget enabled - should still allow
	if !f.ShouldRetryWithBudget(resp, nil, 0, nil) {
		t.Error("expected retry to be allowed with nil budget")
	}
}
