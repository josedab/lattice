package hedging

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultPolicy(t *testing.T) {
	policy := DefaultPolicy()

	if !policy.Enabled {
		t.Error("expected enabled by default")
	}
	if policy.MaxConcurrentRequests != 2 {
		t.Errorf("expected 2 concurrent requests, got %d", policy.MaxConcurrentRequests)
	}
	if policy.HedgeDelay != 10*time.Millisecond {
		t.Errorf("unexpected hedge delay: %v", policy.HedgeDelay)
	}
	if !policy.HedgeOnTimeout {
		t.Error("expected hedge on timeout")
	}
	if !policy.HedgeOnError {
		t.Error("expected hedge on error")
	}
	if len(policy.AllowedMethods) != 3 {
		t.Errorf("expected 3 allowed methods, got %d", len(policy.AllowedMethods))
	}
}

func TestNewHedger(t *testing.T) {
	tests := []struct {
		name   string
		policy *Policy
	}{
		{"nil policy", nil},
		{"custom policy", &Policy{Enabled: true, MaxConcurrentRequests: 3}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHedger(tt.policy)
			if h == nil {
				t.Fatal("expected non-nil hedger")
			}
			if h.Policy() == nil {
				t.Error("expected non-nil policy")
			}
		})
	}
}

func TestHedger_SetPolicy(t *testing.T) {
	h := NewHedger(nil)

	newPolicy := &Policy{
		Enabled:               false,
		MaxConcurrentRequests: 5,
	}
	h.SetPolicy(newPolicy)

	policy := h.Policy()
	if policy.Enabled {
		t.Error("expected disabled")
	}
	if policy.MaxConcurrentRequests != 5 {
		t.Errorf("expected 5, got %d", policy.MaxConcurrentRequests)
	}
}

func TestHedger_Stats(t *testing.T) {
	h := NewHedger(nil)

	stats := h.Stats()
	if stats.TotalRequests != 0 {
		t.Error("expected 0 total requests")
	}

	// Manually update stats
	h.statsMu.Lock()
	h.stats.TotalRequests = 100
	h.stats.HedgedRequests = 50
	h.statsMu.Unlock()

	stats = h.Stats()
	if stats.TotalRequests != 100 {
		t.Errorf("expected 100, got %d", stats.TotalRequests)
	}
	if stats.HedgedRequests != 50 {
		t.Errorf("expected 50, got %d", stats.HedgedRequests)
	}
}

func TestHedger_ResetStats(t *testing.T) {
	h := NewHedger(nil)

	h.statsMu.Lock()
	h.stats.TotalRequests = 100
	h.statsMu.Unlock()

	h.ResetStats()

	stats := h.Stats()
	if stats.TotalRequests != 0 {
		t.Errorf("expected 0, got %d", stats.TotalRequests)
	}
}

func TestHedger_CanHedge(t *testing.T) {
	tests := []struct {
		name     string
		policy   *Policy
		method   string
		expected bool
	}{
		{
			name:     "enabled GET",
			policy:   DefaultPolicy(),
			method:   "GET",
			expected: true,
		},
		{
			name:     "enabled HEAD",
			policy:   DefaultPolicy(),
			method:   "HEAD",
			expected: true,
		},
		{
			name:     "disabled policy",
			policy:   &Policy{Enabled: false},
			method:   "GET",
			expected: false,
		},
		{
			name:     "POST not allowed",
			policy:   DefaultPolicy(),
			method:   "POST",
			expected: false,
		},
		{
			name:     "empty allowed methods allows all",
			policy:   &Policy{Enabled: true, MaxPendingRequests: 100},
			method:   "POST",
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHedger(tt.policy)
			req := httptest.NewRequest(tt.method, "/test", nil)

			got := h.CanHedge(req)
			if got != tt.expected {
				t.Errorf("CanHedge() = %v, want %v", got, tt.expected)
			}
		})
	}
}

func TestHedger_CanHedge_PendingLimit(t *testing.T) {
	policy := &Policy{
		Enabled:            true,
		MaxPendingRequests: 1,
		AllowedMethods:     []string{"GET"},
	}
	h := NewHedger(policy)

	// Set pending requests to limit
	atomic.StoreInt64(&h.pendingRequests, 1)

	req := httptest.NewRequest("GET", "/test", nil)
	if h.CanHedge(req) {
		t.Error("should not allow hedging when at pending limit")
	}
}

func TestHedger_CanHedge_Budget(t *testing.T) {
	policy := &Policy{
		Enabled:            true,
		MaxPendingRequests: 100,
		HedgingBudget:      0.1,
		AllowedMethods:     []string{"GET"},
	}
	h := NewHedger(policy)

	// Simulate budget exceeded
	atomic.StoreInt64(&h.requestCount, 100)
	atomic.StoreInt64(&h.hedgedCount, 20) // 20% > 10% budget

	req := httptest.NewRequest("GET", "/test", nil)
	if h.CanHedge(req) {
		t.Error("should not allow hedging when budget exceeded")
	}
}

// mockBackend for testing
type mockBackend struct {
	id       string
	response *http.Response
	err      error
	delay    time.Duration
	callsMu  sync.Mutex
	calls    int
}

func newMockBackend(id string, statusCode int, delay time.Duration) *mockBackend {
	return &mockBackend{
		id: id,
		response: &http.Response{
			StatusCode: statusCode,
			Body:       io.NopCloser(bytes.NewBufferString("OK")),
			Header:     make(http.Header),
		},
		delay: delay,
	}
}

func newFailingBackend(id string, err error, delay time.Duration) *mockBackend {
	return &mockBackend{
		id:    id,
		err:   err,
		delay: delay,
	}
}

func (b *mockBackend) ID() string {
	return b.id
}

func (b *mockBackend) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	b.callsMu.Lock()
	b.calls++
	b.callsMu.Unlock()

	if b.delay > 0 {
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if b.err != nil {
		return nil, b.err
	}

	// Return a new response each time
	return &http.Response{
		StatusCode: b.response.StatusCode,
		Body:       io.NopCloser(bytes.NewBufferString("OK")),
		Header:     make(http.Header),
	}, nil
}

func (b *mockBackend) CallCount() int {
	b.callsMu.Lock()
	defer b.callsMu.Unlock()
	return b.calls
}

func TestHedger_Execute_NoBackends(t *testing.T) {
	h := NewHedger(nil)
	req := httptest.NewRequest("GET", "/test", nil)

	_, err := h.Execute(context.Background(), req, nil)
	if !errors.Is(err, ErrNoBackends) {
		t.Errorf("expected ErrNoBackends, got %v", err)
	}
}

func TestHedger_Execute_Disabled(t *testing.T) {
	h := NewHedger(&Policy{Enabled: false})
	req := httptest.NewRequest("GET", "/test", nil)
	backends := []Backend{newMockBackend("b1", 200, 0)}

	_, err := h.Execute(context.Background(), req, backends)
	if !errors.Is(err, ErrHedgingDisabled) {
		t.Errorf("expected ErrHedgingDisabled, got %v", err)
	}
}

func TestHedger_Execute_SingleBackend(t *testing.T) {
	h := NewHedger(nil)
	req := httptest.NewRequest("GET", "/test", nil)
	backend := newMockBackend("b1", 200, 0)
	backends := []Backend{backend}

	result, err := h.Execute(context.Background(), req, backends)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.BackendID != "b1" {
		t.Errorf("expected backend b1, got %s", result.BackendID)
	}
	if result.Response.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", result.Response.StatusCode)
	}
	result.Response.Body.Close()
}

func TestHedger_Execute_FirstWins(t *testing.T) {
	policy := &Policy{
		Enabled:               true,
		MaxConcurrentRequests: 2,
		HedgeDelay:            1 * time.Millisecond,
		MaxPendingRequests:    100,
		HedgingBudget:         1.0,
		AllowedMethods:        []string{"GET"},
	}
	h := NewHedger(policy)
	req := httptest.NewRequest("GET", "/test", nil)

	// First backend is slow, second is fast
	b1 := newMockBackend("slow", 200, 100*time.Millisecond)
	b2 := newMockBackend("fast", 200, 5*time.Millisecond)
	backends := []Backend{b1, b2}

	result, err := h.Execute(context.Background(), req, backends)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Fast backend should win
	if result.BackendID != "fast" {
		t.Errorf("expected fast backend to win, got %s", result.BackendID)
	}
	result.Response.Body.Close()

	// Both backends should have been called
	if b1.CallCount() < 1 || b2.CallCount() < 1 {
		t.Error("expected both backends to be called")
	}
}

func TestHedger_Execute_AllFailed(t *testing.T) {
	policy := &Policy{
		Enabled:               true,
		MaxConcurrentRequests: 2,
		HedgeDelay:            1 * time.Millisecond,
		MaxPendingRequests:    100,
		HedgingBudget:         1.0,
		AllowedMethods:        []string{"GET"},
	}
	h := NewHedger(policy)
	req := httptest.NewRequest("GET", "/test", nil)

	testErr := errors.New("backend failed")
	b1 := newFailingBackend("fail1", testErr, 0)
	b2 := newFailingBackend("fail2", testErr, 5*time.Millisecond)
	backends := []Backend{b1, b2}

	_, err := h.Execute(context.Background(), req, backends)
	if !errors.Is(err, ErrAllRequestsFailed) {
		t.Errorf("expected ErrAllRequestsFailed, got %v", err)
	}

	stats := h.Stats()
	if stats.AllFailed != 1 {
		t.Errorf("expected 1 all failed, got %d", stats.AllFailed)
	}
}

func TestHedger_Execute_ContextCancelled(t *testing.T) {
	h := NewHedger(nil)
	req := httptest.NewRequest("GET", "/test", nil)

	// Create a cancelled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	backend := newMockBackend("b1", 200, 100*time.Millisecond)
	backends := []Backend{backend}

	_, err := h.Execute(ctx, req, backends)
	if err == nil {
		t.Error("expected error for cancelled context")
	}
}

func TestHTTPBackend(t *testing.T) {
	// Create test server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer ts.Close()

	backend := NewHTTPBackend("test", "", nil)
	if backend.ID() != "test" {
		t.Errorf("expected ID 'test', got %s", backend.ID())
	}

	req, _ := http.NewRequest("GET", ts.URL, nil)
	resp, err := backend.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestFuncBackend(t *testing.T) {
	called := false
	fn := func(ctx context.Context, req *http.Request) (*http.Response, error) {
		called = true
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(bytes.NewBufferString("OK")),
		}, nil
	}

	backend := NewFuncBackend("func", fn)
	if backend.ID() != "func" {
		t.Errorf("expected ID 'func', got %s", backend.ID())
	}

	req := httptest.NewRequest("GET", "/test", nil)
	resp, err := backend.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()

	if !called {
		t.Error("expected function to be called")
	}
}

func TestIsSuccessfulResponse(t *testing.T) {
	tests := []struct {
		resp     *http.Response
		expected bool
	}{
		{nil, false},
		{&http.Response{StatusCode: 200}, true},
		{&http.Response{StatusCode: 201}, true},
		{&http.Response{StatusCode: 404}, true}, // Client errors are still "successful"
		{&http.Response{StatusCode: 500}, false},
		{&http.Response{StatusCode: 502}, false},
	}

	for _, tt := range tests {
		got := isSuccessfulResponse(tt.resp)
		if got != tt.expected {
			status := 0
			if tt.resp != nil {
				status = tt.resp.StatusCode
			}
			t.Errorf("isSuccessfulResponse(%d) = %v, want %v", status, got, tt.expected)
		}
	}
}

func TestMin(t *testing.T) {
	tests := []struct {
		a, b, expected int
	}{
		{1, 2, 1},
		{2, 1, 1},
		{5, 5, 5},
		{0, 10, 0},
	}

	for _, tt := range tests {
		got := min(tt.a, tt.b)
		if got != tt.expected {
			t.Errorf("min(%d, %d) = %d, want %d", tt.a, tt.b, got, tt.expected)
		}
	}
}

// BackendSelector implementation for testing
type staticSelector struct {
	backends []Backend
}

func (s *staticSelector) Select(req *http.Request) []Backend {
	return s.backends
}

func TestMiddleware(t *testing.T) {
	h := NewHedger(&Policy{
		Enabled:               true,
		MaxConcurrentRequests: 2,
		HedgeDelay:            1 * time.Millisecond,
		MaxPendingRequests:    100,
		HedgingBudget:         1.0,
		AllowedMethods:        []string{"GET"},
	})

	backend := newMockBackend("b1", 200, 0)
	selector := &staticSelector{backends: []Backend{backend}}

	middleware := NewMiddleware(h, selector)

	// Handler that would be called if hedging didn't work
	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})

	handler := middleware.Wrap(fallback)

	req := httptest.NewRequest("GET", "/test", nil)
	rr := httptest.NewRecorder()

	handler.ServeHTTP(rr, req)

	// Should get response from hedged backend (200), not fallback (418)
	if rr.Code != 200 {
		t.Errorf("expected 200, got %d", rr.Code)
	}
}

func TestMiddleware_FallsBackWhenNoBackends(t *testing.T) {
	h := NewHedger(nil)
	selector := &staticSelector{backends: nil}
	middleware := NewMiddleware(h, selector)

	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})

	handler := middleware.Wrap(fallback)

	req := httptest.NewRequest("GET", "/test", nil)
	rr := httptest.NewRecorder()

	handler.ServeHTTP(rr, req)

	// Should fall back to normal handler
	if rr.Code != http.StatusTeapot {
		t.Errorf("expected 418 (fallback), got %d", rr.Code)
	}
}

func TestMiddleware_FallsBackWhenCantHedge(t *testing.T) {
	h := NewHedger(&Policy{
		Enabled:        true,
		AllowedMethods: []string{"GET"},
	})

	backend := newMockBackend("b1", 200, 0)
	selector := &staticSelector{backends: []Backend{backend}}
	middleware := NewMiddleware(h, selector)

	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})

	handler := middleware.Wrap(fallback)

	// POST is not in allowed methods
	req := httptest.NewRequest("POST", "/test", nil)
	rr := httptest.NewRecorder()

	handler.ServeHTTP(rr, req)

	// Should fall back to normal handler
	if rr.Code != http.StatusTeapot {
		t.Errorf("expected 418 (fallback), got %d", rr.Code)
	}
}

func TestHedger_Stats_WinTracking(t *testing.T) {
	policy := &Policy{
		Enabled:               true,
		MaxConcurrentRequests: 2,
		HedgeDelay:            1 * time.Millisecond,
		MaxPendingRequests:    100,
		HedgingBudget:         1.0,
		AllowedMethods:        []string{"GET"},
	}
	h := NewHedger(policy)

	// Run multiple requests where hedge wins
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("GET", "/test", nil)
		b1 := newMockBackend("slow", 200, 50*time.Millisecond)
		b2 := newMockBackend("fast", 200, 2*time.Millisecond)

		result, err := h.Execute(context.Background(), req, []Backend{b1, b2})
		if err == nil && result != nil {
			result.Response.Body.Close()
		}
	}

	stats := h.Stats()
	if stats.TotalRequests != 5 {
		t.Errorf("expected 5 total requests, got %d", stats.TotalRequests)
	}

	// Most wins should be by hedge since slow is primary
	if stats.WonByHedge+stats.WonByPrimary != 5 {
		t.Errorf("expected 5 wins total, got %d", stats.WonByHedge+stats.WonByPrimary)
	}
}

// Benchmarks
func BenchmarkHedger_CanHedge(b *testing.B) {
	h := NewHedger(nil)
	req := httptest.NewRequest("GET", "/test", nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.CanHedge(req)
	}
}

func BenchmarkHedger_Execute_SingleBackend(b *testing.B) {
	h := NewHedger(nil)
	backend := newMockBackend("b1", 200, 0)
	backends := []Backend{backend}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("GET", "/test", nil)
		result, _ := h.Execute(context.Background(), req, backends)
		if result != nil && result.Response != nil {
			result.Response.Body.Close()
		}
	}
}
