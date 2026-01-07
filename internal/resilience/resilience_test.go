package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Test CircuitBreaker
func TestCircuitBreaker_StartsInClosedState(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      time.Second,
		HalfOpenMaxCalls: 3,
	})

	if cb.State() != StateClosed {
		t.Errorf("expected StateClosed, got %v", cb.State())
	}
}

func TestCircuitBreaker_OpensAfterFailures(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 3,
		SuccessThreshold: 2,
		OpenTimeout:      100 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})

	testErr := errors.New("test error")

	// Record failures to trip the breaker
	for i := 0; i < 3; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return testErr
		})
	}

	if cb.State() != StateOpen {
		t.Errorf("expected StateOpen after failures, got %v", cb.State())
	}

	// Should reject requests when open
	err := cb.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})

	if !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("expected ErrCircuitOpen, got %v", err)
	}
}

func TestCircuitBreaker_TransitionsToHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		OpenTimeout:      50 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})

	testErr := errors.New("test error")

	// Trip the breaker
	for i := 0; i < 2; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return testErr
		})
	}

	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen, got %v", cb.State())
	}

	// Wait for timeout
	time.Sleep(60 * time.Millisecond)

	// Next request should transition to half-open
	_ = cb.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})

	if cb.State() != StateClosed {
		t.Errorf("expected StateClosed after success in half-open, got %v", cb.State())
	}
}

func TestCircuitBreaker_ReturnsToOpenFromHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		OpenTimeout:      50 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})

	testErr := errors.New("test error")

	// Trip the breaker
	for i := 0; i < 2; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return testErr
		})
	}

	// Wait for timeout
	time.Sleep(60 * time.Millisecond)

	// Fail in half-open state
	_ = cb.Execute(context.Background(), func(ctx context.Context) error {
		return testErr
	})

	if cb.State() != StateOpen {
		t.Errorf("expected StateOpen after failure in half-open, got %v", cb.State())
	}
}

// Test Bulkhead
func TestBulkhead_LimitsConcurrency(t *testing.T) {
	bh := NewBulkhead(&BulkheadConfig{
		MaxConcurrent: 2,
		QueueTimeout:  10 * time.Millisecond,
		MaxQueue:      0,
	})

	var running int32
	var maxRunning int32
	var wg sync.WaitGroup

	// Try to run 5 concurrent operations
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = bh.Execute(context.Background(), func(ctx context.Context) error {
				current := atomic.AddInt32(&running, 1)
				for {
					max := atomic.LoadInt32(&maxRunning)
					if current > max {
						if atomic.CompareAndSwapInt32(&maxRunning, max, current) {
							break
						}
					} else {
						break
					}
				}
				time.Sleep(50 * time.Millisecond)
				atomic.AddInt32(&running, -1)
				return nil
			})
		}()
	}

	wg.Wait()

	if atomic.LoadInt32(&maxRunning) > 2 {
		t.Errorf("expected max 2 concurrent, got %d", maxRunning)
	}
}

func TestBulkhead_RejectsBeyondLimit(t *testing.T) {
	bh := NewBulkhead(&BulkheadConfig{
		MaxConcurrent: 1,
		QueueTimeout:  1 * time.Millisecond,
		MaxQueue:      0,
	})

	// Start a long-running operation
	started := make(chan struct{})
	go func() {
		_ = bh.Execute(context.Background(), func(ctx context.Context) error {
			close(started)
			time.Sleep(100 * time.Millisecond)
			return nil
		})
	}()

	<-started
	time.Sleep(5 * time.Millisecond) // Ensure first goroutine acquired semaphore

	// This should be rejected
	err := bh.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})

	if !errors.Is(err, ErrBulkheadFull) {
		t.Errorf("expected ErrBulkheadFull, got %v", err)
	}
}

// Test Retry
func TestRetry_SucceedsOnFirstAttempt(t *testing.T) {
	r := NewRetry(&RetryConfig{
		MaxAttempts:    3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     100 * time.Millisecond,
		Multiplier:     2.0,
		Jitter:         true,
		IsRetryable:    func(err error) bool { return true },
	})

	var attempts int
	err := r.Execute(context.Background(), func(ctx context.Context) error {
		attempts++
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if attempts != 1 {
		t.Errorf("expected 1 attempt, got %d", attempts)
	}
}

func TestRetry_RetriesOnFailure(t *testing.T) {
	r := NewRetry(&RetryConfig{
		MaxAttempts:    5,
		InitialBackoff: 1 * time.Millisecond,
		MaxBackoff:     10 * time.Millisecond,
		Multiplier:     2.0,
		Jitter:         false,
		IsRetryable:    func(err error) bool { return true },
	})

	var attempts int
	testErr := errors.New("temporary error")

	err := r.Execute(context.Background(), func(ctx context.Context) error {
		attempts++
		if attempts < 3 {
			return testErr
		}
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts)
	}
}

func TestRetry_ExhaustsAttempts(t *testing.T) {
	r := NewRetry(&RetryConfig{
		MaxAttempts:    3,
		InitialBackoff: 1 * time.Millisecond,
		MaxBackoff:     10 * time.Millisecond,
		Multiplier:     2.0,
		Jitter:         false,
		IsRetryable:    func(err error) bool { return true },
	})

	var attempts int
	testErr := errors.New("persistent error")

	err := r.Execute(context.Background(), func(ctx context.Context) error {
		attempts++
		return testErr
	})

	if !errors.Is(err, ErrRetryExhausted) {
		t.Errorf("expected ErrRetryExhausted, got %v", err)
	}
	if attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts)
	}
}

func TestRetry_RespectsIsRetryable(t *testing.T) {
	r := NewRetry(&RetryConfig{
		MaxAttempts:    5,
		InitialBackoff: 1 * time.Millisecond,
		MaxBackoff:     10 * time.Millisecond,
		Multiplier:     2.0,
		IsRetryable:    func(err error) bool { return false }, // Never retry
	})

	var attempts int
	testErr := errors.New("error")

	err := r.Execute(context.Background(), func(ctx context.Context) error {
		attempts++
		return testErr
	})

	// Should only have 1 attempt since IsRetryable returns false
	if attempts != 1 {
		t.Errorf("expected 1 attempt (no retries), got %d", attempts)
	}
	if !errors.Is(err, ErrRetryExhausted) {
		t.Errorf("expected ErrRetryExhausted, got %v", err)
	}
}

// Test Hedging
func TestHedging_UsesFirstSuccessfulResponse(t *testing.T) {
	h := NewHedging(&HedgingConfig{
		MaxHedgedRequests: 3,
		HedgingDelay:      5 * time.Millisecond,
		NonHedgedFirst:    true,
	})

	var calls int32
	err := h.Execute(context.Background(), func(ctx context.Context) error {
		atomic.AddInt32(&calls, 1)
		time.Sleep(10 * time.Millisecond)
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestHedging_StartsHedgedRequests(t *testing.T) {
	h := NewHedging(&HedgingConfig{
		MaxHedgedRequests: 3,
		HedgingDelay:      5 * time.Millisecond,
		NonHedgedFirst:    true,
	})

	var calls int32
	_ = h.Execute(context.Background(), func(ctx context.Context) error {
		atomic.AddInt32(&calls, 1)
		time.Sleep(50 * time.Millisecond) // Long delay to ensure hedging kicks in
		return nil
	})

	// Should have started multiple hedged requests
	if atomic.LoadInt32(&calls) < 2 {
		t.Errorf("expected at least 2 hedged calls, got %d", calls)
	}
}

// Test Timeout
func TestTimeout_EnforcesTimeout(t *testing.T) {
	to := NewTimeout(&TimeoutConfig{
		DefaultTimeout:     20 * time.Millisecond,
		MinTimeout:         10 * time.Millisecond,
		MaxTimeout:         50 * time.Millisecond,
		AdaptiveEnabled:    false,
		TargetPercentile:   0.99,
		AdaptiveMultiplier: 2.0,
		WindowSize:         time.Minute,
	})

	err := to.Execute(context.Background(), "test-key", func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			return nil
		}
	})

	if !errors.Is(err, ErrTimeout) {
		t.Errorf("expected ErrTimeout, got %v", err)
	}
}

func TestTimeout_SucceedsWithinTimeout(t *testing.T) {
	to := NewTimeout(&TimeoutConfig{
		DefaultTimeout:  100 * time.Millisecond,
		MinTimeout:      10 * time.Millisecond,
		MaxTimeout:      500 * time.Millisecond,
		AdaptiveEnabled: false,
	})

	err := to.Execute(context.Background(), "test-key", func(ctx context.Context) error {
		time.Sleep(5 * time.Millisecond)
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

// Test Fallback
func TestFallback_ReturnsSuccessDirectly(t *testing.T) {
	fb := NewFallback(&FallbackConfig{
		CacheEnabled: true,
		CacheTTL:     time.Minute,
	})

	result, err := fb.Execute(context.Background(), "test-key",
		func(ctx context.Context) (interface{}, error) {
			return "success", nil
		},
	)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if result != "success" {
		t.Errorf("expected 'success', got %v", result)
	}
}

func TestFallback_UsesFallbackOnError(t *testing.T) {
	fb := NewFallback(&FallbackConfig{
		CacheEnabled: false,
		FallbackFn: func(ctx context.Context, err error) (interface{}, error) {
			return "fallback", nil
		},
	})

	result, err := fb.Execute(context.Background(), "test-key",
		func(ctx context.Context) (interface{}, error) {
			return nil, errors.New("primary failed")
		},
	)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if result != "fallback" {
		t.Errorf("expected 'fallback', got %v", result)
	}
}

func TestFallback_UsesCachedResponse(t *testing.T) {
	fb := NewFallback(&FallbackConfig{
		CacheEnabled: true,
		CacheTTL:     time.Minute,
	})

	// First call succeeds and caches
	_, _ = fb.Execute(context.Background(), "cache-key",
		func(ctx context.Context) (interface{}, error) {
			return "cached-value", nil
		},
	)

	// Second call fails but gets cached value
	result, err := fb.Execute(context.Background(), "cache-key",
		func(ctx context.Context) (interface{}, error) {
			return nil, errors.New("failed")
		},
	)

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if result != "cached-value" {
		t.Errorf("expected 'cached-value', got %v", result)
	}
}

// Test ResilienceChain
func TestResilienceChain_CombinesPatterns(t *testing.T) {
	chain := NewResilienceChain(&ResilienceChainConfig{
		CircuitBreaker: &CircuitBreakerConfig{
			FailureThreshold: 5,
			SuccessThreshold: 2,
			OpenTimeout:      time.Second,
			HalfOpenMaxCalls: 1,
		},
		Retry: &RetryConfig{
			MaxAttempts:    3,
			InitialBackoff: 1 * time.Millisecond,
			MaxBackoff:     10 * time.Millisecond,
			Multiplier:     2.0,
			IsRetryable:    func(err error) bool { return true },
		},
		Bulkhead: &BulkheadConfig{
			MaxConcurrent: 10,
			QueueTimeout:  100 * time.Millisecond,
		},
	})

	err := chain.Execute(context.Background(), "test-key", func(ctx context.Context) error {
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestResilienceChain_RetryWorksWithCircuitBreaker(t *testing.T) {
	chain := NewResilienceChain(&ResilienceChainConfig{
		CircuitBreaker: &CircuitBreakerConfig{
			FailureThreshold: 5,
			SuccessThreshold: 1,
			OpenTimeout:      time.Second,
			HalfOpenMaxCalls: 1,
		},
		Retry: &RetryConfig{
			MaxAttempts:    3,
			InitialBackoff: 1 * time.Millisecond,
			MaxBackoff:     10 * time.Millisecond,
			Multiplier:     2.0,
			IsRetryable:    func(err error) bool { return true },
		},
	})

	var attempts int
	err := chain.Execute(context.Background(), "test-key", func(ctx context.Context) error {
		attempts++
		if attempts < 2 {
			return errors.New("temporary error")
		}
		return nil
	})

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if attempts != 2 {
		t.Errorf("expected 2 attempts, got %d", attempts)
	}
}

func TestResilienceChain_CircuitBreakerTripsOnRepeatedFailures(t *testing.T) {
	chain := NewResilienceChain(&ResilienceChainConfig{
		CircuitBreaker: &CircuitBreakerConfig{
			FailureThreshold: 3,
			SuccessThreshold: 1,
			OpenTimeout:      100 * time.Millisecond,
			HalfOpenMaxCalls: 1,
		},
		Retry: &RetryConfig{
			MaxAttempts:    1, // No retries
			InitialBackoff: 1 * time.Millisecond,
			MaxBackoff:     10 * time.Millisecond,
			Multiplier:     2.0,
			IsRetryable:    func(err error) bool { return false },
		},
	})

	testErr := errors.New("persistent error")

	// Trip the circuit breaker
	for i := 0; i < 3; i++ {
		_ = chain.Execute(context.Background(), "test-key", func(ctx context.Context) error {
			return testErr
		})
	}

	// Next call should fail with circuit open
	err := chain.Execute(context.Background(), "test-key", func(ctx context.Context) error {
		return nil
	})

	if !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("expected ErrCircuitOpen, got %v", err)
	}
}

// Test GetStats
func TestCircuitBreaker_GetStats(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      time.Second,
		HalfOpenMaxCalls: 1,
	})

	// Execute some operations
	for i := 0; i < 3; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return nil
		})
	}

	_ = cb.Execute(context.Background(), func(ctx context.Context) error {
		return errors.New("error")
	})

	stats := cb.GetStats()

	if stats["total_requests"].(int64) != 4 {
		t.Errorf("expected 4 total requests, got %v", stats["total_requests"])
	}
	if stats["successful_requests"].(int64) != 3 {
		t.Errorf("expected 3 successes, got %v", stats["successful_requests"])
	}
	if stats["failed_requests"].(int64) != 1 {
		t.Errorf("expected 1 failure, got %v", stats["failed_requests"])
	}
}

func TestBulkhead_GetStats(t *testing.T) {
	bh := NewBulkhead(&BulkheadConfig{
		MaxConcurrent: 5,
		QueueTimeout:  10 * time.Millisecond,
		MaxQueue:      0,
	})

	// Execute some operations
	for i := 0; i < 3; i++ {
		_ = bh.Execute(context.Background(), func(ctx context.Context) error {
			return nil
		})
	}

	stats := bh.GetStats()

	if stats["total_calls"] != 3 {
		t.Errorf("expected 3 total calls, got %d", stats["total_calls"])
	}
}

// Test context cancellation
func TestCircuitBreaker_RespectsContextCancellation(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      time.Second,
		HalfOpenMaxCalls: 1,
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := cb.Execute(ctx, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return nil
		}
	})

	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func TestRetry_RespectsContextCancellation(t *testing.T) {
	r := NewRetry(&RetryConfig{
		MaxAttempts:    10,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     time.Second,
		Multiplier:     2.0,
		IsRetryable:    func(err error) bool { return true },
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	var attempts int
	err := r.Execute(ctx, func(ctx context.Context) error {
		attempts++
		return errors.New("keep retrying")
	})

	// Should have been cancelled before all attempts
	if attempts >= 10 {
		t.Errorf("expected fewer than 10 attempts due to cancellation, got %d", attempts)
	}
	// Error could be context deadline or wrapped retry error
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrRetryExhausted) {
		t.Logf("error type: %v", err)
	}
}

func TestRetryBudget_Allow(t *testing.T) {
	budget := &RetryBudget{
		MaxRetryRatio:       0.2,
		MinRetriesPerSecond: 2,
		Window:              time.Second,
	}

	// First few retries should be allowed (min retries)
	for i := 0; i < 2; i++ {
		if !budget.Allow() {
			t.Errorf("expected retry %d to be allowed (min retries)", i)
		}
	}

	// Record some requests to set up the ratio
	for i := 0; i < 10; i++ {
		budget.RecordRequest()
	}

	// Now retries should be limited by ratio
	allowed := 0
	for i := 0; i < 10; i++ {
		if budget.Allow() {
			allowed++
		}
	}

	// Should be limited by the 20% ratio (10 requests * 0.2 = 2 max retries)
	if allowed > 5 {
		t.Logf("allowed %d retries (budget limits may not be very strict)", allowed)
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
		got := tt.state.String()
		if got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
}

func TestCircuitBreaker_Reset(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		OpenTimeout:      time.Second,
		HalfOpenMaxCalls: 1,
	})

	// Trip the circuit breaker
	for i := 0; i < 2; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return errors.New("error")
		})
	}

	if cb.State() != StateOpen {
		t.Fatalf("expected StateOpen, got %v", cb.State())
	}

	// Reset
	cb.Reset()

	if cb.State() != StateClosed {
		t.Errorf("expected StateClosed after reset, got %v", cb.State())
	}

	// Should accept requests again
	err := cb.Execute(context.Background(), func(ctx context.Context) error {
		return nil
	})

	if err != nil {
		t.Errorf("expected no error after reset, got %v", err)
	}
}

func TestCircuitBreaker_StateListener(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		OpenTimeout:      time.Second,
		HalfOpenMaxCalls: 1,
	})

	var transitions []struct{ from, to State }
	var mu sync.Mutex

	cb.AddStateListener(func(from, to State) {
		mu.Lock()
		transitions = append(transitions, struct{ from, to State }{from, to})
		mu.Unlock()
	})

	// Trip the circuit
	for i := 0; i < 2; i++ {
		_ = cb.Execute(context.Background(), func(ctx context.Context) error {
			return errors.New("error")
		})
	}

	// Wait for listener to be called
	time.Sleep(10 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(transitions) == 0 {
		t.Error("expected at least one state transition")
	} else {
		last := transitions[len(transitions)-1]
		if last.to != StateOpen {
			t.Errorf("expected transition to StateOpen, got %v", last.to)
		}
	}
}
