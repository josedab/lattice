package cluster

import (
	"sync"
	"testing"
	"time"
)

func TestCircuitBreaker_ClosedState(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 3,
		Timeout:          100 * time.Millisecond,
	})

	// Initial state should be closed
	if cb.State() != CircuitClosed {
		t.Errorf("expected closed state, got %s", cb.State())
	}

	// Requests should be allowed
	err := cb.Allow()
	if err != nil {
		t.Errorf("request should be allowed: %v", err)
	}

	// Record some successes
	for i := 0; i < 10; i++ {
		cb.RecordSuccess()
	}

	// Should still be closed
	if cb.State() != CircuitClosed {
		t.Errorf("expected closed state, got %s", cb.State())
	}
}

func TestCircuitBreaker_OpensOnFailures(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 3,
		SuccessThreshold: 2,
		Timeout:          100 * time.Millisecond,
	})

	// Record failures to trigger opening
	for i := 0; i < 3; i++ {
		cb.RecordFailure()
	}

	// Should be open now
	if cb.State() != CircuitOpen {
		t.Errorf("expected open state, got %s", cb.State())
	}

	// Requests should be rejected
	err := cb.Allow()
	if err != ErrCircuitOpen {
		t.Errorf("expected ErrCircuitOpen, got %v", err)
	}
}

func TestCircuitBreaker_TransitionsToHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          50 * time.Millisecond,
	})

	// Open the circuit
	cb.RecordFailure()
	cb.RecordFailure()

	if cb.State() != CircuitOpen {
		t.Errorf("expected open state, got %s", cb.State())
	}

	// Wait for timeout
	time.Sleep(60 * time.Millisecond)

	// Should allow a request and transition to half-open
	err := cb.Allow()
	if err != nil {
		t.Errorf("request should be allowed after timeout: %v", err)
	}

	if cb.State() != CircuitHalfOpen {
		t.Errorf("expected half-open state, got %s", cb.State())
	}
}

func TestCircuitBreaker_ClosesFromHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          50 * time.Millisecond,
	})

	// Open the circuit
	cb.RecordFailure()
	cb.RecordFailure()

	// Wait and transition to half-open
	time.Sleep(60 * time.Millisecond)
	cb.Allow()

	// Record successes to close
	cb.RecordSuccess()
	cb.RecordSuccess()

	if cb.State() != CircuitClosed {
		t.Errorf("expected closed state, got %s", cb.State())
	}
}

func TestCircuitBreaker_ReopensFromHalfOpen(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          50 * time.Millisecond,
	})

	// Open the circuit
	cb.RecordFailure()
	cb.RecordFailure()

	// Wait and transition to half-open
	time.Sleep(60 * time.Millisecond)
	cb.Allow()

	if cb.State() != CircuitHalfOpen {
		t.Errorf("expected half-open state, got %s", cb.State())
	}

	// Any failure should reopen
	cb.RecordFailure()

	if cb.State() != CircuitOpen {
		t.Errorf("expected open state after failure in half-open, got %s", cb.State())
	}
}

func TestCircuitBreaker_StateChangeCallback(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
	})

	var mu sync.Mutex
	var transitions []struct {
		from, to CircuitState
	}

	cb.OnStateChange(func(from, to CircuitState) {
		mu.Lock()
		transitions = append(transitions, struct{ from, to CircuitState }{from, to})
		mu.Unlock()
	})

	// Trigger state changes
	cb.RecordFailure()
	cb.RecordFailure() // Opens
	// State listeners fire asynchronously; allow time for propagation
	time.Sleep(20 * time.Millisecond)

	time.Sleep(60 * time.Millisecond)
	cb.Allow() // Half-open
	time.Sleep(20 * time.Millisecond)

	cb.RecordSuccess() // Closes
	time.Sleep(20 * time.Millisecond)

	expected := []struct {
		from, to CircuitState
	}{
		{CircuitClosed, CircuitOpen},
		{CircuitOpen, CircuitHalfOpen},
		{CircuitHalfOpen, CircuitClosed},
	}

	mu.Lock()
	defer mu.Unlock()

	if len(transitions) != len(expected) {
		t.Fatalf("expected %d transitions, got %d", len(expected), len(transitions))
	}

	for i, trans := range transitions {
		if trans.from != expected[i].from || trans.to != expected[i].to {
			t.Errorf("transition %d: expected %s->%s, got %s->%s",
				i, expected[i].from, expected[i].to, trans.from, trans.to)
		}
	}
}

func TestCircuitBreaker_Reset(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 2,
		Timeout:          100 * time.Millisecond,
	})

	// Open the circuit
	cb.RecordFailure()
	cb.RecordFailure()

	if cb.State() != CircuitOpen {
		t.Errorf("expected open state, got %s", cb.State())
	}

	// Reset should close immediately
	cb.Reset()

	if cb.State() != CircuitClosed {
		t.Errorf("expected closed state after reset, got %s", cb.State())
	}

	// Should allow requests
	err := cb.Allow()
	if err != nil {
		t.Errorf("request should be allowed after reset: %v", err)
	}
}

func TestCircuitBreakerManager(t *testing.T) {
	mgr := NewCircuitBreakerManager(&CircuitBreakerConfig{
		FailureThreshold: 3,
		Timeout:          100 * time.Millisecond,
	})

	addr1 := "127.0.0.1:8001"
	addr2 := "127.0.0.1:8002"

	// Each address should have its own breaker
	if err := mgr.Allow(addr1); err != nil {
		t.Errorf("addr1 should be allowed: %v", err)
	}

	if err := mgr.Allow(addr2); err != nil {
		t.Errorf("addr2 should be allowed: %v", err)
	}

	// Break addr1
	mgr.RecordFailure(addr1)
	mgr.RecordFailure(addr1)
	mgr.RecordFailure(addr1)

	// addr1 should be blocked
	if err := mgr.Allow(addr1); err != ErrCircuitOpen {
		t.Errorf("addr1 should be blocked: %v", err)
	}

	// addr2 should still be allowed
	if err := mgr.Allow(addr2); err != nil {
		t.Errorf("addr2 should still be allowed: %v", err)
	}

	// Reset all
	mgr.ResetAll()

	// Both should be allowed
	if err := mgr.Allow(addr1); err != nil {
		t.Errorf("addr1 should be allowed after reset: %v", err)
	}
}

func TestCircuitBreaker_Stats(t *testing.T) {
	cb := NewCircuitBreaker(&CircuitBreakerConfig{
		FailureThreshold: 5,
		Timeout:          100 * time.Millisecond,
	})

	cb.RecordSuccess()
	cb.RecordSuccess()
	cb.RecordFailure()

	stats := cb.Stats()

	if stats.State != CircuitClosed {
		t.Errorf("expected closed state, got %s", stats.State)
	}

	if stats.Successes != 2 {
		t.Errorf("expected 2 successes, got %d", stats.Successes)
	}

	if stats.Failures != 1 {
		t.Errorf("expected 1 failure, got %d", stats.Failures)
	}

	if stats.ConsecutiveFails != 1 {
		t.Errorf("expected 1 consecutive fail, got %d", stats.ConsecutiveFails)
	}
}
