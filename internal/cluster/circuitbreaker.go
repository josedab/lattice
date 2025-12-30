package cluster

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// CircuitState represents the circuit breaker state.
type CircuitState int32

const (
	// CircuitClosed allows requests to pass through.
	CircuitClosed CircuitState = iota
	// CircuitOpen blocks requests.
	CircuitOpen
	// CircuitHalfOpen allows limited requests for testing.
	CircuitHalfOpen
)

func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrCircuitOpen is returned when the circuit is open.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// CircuitBreaker implements the circuit breaker pattern.
type CircuitBreaker struct {
	state            int32 // atomic CircuitState
	failures         uint64
	successes        uint64
	consecutiveFails uint32
	lastFailure      time.Time
	lastStateChange  time.Time
	config           *CircuitBreakerConfig
	mu               sync.RWMutex

	// Callbacks
	onStateChange func(from, to CircuitState)
}

// CircuitBreakerConfig configures the circuit breaker.
type CircuitBreakerConfig struct {
	// Failure threshold to open circuit
	FailureThreshold uint32

	// Success threshold to close circuit from half-open
	SuccessThreshold uint32

	// Time to wait before transitioning from open to half-open
	Timeout time.Duration

	// Maximum concurrent requests in half-open state
	HalfOpenMaxRequests uint32

	// Time window for counting failures
	FailureWindow time.Duration
}

// DefaultCircuitBreakerConfig returns default configuration.
func DefaultCircuitBreakerConfig() *CircuitBreakerConfig {
	return &CircuitBreakerConfig{
		FailureThreshold:    5,
		SuccessThreshold:    3,
		Timeout:             30 * time.Second,
		HalfOpenMaxRequests: 3,
		FailureWindow:       60 * time.Second,
	}
}

// NewCircuitBreaker creates a new circuit breaker.
func NewCircuitBreaker(cfg *CircuitBreakerConfig) *CircuitBreaker {
	if cfg == nil {
		cfg = DefaultCircuitBreakerConfig()
	}

	return &CircuitBreaker{
		state:  int32(CircuitClosed),
		config: cfg,
	}
}

// State returns the current circuit state.
func (cb *CircuitBreaker) State() CircuitState {
	return CircuitState(atomic.LoadInt32(&cb.state))
}

// Allow checks if a request is allowed.
func (cb *CircuitBreaker) Allow() error {
	state := cb.State()

	switch state {
	case CircuitClosed:
		return nil

	case CircuitOpen:
		cb.mu.RLock()
		timeout := time.Since(cb.lastFailure) > cb.config.Timeout
		cb.mu.RUnlock()

		if timeout {
			cb.transitionTo(CircuitHalfOpen)
			return nil
		}
		return ErrCircuitOpen

	case CircuitHalfOpen:
		return nil
	}

	return nil
}

// RecordSuccess records a successful request.
func (cb *CircuitBreaker) RecordSuccess() {
	atomic.AddUint64(&cb.successes, 1)

	state := cb.State()
	if state == CircuitHalfOpen {
		cb.mu.Lock()
		cb.consecutiveFails = 0
		successes := atomic.LoadUint64(&cb.successes)
		if uint32(successes) >= cb.config.SuccessThreshold {
			cb.mu.Unlock()
			cb.transitionTo(CircuitClosed)
			return
		}
		cb.mu.Unlock()
	} else if state == CircuitClosed {
		cb.mu.Lock()
		cb.consecutiveFails = 0
		cb.mu.Unlock()
	}
}

// RecordFailure records a failed request.
func (cb *CircuitBreaker) RecordFailure() {
	atomic.AddUint64(&cb.failures, 1)

	cb.mu.Lock()
	cb.consecutiveFails++
	cb.lastFailure = time.Now()
	consecutiveFails := cb.consecutiveFails
	cb.mu.Unlock()

	state := cb.State()

	switch state {
	case CircuitClosed:
		if consecutiveFails >= cb.config.FailureThreshold {
			cb.transitionTo(CircuitOpen)
		}

	case CircuitHalfOpen:
		// Any failure in half-open immediately opens the circuit
		cb.transitionTo(CircuitOpen)
	}
}

// transitionTo transitions to a new state.
func (cb *CircuitBreaker) transitionTo(newState CircuitState) {
	oldState := CircuitState(atomic.SwapInt32(&cb.state, int32(newState)))

	if oldState != newState {
		cb.mu.Lock()
		cb.lastStateChange = time.Now()
		if newState == CircuitClosed {
			cb.consecutiveFails = 0
			atomic.StoreUint64(&cb.failures, 0)
			atomic.StoreUint64(&cb.successes, 0)
		} else if newState == CircuitHalfOpen {
			atomic.StoreUint64(&cb.successes, 0)
		}
		cb.mu.Unlock()

		if cb.onStateChange != nil {
			cb.onStateChange(oldState, newState)
		}
	}
}

// OnStateChange sets a callback for state changes.
func (cb *CircuitBreaker) OnStateChange(fn func(from, to CircuitState)) {
	cb.onStateChange = fn
}

// Stats returns circuit breaker statistics.
func (cb *CircuitBreaker) Stats() CircuitBreakerStats {
	cb.mu.RLock()
	defer cb.mu.RUnlock()

	return CircuitBreakerStats{
		State:            cb.State(),
		Failures:         atomic.LoadUint64(&cb.failures),
		Successes:        atomic.LoadUint64(&cb.successes),
		ConsecutiveFails: cb.consecutiveFails,
		LastFailure:      cb.lastFailure,
		LastStateChange:  cb.lastStateChange,
	}
}

// CircuitBreakerStats contains circuit breaker statistics.
type CircuitBreakerStats struct {
	State            CircuitState
	Failures         uint64
	Successes        uint64
	ConsecutiveFails uint32
	LastFailure      time.Time
	LastStateChange  time.Time
}

// Reset resets the circuit breaker to closed state.
func (cb *CircuitBreaker) Reset() {
	cb.transitionTo(CircuitClosed)
}

// CircuitBreakerManager manages circuit breakers per endpoint.
type CircuitBreakerManager struct {
	breakers sync.Map // endpoint addr -> *CircuitBreaker
	config   *CircuitBreakerConfig
}

// NewCircuitBreakerManager creates a new circuit breaker manager.
func NewCircuitBreakerManager(cfg *CircuitBreakerConfig) *CircuitBreakerManager {
	if cfg == nil {
		cfg = DefaultCircuitBreakerConfig()
	}

	return &CircuitBreakerManager{
		config: cfg,
	}
}

// GetBreaker gets or creates a circuit breaker for an endpoint.
func (m *CircuitBreakerManager) GetBreaker(addr string) *CircuitBreaker {
	if v, ok := m.breakers.Load(addr); ok {
		return v.(*CircuitBreaker)
	}

	cb := NewCircuitBreaker(m.config)
	actual, _ := m.breakers.LoadOrStore(addr, cb)
	return actual.(*CircuitBreaker)
}

// Allow checks if a request to an endpoint is allowed.
func (m *CircuitBreakerManager) Allow(addr string) error {
	return m.GetBreaker(addr).Allow()
}

// RecordSuccess records a successful request.
func (m *CircuitBreakerManager) RecordSuccess(addr string) {
	m.GetBreaker(addr).RecordSuccess()
}

// RecordFailure records a failed request.
func (m *CircuitBreakerManager) RecordFailure(addr string) {
	m.GetBreaker(addr).RecordFailure()
}

// Reset resets a circuit breaker.
func (m *CircuitBreakerManager) Reset(addr string) {
	if v, ok := m.breakers.Load(addr); ok {
		v.(*CircuitBreaker).Reset()
	}
}

// ResetAll resets all circuit breakers.
func (m *CircuitBreakerManager) ResetAll() {
	m.breakers.Range(func(key, value any) bool {
		value.(*CircuitBreaker).Reset()
		return true
	})
}

// SlidingWindowCircuitBreaker uses a sliding window for failure counting.
type SlidingWindowCircuitBreaker struct {
	state           int32
	window          *slidingWindow
	config          *CircuitBreakerConfig
	lastStateChange time.Time
	mu              sync.RWMutex
	onStateChange   func(from, to CircuitState)
}

type slidingWindow struct {
	buckets    []windowBucket
	bucketSize time.Duration
	numBuckets int
	mu         sync.Mutex
}

type windowBucket struct {
	successes uint32
	failures  uint32
	timestamp time.Time
}

// NewSlidingWindowCircuitBreaker creates a sliding window circuit breaker.
func NewSlidingWindowCircuitBreaker(cfg *CircuitBreakerConfig) *SlidingWindowCircuitBreaker {
	if cfg == nil {
		cfg = DefaultCircuitBreakerConfig()
	}

	numBuckets := 10
	bucketSize := cfg.FailureWindow / time.Duration(numBuckets)

	sw := &slidingWindow{
		buckets:    make([]windowBucket, numBuckets),
		bucketSize: bucketSize,
		numBuckets: numBuckets,
	}

	return &SlidingWindowCircuitBreaker{
		state:  int32(CircuitClosed),
		window: sw,
		config: cfg,
	}
}

// State returns the current state.
func (cb *SlidingWindowCircuitBreaker) State() CircuitState {
	return CircuitState(atomic.LoadInt32(&cb.state))
}

// Allow checks if a request is allowed.
func (cb *SlidingWindowCircuitBreaker) Allow() error {
	state := cb.State()

	if state == CircuitOpen {
		cb.mu.RLock()
		elapsed := time.Since(cb.lastStateChange)
		cb.mu.RUnlock()

		if elapsed > cb.config.Timeout {
			cb.transitionTo(CircuitHalfOpen)
			return nil
		}
		return ErrCircuitOpen
	}

	return nil
}

// RecordSuccess records a success.
func (cb *SlidingWindowCircuitBreaker) RecordSuccess() {
	cb.window.recordSuccess()

	if cb.State() == CircuitHalfOpen {
		total, failures := cb.window.stats()
		successRate := float64(total-failures) / float64(total)
		if successRate >= 0.5 && total >= 10 {
			cb.transitionTo(CircuitClosed)
		}
	}
}

// RecordFailure records a failure.
func (cb *SlidingWindowCircuitBreaker) RecordFailure() {
	cb.window.recordFailure()

	state := cb.State()
	_, failures := cb.window.stats()

	if state == CircuitClosed && failures >= uint32(cb.config.FailureThreshold) {
		cb.transitionTo(CircuitOpen)
	} else if state == CircuitHalfOpen {
		cb.transitionTo(CircuitOpen)
	}
}

func (cb *SlidingWindowCircuitBreaker) transitionTo(newState CircuitState) {
	oldState := CircuitState(atomic.SwapInt32(&cb.state, int32(newState)))

	if oldState != newState {
		cb.mu.Lock()
		cb.lastStateChange = time.Now()
		cb.mu.Unlock()

		if cb.onStateChange != nil {
			cb.onStateChange(oldState, newState)
		}
	}
}

func (sw *slidingWindow) currentBucket() int {
	return int(time.Now().UnixNano()/int64(sw.bucketSize)) % sw.numBuckets
}

func (sw *slidingWindow) recordSuccess() {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	idx := sw.currentBucket()
	now := time.Now()

	if time.Since(sw.buckets[idx].timestamp) > sw.bucketSize {
		sw.buckets[idx] = windowBucket{timestamp: now}
	}
	sw.buckets[idx].successes++
}

func (sw *slidingWindow) recordFailure() {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	idx := sw.currentBucket()
	now := time.Now()

	if time.Since(sw.buckets[idx].timestamp) > sw.bucketSize {
		sw.buckets[idx] = windowBucket{timestamp: now}
	}
	sw.buckets[idx].failures++
}

func (sw *slidingWindow) stats() (total, failures uint32) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	windowStart := now.Add(-sw.bucketSize * time.Duration(sw.numBuckets))

	for _, b := range sw.buckets {
		if b.timestamp.After(windowStart) {
			total += b.successes + b.failures
			failures += b.failures
		}
	}

	return
}
