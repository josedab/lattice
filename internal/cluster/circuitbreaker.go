package cluster

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/resilience"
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
// This is the same error as resilience.ErrCircuitOpen.
var ErrCircuitOpen = resilience.ErrCircuitOpen

// toResilienceState converts a cluster CircuitState to resilience.State.
func toResilienceState(s CircuitState) resilience.State {
	switch s {
	case CircuitClosed:
		return resilience.StateClosed
	case CircuitOpen:
		return resilience.StateOpen
	case CircuitHalfOpen:
		return resilience.StateHalfOpen
	default:
		return resilience.StateClosed
	}
}

// fromResilienceState converts a resilience.State to cluster CircuitState.
func fromResilienceState(s resilience.State) CircuitState {
	switch s {
	case resilience.StateClosed:
		return CircuitClosed
	case resilience.StateOpen:
		return CircuitOpen
	case resilience.StateHalfOpen:
		return CircuitHalfOpen
	default:
		return CircuitClosed
	}
}

// CircuitBreaker implements the circuit breaker pattern by delegating
// to the resilience.CircuitBreaker implementation.
type CircuitBreaker struct {
	inner  *resilience.CircuitBreaker
	config *CircuitBreakerConfig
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

// toResilienceConfig converts cluster config to resilience config.
func (cfg *CircuitBreakerConfig) toResilienceConfig() *resilience.CircuitBreakerConfig {
	return &resilience.CircuitBreakerConfig{
		Name:                 "cluster",
		FailureThreshold:     int(cfg.FailureThreshold),
		SuccessThreshold:     int(cfg.SuccessThreshold),
		OpenTimeout:          cfg.Timeout,
		HalfOpenMaxCalls:     int(cfg.HalfOpenMaxRequests),
		WindowSize:           cfg.FailureWindow,
		FailureRateThreshold: 1.0, // Only trip on consecutive failure threshold
		MinimumRequests:      int(cfg.FailureThreshold),
	}
}

// NewCircuitBreaker creates a new circuit breaker.
func NewCircuitBreaker(cfg *CircuitBreakerConfig) *CircuitBreaker {
	if cfg == nil {
		cfg = DefaultCircuitBreakerConfig()
	}

	return &CircuitBreaker{
		inner:  resilience.NewCircuitBreaker(cfg.toResilienceConfig()),
		config: cfg,
	}
}

// State returns the current circuit state.
func (cb *CircuitBreaker) State() CircuitState {
	return fromResilienceState(cb.inner.GetState())
}

// Allow checks if a request is allowed.
func (cb *CircuitBreaker) Allow() error {
	return cb.inner.Allow()
}

// RecordSuccess records a successful request.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.inner.RecordSuccess()
}

// RecordFailure records a failed request.
func (cb *CircuitBreaker) RecordFailure() {
	cb.inner.RecordFailure()
}

// OnStateChange sets a callback for state changes.
func (cb *CircuitBreaker) OnStateChange(fn func(from, to CircuitState)) {
	cb.inner.AddStateListener(func(from, to resilience.State) {
		fn(fromResilienceState(from), fromResilienceState(to))
	})
}

// Stats returns circuit breaker statistics.
func (cb *CircuitBreaker) Stats() CircuitBreakerStats {
	statsMap := cb.inner.GetStats()

	var failures, successes uint64
	var consecutiveFails uint32

	if v, ok := statsMap["failed_requests"].(int64); ok {
		failures = uint64(v)
	}
	if v, ok := statsMap["successful_requests"].(int64); ok {
		successes = uint64(v)
	}
	if v, ok := statsMap["consecutive_failures"].(int64); ok {
		consecutiveFails = uint32(v)
	}

	return CircuitBreakerStats{
		State:            cb.State(),
		Failures:         failures,
		Successes:        successes,
		ConsecutiveFails: consecutiveFails,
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
	cb.inner.Reset()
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
// SlidingWindowCircuitBreaker uses sliding window for failure tracking.
type SlidingWindowCircuitBreaker struct {
	state            int32
	halfOpenRequests int32
	window           *slidingWindow
	config           *CircuitBreakerConfig
	lastStateChange  time.Time
	mu               sync.RWMutex
	onStateChange    func(from, to CircuitState)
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
			// Fall through to half-open check below
		} else {
			return ErrCircuitOpen
		}
	}

	// Enforce half-open concurrency limit
	if cb.State() == CircuitHalfOpen && cb.config.HalfOpenMaxRequests > 0 {
		current := atomic.AddInt32(&cb.halfOpenRequests, 1)
		if current > int32(cb.config.HalfOpenMaxRequests) {
			atomic.AddInt32(&cb.halfOpenRequests, -1)
			return ErrCircuitOpen
		}
	}

	return nil
}

// RecordSuccess records a success.
func (cb *SlidingWindowCircuitBreaker) RecordSuccess() {
	cb.window.recordSuccess()

	state := cb.State()
	if state == CircuitHalfOpen {
		atomic.AddInt32(&cb.halfOpenRequests, -1)
		total, failures := cb.window.stats()
		if total == 0 {
			return
		}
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
		atomic.AddInt32(&cb.halfOpenRequests, -1)
		cb.transitionTo(CircuitOpen)
	}
}

func (cb *SlidingWindowCircuitBreaker) transitionTo(newState CircuitState) {
	oldState := CircuitState(atomic.SwapInt32(&cb.state, int32(newState)))

	if oldState != newState {
		// Reset half-open request counter on any state transition
		atomic.StoreInt32(&cb.halfOpenRequests, 0)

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
