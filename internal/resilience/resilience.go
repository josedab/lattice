package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// State represents circuit breaker state.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Common errors
var (
	ErrCircuitOpen    = errors.New("circuit breaker is open")
	ErrBulkheadFull   = errors.New("bulkhead is full")
	ErrTimeout        = errors.New("request timeout")
	ErrRetryExhausted = errors.New("retry attempts exhausted")
	ErrHedgingTimeout = errors.New("all hedged requests failed")
)

// CircuitBreaker implements the circuit breaker pattern.
type CircuitBreaker struct {
	config          *CircuitBreakerConfig
	state           atomic.Int32
	failures        atomic.Int64
	successes       atomic.Int64
	lastFailure     atomic.Int64
	lastStateChange atomic.Int64
	halfOpenCalls   atomic.Int32
	stats           *CircuitBreakerStats
	mu              sync.RWMutex
	stateListeners  []func(from, to State)
}

// CircuitBreakerConfig configures the circuit breaker.
type CircuitBreakerConfig struct {
	// Name for identification
	Name string

	// Failure threshold to trip the circuit
	FailureThreshold int

	// Success threshold to close the circuit from half-open
	SuccessThreshold int

	// Time to wait before transitioning from open to half-open
	OpenTimeout time.Duration

	// Maximum concurrent calls in half-open state
	HalfOpenMaxCalls int

	// Failure rate threshold (0.0-1.0) to trip
	FailureRateThreshold float64

	// Minimum requests before evaluating failure rate
	MinimumRequests int

	// Window size for sliding window
	WindowSize time.Duration

	// Predicate to determine if an error should count as failure
	IsFailure func(error) bool
}

// DefaultCircuitBreakerConfig returns sensible defaults.
func DefaultCircuitBreakerConfig() *CircuitBreakerConfig {
	return &CircuitBreakerConfig{
		Name:                 "default",
		FailureThreshold:     5,
		SuccessThreshold:     3,
		OpenTimeout:          30 * time.Second,
		HalfOpenMaxCalls:     3,
		FailureRateThreshold: 0.5,
		MinimumRequests:      10,
		WindowSize:           time.Minute,
		IsFailure:            DefaultIsFailure,
	}
}

// DefaultIsFailure returns true for all non-nil errors.
func DefaultIsFailure(err error) bool {
	return err != nil
}

// CircuitBreakerStats tracks circuit breaker statistics.
type CircuitBreakerStats struct {
	TotalRequests        atomic.Int64
	SuccessfulRequests   atomic.Int64
	FailedRequests       atomic.Int64
	RejectedRequests     atomic.Int64
	StateChanges         atomic.Int64
	LastFailureTime      atomic.Int64
	ConsecutiveFailures  atomic.Int64
	ConsecutiveSuccesses atomic.Int64
}

// NewCircuitBreaker creates a new circuit breaker.
func NewCircuitBreaker(config *CircuitBreakerConfig) *CircuitBreaker {
	if config == nil {
		config = DefaultCircuitBreakerConfig()
	}
	if config.IsFailure == nil {
		config.IsFailure = DefaultIsFailure
	}

	cb := &CircuitBreaker{
		config: config,
		stats:  &CircuitBreakerStats{},
	}
	cb.state.Store(int32(StateClosed))
	cb.lastStateChange.Store(time.Now().UnixNano())

	return cb
}

// Execute executes a function within the circuit breaker.
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func(context.Context) error) error {
	if err := cb.canExecute(); err != nil {
		cb.stats.RejectedRequests.Add(1)
		return err
	}

	cb.stats.TotalRequests.Add(1)

	err := fn(ctx)
	cb.recordResult(err)

	return err
}

// Allow checks if a request should be allowed through the circuit breaker.
// Returns nil if allowed, ErrCircuitOpen if blocked.
// Use with RecordSuccess/RecordFailure for manual tracking.
func (cb *CircuitBreaker) Allow() error {
	if err := cb.canExecute(); err != nil {
		cb.stats.RejectedRequests.Add(1)
		return err
	}
	cb.stats.TotalRequests.Add(1)
	return nil
}

// RecordSuccess records a successful request outcome.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.recordSuccess()
}

// RecordFailure records a failed request outcome.
func (cb *CircuitBreaker) RecordFailure() {
	cb.recordFailure()
}

// GetState returns the current circuit breaker state.
func (cb *CircuitBreaker) GetState() State {
	return State(cb.state.Load())
}

func (cb *CircuitBreaker) canExecute() error {
	state := State(cb.state.Load())

	switch state {
	case StateClosed:
		return nil

	case StateOpen:
		// Check if we should transition to half-open
		lastChange := cb.lastStateChange.Load()
		elapsed := time.Since(time.Unix(0, lastChange))
		if elapsed >= cb.config.OpenTimeout {
			cb.transitionTo(StateHalfOpen)
			return nil
		}
		return ErrCircuitOpen

	case StateHalfOpen:
		// Limit concurrent calls in half-open state
		current := cb.halfOpenCalls.Add(1)
		if int(current) > cb.config.HalfOpenMaxCalls {
			cb.halfOpenCalls.Add(-1)
			return ErrCircuitOpen
		}
		return nil

	default:
		return ErrCircuitOpen
	}
}

func (cb *CircuitBreaker) recordResult(err error) {
	state := State(cb.state.Load())

	if state == StateHalfOpen {
		cb.halfOpenCalls.Add(-1)
	}

	if cb.config.IsFailure(err) {
		cb.recordFailure()
	} else {
		cb.recordSuccess()
	}
}

func (cb *CircuitBreaker) recordFailure() {
	cb.stats.FailedRequests.Add(1)
	cb.stats.ConsecutiveSuccesses.Store(0)
	consecutive := cb.stats.ConsecutiveFailures.Add(1)
	cb.lastFailure.Store(time.Now().UnixNano())
	cb.stats.LastFailureTime.Store(time.Now().UnixNano())

	state := State(cb.state.Load())

	switch state {
	case StateClosed:
		// Check if we should trip the circuit
		if int(consecutive) >= cb.config.FailureThreshold {
			cb.transitionTo(StateOpen)
		} else if cb.shouldTripByRate() {
			cb.transitionTo(StateOpen)
		}

	case StateHalfOpen:
		// Any failure in half-open returns to open
		cb.transitionTo(StateOpen)
	}
}

func (cb *CircuitBreaker) recordSuccess() {
	cb.stats.SuccessfulRequests.Add(1)
	cb.stats.ConsecutiveFailures.Store(0)
	consecutive := cb.stats.ConsecutiveSuccesses.Add(1)

	state := State(cb.state.Load())

	if state == StateHalfOpen {
		if int(consecutive) >= cb.config.SuccessThreshold {
			cb.transitionTo(StateClosed)
		}
	}
}

func (cb *CircuitBreaker) shouldTripByRate() bool {
	total := cb.stats.TotalRequests.Load()
	if total < int64(cb.config.MinimumRequests) {
		return false
	}

	failed := cb.stats.FailedRequests.Load()
	rate := float64(failed) / float64(total)

	return rate >= cb.config.FailureRateThreshold
}

func (cb *CircuitBreaker) transitionTo(newState State) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	oldState := State(cb.state.Load())
	if oldState == newState {
		return
	}

	cb.state.Store(int32(newState))
	cb.lastStateChange.Store(time.Now().UnixNano())
	cb.stats.StateChanges.Add(1)

	// Reset counters on state change
	if newState == StateClosed {
		cb.stats.ConsecutiveFailures.Store(0)
		cb.stats.ConsecutiveSuccesses.Store(0)
	}
	if newState == StateHalfOpen {
		cb.halfOpenCalls.Store(0)
	}

	// Notify listeners
	for _, listener := range cb.stateListeners {
		go listener(oldState, newState)
	}
}

// State returns the current state.
func (cb *CircuitBreaker) State() State {
	return State(cb.state.Load())
}

// AddStateListener adds a listener for state changes.
func (cb *CircuitBreaker) AddStateListener(listener func(from, to State)) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.stateListeners = append(cb.stateListeners, listener)
}

// Reset resets the circuit breaker to closed state.
func (cb *CircuitBreaker) Reset() {
	cb.transitionTo(StateClosed)
	cb.failures.Store(0)
	cb.successes.Store(0)
	cb.stats.ConsecutiveFailures.Store(0)
	cb.stats.ConsecutiveSuccesses.Store(0)
}

// GetStats returns circuit breaker statistics.
func (cb *CircuitBreaker) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"name":                  cb.config.Name,
		"state":                 cb.State().String(),
		"total_requests":        cb.stats.TotalRequests.Load(),
		"successful_requests":   cb.stats.SuccessfulRequests.Load(),
		"failed_requests":       cb.stats.FailedRequests.Load(),
		"rejected_requests":     cb.stats.RejectedRequests.Load(),
		"state_changes":         cb.stats.StateChanges.Load(),
		"consecutive_failures":  cb.stats.ConsecutiveFailures.Load(),
		"consecutive_successes": cb.stats.ConsecutiveSuccesses.Load(),
	}
}

// Bulkhead implements the bulkhead isolation pattern.
type Bulkhead struct {
	config *BulkheadConfig
	sem    chan struct{}
	queue  chan struct{}
	stats  *BulkheadStats
}

// BulkheadConfig configures the bulkhead.
type BulkheadConfig struct {
	// Name for identification
	Name string

	// Maximum concurrent executions
	MaxConcurrent int

	// Maximum queue size for waiting requests
	MaxQueue int

	// Queue timeout
	QueueTimeout time.Duration
}

// DefaultBulkheadConfig returns sensible defaults.
func DefaultBulkheadConfig() *BulkheadConfig {
	return &BulkheadConfig{
		Name:          "default",
		MaxConcurrent: 10,
		MaxQueue:      100,
		QueueTimeout:  time.Second,
	}
}

// BulkheadStats tracks bulkhead statistics.
type BulkheadStats struct {
	TotalCalls      atomic.Int64
	SuccessfulCalls atomic.Int64
	RejectedCalls   atomic.Int64
	QueuedCalls     atomic.Int64
	ActiveCalls     atomic.Int64
	QueueLength     atomic.Int64
}

// NewBulkhead creates a new bulkhead.
func NewBulkhead(config *BulkheadConfig) *Bulkhead {
	if config == nil {
		config = DefaultBulkheadConfig()
	}

	return &Bulkhead{
		config: config,
		sem:    make(chan struct{}, config.MaxConcurrent),
		queue:  make(chan struct{}, config.MaxQueue),
		stats:  &BulkheadStats{},
	}
}

// Execute executes a function within the bulkhead.
func (b *Bulkhead) Execute(ctx context.Context, fn func(context.Context) error) error {
	b.stats.TotalCalls.Add(1)

	// Try to acquire semaphore immediately
	select {
	case b.sem <- struct{}{}:
		b.stats.ActiveCalls.Add(1)
		defer func() {
			<-b.sem
			b.stats.ActiveCalls.Add(-1)
		}()

		err := fn(ctx)
		if err == nil {
			b.stats.SuccessfulCalls.Add(1)
		}
		return err

	default:
		// Try to queue
		return b.queueAndWait(ctx, fn)
	}
}

func (b *Bulkhead) queueAndWait(ctx context.Context, fn func(context.Context) error) error {
	// Try to enter queue
	select {
	case b.queue <- struct{}{}:
		b.stats.QueuedCalls.Add(1)
		b.stats.QueueLength.Add(1)
		defer func() {
			<-b.queue
			b.stats.QueueLength.Add(-1)
		}()
	default:
		b.stats.RejectedCalls.Add(1)
		return ErrBulkheadFull
	}

	// Wait for semaphore with timeout
	timeout := time.NewTimer(b.config.QueueTimeout)
	defer timeout.Stop()

	select {
	case b.sem <- struct{}{}:
		b.stats.ActiveCalls.Add(1)
		defer func() {
			<-b.sem
			b.stats.ActiveCalls.Add(-1)
		}()

		err := fn(ctx)
		if err == nil {
			b.stats.SuccessfulCalls.Add(1)
		}
		return err

	case <-timeout.C:
		b.stats.RejectedCalls.Add(1)
		return ErrBulkheadFull

	case <-ctx.Done():
		b.stats.RejectedCalls.Add(1)
		return ctx.Err()
	}
}

// GetStats returns bulkhead statistics.
func (b *Bulkhead) GetStats() map[string]int64 {
	return map[string]int64{
		"total_calls":      b.stats.TotalCalls.Load(),
		"successful_calls": b.stats.SuccessfulCalls.Load(),
		"rejected_calls":   b.stats.RejectedCalls.Load(),
		"queued_calls":     b.stats.QueuedCalls.Load(),
		"active_calls":     b.stats.ActiveCalls.Load(),
		"queue_length":     b.stats.QueueLength.Load(),
	}
}

// Retry implements retry logic with backoff.
type Retry struct {
	config *RetryConfig
	stats  *RetryStats
}

// RetryConfig configures retry behavior.
type RetryConfig struct {
	// Maximum retry attempts
	MaxAttempts int

	// Initial backoff duration
	InitialBackoff time.Duration

	// Maximum backoff duration
	MaxBackoff time.Duration

	// Backoff multiplier
	Multiplier float64

	// Add jitter to backoff
	Jitter bool

	// Predicate to determine if an error is retryable
	IsRetryable func(error) bool

	// Retry budget (max retries per time window)
	RetryBudget *RetryBudget
}

// RetryBudget limits retries within a time window.
type RetryBudget struct {
	// Maximum retry ratio (retries / requests)
	MaxRetryRatio float64

	// Minimum retries per second allowed
	MinRetriesPerSecond int

	// Window for tracking
	Window time.Duration

	requests  atomic.Int64
	retries   atomic.Int64
	lastReset atomic.Int64
}

// DefaultRetryConfig returns sensible defaults.
func DefaultRetryConfig() *RetryConfig {
	return &RetryConfig{
		MaxAttempts:    3,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     10 * time.Second,
		Multiplier:     2.0,
		Jitter:         true,
		IsRetryable:    DefaultIsRetryable,
	}
}

// DefaultIsRetryable returns true for temporary errors.
func DefaultIsRetryable(err error) bool {
	if err == nil {
		return false
	}

	// Check for common retryable conditions
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	// Check for HTTP status codes (if wrapped)
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.StatusCode {
		case http.StatusTooManyRequests,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout,
			http.StatusBadGateway:
			return true
		}
	}

	return false
}

// HTTPError wraps an HTTP error with status code.
type HTTPError struct {
	StatusCode int
	Message    string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// RetryStats tracks retry statistics.
type RetryStats struct {
	TotalAttempts   atomic.Int64
	SuccessfulFirst atomic.Int64
	SuccessfulRetry atomic.Int64
	Exhausted       atomic.Int64
	RetriesUsed     atomic.Int64
}

// NewRetry creates a new retry handler.
func NewRetry(config *RetryConfig) *Retry {
	if config == nil {
		config = DefaultRetryConfig()
	}
	if config.IsRetryable == nil {
		config.IsRetryable = DefaultIsRetryable
	}

	return &Retry{
		config: config,
		stats:  &RetryStats{},
	}
}

// Execute executes a function with retry logic.
func (r *Retry) Execute(ctx context.Context, fn func(context.Context) error) error {
	var lastErr error

	for attempt := 0; attempt < r.config.MaxAttempts; attempt++ {
		r.stats.TotalAttempts.Add(1)

		err := fn(ctx)
		if err == nil {
			if attempt == 0 {
				r.stats.SuccessfulFirst.Add(1)
			} else {
				r.stats.SuccessfulRetry.Add(1)
			}
			return nil
		}

		lastErr = err

		// Check if we should retry
		if !r.config.IsRetryable(err) {
			break
		}

		// Check retry budget
		if r.config.RetryBudget != nil && !r.config.RetryBudget.Allow() {
			break
		}

		// Don't wait on last attempt
		if attempt < r.config.MaxAttempts-1 {
			backoff := r.calculateBackoff(attempt)
			r.stats.RetriesUsed.Add(1)

			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	r.stats.Exhausted.Add(1)
	return fmt.Errorf("%w: %v", ErrRetryExhausted, lastErr)
}

func (r *Retry) calculateBackoff(attempt int) time.Duration {
	backoff := float64(r.config.InitialBackoff) * math.Pow(r.config.Multiplier, float64(attempt))

	if backoff > float64(r.config.MaxBackoff) {
		backoff = float64(r.config.MaxBackoff)
	}

	if r.config.Jitter {
		// Add ±25% jitter
		jitter := backoff * 0.25 * (rand.Float64()*2 - 1)
		backoff += jitter
	}

	return time.Duration(backoff)
}

// GetStats returns retry statistics.
func (r *Retry) GetStats() map[string]int64 {
	return map[string]int64{
		"total_attempts":   r.stats.TotalAttempts.Load(),
		"successful_first": r.stats.SuccessfulFirst.Load(),
		"successful_retry": r.stats.SuccessfulRetry.Load(),
		"exhausted":        r.stats.Exhausted.Load(),
		"retries_used":     r.stats.RetriesUsed.Load(),
	}
}

// Allow checks if a retry is allowed by the budget.
func (b *RetryBudget) Allow() bool {
	now := time.Now().UnixNano()
	lastReset := b.lastReset.Load()

	// Reset counters if window expired
	if time.Duration(now-lastReset) >= b.Window {
		b.requests.Store(0)
		b.retries.Store(0)
		b.lastReset.Store(now)
	}

	requests := b.requests.Load()
	retries := b.retries.Load()

	// Always allow minimum retries
	if int(retries) < b.MinRetriesPerSecond {
		b.retries.Add(1)
		return true
	}

	// Check ratio
	if requests > 0 {
		ratio := float64(retries) / float64(requests)
		if ratio >= b.MaxRetryRatio {
			return false
		}
	}

	b.retries.Add(1)
	return true
}

// RecordRequest records a request for budget tracking.
func (b *RetryBudget) RecordRequest() {
	b.requests.Add(1)
}

// Hedging implements request hedging for latency reduction.
type Hedging struct {
	config *HedgingConfig
	stats  *HedgingStats
}

// HedgingConfig configures request hedging.
type HedgingConfig struct {
	// Maximum hedged requests
	MaxHedgedRequests int

	// Delay before sending hedged request
	HedgingDelay time.Duration

	// Use non-hedged response if available
	NonHedgedFirst bool
}

// DefaultHedgingConfig returns sensible defaults.
func DefaultHedgingConfig() *HedgingConfig {
	return &HedgingConfig{
		MaxHedgedRequests: 2,
		HedgingDelay:      100 * time.Millisecond,
		NonHedgedFirst:    true,
	}
}

// HedgingStats tracks hedging statistics.
type HedgingStats struct {
	TotalRequests  atomic.Int64
	HedgedRequests atomic.Int64
	PrimaryWins    atomic.Int64
	HedgeWins      atomic.Int64
	AllFailed      atomic.Int64
}

// NewHedging creates a new hedging handler.
func NewHedging(config *HedgingConfig) *Hedging {
	if config == nil {
		config = DefaultHedgingConfig()
	}

	return &Hedging{
		config: config,
		stats:  &HedgingStats{},
	}
}

// Execute executes a function with hedging.
func (h *Hedging) Execute(ctx context.Context, fn func(context.Context) error) error {
	h.stats.TotalRequests.Add(1)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make(chan error, h.config.MaxHedgedRequests+1)

	// Send primary request
	go func() {
		results <- fn(ctx)
	}()

	// Wait for hedging delay then send hedged requests
	hedgeSent := 0
	timer := time.NewTimer(h.config.HedgingDelay)
	defer timer.Stop()

	for {
		select {
		case err := <-results:
			if err == nil {
				if hedgeSent == 0 {
					h.stats.PrimaryWins.Add(1)
				} else {
					h.stats.HedgeWins.Add(1)
				}
				return nil
			}

			// All requests completed
			if hedgeSent >= h.config.MaxHedgedRequests {
				h.stats.AllFailed.Add(1)
				return err
			}

		case <-timer.C:
			if hedgeSent < h.config.MaxHedgedRequests {
				hedgeSent++
				h.stats.HedgedRequests.Add(1)
				go func() {
					results <- fn(ctx)
				}()
				timer.Reset(h.config.HedgingDelay)
			}

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// GetStats returns hedging statistics.
func (h *Hedging) GetStats() map[string]int64 {
	return map[string]int64{
		"total_requests":  h.stats.TotalRequests.Load(),
		"hedged_requests": h.stats.HedgedRequests.Load(),
		"primary_wins":    h.stats.PrimaryWins.Load(),
		"hedge_wins":      h.stats.HedgeWins.Load(),
		"all_failed":      h.stats.AllFailed.Load(),
	}
}

// Timeout implements adaptive timeout handling.
type Timeout struct {
	config   *TimeoutConfig
	observed sync.Map // map[string]*latencyWindow
	stats    *TimeoutStats
}

// TimeoutConfig configures timeout handling.
type TimeoutConfig struct {
	// Default timeout
	DefaultTimeout time.Duration

	// Minimum timeout
	MinTimeout time.Duration

	// Maximum timeout
	MaxTimeout time.Duration

	// Enable adaptive timeout
	AdaptiveEnabled bool

	// Percentile for adaptive timeout (e.g., 0.99 for P99)
	TargetPercentile float64

	// Multiplier for adaptive timeout
	AdaptiveMultiplier float64

	// Window size for latency tracking
	WindowSize time.Duration
}

// DefaultTimeoutConfig returns sensible defaults.
func DefaultTimeoutConfig() *TimeoutConfig {
	return &TimeoutConfig{
		DefaultTimeout:     30 * time.Second,
		MinTimeout:         100 * time.Millisecond,
		MaxTimeout:         60 * time.Second,
		AdaptiveEnabled:    true,
		TargetPercentile:   0.99,
		AdaptiveMultiplier: 2.0,
		WindowSize:         time.Minute,
	}
}

type latencyWindow struct {
	samples   []time.Duration
	mu        sync.Mutex
	lastReset time.Time
}

// TimeoutStats tracks timeout statistics.
type TimeoutStats struct {
	TotalCalls   atomic.Int64
	Timeouts     atomic.Int64
	AdaptiveHits atomic.Int64
}

// NewTimeout creates a new timeout handler.
func NewTimeout(config *TimeoutConfig) *Timeout {
	if config == nil {
		config = DefaultTimeoutConfig()
	}

	return &Timeout{
		config: config,
		stats:  &TimeoutStats{},
	}
}

// Execute executes a function with timeout.
func (t *Timeout) Execute(ctx context.Context, key string, fn func(context.Context) error) error {
	t.stats.TotalCalls.Add(1)

	timeout := t.getTimeout(key)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()

	done := make(chan error, 1)
	go func() {
		done <- fn(ctx)
	}()

	select {
	case err := <-done:
		latency := time.Since(start)
		t.recordLatency(key, latency)
		return err

	case <-ctx.Done():
		t.stats.Timeouts.Add(1)
		return ErrTimeout
	}
}

func (t *Timeout) getTimeout(key string) time.Duration {
	if !t.config.AdaptiveEnabled {
		return t.config.DefaultTimeout
	}

	if window, ok := t.observed.Load(key); ok {
		w := window.(*latencyWindow)
		if timeout := t.calculateAdaptiveTimeout(w); timeout > 0 {
			t.stats.AdaptiveHits.Add(1)
			return timeout
		}
	}

	return t.config.DefaultTimeout
}

func (t *Timeout) recordLatency(key string, latency time.Duration) {
	window, _ := t.observed.LoadOrStore(key, &latencyWindow{
		samples:   make([]time.Duration, 0, 1000),
		lastReset: time.Now(),
	})

	w := window.(*latencyWindow)
	w.mu.Lock()
	defer w.mu.Unlock()

	// Reset if window expired
	if time.Since(w.lastReset) >= t.config.WindowSize {
		w.samples = w.samples[:0]
		w.lastReset = time.Now()
	}

	w.samples = append(w.samples, latency)

	// Keep only last 1000 samples
	if len(w.samples) > 1000 {
		w.samples = w.samples[len(w.samples)-1000:]
	}
}

func (t *Timeout) calculateAdaptiveTimeout(w *latencyWindow) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.samples) < 10 {
		return 0
	}

	// Sort samples and get percentile
	sorted := make([]time.Duration, len(w.samples))
	copy(sorted, w.samples)

	// Simple bubble sort for small sample size
	for i := 0; i < len(sorted)-1; i++ {
		for j := 0; j < len(sorted)-i-1; j++ {
			if sorted[j] > sorted[j+1] {
				sorted[j], sorted[j+1] = sorted[j+1], sorted[j]
			}
		}
	}

	idx := int(float64(len(sorted)) * t.config.TargetPercentile)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}

	percentile := sorted[idx]
	timeout := time.Duration(float64(percentile) * t.config.AdaptiveMultiplier)

	// Clamp to min/max
	if timeout < t.config.MinTimeout {
		timeout = t.config.MinTimeout
	}
	if timeout > t.config.MaxTimeout {
		timeout = t.config.MaxTimeout
	}

	return timeout
}

// GetStats returns timeout statistics.
func (t *Timeout) GetStats() map[string]int64 {
	return map[string]int64{
		"total_calls":   t.stats.TotalCalls.Load(),
		"timeouts":      t.stats.Timeouts.Load(),
		"adaptive_hits": t.stats.AdaptiveHits.Load(),
	}
}

// Fallback provides fallback responses when primary fails.
type Fallback struct {
	config *FallbackConfig
	cache  sync.Map // map[string]*cachedResponse
	stats  *FallbackStats
}

// FallbackConfig configures fallback behavior.
type FallbackConfig struct {
	// Fallback function
	FallbackFn func(context.Context, error) (interface{}, error)

	// Enable caching of successful responses for fallback
	CacheEnabled bool

	// Cache TTL
	CacheTTL time.Duration
}

type cachedResponse struct {
	value     interface{}
	expiresAt time.Time
}

// FallbackStats tracks fallback statistics.
type FallbackStats struct {
	TotalCalls     atomic.Int64
	PrimarySuccess atomic.Int64
	FallbackUsed   atomic.Int64
	CacheHits      atomic.Int64
}

// NewFallback creates a new fallback handler.
func NewFallback(config *FallbackConfig) *Fallback {
	if config == nil {
		config = &FallbackConfig{
			CacheEnabled: true,
			CacheTTL:     5 * time.Minute,
		}
	}

	return &Fallback{
		config: config,
		stats:  &FallbackStats{},
	}
}

// Execute executes with fallback.
func (f *Fallback) Execute(ctx context.Context, key string, fn func(context.Context) (interface{}, error)) (interface{}, error) {
	f.stats.TotalCalls.Add(1)

	result, err := fn(ctx)
	if err == nil {
		f.stats.PrimarySuccess.Add(1)

		// Cache successful response
		if f.config.CacheEnabled {
			f.cache.Store(key, &cachedResponse{
				value:     result,
				expiresAt: time.Now().Add(f.config.CacheTTL),
			})
		}

		return result, nil
	}

	// Try cache first
	if f.config.CacheEnabled {
		if cached, ok := f.cache.Load(key); ok {
			cr := cached.(*cachedResponse)
			if time.Now().Before(cr.expiresAt) {
				f.stats.CacheHits.Add(1)
				f.stats.FallbackUsed.Add(1)
				return cr.value, nil
			}
			f.cache.Delete(key)
		}
	}

	// Use fallback function
	if f.config.FallbackFn != nil {
		f.stats.FallbackUsed.Add(1)
		return f.config.FallbackFn(ctx, err)
	}

	return nil, err
}

// GetStats returns fallback statistics.
func (f *Fallback) GetStats() map[string]int64 {
	return map[string]int64{
		"total_calls":     f.stats.TotalCalls.Load(),
		"primary_success": f.stats.PrimarySuccess.Load(),
		"fallback_used":   f.stats.FallbackUsed.Load(),
		"cache_hits":      f.stats.CacheHits.Load(),
	}
}

// ResilienceChain combines multiple resilience patterns.
type ResilienceChain struct {
	circuitBreaker *CircuitBreaker
	bulkhead       *Bulkhead
	retry          *Retry
	timeout        *Timeout
	fallback       *Fallback
	hedging        *Hedging
}

// ResilienceChainConfig configures the resilience chain.
type ResilienceChainConfig struct {
	CircuitBreaker *CircuitBreakerConfig
	Bulkhead       *BulkheadConfig
	Retry          *RetryConfig
	Timeout        *TimeoutConfig
	Fallback       *FallbackConfig
	Hedging        *HedgingConfig
}

// NewResilienceChain creates a new resilience chain.
func NewResilienceChain(config *ResilienceChainConfig) *ResilienceChain {
	chain := &ResilienceChain{}

	if config.CircuitBreaker != nil {
		chain.circuitBreaker = NewCircuitBreaker(config.CircuitBreaker)
	}
	if config.Bulkhead != nil {
		chain.bulkhead = NewBulkhead(config.Bulkhead)
	}
	if config.Retry != nil {
		chain.retry = NewRetry(config.Retry)
	}
	if config.Timeout != nil {
		chain.timeout = NewTimeout(config.Timeout)
	}
	if config.Fallback != nil {
		chain.fallback = NewFallback(config.Fallback)
	}
	if config.Hedging != nil {
		chain.hedging = NewHedging(config.Hedging)
	}

	return chain
}

// Execute executes a function through the resilience chain.
func (c *ResilienceChain) Execute(ctx context.Context, key string, fn func(context.Context) error) error {
	// Wrap function with each pattern (inside out)
	wrapped := fn

	// Timeout (innermost)
	if c.timeout != nil {
		original := wrapped
		wrapped = func(ctx context.Context) error {
			return c.timeout.Execute(ctx, key, original)
		}
	}

	// Retry
	if c.retry != nil {
		original := wrapped
		wrapped = func(ctx context.Context) error {
			return c.retry.Execute(ctx, original)
		}
	}

	// Hedging
	if c.hedging != nil {
		original := wrapped
		wrapped = func(ctx context.Context) error {
			return c.hedging.Execute(ctx, original)
		}
	}

	// Circuit breaker
	if c.circuitBreaker != nil {
		original := wrapped
		wrapped = func(ctx context.Context) error {
			return c.circuitBreaker.Execute(ctx, original)
		}
	}

	// Bulkhead (outermost)
	if c.bulkhead != nil {
		original := wrapped
		wrapped = func(ctx context.Context) error {
			return c.bulkhead.Execute(ctx, original)
		}
	}

	return wrapped(ctx)
}

// GetStats returns combined statistics.
func (c *ResilienceChain) GetStats() map[string]interface{} {
	stats := make(map[string]interface{})

	if c.circuitBreaker != nil {
		stats["circuit_breaker"] = c.circuitBreaker.GetStats()
	}
	if c.bulkhead != nil {
		stats["bulkhead"] = c.bulkhead.GetStats()
	}
	if c.retry != nil {
		stats["retry"] = c.retry.GetStats()
	}
	if c.timeout != nil {
		stats["timeout"] = c.timeout.GetStats()
	}
	if c.fallback != nil {
		stats["fallback"] = c.fallback.GetStats()
	}
	if c.hedging != nil {
		stats["hedging"] = c.hedging.GetStats()
	}

	return stats
}
