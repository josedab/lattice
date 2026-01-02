// Package circuitbreaker implements the circuit breaker pattern filter for Lattice.
package circuitbreaker

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// State represents the state of a circuit breaker.
type State int32

const (
	// StateClosed allows requests to pass through.
	StateClosed State = iota
	// StateOpen blocks all requests.
	StateOpen
	// StateHalfOpen allows limited requests for testing.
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

// Filter implements the circuit breaker pattern.
type Filter struct {
	config   *Config
	circuits sync.Map // map[string]*Circuit
}

// Config configures the circuit breaker.
type Config struct {
	// FailureThreshold is the number of failures before opening (default: 5).
	FailureThreshold int

	// SuccessThreshold is the number of successes in half-open before closing (default: 2).
	SuccessThreshold int

	// Timeout is how long to stay open before transitioning to half-open (default: 30s).
	Timeout time.Duration

	// HalfOpenRequests is the max requests allowed in half-open state (default: 3).
	HalfOpenRequests int

	// FailureCodes are HTTP status codes considered failures (default: 500-504).
	FailureCodes []int

	// ExcludePaths are paths that bypass the circuit breaker.
	ExcludePaths []string

	// KeyExtractor extracts the circuit key from a request (default: host).
	KeyExtractor func(*http.Request) string
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
		HalfOpenRequests: 3,
		FailureCodes:     []int{500, 501, 502, 503, 504},
		ExcludePaths:     []string{"/health", "/ready"},
	}
}

// Circuit tracks the state of a single circuit.
type Circuit struct {
	state            int32 // State
	failures         int32
	successes        int32
	halfOpenRequests int32
	lastFailure      atomic.Value // time.Time
	mu               sync.RWMutex
	config           *Config
}

// NewCircuit creates a new circuit.
func NewCircuit(config *Config) *Circuit {
	c := &Circuit{
		state:  int32(StateClosed),
		config: config,
	}
	c.lastFailure.Store(time.Time{})
	return c
}

// State returns the current circuit state.
func (c *Circuit) State() State {
	state := State(atomic.LoadInt32(&c.state))

	if state == StateOpen {
		lastFailure := c.lastFailure.Load().(time.Time)
		if time.Since(lastFailure) > c.config.Timeout {
			if atomic.CompareAndSwapInt32(&c.state, int32(StateOpen), int32(StateHalfOpen)) {
				atomic.StoreInt32(&c.halfOpenRequests, 0)
				atomic.StoreInt32(&c.successes, 0)
				return StateHalfOpen
			}
		}
	}

	return state
}

// AllowRequest checks if a request should be allowed.
func (c *Circuit) AllowRequest() bool {
	state := c.State()

	switch state {
	case StateClosed:
		return true
	case StateOpen:
		return false
	case StateHalfOpen:
		current := atomic.AddInt32(&c.halfOpenRequests, 1)
		return int(current) <= c.config.HalfOpenRequests
	}

	return true
}

// RecordSuccess records a successful request.
func (c *Circuit) RecordSuccess() {
	state := State(atomic.LoadInt32(&c.state))

	switch state {
	case StateClosed:
		atomic.StoreInt32(&c.failures, 0)

	case StateHalfOpen:
		successes := atomic.AddInt32(&c.successes, 1)
		if int(successes) >= c.config.SuccessThreshold {
			if atomic.CompareAndSwapInt32(&c.state, int32(StateHalfOpen), int32(StateClosed)) {
				atomic.StoreInt32(&c.failures, 0)
				atomic.StoreInt32(&c.successes, 0)
			}
		}
	}
}

// RecordFailure records a failed request.
func (c *Circuit) RecordFailure() {
	state := State(atomic.LoadInt32(&c.state))

	switch state {
	case StateClosed:
		failures := atomic.AddInt32(&c.failures, 1)
		if int(failures) >= c.config.FailureThreshold {
			if atomic.CompareAndSwapInt32(&c.state, int32(StateClosed), int32(StateOpen)) {
				c.lastFailure.Store(time.Now())
			}
		}

	case StateHalfOpen:
		if atomic.CompareAndSwapInt32(&c.state, int32(StateHalfOpen), int32(StateOpen)) {
			c.lastFailure.Store(time.Now())
			atomic.StoreInt32(&c.halfOpenRequests, 0)
		}
	}
}

// Reset resets the circuit to closed state.
func (c *Circuit) Reset() {
	atomic.StoreInt32(&c.state, int32(StateClosed))
	atomic.StoreInt32(&c.failures, 0)
	atomic.StoreInt32(&c.successes, 0)
	atomic.StoreInt32(&c.halfOpenRequests, 0)
}

// New creates a new circuit breaker filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	if config.KeyExtractor == nil {
		config.KeyExtractor = func(r *http.Request) string {
			return r.Host
		}
	}

	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a circuit breaker filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cc := DefaultConfig()

	if ft, ok := config["failure_threshold"].(int); ok {
		cc.FailureThreshold = ft
	}
	if st, ok := config["success_threshold"].(int); ok {
		cc.SuccessThreshold = st
	}
	if t, ok := config["timeout"].(string); ok {
		if d, err := time.ParseDuration(t); err == nil {
			cc.Timeout = d
		}
	}
	if hr, ok := config["half_open_requests"].(int); ok {
		cc.HalfOpenRequests = hr
	}
	if fc, ok := config["failure_codes"].([]any); ok {
		cc.FailureCodes = make([]int, 0, len(fc))
		for _, v := range fc {
			if code, ok := v.(int); ok {
				cc.FailureCodes = append(cc.FailureCodes, code)
			}
		}
	}
	if ep, ok := config["exclude_paths"].([]any); ok {
		cc.ExcludePaths = make([]string, 0, len(ep))
		for _, v := range ep {
			if s, ok := v.(string); ok {
				cc.ExcludePaths = append(cc.ExcludePaths, s)
			}
		}
	}

	return New(cc), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "circuit_breaker"
}

// getCircuit gets or creates a circuit for the given key.
func (f *Filter) getCircuit(key string) *Circuit {
	if c, ok := f.circuits.Load(key); ok {
		return c.(*Circuit)
	}

	c := NewCircuit(f.config)
	actual, _ := f.circuits.LoadOrStore(key, c)
	return actual.(*Circuit)
}

// OnRequest checks if the request should be allowed.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	for _, path := range f.config.ExcludePaths {
		if reqCtx.Request.URL.Path == path {
			return types.FilterContinue
		}
	}

	key := f.config.KeyExtractor(reqCtx.Request)
	circuit := f.getCircuit(key)

	reqCtx.Metadata["circuit_breaker_key"] = key
	reqCtx.Metadata["circuit_breaker"] = circuit

	if !circuit.AllowRequest() {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("Retry-After", "30")
		reqCtx.Response.Header.Set("X-Circuit-State", circuit.State().String())
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse records the result for the circuit breaker.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	circuit, ok := reqCtx.Metadata["circuit_breaker"].(*Circuit)
	if !ok || circuit == nil {
		return types.FilterContinue
	}

	if reqCtx.Response == nil {
		circuit.RecordFailure()
		return types.FilterContinue
	}

	isFailure := false
	for _, code := range f.config.FailureCodes {
		if reqCtx.Response.StatusCode == code {
			isFailure = true
			break
		}
	}

	if isFailure {
		circuit.RecordFailure()
	} else {
		circuit.RecordSuccess()
	}

	reqCtx.Response.Header.Set("X-Circuit-State", circuit.State().String())

	return types.FilterContinue
}

// GetCircuitState returns the state of a circuit by key.
func (f *Filter) GetCircuitState(key string) State {
	circuit := f.getCircuit(key)
	return circuit.State()
}

// ResetCircuit resets a circuit by key.
func (f *Filter) ResetCircuit(key string) {
	if c, ok := f.circuits.Load(key); ok {
		c.(*Circuit).Reset()
	}
}

// ResetAllCircuits resets all circuits.
func (f *Filter) ResetAllCircuits() {
	f.circuits.Range(func(key, value any) bool {
		value.(*Circuit).Reset()
		return true
	})
}

// Stats returns statistics for all circuits.
func (f *Filter) Stats() map[string]Stats {
	stats := make(map[string]Stats)
	f.circuits.Range(func(key, value any) bool {
		circuit := value.(*Circuit)
		stats[key.(string)] = Stats{
			State:    circuit.State(),
			Failures: int(atomic.LoadInt32(&circuit.failures)),
		}
		return true
	})
	return stats
}

// Stats contains circuit statistics.
type Stats struct {
	State    State
	Failures int
}
