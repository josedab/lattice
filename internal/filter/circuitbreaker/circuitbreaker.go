// Package circuitbreaker implements the circuit breaker pattern filter for Lattice.
// It delegates to the resilience.CircuitBreaker for core state machine logic.
package circuitbreaker

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/resilience"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// State represents the state of a circuit breaker.
type State = resilience.State

const (
	StateClosed   = resilience.StateClosed
	StateOpen     = resilience.StateOpen
	StateHalfOpen = resilience.StateHalfOpen
)

// Filter implements the circuit breaker pattern.
type Filter struct {
	config   *Config
	circuits sync.Map // map[string]*resilience.CircuitBreaker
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

// getCircuit gets or creates a resilience.CircuitBreaker for the given key.
func (f *Filter) getCircuit(key string) *resilience.CircuitBreaker {
	if c, ok := f.circuits.Load(key); ok {
		return c.(*resilience.CircuitBreaker)
	}

	failureCodes := make(map[int]bool, len(f.config.FailureCodes))
	for _, code := range f.config.FailureCodes {
		failureCodes[code] = true
	}

	cb := resilience.NewCircuitBreaker(&resilience.CircuitBreakerConfig{
		Name:             key,
		FailureThreshold: f.config.FailureThreshold,
		SuccessThreshold: f.config.SuccessThreshold,
		OpenTimeout:      f.config.Timeout,
		HalfOpenMaxCalls: f.config.HalfOpenRequests,
	})
	actual, _ := f.circuits.LoadOrStore(key, cb)
	return actual.(*resilience.CircuitBreaker)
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

	if err := circuit.Allow(); err != nil {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("Retry-After", "30")
		reqCtx.Response.Header.Set("X-Circuit-State", circuit.GetState().String())
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse records the result for the circuit breaker.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	circuit, ok := reqCtx.Metadata["circuit_breaker"].(*resilience.CircuitBreaker)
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

	reqCtx.Response.Header.Set("X-Circuit-State", circuit.GetState().String())

	return types.FilterContinue
}

// GetCircuitState returns the state of a circuit by key.
func (f *Filter) GetCircuitState(key string) State {
	circuit := f.getCircuit(key)
	return circuit.GetState()
}

// ResetCircuit resets a circuit by key.
func (f *Filter) ResetCircuit(key string) {
	f.circuits.Delete(key)
}

// ResetAllCircuits resets all circuits.
func (f *Filter) ResetAllCircuits() {
	f.circuits.Range(func(key, _ any) bool {
		f.circuits.Delete(key)
		return true
	})
}

// Stats returns statistics for all circuits.
type Stats struct {
	State    State
	Failures int
}

func (f *Filter) Stats() map[string]Stats {
	stats := make(map[string]Stats)
	f.circuits.Range(func(key, value any) bool {
		circuit := value.(*resilience.CircuitBreaker)
		stats[key.(string)] = Stats{
			State: circuit.GetState(),
		}
		return true
	})
	return stats
}
