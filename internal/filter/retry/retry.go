// Package retry implements request retry filter for Lattice.
package retry

import (
	"context"
	"errors"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements request retry logic.
type Filter struct {
	config *Config
}

// Config configures retry behavior.
type Config struct {
	// MaxRetries is the maximum number of retries.
	MaxRetries int

	// RetryOn is the list of conditions to retry on.
	RetryOn []Condition

	// PerTryTimeout is the per-try timeout.
	PerTryTimeout time.Duration

	// Backoff is the backoff configuration.
	Backoff *BackoffConfig

	// BudgetEnabled enables retry budget enforcement.
	// When true, ShouldRetry checks cluster retry budgets to prevent retry storms.
	BudgetEnabled bool
}

// Condition defines when to retry.
type Condition string

const (
	Condition5xx            Condition = "5xx"
	ConditionGatewayError   Condition = "gateway-error"
	ConditionConnectFailure Condition = "connect-failure"
	ConditionRetriable4xx   Condition = "retriable-4xx"
	ConditionReset          Condition = "reset"
	ConditionIdempotent     Condition = "retriable-headers"
)

// BackoffConfig configures retry backoff.
type BackoffConfig struct {
	BaseInterval time.Duration
	MaxInterval  time.Duration
	Multiplier   float64
	Jitter       float64
}

// DefaultBackoffConfig returns default backoff configuration.
func DefaultBackoffConfig() *BackoffConfig {
	return &BackoffConfig{
		BaseInterval: 25 * time.Millisecond,
		MaxInterval:  250 * time.Millisecond,
		Multiplier:   2.0,
		Jitter:       0.25,
	}
}

// New creates a new retry filter.
func New(config *Config) *Filter {
	if config.MaxRetries <= 0 {
		config.MaxRetries = 1
	}
	if config.Backoff == nil {
		config.Backoff = DefaultBackoffConfig()
	}

	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a retry filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	retryConfig := &Config{
		MaxRetries: 3,
		RetryOn:    []Condition{Condition5xx, ConditionGatewayError},
	}

	if max, ok := config["max_retries"].(int); ok {
		retryConfig.MaxRetries = max
	}

	if retryOn, ok := config["retry_on"].([]any); ok {
		retryConfig.RetryOn = make([]Condition, 0, len(retryOn))
		for _, r := range retryOn {
			if s, ok := r.(string); ok {
				retryConfig.RetryOn = append(retryConfig.RetryOn, Condition(s))
			}
		}
	}

	if perTryTimeout, ok := config["per_try_timeout"].(string); ok {
		if d, err := time.ParseDuration(perTryTimeout); err == nil {
			retryConfig.PerTryTimeout = d
		}
	}

	if budgetEnabled, ok := config["budget_enabled"].(bool); ok {
		retryConfig.BudgetEnabled = budgetEnabled
	}

	return New(retryConfig), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "retry"
}

// OnRequest sets up retry context.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	reqCtx.Metadata["retry_count"] = 0
	reqCtx.Metadata["retry_config"] = f.config
	return types.FilterContinue
}

// OnResponse is a no-op - retry loop is handled by proxy layer.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// RetryBudget is the interface used to check retry budget allowance.
type RetryBudget interface {
	AllowRetry() bool
	RecordRetry()
	RecordRequest()
}

// ShouldRetry determines if a request should be retried.
func (f *Filter) ShouldRetry(resp *http.Response, err error, attempt int) bool {
	return f.ShouldRetryWithBudget(resp, err, attempt, nil)
}

// ShouldRetryWithBudget determines if a request should be retried,
// checking the retry budget if provided and budget enforcement is enabled.
func (f *Filter) ShouldRetryWithBudget(resp *http.Response, err error, attempt int, budget RetryBudget) bool {
	if attempt >= f.config.MaxRetries {
		return false
	}

	// Check retry budget if enabled
	if f.config.BudgetEnabled && budget != nil {
		if !budget.AllowRetry() {
			return false
		}
	}

	if err != nil {
		for _, cond := range f.config.RetryOn {
			if cond == ConditionConnectFailure || cond == ConditionReset {
				return true
			}
		}
		return false
	}

	if resp == nil {
		return false
	}

	for _, cond := range f.config.RetryOn {
		if f.matchCondition(cond, resp) {
			return true
		}
	}

	return false
}

// matchCondition checks if a response matches a retry condition.
func (f *Filter) matchCondition(cond Condition, resp *http.Response) bool {
	switch cond {
	case Condition5xx:
		return resp.StatusCode >= 500 && resp.StatusCode < 600
	case ConditionGatewayError:
		return resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == 504
	case ConditionRetriable4xx:
		return resp.StatusCode == 409
	default:
		return false
	}
}

// GetBackoff returns the backoff duration for an attempt.
func (f *Filter) GetBackoff(attempt int) time.Duration {
	cfg := f.config.Backoff

	backoff := float64(cfg.BaseInterval) * pow(cfg.Multiplier, float64(attempt))

	if backoff > float64(cfg.MaxInterval) {
		backoff = float64(cfg.MaxInterval)
	}

	if cfg.Jitter > 0 {
		jitter := backoff * cfg.Jitter * (rand.Float64()*2 - 1)
		backoff += jitter
	}

	return time.Duration(backoff)
}

// GetConfig returns the retry configuration.
func (f *Filter) GetConfig() *Config {
	return f.config
}

func pow(base, exp float64) float64 {
	result := 1.0
	for exp > 0 {
		result *= base
		exp--
	}
	return result
}

// RetryableError wraps an error that should trigger retry.
type RetryableError struct {
	Err error
}

func (e *RetryableError) Error() string {
	return e.Err.Error()
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

// IsRetryable checks if an error is retryable using type-safe error inspection.
func IsRetryable(err error) bool {
	if errors.Is(err, &RetryableError{}) {
		return true
	}
	var retryErr *RetryableError
	if errors.As(err, &retryErr) {
		return true
	}

	// Check for network-level errors via type assertion
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Timeout() {
			return true
		}
		// Unwrap and check inner error
		if urlErr.Err != nil {
			if errors.As(urlErr.Err, &netErr) {
				return true
			}
		}
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}

	// Timeout errors via interface
	type timeoutError interface{ Timeout() bool }
	var tErr timeoutError
	if errors.As(err, &tErr) && tErr.Timeout() {
		return true
	}

	// Fall back to string matching for errors without typed wrappers
	errStr := err.Error()
	return strings.Contains(errStr, "connection refused") ||
		strings.Contains(errStr, "connection reset") ||
		strings.Contains(errStr, "no such host") ||
		strings.Contains(errStr, "timeout")
}
