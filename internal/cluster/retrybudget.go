// Package cluster implements upstream cluster management.
package cluster

import (
	"sync"
	"time"
)

// RetryBudget tracks the ratio of retries to total requests in a sliding window.
// When the retry ratio exceeds the configured threshold, further retries are denied
// to prevent retry storms from amplifying failures.
type RetryBudget struct {
	mu sync.Mutex

	// Window duration for tracking requests
	window time.Duration

	// Maximum retry ratio (0.0-1.0). Retries denied when exceeded.
	maxRetryRatio float64

	// Minimum requests per window before budget enforcement kicks in.
	// Prevents budget from triggering during low-traffic periods.
	minRequestsPerWindow int

	// Sliding window counters
	requests []time.Time
	retries  []time.Time
}

// RetryBudgetConfig configures a retry budget.
type RetryBudgetConfig struct {
	// Window is the sliding window duration (default: 10s).
	Window time.Duration

	// MaxRetryRatio is the maximum ratio of retries to requests (default: 0.2 = 20%).
	MaxRetryRatio float64

	// MinRequestsPerWindow is the minimum requests before enforcement (default: 10).
	MinRequestsPerWindow int
}

// DefaultRetryBudgetConfig returns default retry budget configuration.
func DefaultRetryBudgetConfig() *RetryBudgetConfig {
	return &RetryBudgetConfig{
		Window:               10 * time.Second,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 10,
	}
}

// NewRetryBudget creates a new retry budget tracker.
func NewRetryBudget(cfg *RetryBudgetConfig) *RetryBudget {
	if cfg == nil {
		cfg = DefaultRetryBudgetConfig()
	}
	if cfg.Window <= 0 {
		cfg.Window = 10 * time.Second
	}
	if cfg.MaxRetryRatio <= 0 || cfg.MaxRetryRatio > 1 {
		cfg.MaxRetryRatio = 0.2
	}
	if cfg.MinRequestsPerWindow <= 0 {
		cfg.MinRequestsPerWindow = 10
	}

	return &RetryBudget{
		window:               cfg.Window,
		maxRetryRatio:        cfg.MaxRetryRatio,
		minRequestsPerWindow: cfg.MinRequestsPerWindow,
	}
}

// RecordRequest records a non-retry request.
func (b *RetryBudget) RecordRequest() {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.requests = append(b.requests, now)
	// Periodic eviction to bound memory growth
	if len(b.requests) > 10000 {
		b.requests = evictBefore(b.requests, now.Add(-b.window))
	}
}

// RecordRetry records a retry attempt.
func (b *RetryBudget) RecordRetry() {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.retries = append(b.retries, now)
	if len(b.retries) > 10000 {
		b.retries = evictBefore(b.retries, now.Add(-b.window))
	}
}

// AllowRetry returns true if a retry is allowed under the current budget.
func (b *RetryBudget) AllowRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-b.window)

	// Evict expired entries
	b.requests = evictBefore(b.requests, cutoff)
	b.retries = evictBefore(b.retries, cutoff)

	totalRequests := len(b.requests)
	totalRetries := len(b.retries)

	// Don't enforce budget if traffic is below minimum threshold
	if totalRequests < b.minRequestsPerWindow {
		return true
	}

	// Calculate retry ratio: retries / (requests + retries)
	total := totalRequests + totalRetries
	if total == 0 {
		return true
	}

	ratio := float64(totalRetries) / float64(total)
	return ratio <= b.maxRetryRatio
}

// Stats returns current budget statistics.
func (b *RetryBudget) Stats() RetryBudgetStats {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-b.window)

	b.requests = evictBefore(b.requests, cutoff)
	b.retries = evictBefore(b.retries, cutoff)

	totalRequests := len(b.requests)
	totalRetries := len(b.retries)
	total := totalRequests + totalRetries

	var ratio float64
	if total > 0 {
		ratio = float64(totalRetries) / float64(total)
	}

	return RetryBudgetStats{
		Requests:      totalRequests,
		Retries:       totalRetries,
		RetryRatio:    ratio,
		BudgetAllowed: ratio < b.maxRetryRatio || totalRequests < b.minRequestsPerWindow,
	}
}

// RetryBudgetStats contains retry budget statistics.
type RetryBudgetStats struct {
	Requests      int     `json:"requests"`
	Retries       int     `json:"retries"`
	RetryRatio    float64 `json:"retry_ratio"`
	BudgetAllowed bool    `json:"budget_allowed"`
}

// evictBefore removes timestamps older than cutoff in place.
func evictBefore(times []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(times) && times[i].Before(cutoff) {
		i++
	}
	if i > 0 {
		copy(times, times[i:])
		times = times[:len(times)-i]
	}
	return times
}
