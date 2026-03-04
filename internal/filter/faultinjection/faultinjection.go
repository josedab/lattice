// Package faultinjection implements a fault injection filter for chaos engineering.
// It can inject delays and abort responses at configurable rates.
package faultinjection

import (
	"context"
	"math/rand"
	"net/http"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter injects faults (delays and aborts) into the request path.
type Filter struct {
	config *Config
}

// Config configures the fault injection filter.
type Config struct {
	// Delay adds latency to requests.
	Delay *DelayConfig

	// Abort returns error responses without forwarding.
	Abort *AbortConfig
}

// DelayConfig configures delay injection.
type DelayConfig struct {
	// Duration is the amount of delay to inject.
	Duration time.Duration
	// Percentage is the fraction of requests to delay (0.0-1.0).
	Percentage float64
}

// AbortConfig configures abort injection.
type AbortConfig struct {
	// StatusCode is the HTTP status code to return.
	StatusCode int
	// Percentage is the fraction of requests to abort (0.0-1.0).
	Percentage float64
}

// New creates a new fault injection filter.
func New(config *Config) *Filter {
	if config == nil {
		config = &Config{}
	}
	return &Filter{config: config}
}

// NewFromConfig creates a fault injection filter from a generic config map.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := &Config{}

	if delay, ok := config["delay"].(map[string]any); ok {
		cfg.Delay = &DelayConfig{}
		if d, ok := delay["duration"].(string); ok {
			if parsed, err := time.ParseDuration(d); err == nil {
				cfg.Delay.Duration = parsed
			}
		}
		if p, ok := delay["percentage"].(float64); ok {
			cfg.Delay.Percentage = p
		}
	}

	if abort, ok := config["abort"].(map[string]any); ok {
		cfg.Abort = &AbortConfig{StatusCode: http.StatusServiceUnavailable}
		if code, ok := abort["status_code"].(int); ok {
			cfg.Abort.StatusCode = code
		}
		if code, ok := abort["status_code"].(float64); ok {
			cfg.Abort.StatusCode = int(code)
		}
		if p, ok := abort["percentage"].(float64); ok {
			cfg.Abort.Percentage = p
		}
	}

	return New(cfg), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "fault_injection"
}

// OnRequest injects faults based on configuration.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	// Apply delay injection
	if f.config.Delay != nil && f.config.Delay.Duration > 0 && shouldInject(f.config.Delay.Percentage) {
		timer := time.NewTimer(f.config.Delay.Duration)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return types.FilterStop
		}
	}

	// Apply abort injection
	if f.config.Abort != nil && f.config.Abort.StatusCode > 0 && shouldInject(f.config.Abort.Percentage) {
		reqCtx.Response = &http.Response{
			StatusCode: f.config.Abort.StatusCode,
			Header:     http.Header{"X-Fault-Injected": {"true"}},
		}
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse is a no-op for fault injection.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// shouldInject returns true if a fault should be injected based on the percentage.
func shouldInject(percentage float64) bool {
	if percentage >= 1.0 {
		return true
	}
	if percentage <= 0.0 {
		return false
	}
	return rand.Float64() < percentage
}
