// Package timeout implements request timeout filter for Lattice.
package timeout

import (
	"context"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter adds request timeouts.
type Filter struct {
	config *Config
}

// Config configures the timeout filter.
type Config struct {
	// Timeout is the maximum duration for a request (default: 30s).
	Timeout time.Duration
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Timeout: 30 * time.Second,
	}
}

// New creates a new timeout filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	if config.Timeout == 0 {
		config.Timeout = 30 * time.Second
	}
	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a timeout filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := DefaultConfig()

	if t, ok := config["timeout"].(string); ok {
		if d, err := time.ParseDuration(t); err == nil {
			cfg.Timeout = d
		}
	}

	return New(cfg), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "timeout"
}

// OnRequest sets up the request timeout.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	timeoutCtx, cancel := context.WithTimeout(ctx, f.config.Timeout)
	reqCtx.Context = timeoutCtx
	reqCtx.Request = reqCtx.Request.WithContext(timeoutCtx)
	reqCtx.Metadata["timeout_cancel"] = cancel
	return types.FilterContinue
}

// OnResponse cleans up the timeout.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if cancel, ok := reqCtx.Metadata["timeout_cancel"].(context.CancelFunc); ok {
		cancel()
	}
	return types.FilterContinue
}
