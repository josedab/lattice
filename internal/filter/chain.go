// Package filter implements the filter chain pipeline.
package filter

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/lattice-proxy/lattice/internal/filter/accesslog"
	"github.com/lattice-proxy/lattice/internal/filter/auth"
	"github.com/lattice-proxy/lattice/internal/filter/circuitbreaker"
	"github.com/lattice-proxy/lattice/internal/filter/compression"
	"github.com/lattice-proxy/lattice/internal/filter/cors"
	"github.com/lattice-proxy/lattice/internal/filter/extauthz"
	"github.com/lattice-proxy/lattice/internal/filter/faultinjection"
	"github.com/lattice-proxy/lattice/internal/filter/header"
	luafilter "github.com/lattice-proxy/lattice/internal/filter/lua"
	"github.com/lattice-proxy/lattice/internal/filter/oauth2"
	"github.com/lattice-proxy/lattice/internal/filter/ratelimit"
	"github.com/lattice-proxy/lattice/internal/filter/retry"
	"github.com/lattice-proxy/lattice/internal/filter/sizelimit"
	"github.com/lattice-proxy/lattice/internal/filter/timeout"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// Chain executes filters in sequence.
type Chain struct {
	filters    []types.Filter
	mu         sync.RWMutex
	panicCount uint64 // atomic: total panics recovered
}

// NewChain creates a new filter chain.
func NewChain(filters ...types.Filter) *Chain {
	return &Chain{
		filters: filters,
	}
}

// Add adds a filter to the chain.
func (c *Chain) Add(f types.Filter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.filters = append(c.filters, f)
}

// Insert inserts a filter at a specific position.
func (c *Chain) Insert(index int, f types.Filter) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if index < 0 {
		index = 0
	}
	if index > len(c.filters) {
		index = len(c.filters)
	}

	c.filters = append(c.filters[:index], append([]types.Filter{f}, c.filters[index:]...)...)
}

// Remove removes a filter by name.
func (c *Chain) Remove(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, f := range c.filters {
		if f.Name() == name {
			c.filters = append(c.filters[:i], c.filters[i+1:]...)
			return true
		}
	}
	return false
}

// Len returns the number of filters in the chain.
func (c *Chain) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.filters)
}

// Filters returns the names of all filters in the chain.
func (c *Chain) Filters() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, len(c.filters))
	for i, f := range c.filters {
		names[i] = f.Name()
	}
	return names
}

// ProcessRequest runs all filters on a request.
func (c *Chain) ProcessRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, f := range c.filters {
		status, panicked := c.safeOnRequest(ctx, reqCtx, f)
		if panicked || status != types.FilterContinue {
			return types.FilterStop
		}
	}
	return types.FilterContinue
}

// ProcessResponse runs all filters on a response (in reverse order).
func (c *Chain) ProcessResponse(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// Process in reverse order
	for i := len(c.filters) - 1; i >= 0; i-- {
		status, panicked := c.safeOnResponse(ctx, reqCtx, c.filters[i])
		if panicked || status != types.FilterContinue {
			return types.FilterStop
		}
	}
	return types.FilterContinue
}

// safeOnRequest calls f.OnRequest with panic recovery.
func (c *Chain) safeOnRequest(ctx context.Context, reqCtx *types.RequestContext, f types.Filter) (status types.FilterStatus, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("filter panicked during OnRequest", "filter", f.Name(), "panic", fmt.Sprintf("%v", r))
			atomic.AddUint64(&c.panicCount, 1)
			status = types.FilterStop
			panicked = true
		}
	}()
	return f.OnRequest(ctx, reqCtx), false
}

// safeOnResponse calls f.OnResponse with panic recovery.
func (c *Chain) safeOnResponse(ctx context.Context, reqCtx *types.RequestContext, f types.Filter) (status types.FilterStatus, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("filter panicked during OnResponse", "filter", f.Name(), "panic", fmt.Sprintf("%v", r))
			atomic.AddUint64(&c.panicCount, 1)
			status = types.FilterStop
			panicked = true
		}
	}()
	return f.OnResponse(ctx, reqCtx), false
}

// PanicCount returns the total number of panics recovered by this chain.
func (c *Chain) PanicCount() uint64 {
	return atomic.LoadUint64(&c.panicCount)
}

// Manager manages filter chains.
type Manager struct {
	chains    map[string]*Chain
	factories map[string]FilterFactory
	mu        sync.RWMutex
}

// FilterFactory creates filter instances.
type FilterFactory func(config map[string]any) (types.Filter, error)

// NewManager creates a new filter manager.
func NewManager() *Manager {
	m := &Manager{
		chains:    make(map[string]*Chain),
		factories: make(map[string]FilterFactory),
	}

	// Register built-in filter factories
	m.registerBuiltinFactories()

	return m
}

// registerBuiltinFactories registers factories for built-in filters.
func (m *Manager) registerBuiltinFactories() {
	m.factories["rate_limit"] = ratelimit.NewFromConfig
	m.factories["auth"] = auth.NewFromConfig
	m.factories["retry"] = retry.NewFromConfig
	m.factories["timeout"] = timeout.NewFromConfig
	m.factories["header"] = header.NewFromConfig
	m.factories["size_limit"] = sizelimit.NewFromConfig
	m.factories["cors"] = cors.NewFromConfig
	m.factories["compression"] = compression.NewFromConfig
	m.factories["circuit_breaker"] = circuitbreaker.NewFromConfig
	m.factories["ext_authz"] = extauthz.NewFromConfig
	m.factories["fault_injection"] = faultinjection.NewFromConfig
	m.factories["lua"] = luafilter.NewFromConfig
	m.factories["access_log"] = accesslog.NewFromConfig
	m.factories["oauth2"] = oauth2.NewFromConfig
}

// RegisterFactory registers a filter factory.
func (m *Manager) RegisterFactory(name string, factory FilterFactory) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.factories[name] = factory
}

// CreateChain creates a filter chain from configuration.
func (m *Manager) CreateChain(name string, filterConfigs []FilterConfig) (*Chain, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	chain := NewChain()

	for _, fc := range filterConfigs {
		factory, ok := m.factories[fc.Type]
		if !ok {
			return nil, fmt.Errorf("unknown filter type %q in chain %q", fc.Type, name)
		}

		filter, err := factory(fc.Config)
		if err != nil {
			return nil, err
		}

		chain.Add(filter)
	}

	m.chains[name] = chain
	return chain, nil
}

// GetChain returns a filter chain by name.
func (m *Manager) GetChain(name string) *Chain {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.chains[name]
}

// ListChains returns the names of all registered filter chains.
func (m *Manager) ListChains() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.chains))
	for name := range m.chains {
		names = append(names, name)
	}
	return names
}

// ListFactories returns the names of all registered filter factories.
func (m *Manager) ListFactories() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.factories))
	for name := range m.factories {
		names = append(names, name)
	}
	return names
}

// FilterConfig defines filter configuration.
type FilterConfig struct {
	Type   string
	Name   string
	Config map[string]any
}

// BaseFilter provides common filter functionality.
type BaseFilter struct {
	name string
}

// Name returns the filter name.
func (f *BaseFilter) Name() string {
	return f.name
}

// OnRequest default implementation.
func (f *BaseFilter) OnRequest(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// OnResponse default implementation.
func (f *BaseFilter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}
