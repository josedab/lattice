// Package filter implements the request/response filter chain for Lattice.
//
// The filter chain executes filters in order on requests and in reverse
// order on responses. Filters can modify requests/responses, short-circuit
// processing, or add metadata.
//
// # Filter Interface
//
// All filters implement the types.Filter interface:
//
//	type Filter interface {
//	    Name() string
//	    OnRequest(ctx *RequestContext) FilterStatus
//	    OnResponse(ctx *RequestContext) FilterStatus
//	}
//
// Filters return FilterContinue to proceed to the next filter, or FilterStop
// to halt the chain and return the response immediately.
//
// # Built-in Filters
//
// The package includes several built-in filters:
//
//   - auth: JWT and API key authentication with JWKS support
//   - ratelimit: Token bucket rate limiting with per-client limits
//   - retry: Automatic request retry with exponential backoff
//   - circuitbreaker: Circuit breaker pattern for fault tolerance
//   - compression: Response compression (gzip, deflate)
//   - cors: Cross-Origin Resource Sharing header handling
//   - timeout: Request timeout enforcement
//   - header: Request/response header manipulation
//   - sizelimit: Request body size limiting
//   - extauthz: External authorization service integration
//   - accesslog: Request/response access logging
//   - oauth2: OAuth 2.0 client credentials flow
//
// # Filter Chain
//
// The Chain type manages filter execution:
//
//	chain := filter.NewChain(
//	    filter.NewAuthFilter(authConfig),
//	    filter.NewRateLimitFilter(rlConfig),
//	    filter.NewCompressionFilter(compConfig),
//	)
//
//	// Process request through chain
//	status := chain.OnRequest(ctx)
//	if status == types.FilterStop {
//	    return // Response already set
//	}
//
//	// After upstream response
//	chain.OnResponse(ctx)
//
// # Filter Manager
//
// The Manager type provides filter factory registration and chain creation
// from configuration:
//
//	manager := filter.NewManager()
//	manager.Register("custom", func(cfg map[string]any) (types.Filter, error) {
//	    return NewCustomFilter(cfg)
//	})
//
//	chain, err := manager.CreateChain(filterConfigs)
//
// # Custom Filters
//
// Custom filters can be created by implementing the types.Filter interface:
//
//	type MyFilter struct{}
//
//	func (f *MyFilter) Name() string { return "my_filter" }
//
//	func (f *MyFilter) OnRequest(ctx *types.RequestContext) types.FilterStatus {
//	    // Modify request or short-circuit
//	    return types.FilterContinue
//	}
//
//	func (f *MyFilter) OnResponse(ctx *types.RequestContext) types.FilterStatus {
//	    // Modify response
//	    return types.FilterContinue
//	}
//
// # Thread Safety
//
// Filters must be thread-safe as they may be called concurrently from
// multiple goroutines handling different requests. Use sync primitives
// or avoid shared mutable state.
package filter
