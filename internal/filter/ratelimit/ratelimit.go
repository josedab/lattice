// Package ratelimit implements rate limiting filter for Lattice.
package ratelimit

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/ratelimit"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements rate limiting using the distributed rate limiter.
type Filter struct {
	config         *Config
	limiter        *ratelimit.Limiter
	httpExtractor  HTTPKeyExtractor
	stopCleanup    chan struct{}
	cleanupWg      sync.WaitGroup
	trustedProxies []*net.IPNet // Parsed trusted proxy CIDR ranges
}

// Config configures rate limiting.
type Config struct {
	// RequestsPerSecond is the rate limit.
	RequestsPerSecond float64

	// Burst is the maximum burst size.
	Burst int

	// KeyExtractor extracts the rate limit key from a request.
	KeyExtractor HTTPKeyExtractor

	// StatusCode is the response status when rate limited.
	StatusCode int

	// ResponseHeaders are additional headers to set when rate limited.
	ResponseHeaders map[string]string

	// TrustedProxies is a list of IP addresses or CIDR ranges of trusted proxies.
	// X-Forwarded-For headers are only trusted when the request comes from these IPs.
	TrustedProxies []string

	// Algorithm specifies which rate limiting algorithm to use.
	// Options: "token_bucket" (default), "sliding_window", "leaky_bucket", "fixed_window"
	Algorithm string

	// WindowSize is the size of the window for sliding/fixed window algorithms.
	WindowSize time.Duration

	// Store provides distributed rate limit storage.
	// If nil, uses local in-memory storage.
	Store ratelimit.RateLimitStore

	// Scope defines the rate limit scope.
	// Options: "global", "per_service", "per_route", "per_client", "per_user", "per_api"
	Scope string

	// ShadowMode when true, computes rate limits but never enforces them.
	// Useful for testing rate limit rules before enabling enforcement.
	ShadowMode bool
}

// HTTPKeyExtractor extracts the rate limit key from an HTTP request.
type HTTPKeyExtractor func(req *http.Request) string

// DefaultKeyExtractor extracts the client IP without trusting proxy headers.
func DefaultKeyExtractor(req *http.Request) string {
	return extractRemoteIP(req.RemoteAddr)
}

// extractRemoteIP extracts the IP from a remote address string.
func extractRemoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}
	return host
}

// CreateSecureKeyExtractor creates a key extractor that only trusts X-Forwarded-For
// when the request comes from a trusted proxy.
func CreateSecureKeyExtractor(trustedProxies []*net.IPNet) HTTPKeyExtractor {
	return func(req *http.Request) string {
		remoteIP := extractRemoteIP(req.RemoteAddr)

		if len(trustedProxies) == 0 {
			return remoteIP
		}

		ip := net.ParseIP(remoteIP)
		if ip == nil {
			return remoteIP
		}

		isTrusted := false
		for _, cidr := range trustedProxies {
			if cidr.Contains(ip) {
				isTrusted = true
				break
			}
		}

		if !isTrusted {
			return remoteIP
		}

		if xff := req.Header.Get("X-Forwarded-For"); xff != "" {
			if idx := strings.Index(xff, ","); idx != -1 {
				return strings.TrimSpace(xff[:idx])
			}
			return strings.TrimSpace(xff)
		}

		if xri := req.Header.Get("X-Real-IP"); xri != "" {
			return strings.TrimSpace(xri)
		}

		return remoteIP
	}
}

// parseTrustedProxies parses a list of IP addresses or CIDR ranges.
func parseTrustedProxies(proxies []string) []*net.IPNet {
	result := make([]*net.IPNet, 0, len(proxies))
	for _, p := range proxies {
		if strings.Contains(p, "/") {
			_, cidr, err := net.ParseCIDR(p)
			if err == nil {
				result = append(result, cidr)
			}
		} else {
			ip := net.ParseIP(p)
			if ip != nil {
				bits := 32
				if ip.To4() == nil {
					bits = 128
				}
				result = append(result, &net.IPNet{IP: ip, Mask: net.CIDRMask(bits, bits)})
			}
		}
	}
	return result
}

// mapAlgorithm converts string algorithm to ratelimit.Algorithm.
func mapAlgorithm(algo string) ratelimit.Algorithm {
	switch algo {
	case "sliding_window":
		return ratelimit.AlgorithmSlidingWindow
	case "leaky_bucket":
		return ratelimit.AlgorithmLeakyBucket
	case "fixed_window":
		return ratelimit.AlgorithmFixedWindow
	case "concurrent":
		return ratelimit.AlgorithmConcurrent
	default:
		return ratelimit.AlgorithmTokenBucket
	}
}

// mapScope converts string scope to ratelimit.Scope.
func mapScope(scope string) ratelimit.Scope {
	switch scope {
	case "global":
		return ratelimit.ScopeGlobal
	case "per_service":
		return ratelimit.ScopePerService
	case "per_route":
		return ratelimit.ScopePerRoute
	case "per_user":
		return ratelimit.ScopePerUser
	case "per_api":
		return ratelimit.ScopePerAPI
	default:
		return ratelimit.ScopePerClient
	}
}

// New creates a new rate limit filter.
func New(config *Config) *Filter {
	trustedProxies := parseTrustedProxies(config.TrustedProxies)

	if config.KeyExtractor == nil {
		if len(trustedProxies) > 0 {
			config.KeyExtractor = CreateSecureKeyExtractor(trustedProxies)
		} else {
			config.KeyExtractor = DefaultKeyExtractor
		}
	}

	if config.StatusCode == 0 {
		config.StatusCode = http.StatusTooManyRequests
	}

	if config.WindowSize == 0 {
		config.WindowSize = time.Minute
	}

	// Create the underlying distributed limiter
	limiterConfig := &ratelimit.LimiterConfig{
		Algorithm:         mapAlgorithm(config.Algorithm),
		Scope:             mapScope(config.Scope),
		RequestsPerSecond: config.RequestsPerSecond,
		BurstSize:         config.Burst,
		WindowSize:        config.WindowSize,
		CleanupInterval:   time.Minute,
		SyncInterval:      100 * time.Millisecond,
		Store:             config.Store,
		ShadowMode:        config.ShadowMode,
	}

	f := &Filter{
		config:         config,
		limiter:        ratelimit.NewLimiter(limiterConfig),
		httpExtractor:  config.KeyExtractor,
		stopCleanup:    make(chan struct{}),
		trustedProxies: trustedProxies,
	}

	// Start the limiter background tasks
	f.cleanupWg.Add(1)
	go func() {
		defer f.cleanupWg.Done()
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-f.stopCleanup
			cancel()
		}()
		f.limiter.Start(ctx)
	}()

	return f
}

// NewFromConfig creates a rate limit filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	rps := 100.0
	if r, ok := config["requests_per_second"].(float64); ok {
		rps = r
	}

	burst := 10
	if b, ok := config["burst"].(int); ok {
		burst = b
	}

	var trustedProxies []string
	if tp, ok := config["trusted_proxies"].([]any); ok {
		for _, p := range tp {
			if s, ok := p.(string); ok {
				trustedProxies = append(trustedProxies, s)
			}
		}
	}

	algorithm := ""
	if a, ok := config["algorithm"].(string); ok {
		algorithm = a
	}

	scope := ""
	if s, ok := config["scope"].(string); ok {
		scope = s
	}

	shadowMode := false
	if sm, ok := config["shadow_mode"].(bool); ok {
		shadowMode = sm
	}

	return New(&Config{
		RequestsPerSecond: rps,
		Burst:             burst,
		TrustedProxies:    trustedProxies,
		Algorithm:         algorithm,
		Scope:             scope,
		ShadowMode:        shadowMode,
	}), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "rate_limit"
}

// OnRequest checks the rate limit.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	clientIP := f.httpExtractor(reqCtx.Request)

	// Build rate limit request
	req := &ratelimit.Request{
		ClientIP:  clientIP,
		Route:     reqCtx.Request.URL.Path,
		Timestamp: time.Now(),
	}

	// Check rate limit (use request context so distributed store calls respect timeouts)
	resp := f.limiter.Allow(ctx, req)

	if !resp.Allowed {
		reqCtx.Response = &http.Response{
			StatusCode: f.config.StatusCode,
			Header:     make(http.Header),
		}

		// Add rate limit headers
		for k, v := range resp.EncodeHeaders() {
			reqCtx.Response.Header.Set(k, v)
		}

		for k, v := range f.config.ResponseHeaders {
			reqCtx.Response.Header.Set(k, v)
		}

		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse is a no-op for rate limit filter.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// Stop stops the filter and underlying limiter.
func (f *Filter) Stop() {
	close(f.stopCleanup)
	f.limiter.Stop()
	f.cleanupWg.Wait()
}

// StopWithContext stops the filter with context.
func (f *Filter) StopWithContext(ctx context.Context) error {
	close(f.stopCleanup)
	f.limiter.Stop()

	done := make(chan struct{})
	go func() {
		f.cleanupWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetStats returns limiter statistics.
func (f *Filter) GetStats() *ratelimit.LimiterStats {
	return f.limiter.GetStats()
}
