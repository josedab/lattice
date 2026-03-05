// Package admin implements the admin API server.
package admin

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
)

// Server provides the admin HTTP API.
type Server struct {
	config           *Config
	server           *http.Server
	mux              *http.ServeMux
	clusters         *cluster.Manager
	metrics          *observability.Metrics
	logger           *observability.Logger
	customHandlers   map[string]http.HandlerFunc
	authRateLimiter  *ipRateLimiter
	routeProvider    func() []RouteInfo
	listenerProvider func() []ListenerInfo
	readinessChecks  []func() error
	configProvider   func() any
	filterProvider   func() []FilterChainInfo
	healthChecks     map[string]func() error
	healthMu         sync.RWMutex
}

// Config configures the admin server.
type Config struct {
	Address      string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
	EnablePprof  bool
	Auth         AuthConfig
	CORS         CORSConfig
}

// AuthConfig configures admin API authentication.
type AuthConfig struct {
	// Enabled enables authentication for admin endpoints.
	Enabled bool
	// APIKey is the key required in the X-API-Key header.
	APIKey string
	// AllowedIPs is a list of IP addresses or CIDR ranges allowed to access the admin API.
	// Empty list means all IPs are allowed (when auth is enabled, API key is still required).
	AllowedIPs []string
	// RateLimitPerIP is the max auth attempts per IP within the rate limit window (default: 10).
	RateLimitPerIP int
	// RateLimitWindow is the sliding window for rate limiting (default: 1m).
	RateLimitWindow time.Duration
}

// CORSConfig configures CORS for the admin API.
type CORSConfig struct {
	// Enabled enables CORS headers on admin API responses.
	Enabled bool
	// AllowedOrigins is the list of allowed origins. Use ["*"] to allow all.
	AllowedOrigins []string
	// AllowedMethods is the list of allowed HTTP methods.
	AllowedMethods []string
	// AllowedHeaders is the list of allowed request headers.
	AllowedHeaders []string
	// MaxAge is the preflight cache duration in seconds.
	MaxAge int
}

// DefaultConfig returns default admin server configuration.
func DefaultConfig() *Config {
	return &Config{
		Address:      ":15000",
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		EnablePprof:  false, // Disabled by default for security - enable explicitly for debugging
	}
}

// NewServer creates a new admin server.
func NewServer(cfg *Config, clusters *cluster.Manager, metrics *observability.Metrics, logger *observability.Logger) *Server {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	mux := http.NewServeMux()

	rateLimitPerIP := cfg.Auth.RateLimitPerIP
	if rateLimitPerIP <= 0 {
		rateLimitPerIP = 10
	}
	rateLimitWindow := cfg.Auth.RateLimitWindow
	if rateLimitWindow <= 0 {
		rateLimitWindow = time.Minute
	}

	s := &Server{
		config:          cfg,
		mux:             mux,
		clusters:        clusters,
		metrics:         metrics,
		logger:          logger,
		customHandlers:  make(map[string]http.HandlerFunc),
		healthChecks:    make(map[string]func() error),
		authRateLimiter: newIPRateLimiter(rateLimitPerIP, rateLimitWindow),
	}

	s.registerHandlers(mux)

	readTimeout := cfg.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = 10 * time.Second
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = 10 * time.Second
	}
	idleTimeout := cfg.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 60 * time.Second
	}

	s.server = &http.Server{
		Addr:         cfg.Address,
		Handler:      s.corsMiddleware(s.hstsMiddleware(mux)),
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
	}

	return s
}

// hstsMiddleware adds Strict-Transport-Security header to all responses.
func (s *Server) hstsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		next.ServeHTTP(w, r)
	})
}

// corsMiddleware adds CORS headers when CORS is enabled.
func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	if !s.config.CORS.Enabled {
		return next
	}

	allowedOrigins := s.config.CORS.AllowedOrigins
	allowedMethods := s.config.CORS.AllowedMethods
	if len(allowedMethods) == 0 {
		allowedMethods = []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"}
	}
	allowedHeaders := s.config.CORS.AllowedHeaders
	if len(allowedHeaders) == 0 {
		allowedHeaders = []string{"Content-Type", "X-API-Key", "Authorization"}
	}
	maxAge := s.config.CORS.MaxAge
	if maxAge <= 0 {
		maxAge = 86400
	}

	methodsStr := strings.Join(allowedMethods, ", ")
	headersStr := strings.Join(allowedHeaders, ", ")
	maxAgeStr := fmt.Sprintf("%d", maxAge)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}

		// Check if origin is allowed
		allowed := false
		for _, o := range allowedOrigins {
			if o == "*" || o == origin {
				allowed = true
				break
			}
		}
		if !allowed {
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", methodsStr)
		w.Header().Set("Access-Control-Allow-Headers", headersStr)
		w.Header().Set("Access-Control-Max-Age", maxAgeStr)
		w.Header().Set("Vary", "Origin")

		// Handle preflight
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// HandleFunc registers a custom handler for the given pattern.
// The handler is wrapped with authentication middleware.
func (s *Server) HandleFunc(pattern string, handler http.HandlerFunc) {
	s.customHandlers[pattern] = handler
	s.mux.HandleFunc(pattern, s.authMiddleware(handler))
}

// HandleFuncNoAuth registers a custom handler without authentication.
func (s *Server) HandleFuncNoAuth(pattern string, handler http.HandlerFunc) {
	s.customHandlers[pattern] = handler
	s.mux.HandleFunc(pattern, handler)
}

// SetRouteProvider sets a callback that provides route information for the admin API.
func (s *Server) SetRouteProvider(fn func() []RouteInfo) {
	s.routeProvider = fn
}

// SetListenerProvider sets a callback that provides listener information for the admin API.
func (s *Server) SetListenerProvider(fn func() []ListenerInfo) {
	s.listenerProvider = fn
}

// AddReadinessCheck registers a function that is called during readiness checks.
// If the function returns an error, the proxy reports as not ready.
func (s *Server) AddReadinessCheck(check func() error) {
	s.readinessChecks = append(s.readinessChecks, check)
}

// SetConfigProvider sets a callback that provides the raw configuration for /config_dump.
// The provider should return a config that has secrets already masked.
func (s *Server) SetConfigProvider(fn func() any) {
	s.configProvider = fn
}

// SetFilterProvider sets a callback that provides filter chain information for /filters.
func (s *Server) SetFilterProvider(fn func() []FilterChainInfo) {
	s.filterProvider = fn
}

// AddHealthCheck registers a named component health check for the /health endpoint.
// When verbose mode is requested (?verbose=true), individual component statuses are returned.
func (s *Server) AddHealthCheck(name string, check func() error) {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()
	s.healthChecks[name] = check
}

// registerHandlers registers all admin handlers.
func (s *Server) registerHandlers(mux *http.ServeMux) {
	// Health and ready endpoints - NO authentication (required for k8s probes)
	// Available at both /health and /v1/health for consistency
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/ready", s.handleReady)
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/ready", s.handleReady)

	// Version endpoint - NO authentication (commonly needed by monitoring)
	mux.HandleFunc("/v1/version", s.handleVersion)
	mux.HandleFunc("/version", s.handleVersion)

	// Versioned API endpoints (v1)
	mux.HandleFunc("/v1/server_info", s.authMiddleware(s.handleServerInfo))
	mux.HandleFunc("/v1/config_dump", s.authMiddleware(s.handleConfigDump))
	mux.HandleFunc("/v1/listeners", s.authMiddleware(s.handleListeners))
	mux.HandleFunc("/v1/clusters", s.authMiddleware(s.handleClusters))
	mux.HandleFunc("/v1/routes", s.authMiddleware(s.handleRoutes))
	mux.HandleFunc("/v1/stats", s.authMiddleware(s.handleStats))
	mux.HandleFunc("/v1/stats/prometheus", s.authMiddleware(s.handlePrometheusStats))
	mux.HandleFunc("/v1/runtime", s.authMiddleware(s.handleRuntime))
	mux.HandleFunc("/v1/logging", s.authMiddleware(s.handleLogging))
	mux.HandleFunc("/v1/filters", s.authMiddleware(s.handleFilters))
	mux.HandleFunc("/v1/config/validate", s.authMiddleware(s.handleConfigValidate))

	// Legacy endpoints (deprecated — use /v1/ prefix)
	mux.HandleFunc("/server_info", s.deprecatedMiddleware("/v1/server_info", s.authMiddleware(s.handleServerInfo)))
	mux.HandleFunc("/config_dump", s.deprecatedMiddleware("/v1/config_dump", s.authMiddleware(s.handleConfigDump)))
	mux.HandleFunc("/listeners", s.deprecatedMiddleware("/v1/listeners", s.authMiddleware(s.handleListeners)))
	mux.HandleFunc("/clusters", s.deprecatedMiddleware("/v1/clusters", s.authMiddleware(s.handleClusters)))
	mux.HandleFunc("/routes", s.deprecatedMiddleware("/v1/routes", s.authMiddleware(s.handleRoutes)))
	mux.HandleFunc("/stats", s.deprecatedMiddleware("/v1/stats", s.authMiddleware(s.handleStats)))
	mux.HandleFunc("/stats/prometheus", s.deprecatedMiddleware("/v1/stats/prometheus", s.authMiddleware(s.handlePrometheusStats)))
	mux.HandleFunc("/runtime", s.deprecatedMiddleware("/v1/runtime", s.authMiddleware(s.handleRuntime)))
	mux.HandleFunc("/logging", s.deprecatedMiddleware("/v1/logging", s.authMiddleware(s.handleLogging)))
	mux.HandleFunc("/filters", s.deprecatedMiddleware("/v1/filters", s.authMiddleware(s.handleFilters)))

	// Metrics endpoint - authenticated
	if s.metrics != nil {
		mux.Handle("/v1/metrics", s.authHandler(s.metrics.Handler()))
		mux.Handle("/metrics", s.authHandler(s.metrics.Handler()))
	}

	// pprof endpoints - authenticated (when enabled)
	if s.config.EnablePprof {
		s.logger.Warn("pprof endpoints enabled - not recommended for production", nil)
		mux.HandleFunc("/debug/pprof/", s.authMiddleware(pprof.Index))
		mux.HandleFunc("/debug/pprof/cmdline", s.authMiddleware(pprof.Cmdline))
		mux.HandleFunc("/debug/pprof/profile", s.authMiddleware(pprof.Profile))
		mux.HandleFunc("/debug/pprof/symbol", s.authMiddleware(pprof.Symbol))
		mux.HandleFunc("/debug/pprof/trace", s.authMiddleware(pprof.Trace))
		mux.Handle("/debug/pprof/heap", s.authHandler(pprof.Handler("heap")))
		mux.Handle("/debug/pprof/goroutine", s.authHandler(pprof.Handler("goroutine")))
		mux.Handle("/debug/pprof/allocs", s.authHandler(pprof.Handler("allocs")))
		mux.Handle("/debug/pprof/block", s.authHandler(pprof.Handler("block")))
		mux.Handle("/debug/pprof/mutex", s.authHandler(pprof.Handler("mutex")))
	}
}

// authHandler wraps http.Handler with authentication checks.
func (s *Server) authHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.authMiddleware(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r)
		})(w, r)
	})
}

// deprecatedMiddleware wraps a handler to add RFC 8594 deprecation headers,
// signaling that the un-prefixed path is deprecated in favor of the /v1/ path.
func (s *Server) deprecatedMiddleware(replacement string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Deprecation", "true")
		w.Header().Set("Link", `<`+replacement+`>; rel="successor-version"`)
		next(w, r)
	}
}

// authMiddleware wraps handlers with authentication checks.
func (s *Server) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.config.Auth.Enabled {
			next(w, r)
			return
		}

		// Rate limit authentication attempts per IP
		clientIP := s.getClientIP(r)
		if !s.authRateLimiter.allow(clientIP) {
			s.logger.Warn("admin API access denied: rate limit exceeded", map[string]any{
				"client_ip": clientIP,
				"path":      r.URL.Path,
			})
			w.Header().Set("Retry-After", "60")
			s.writeError(w, http.StatusTooManyRequests, ErrCodeForbidden, "Too many requests")
			return
		}

		// Check IP allowlist first
		if len(s.config.Auth.AllowedIPs) > 0 {
			clientIP := s.getClientIP(r)
			if !s.isIPAllowed(clientIP) {
				s.logger.Warn("admin API access denied: IP not in allowlist", map[string]any{
					"client_ip": clientIP,
					"path":      r.URL.Path,
				})
				s.writeError(w, http.StatusForbidden, ErrCodeForbidden, "Forbidden")
				return
			}
		}

		// Check API key
		apiKey := r.Header.Get("X-API-Key")
		if apiKey == "" {
			s.logger.Warn("admin API access denied: missing API key", map[string]any{
				"client_ip": s.getClientIP(r),
				"path":      r.URL.Path,
			})
			s.writeError(w, http.StatusUnauthorized, ErrCodeUnauthorized, "API key required")
			return
		}

		if subtle.ConstantTimeCompare([]byte(apiKey), []byte(s.config.Auth.APIKey)) != 1 {
			s.logger.Warn("admin API access denied: invalid API key", map[string]any{
				"client_ip": s.getClientIP(r),
				"path":      r.URL.Path,
			})
			s.writeError(w, http.StatusUnauthorized, ErrCodeUnauthorized, "Invalid API key")
			return
		}

		next(w, r)
	}
}

// getClientIP extracts the client IP from the request.
func (s *Server) getClientIP(r *http.Request) string {
	// Try X-Forwarded-For first (for reverse proxy scenarios)
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		// Take the first IP in the chain
		if idx := strings.Index(xff, ","); idx != -1 {
			return strings.TrimSpace(xff[:idx])
		}
		return strings.TrimSpace(xff)
	}

	// Fall back to RemoteAddr
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// isIPAllowed checks if the given IP is in the allowlist.
func (s *Server) isIPAllowed(clientIP string) bool {
	ip := net.ParseIP(clientIP)
	if ip == nil {
		s.logger.Warn("failed to parse client IP", map[string]any{
			"client_ip": clientIP,
		})
		return false
	}

	for _, allowed := range s.config.Auth.AllowedIPs {
		// Check if it's a CIDR range
		if strings.Contains(allowed, "/") {
			_, cidr, err := net.ParseCIDR(allowed)
			if err != nil {
				s.logger.Warn("invalid CIDR in allowlist config", map[string]any{
					"cidr":  allowed,
					"error": err.Error(),
				})
				continue
			}
			if cidr.Contains(ip) {
				return true
			}
		} else {
			// Check exact IP match
			allowedIP := net.ParseIP(allowed)
			if allowedIP == nil {
				s.logger.Warn("invalid IP in allowlist config", map[string]any{
					"ip": allowed,
				})
				continue
			}
			if allowed == clientIP {
				return true
			}
		}
	}

	return false
}

// Start starts the admin server.
func (s *Server) Start() error {
	s.logger.Info("starting admin server", map[string]any{
		"address": s.config.Address,
	})
	return s.server.ListenAndServe()
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	s.authRateLimiter.stop()
	return s.server.Shutdown(ctx)
}

// ipRateLimiter tracks per-IP request counts within a sliding window.
type ipRateLimiter struct {
	mu       sync.Mutex
	clients  map[string]*clientWindow
	maxCount int
	window   time.Duration
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

type clientWindow struct {
	count   int
	resetAt time.Time
}

func newIPRateLimiter(maxCount int, window time.Duration) *ipRateLimiter {
	rl := &ipRateLimiter{
		clients:  make(map[string]*clientWindow),
		maxCount: maxCount,
		window:   window,
		stopCh:   make(chan struct{}),
	}
	rl.wg.Add(1)
	go rl.cleanupLoop()
	return rl
}

// cleanupLoop periodically removes expired entries from the rate limiter.
func (rl *ipRateLimiter) cleanupLoop() {
	defer rl.wg.Done()
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			rl.mu.Lock()
			now := time.Now()
			for ip, cw := range rl.clients {
				if now.After(cw.resetAt) {
					delete(rl.clients, ip)
				}
			}
			rl.mu.Unlock()
		case <-rl.stopCh:
			return
		}
	}
}

// stop stops the cleanup goroutine and waits for it to exit.
func (rl *ipRateLimiter) stop() {
	close(rl.stopCh)
	rl.wg.Wait()
}

func (rl *ipRateLimiter) allow(ip string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	cw, exists := rl.clients[ip]
	if !exists || now.After(cw.resetAt) {
		rl.clients[ip] = &clientWindow{count: 1, resetAt: now.Add(rl.window)}
		return true
	}

	if cw.count >= rl.maxCount {
		return false
	}
	cw.count++
	return true
}

// Package-level variables
var (
	Version     = "0.1.0"
	GitCommit   = "unknown"
	BuildDate   = "unknown"
	startTime   = time.Now()
	nodeID      = "lattice-node"
	clusterName = "lattice-cluster"
)

// SetNodeInfo sets node identification.
func SetNodeInfo(id, cluster string) {
	nodeID = id
	clusterName = cluster
}

// SetBuildInfo sets build metadata for version reporting.
func SetBuildInfo(version, commit, date string) {
	if version != "" {
		Version = version
	}
	if commit != "" {
		GitCommit = commit
	}
	if date != "" {
		BuildDate = date
	}
}
