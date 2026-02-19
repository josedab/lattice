// Package admin implements the admin API server.
package admin

import (
	"context"
	"crypto/subtle"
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
}

// Config configures the admin server.
type Config struct {
	Address      string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	EnablePprof  bool
	Auth         AuthConfig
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

	s := &Server{
		config:          cfg,
		mux:             mux,
		clusters:        clusters,
		metrics:         metrics,
		logger:          logger,
		customHandlers:  make(map[string]http.HandlerFunc),
		authRateLimiter: newIPRateLimiter(10, time.Minute), // 10 auth attempts per minute per IP
	}

	s.registerHandlers(mux)

	s.server = &http.Server{
		Addr:         cfg.Address,
		Handler:      s.hstsMiddleware(mux),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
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

// registerHandlers registers all admin handlers.
func (s *Server) registerHandlers(mux *http.ServeMux) {
	// Health and ready endpoints - NO authentication (required for k8s probes)
	// Available at both /health and /v1/health for consistency
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/ready", s.handleReady)
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/ready", s.handleReady)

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

	// Legacy endpoints (redirect to v1 for backward compatibility)
	mux.HandleFunc("/server_info", s.authMiddleware(s.handleServerInfo))
	mux.HandleFunc("/config_dump", s.authMiddleware(s.handleConfigDump))
	mux.HandleFunc("/listeners", s.authMiddleware(s.handleListeners))
	mux.HandleFunc("/clusters", s.authMiddleware(s.handleClusters))
	mux.HandleFunc("/routes", s.authMiddleware(s.handleRoutes))
	mux.HandleFunc("/stats", s.authMiddleware(s.handleStats))
	mux.HandleFunc("/stats/prometheus", s.authMiddleware(s.handlePrometheusStats))
	mux.HandleFunc("/runtime", s.authMiddleware(s.handleRuntime))
	mux.HandleFunc("/logging", s.authMiddleware(s.handleLogging))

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
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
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
				http.Error(w, "Forbidden", http.StatusForbidden)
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
			http.Error(w, "Unauthorized: API key required", http.StatusUnauthorized)
			return
		}

		if subtle.ConstantTimeCompare([]byte(apiKey), []byte(s.config.Auth.APIKey)) != 1 {
			s.logger.Warn("admin API access denied: invalid API key", map[string]any{
				"client_ip": s.getClientIP(r),
				"path":      r.URL.Path,
			})
			http.Error(w, "Unauthorized: invalid API key", http.StatusUnauthorized)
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
	return s.server.Shutdown(ctx)
}

// ipRateLimiter tracks per-IP request counts within a sliding window.
type ipRateLimiter struct {
	mu       sync.Mutex
	clients  map[string]*clientWindow
	maxCount int
	window   time.Duration
}

type clientWindow struct {
	count   int
	resetAt time.Time
}

func newIPRateLimiter(maxCount int, window time.Duration) *ipRateLimiter {
	return &ipRateLimiter{
		clients:  make(map[string]*clientWindow),
		maxCount: maxCount,
		window:   window,
	}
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
	startTime   = time.Now()
	nodeID      = "lattice-node"
	clusterName = "lattice-cluster"
)

// SetNodeInfo sets node identification.
func SetNodeInfo(id, cluster string) {
	nodeID = id
	clusterName = cluster
}
