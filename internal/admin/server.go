// Package admin implements the admin API server.
package admin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
)

// Server provides the admin HTTP API.
type Server struct {
	config          *Config
	server          *http.Server
	mux             *http.ServeMux
	clusters        *cluster.Manager
	metrics         *observability.Metrics
	logger          *observability.Logger
	customHandlers  map[string]http.HandlerFunc
	authRateLimiter *ipRateLimiter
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

// handleHealth handles health check requests.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{
		"status": "healthy",
	})
}

// handleReady handles readiness check requests.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	// Check if we're ready to serve traffic
	ready := true // Add actual readiness checks here

	if ready {
		s.writeJSON(w, http.StatusOK, map[string]string{
			"status": "ready",
		})
	} else {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "not ready",
		})
	}
}

// handleServerInfo returns server information.
func (s *Server) handleServerInfo(w http.ResponseWriter, r *http.Request) {
	info := ServerInfo{
		Version:     Version,
		State:       "LIVE",
		Uptime:      time.Since(startTime).String(),
		CommandLine: "",
		Node: NodeInfo{
			ID:      nodeID,
			Cluster: clusterName,
		},
	}

	s.writeJSON(w, http.StatusOK, info)
}

// handleConfigDump returns the full configuration.
func (s *Server) handleConfigDump(w http.ResponseWriter, r *http.Request) {
	dump := ConfigDump{
		Configs: []ConfigEntry{
			{
				Type: "listeners",
				// Add listener configs
			},
			{
				Type: "routes",
				// Add route configs
			},
			{
				Type: "clusters",
				// Add cluster configs
			},
		},
	}

	s.writeJSON(w, http.StatusOK, dump)
}

// handleListeners returns listener information.
func (s *Server) handleListeners(w http.ResponseWriter, r *http.Request) {
	listeners := []ListenerInfo{
		// Populate from listener manager
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"listeners": listeners,
	})
}

// handleClusters returns cluster information.
func (s *Server) handleClusters(w http.ResponseWriter, r *http.Request) {
	// Only allow GET method
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed",
			"Only GET method is allowed")
		return
	}

	params, err := parseQueryParams(r)
	if err != nil {
		s.logger.Warn("invalid query params", map[string]any{"error": err.Error(), "path": r.URL.Path})
		s.writeError(w, http.StatusBadRequest, "invalid_query_params", "Invalid query parameters")
		return
	}

	// Get all clusters from manager
	var clusters []ClusterInfo
	if s.clusters != nil {
		// Get cluster names and info
		clusterList := s.clusters.ListClusters()
		for _, name := range clusterList {
			cl := s.clusters.GetCluster(name)
			if cl == nil {
				continue
			}

			// Apply name filter if specified
			if nameFilter, ok := params.Filters["name"]; ok {
				if !strings.Contains(strings.ToLower(name), strings.ToLower(nameFilter)) {
					continue
				}
			}

			endpoints := cl.GetEndpoints()
			healthyCount := 0
			endpointInfos := make([]EndpointInfo, 0, len(endpoints))

			for _, ep := range endpoints {
				if ep.IsHealthy() {
					healthyCount++
				}
				endpointInfos = append(endpointInfos, EndpointInfo{
					Address:  ep.Address,
					Port:     int(ep.Port),
					Healthy:  ep.IsHealthy(),
					Weight:   int(ep.Weight),
					Requests: ep.ActiveRequests(),
				})
			}

			clusters = append(clusters, ClusterInfo{
				Name:             name,
				Type:             cl.Config().LoadBalancer.String(),
				HealthyEndpoints: healthyCount,
				TotalEndpoints:   len(endpoints),
				Endpoints:        endpointInfos,
			})
		}
	}

	// Apply sorting
	if params.Sort == "name" {
		sort.Slice(clusters, func(i, j int) bool {
			if params.Order == "desc" {
				return clusters[i].Name > clusters[j].Name
			}
			return clusters[i].Name < clusters[j].Name
		})
	}

	// Apply pagination
	response := paginate(clusters, params)
	s.writeJSON(w, http.StatusOK, response)
}

// handleRoutes returns route information.
func (s *Server) handleRoutes(w http.ResponseWriter, r *http.Request) {
	routes := []RouteInfo{
		// Populate from router
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"routes": routes,
	})
}

// handleStats returns statistics.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats := Stats{
		Server: ServerStats{
			TotalConnections:  0,
			ActiveConnections: 0,
			TotalRequests:     0,
		},
		Memory: MemoryStats{
			Allocated:  runtime.MemStats{}.Alloc,
			TotalAlloc: runtime.MemStats{}.TotalAlloc,
			Sys:        runtime.MemStats{}.Sys,
			NumGC:      runtime.MemStats{}.NumGC,
		},
	}

	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	stats.Memory.Allocated = memStats.Alloc
	stats.Memory.TotalAlloc = memStats.TotalAlloc
	stats.Memory.Sys = memStats.Sys
	stats.Memory.NumGC = memStats.NumGC

	s.writeJSON(w, http.StatusOK, stats)
}

// handlePrometheusStats returns stats in Prometheus format.
func (s *Server) handlePrometheusStats(w http.ResponseWriter, r *http.Request) {
	if s.metrics != nil {
		s.metrics.Handler().ServeHTTP(w, r)
	} else {
		http.Error(w, "metrics not available", http.StatusNotFound)
	}
}

// handleRuntime returns runtime information.
func (s *Server) handleRuntime(w http.ResponseWriter, r *http.Request) {
	info := RuntimeInfo{
		GOOS:         runtime.GOOS,
		GOARCH:       runtime.GOARCH,
		NumCPU:       runtime.NumCPU(),
		NumGoroutine: runtime.NumGoroutine(),
		GoVersion:    runtime.Version(),
	}

	s.writeJSON(w, http.StatusOK, info)
}

// handleLogging handles log level changes.
func (s *Server) handleLogging(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		var req struct {
			Level string `json:"level"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}

		s.writeJSON(w, http.StatusOK, map[string]string{
			"level": req.Level,
		})
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]string{
		"level": "info",
	})
}

// writeJSON writes a JSON response.
func (s *Server) writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-API-Version", APIVersion)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// Response types

// APIVersion is the current API version.
const APIVersion = "v1"

// Standard error codes.
const (
	ErrCodeNotFound           = "not_found"
	ErrCodeBadRequest         = "bad_request"
	ErrCodeUnauthorized       = "unauthorized"
	ErrCodeForbidden          = "forbidden"
	ErrCodeMethodNotAllowed   = "method_not_allowed"
	ErrCodeInternalError      = "internal_error"
	ErrCodeValidationFailed   = "validation_failed"
	ErrCodeResourceExists     = "resource_exists"
	ErrCodeResourceNotFound   = "resource_not_found"
	ErrCodeServiceUnavailable = "service_unavailable"
)

// ErrorResponse represents a standard error response.
type ErrorResponse struct {
	Error   string `json:"error"`
	Code    string `json:"code"`
	Details any    `json:"details,omitempty"`
}

// ListResponse represents a paginated list response.
type ListResponse struct {
	Items      any `json:"items"`
	TotalCount int `json:"total_count"`
	Offset     int `json:"offset"`
	Limit      int `json:"limit"`
}

// writeError writes a standard error response.
func (s *Server) writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-API-Version", APIVersion)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{
		Error: message,
		Code:  code,
	})
}

// writeErrorWithDetails writes a standard error response with additional details.
func (s *Server) writeErrorWithDetails(w http.ResponseWriter, status int, code, message string, details any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-API-Version", APIVersion)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{
		Error:   message,
		Code:    code,
		Details: details,
	})
}

// QueryParams contains parsed query parameters for list endpoints.
type QueryParams struct {
	Limit   int
	Offset  int
	Sort    string
	Order   string // "asc" or "desc"
	Filters map[string]string
}

// DefaultLimit is the default number of items per page.
const DefaultLimit = 100

// MaxLimit is the maximum number of items per page.
const MaxLimit = 1000

// parseQueryParams parses pagination and filter parameters from the request.
// Returns an error if limit or offset values are invalid.
func parseQueryParams(r *http.Request) (QueryParams, error) {
	q := QueryParams{
		Limit:   DefaultLimit,
		Offset:  0,
		Sort:    "",
		Order:   "asc",
		Filters: make(map[string]string),
	}

	// Parse limit
	if limitStr := r.URL.Query().Get("limit"); limitStr != "" {
		limit, err := strconv.Atoi(limitStr)
		if err != nil {
			return q, fmt.Errorf("invalid limit parameter: %q is not a valid integer", limitStr)
		}
		if limit <= 0 {
			return q, fmt.Errorf("invalid limit parameter: must be positive, got %d", limit)
		}
		if limit > MaxLimit {
			limit = MaxLimit
		}
		q.Limit = limit
	}

	// Parse offset
	if offsetStr := r.URL.Query().Get("offset"); offsetStr != "" {
		offset, err := strconv.Atoi(offsetStr)
		if err != nil {
			return q, fmt.Errorf("invalid offset parameter: %q is not a valid integer", offsetStr)
		}
		if offset < 0 {
			return q, fmt.Errorf("invalid offset parameter: must be non-negative, got %d", offset)
		}
		q.Offset = offset
	}

	// Parse sort
	q.Sort = r.URL.Query().Get("sort")

	// Parse order
	if order := r.URL.Query().Get("order"); order == "desc" {
		q.Order = "desc"
	}

	// Parse filters (filter.* parameters)
	for key, values := range r.URL.Query() {
		if strings.HasPrefix(key, "filter.") && len(values) > 0 {
			filterKey := strings.TrimPrefix(key, "filter.")
			q.Filters[filterKey] = values[0]
		}
	}

	return q, nil
}

// paginate applies pagination to a slice and returns the ListResponse.
func paginate[T any](items []T, params QueryParams) ListResponse {
	total := len(items)

	// Apply offset
	start := params.Offset
	if start > total {
		start = total
	}

	// Apply limit
	end := start + params.Limit
	if end > total {
		end = total
	}

	return ListResponse{
		Items:      items[start:end],
		TotalCount: total,
		Offset:     params.Offset,
		Limit:      params.Limit,
	}
}

// ServerInfo contains server information.
type ServerInfo struct {
	Version     string   `json:"version"`
	State       string   `json:"state"`
	Uptime      string   `json:"uptime"`
	CommandLine string   `json:"command_line_options,omitempty"`
	Node        NodeInfo `json:"node"`
}

// NodeInfo contains node identification.
type NodeInfo struct {
	ID      string `json:"id"`
	Cluster string `json:"cluster"`
	Zone    string `json:"zone,omitempty"`
}

// ConfigDump contains full configuration.
type ConfigDump struct {
	Configs []ConfigEntry `json:"configs"`
}

// ConfigEntry is a configuration entry.
type ConfigEntry struct {
	Type   string `json:"@type"`
	Config any    `json:"config"`
}

// ListenerInfo contains listener information.
type ListenerInfo struct {
	Name        string `json:"name"`
	Address     string `json:"address"`
	State       string `json:"state"`
	Connections int    `json:"connections"`
}

// ClusterInfo contains cluster information.
type ClusterInfo struct {
	Name                string         `json:"name"`
	Type                string         `json:"type"`
	HealthyEndpoints    int            `json:"healthy_endpoints"`
	TotalEndpoints      int            `json:"total_endpoints"`
	CircuitBreakerState string         `json:"circuit_breaker_state"`
	Endpoints           []EndpointInfo `json:"endpoints"`
}

// EndpointInfo contains endpoint information.
type EndpointInfo struct {
	Address  string `json:"address"`
	Port     int    `json:"port"`
	Healthy  bool   `json:"healthy"`
	Weight   int    `json:"weight"`
	Requests int64  `json:"requests"`
}

// RouteInfo contains route information.
type RouteInfo struct {
	Name    string   `json:"name"`
	Domains []string `json:"domains"`
	Match   string   `json:"match"`
	Cluster string   `json:"cluster"`
}

// Stats contains server statistics.
type Stats struct {
	Server ServerStats `json:"server"`
	Memory MemoryStats `json:"memory"`
}

// ServerStats contains server statistics.
type ServerStats struct {
	TotalConnections  int64 `json:"total_connections"`
	ActiveConnections int64 `json:"active_connections"`
	TotalRequests     int64 `json:"total_requests"`
}

// MemoryStats contains memory statistics.
type MemoryStats struct {
	Allocated  uint64 `json:"allocated"`
	TotalAlloc uint64 `json:"total_alloc"`
	Sys        uint64 `json:"sys"`
	NumGC      uint32 `json:"num_gc"`
}

// RuntimeInfo contains runtime information.
type RuntimeInfo struct {
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	NumCPU       int    `json:"num_cpu"`
	NumGoroutine int    `json:"num_goroutine"`
	GoVersion    string `json:"go_version"`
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
