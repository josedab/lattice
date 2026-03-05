package admin

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/internal/observability"
)

// handleHealth handles health check requests.
// When ?verbose=true is specified, returns per-component health details.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	verbose := r.URL.Query().Get("verbose") == "true"

	if !verbose {
		s.writeJSON(w, http.StatusOK, map[string]string{
			"status": "healthy",
		})
		return
	}

	s.healthMu.RLock()
	checks := make(map[string]func() error, len(s.healthChecks))
	for name, check := range s.healthChecks {
		checks[name] = check
	}
	s.healthMu.RUnlock()

	components := make(map[string]string, len(checks))
	allHealthy := true
	for name, check := range checks {
		if err := check(); err != nil {
			components[name] = err.Error()
			allHealthy = false
		} else {
			components[name] = "healthy"
		}
	}

	status := "healthy"
	httpStatus := http.StatusOK
	if !allHealthy {
		status = "degraded"
		httpStatus = http.StatusServiceUnavailable
	}

	s.writeJSON(w, httpStatus, map[string]any{
		"status":     status,
		"components": components,
	})
}

// handleReady handles readiness check requests.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	reasons := s.checkReadiness()

	if len(reasons) == 0 {
		s.writeJSON(w, http.StatusOK, map[string]string{
			"status": "ready",
		})
	} else {
		s.writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":  "not ready",
			"reasons": reasons,
		})
	}
}

// checkReadiness returns a list of reasons the proxy is not ready.
// An empty slice means the proxy is ready.
func (s *Server) checkReadiness() []string {
	var reasons []string

	// Check that cluster manager is available and has at least one cluster with healthy endpoints
	if s.clusters != nil {
		clusterNames := s.clusters.ListClusters()
		if len(clusterNames) > 0 {
			allUnhealthy := true
			for _, name := range clusterNames {
				cl := s.clusters.GetCluster(name)
				if cl == nil {
					continue
				}
				for _, ep := range cl.GetEndpoints() {
					if ep.IsHealthy() {
						allUnhealthy = false
						break
					}
				}
				if !allUnhealthy {
					break
				}
			}
			if allUnhealthy {
				reasons = append(reasons, "no healthy endpoints in any cluster")
			}
		}
	}

	// Check custom readiness checks
	for _, check := range s.readinessChecks {
		if err := check(); err != nil {
			reasons = append(reasons, err.Error())
		}
	}

	return reasons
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

// handleVersion returns lightweight version information.
func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, VersionInfo{
		Version:   Version,
		GitCommit: GitCommit,
		BuildDate: BuildDate,
		GoVersion: runtime.Version(),
	})
}

// handleConfigDump returns the full configuration.
func (s *Server) handleConfigDump(w http.ResponseWriter, r *http.Request) {
	dump := ConfigDump{
		Configs: []ConfigEntry{},
	}

	// Add raw configuration (with secrets masked)
	if s.configProvider != nil {
		dump.Configs = append(dump.Configs, ConfigEntry{
			Type:   "bootstrap",
			Config: s.configProvider(),
		})
	}

	// Add listener info
	if s.listenerProvider != nil {
		dump.Configs = append(dump.Configs, ConfigEntry{
			Type:   "listeners",
			Config: s.listenerProvider(),
		})
	}

	// Add route info
	if s.routeProvider != nil {
		dump.Configs = append(dump.Configs, ConfigEntry{
			Type:   "routes",
			Config: s.routeProvider(),
		})
	}

	// Add cluster info
	if s.clusters != nil {
		clusterNames := s.clusters.ListClusters()
		clusterInfos := make([]ClusterInfo, 0, len(clusterNames))
		for _, name := range clusterNames {
			cl := s.clusters.GetCluster(name)
			if cl != nil {
				info := ClusterInfo{
					Name:     name,
					Type:     cl.Config().Type.String(),
					LBPolicy: cl.Config().LoadBalancer.String(),
				}
				endpoints := cl.GetEndpoints()
				info.TotalEndpoints = len(endpoints)
				for _, ep := range endpoints {
					if ep.IsHealthy() {
						info.HealthyEndpoints++
					}
					info.Endpoints = append(info.Endpoints, EndpointInfo{
						Address: ep.Addr(),
						Healthy: ep.IsHealthy(),
					})
				}
				clusterInfos = append(clusterInfos, info)
			}
		}
		dump.Configs = append(dump.Configs, ConfigEntry{
			Type:   "clusters",
			Config: clusterInfos,
		})
	}

	s.writeJSON(w, http.StatusOK, dump)
}

// handleListeners returns listener information.
func (s *Server) handleListeners(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "Only GET method is allowed")
		return
	}

	params, err := parseQueryParams(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest, "Invalid query parameters")
		return
	}

	var listeners []ListenerInfo
	if s.listenerProvider != nil {
		listeners = s.listenerProvider()
	}
	if listeners == nil {
		listeners = []ListenerInfo{}
	}

	response := paginate(listeners, params)
	s.writeJSON(w, http.StatusOK, response)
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

			// Apply health filter if specified
			if healthFilter, ok := params.Filters["health"]; ok {
				endpoints := cl.GetEndpoints()
				healthyCount := 0
				for _, ep := range endpoints {
					if ep.IsHealthy() {
						healthyCount++
					}
				}
				switch healthFilter {
				case "healthy":
					if healthyCount == 0 {
						continue
					}
				case "unhealthy":
					if healthyCount == len(endpoints) {
						continue
					}
				case "degraded":
					if healthyCount == 0 || healthyCount == len(endpoints) {
						continue
					}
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
				Type:             cl.Config().Type.String(),
				LBPolicy:         cl.Config().LoadBalancer.String(),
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
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "Only GET method is allowed")
		return
	}

	params, err := parseQueryParams(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest, "Invalid query parameters")
		return
	}

	var routes []RouteInfo
	if s.routeProvider != nil {
		routes = s.routeProvider()
	}
	if routes == nil {
		routes = []RouteInfo{}
	}

	response := paginate(routes, params)
	s.writeJSON(w, http.StatusOK, response)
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
		s.writeError(w, http.StatusNotFound, ErrCodeNotFound, "metrics not available")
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
		ct := r.Header.Get("Content-Type")
		if ct != "" && !strings.HasPrefix(ct, "application/json") {
			s.writeError(w, http.StatusUnsupportedMediaType, ErrCodeBadRequest,
				"Content-Type must be application/json")
			return
		}

		var req struct {
			Level string `json:"level"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&req); err != nil {
			s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest, "invalid request body")
			return
		}

		var level observability.LogLevel
		switch strings.ToLower(req.Level) {
		case "debug":
			level = observability.LevelDebug
		case "info":
			level = observability.LevelInfo
		case "warn":
			level = observability.LevelWarn
		case "error":
			level = observability.LevelError
		default:
			s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest,
				fmt.Sprintf("invalid log level: %q (valid: debug, info, warn, error)", req.Level))
			return
		}

		s.logger.SetLevel(level)
		s.logger.Info("log level changed", map[string]any{"level": req.Level})

		s.writeJSON(w, http.StatusOK, map[string]string{
			"level":    req.Level,
			"previous": s.logger.GetLevel().String(),
		})
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]string{
		"level": s.logger.GetLevel().String(),
	})
}

// handleFilters returns active filter chain information.
func (s *Server) handleFilters(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed,
			"Only GET method is allowed")
		return
	}

	var chains []FilterChainInfo
	if s.filterProvider != nil {
		chains = s.filterProvider()
	}
	if chains == nil {
		chains = []FilterChainInfo{}
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"filter_chains": chains,
	})
}

// handleConfigValidate validates a YAML configuration without applying it.
func (s *Server) handleConfigValidate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed,
			"Only POST method is allowed")
		return
	}

	ct := r.Header.Get("Content-Type")
	if ct != "" && !strings.HasPrefix(ct, "application/yaml") && !strings.HasPrefix(ct, "application/x-yaml") && !strings.HasPrefix(ct, "text/yaml") && !strings.HasPrefix(ct, "application/json") {
		s.writeError(w, http.StatusUnsupportedMediaType, ErrCodeBadRequest,
			"Content-Type must be application/yaml, text/yaml, or application/json")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20)) // 1MB limit
	if err != nil {
		s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest,
			"Failed to read request body")
		return
	}
	defer r.Body.Close()

	if len(body) == 0 {
		s.writeError(w, http.StatusBadRequest, ErrCodeBadRequest,
			"Request body must contain YAML configuration")
		return
	}

	cfg, err := config.Parse(body)
	if err != nil {
		s.writeJSON(w, http.StatusOK, map[string]any{
			"valid":  false,
			"errors": []string{err.Error()},
		})
		return
	}

	result := config.Validate(cfg)
	errors := make([]string, 0)
	warnings := make([]string, 0)

	for _, e := range result.Errors {
		errors = append(errors, e)
	}
	for _, w := range result.Warnings {
		warnings = append(warnings, w)
	}

	s.writeJSON(w, http.StatusOK, map[string]any{
		"valid":    result.IsValid(),
		"errors":   errors,
		"warnings": warnings,
	})
}
