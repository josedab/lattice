package admin

import (
	"encoding/json"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"time"
)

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
