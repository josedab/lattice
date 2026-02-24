package admin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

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
	LBPolicy            string         `json:"lb_policy"`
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

// VersionInfo contains version information.
type VersionInfo struct {
	Version   string `json:"version"`
	GitCommit string `json:"git_commit"`
	BuildDate string `json:"build_date"`
	GoVersion string `json:"go_version"`
}

// FilterChainInfo contains filter chain information.
type FilterChainInfo struct {
	Name    string       `json:"name"`
	Filters []FilterInfo `json:"filters"`
}

// FilterInfo contains individual filter information.
type FilterInfo struct {
	Name string `json:"name"`
}
