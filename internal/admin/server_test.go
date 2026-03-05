package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Address != ":15000" {
		t.Errorf("expected address :15000, got %s", cfg.Address)
	}
	if cfg.ReadTimeout != 10*time.Second {
		t.Errorf("expected read timeout 10s, got %v", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 10*time.Second {
		t.Errorf("expected write timeout 10s, got %v", cfg.WriteTimeout)
	}
	if cfg.EnablePprof {
		t.Error("expected pprof to be disabled by default for security")
	}
}

func TestNewServer(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	tests := []struct {
		name   string
		config *Config
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
		},
		{
			name: "custom config",
			config: &Config{
				Address:      ":9000",
				ReadTimeout:  5 * time.Second,
				WriteTimeout: 5 * time.Second,
				EnablePprof:  false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := NewServer(tt.config, clusterMgr, metrics, logger)
			if server == nil {
				t.Fatal("expected non-nil server")
			}
			if server.server == nil {
				t.Fatal("expected non-nil http.Server")
			}
		})
	}
}

func TestHandleHealth(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()

	server.handleHealth(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]string
	json.NewDecoder(resp.Body).Decode(&body)

	if body["status"] != "healthy" {
		t.Errorf("expected status healthy, got %s", body["status"])
	}
}

func TestHandleReady(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()

	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]string
	json.NewDecoder(resp.Body).Decode(&body)

	if body["status"] != "ready" {
		t.Errorf("expected status ready, got %s", body["status"])
	}
}

func TestHandleServerInfo(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/server_info", nil)
	w := httptest.NewRecorder()

	server.handleServerInfo(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var info ServerInfo
	json.NewDecoder(resp.Body).Decode(&info)

	if info.Version == "" {
		t.Error("expected non-empty version")
	}
	if info.State != "LIVE" {
		t.Errorf("expected state LIVE, got %s", info.State)
	}
}

func TestHandleConfigDump(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/config_dump", nil)
	w := httptest.NewRecorder()

	server.handleConfigDump(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var dump ConfigDump
	json.NewDecoder(resp.Body).Decode(&dump)

	if len(dump.Configs) == 0 {
		t.Error("expected at least one config entry")
	}
}

func TestHandleListeners(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/listeners", nil)
	w := httptest.NewRecorder()

	server.handleListeners(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)

	if _, ok := body["items"]; !ok {
		t.Error("expected items key in paginated response")
	}
	if _, ok := body["total_count"]; !ok {
		t.Error("expected total_count key in paginated response")
	}
}

func TestHandleClusters(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/clusters", nil)
	w := httptest.NewRecorder()

	server.handleClusters(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)

	// Check for paginated response format
	if _, ok := body["items"]; !ok {
		t.Error("expected items key in response")
	}
	if _, ok := body["total_count"]; !ok {
		t.Error("expected total_count key in response")
	}
	if _, ok := body["offset"]; !ok {
		t.Error("expected offset key in response")
	}
	if _, ok := body["limit"]; !ok {
		t.Error("expected limit key in response")
	}
}

func TestHandleRoutes(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/routes", nil)
	w := httptest.NewRecorder()

	server.handleRoutes(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)

	if _, ok := body["items"]; !ok {
		t.Error("expected items key in paginated response")
	}
	if _, ok := body["total_count"]; !ok {
		t.Error("expected total_count key in paginated response")
	}
}

func TestHandleStats(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/stats", nil)
	w := httptest.NewRecorder()

	server.handleStats(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var stats Stats
	json.NewDecoder(resp.Body).Decode(&stats)

	// Memory stats should be populated
	if stats.Memory.Sys == 0 {
		t.Error("expected non-zero system memory")
	}
}

func TestHandleRuntime(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/runtime", nil)
	w := httptest.NewRecorder()

	server.handleRuntime(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var info RuntimeInfo
	json.NewDecoder(resp.Body).Decode(&info)

	if info.GOOS == "" {
		t.Error("expected non-empty GOOS")
	}
	if info.GOARCH == "" {
		t.Error("expected non-empty GOARCH")
	}
	if info.NumCPU == 0 {
		t.Error("expected non-zero NumCPU")
	}
	if info.GoVersion == "" {
		t.Error("expected non-empty GoVersion")
	}
}

func TestHandleLogging(t *testing.T) {
	server := createTestServer(t)

	t.Run("GET returns current level", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/logging", nil)
		w := httptest.NewRecorder()

		server.handleLogging(w, req)

		resp := w.Result()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("expected status 200, got %d", resp.StatusCode)
		}

		var body map[string]string
		json.NewDecoder(resp.Body).Decode(&body)

		if body["level"] == "" {
			t.Error("expected non-empty log level")
		}
	})

	t.Run("POST updates level", func(t *testing.T) {
		body := `{"level": "debug"}`
		req := httptest.NewRequest("POST", "/logging", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		server.handleLogging(w, req)

		resp := w.Result()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("expected status 200, got %d", resp.StatusCode)
		}

		var result map[string]string
		json.NewDecoder(resp.Body).Decode(&result)

		if result["level"] != "debug" {
			t.Errorf("expected level debug, got %s", result["level"])
		}
	})

	t.Run("POST with invalid JSON returns error", func(t *testing.T) {
		req := httptest.NewRequest("POST", "/logging", strings.NewReader("invalid"))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		server.handleLogging(w, req)

		resp := w.Result()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("expected status 400, got %d", resp.StatusCode)
		}
	})
}

func TestHandlePrometheusStats(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/stats/prometheus", nil)
	w := httptest.NewRecorder()

	server.handlePrometheusStats(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	// Should contain prometheus metrics format
	body := w.Body.String()
	if !strings.Contains(body, "# HELP") && !strings.Contains(body, "# TYPE") {
		t.Error("expected prometheus format output")
	}
}

func TestHandlePrometheusStats_NoMetrics(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	server := NewServer(nil, nil, nil, logger)

	req := httptest.NewRequest("GET", "/stats/prometheus", nil)
	w := httptest.NewRecorder()

	server.handlePrometheusStats(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", resp.StatusCode)
	}
}

func TestSetNodeInfo(t *testing.T) {
	SetNodeInfo("test-node", "test-cluster")

	if nodeID != "test-node" {
		t.Errorf("expected node ID test-node, got %s", nodeID)
	}
	if clusterName != "test-cluster" {
		t.Errorf("expected cluster test-cluster, got %s", clusterName)
	}

	// Reset
	SetNodeInfo("lattice-node", "lattice-cluster")
}

func TestServerShutdown(t *testing.T) {
	server := createTestServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := server.Shutdown(ctx)
	if err != nil {
		t.Errorf("unexpected shutdown error: %v", err)
	}
}

func TestWriteJSON(t *testing.T) {
	server := createTestServer(t)

	w := httptest.NewRecorder()
	data := map[string]string{"test": "value"}

	server.writeJSON(w, http.StatusCreated, data)

	resp := w.Result()
	if resp.StatusCode != http.StatusCreated {
		t.Errorf("expected status 201, got %d", resp.StatusCode)
	}

	contentType := resp.Header.Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("expected content-type application/json, got %s", contentType)
	}

	var result map[string]string
	json.NewDecoder(resp.Body).Decode(&result)

	if result["test"] != "value" {
		t.Errorf("expected test=value, got %s", result["test"])
	}
}

// Helper function to create a test server
func createTestServer(t *testing.T) *Server {
	t.Helper()
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()
	return NewServer(nil, clusterMgr, metrics, logger)
}

// Helper function to create a test server with authentication enabled
func createAuthenticatedTestServer(t *testing.T, apiKey string, allowedIPs []string) *Server {
	t.Helper()
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()
	config := &Config{
		Address:      ":15000",
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		EnablePprof:  false,
		Auth: AuthConfig{
			Enabled:    true,
			APIKey:     apiKey,
			AllowedIPs: allowedIPs,
		},
	}
	return NewServer(config, clusterMgr, metrics, logger)
}

func TestAuthMiddleware_NoAuth(t *testing.T) {
	server := createTestServer(t)

	// Without auth enabled, all endpoints should be accessible
	req := httptest.NewRequest("GET", "/server_info", nil)
	w := httptest.NewRecorder()

	server.handleServerInfo(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_MissingAPIKey(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", nil)

	req := httptest.NewRequest("GET", "/server_info", nil)
	req.RemoteAddr = "192.168.1.1:12345"
	w := httptest.NewRecorder()

	// Call via the mux to go through middleware
	handler := server.authMiddleware(server.handleServerInfo)
	handler(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_InvalidAPIKey(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", nil)

	req := httptest.NewRequest("GET", "/server_info", nil)
	req.Header.Set("X-API-Key", "wrong-key")
	req.RemoteAddr = "192.168.1.1:12345"
	w := httptest.NewRecorder()

	handler := server.authMiddleware(server.handleServerInfo)
	handler(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_ValidAPIKey(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", nil)

	req := httptest.NewRequest("GET", "/server_info", nil)
	req.Header.Set("X-API-Key", "secret-key")
	req.RemoteAddr = "192.168.1.1:12345"
	w := httptest.NewRecorder()

	handler := server.authMiddleware(server.handleServerInfo)
	handler(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_IPAllowlist_Allowed(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", []string{"192.168.1.0/24"})

	req := httptest.NewRequest("GET", "/server_info", nil)
	req.Header.Set("X-API-Key", "secret-key")
	req.RemoteAddr = "192.168.1.100:12345"
	w := httptest.NewRecorder()

	handler := server.authMiddleware(server.handleServerInfo)
	handler(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_IPAllowlist_Denied(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", []string{"192.168.1.0/24"})

	req := httptest.NewRequest("GET", "/server_info", nil)
	req.Header.Set("X-API-Key", "secret-key")
	req.RemoteAddr = "10.0.0.1:12345"
	w := httptest.NewRecorder()

	handler := server.authMiddleware(server.handleServerInfo)
	handler(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("expected status 403, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_IPAllowlist_ExactIP(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", []string{"192.168.1.100"})

	tests := []struct {
		name       string
		remoteAddr string
		wantStatus int
	}{
		{
			name:       "exact match",
			remoteAddr: "192.168.1.100:12345",
			wantStatus: http.StatusOK,
		},
		{
			name:       "different IP",
			remoteAddr: "192.168.1.101:12345",
			wantStatus: http.StatusForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/server_info", nil)
			req.Header.Set("X-API-Key", "secret-key")
			req.RemoteAddr = tt.remoteAddr
			w := httptest.NewRecorder()

			handler := server.authMiddleware(server.handleServerInfo)
			handler(w, req)

			resp := w.Result()
			if resp.StatusCode != tt.wantStatus {
				t.Errorf("expected status %d, got %d", tt.wantStatus, resp.StatusCode)
			}
		})
	}
}

func TestAuthMiddleware_HealthEndpoint_NoAuth(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", nil)

	// Health endpoint should work without authentication
	req := httptest.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()

	// handleHealth is NOT wrapped with authMiddleware
	server.handleHealth(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
}

func TestAuthMiddleware_ReadyEndpoint_NoAuth(t *testing.T) {
	server := createAuthenticatedTestServer(t, "secret-key", nil)

	// Ready endpoint should work without authentication
	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()

	// handleReady is NOT wrapped with authMiddleware
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
}

func TestGetClientIP(t *testing.T) {
	server := createTestServer(t)

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		want       string
	}{
		{
			name:       "remote addr only",
			remoteAddr: "192.168.1.1:12345",
			xff:        "",
			want:       "192.168.1.1",
		},
		{
			name:       "X-Forwarded-For single IP",
			remoteAddr: "127.0.0.1:12345",
			xff:        "203.0.113.50",
			want:       "203.0.113.50",
		},
		{
			name:       "X-Forwarded-For multiple IPs",
			remoteAddr: "127.0.0.1:12345",
			xff:        "203.0.113.50, 70.41.3.18, 150.172.238.178",
			want:       "203.0.113.50",
		},
		{
			name:       "remote addr without port",
			remoteAddr: "192.168.1.1",
			xff:        "",
			want:       "192.168.1.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/", nil)
			req.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				req.Header.Set("X-Forwarded-For", tt.xff)
			}

			got := server.getClientIP(req)
			if got != tt.want {
				t.Errorf("getClientIP() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestIsIPAllowed(t *testing.T) {
	tests := []struct {
		name       string
		allowedIPs []string
		clientIP   string
		want       bool
	}{
		{
			name:       "exact match",
			allowedIPs: []string{"192.168.1.100"},
			clientIP:   "192.168.1.100",
			want:       true,
		},
		{
			name:       "CIDR match",
			allowedIPs: []string{"192.168.1.0/24"},
			clientIP:   "192.168.1.50",
			want:       true,
		},
		{
			name:       "CIDR no match",
			allowedIPs: []string{"192.168.1.0/24"},
			clientIP:   "192.168.2.1",
			want:       false,
		},
		{
			name:       "multiple ranges one match",
			allowedIPs: []string{"10.0.0.0/8", "192.168.1.0/24"},
			clientIP:   "10.5.5.5",
			want:       true,
		},
		{
			name:       "invalid IP",
			allowedIPs: []string{"192.168.1.0/24"},
			clientIP:   "invalid",
			want:       false,
		},
		{
			name:       "IPv6 exact match",
			allowedIPs: []string{"::1"},
			clientIP:   "::1",
			want:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := createAuthenticatedTestServer(t, "key", tt.allowedIPs)
			got := server.isIPAllowed(tt.clientIP)
			if got != tt.want {
				t.Errorf("isIPAllowed(%q) = %v, want %v", tt.clientIP, got, tt.want)
			}
		})
	}
}

func TestHandleReady_WithHealthyClusters(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	// Add a cluster with a healthy endpoint
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:         "backend",
		Type:         types.ClusterTypeStatic,
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 9001, Weight: 100},
		},
	})

	server := NewServer(nil, clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200 with healthy endpoints, got %d", resp.StatusCode)
	}

	var body map[string]string
	json.NewDecoder(resp.Body).Decode(&body)
	if body["status"] != "ready" {
		t.Errorf("expected ready, got %s", body["status"])
	}
}

func TestHandleReady_AllEndpointsUnhealthy(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	// Add a cluster with endpoints
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:         "backend",
		Type:         types.ClusterTypeStatic,
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 9001, Weight: 100},
		},
	})

	// Mark all endpoints as unhealthy
	cl := clusterMgr.GetCluster("backend")
	for _, ep := range cl.GetEndpoints() {
		ep.SetHealthy(false)
	}

	server := NewServer(nil, clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 with all unhealthy endpoints, got %d", resp.StatusCode)
	}
}

func TestHandleReady_NoClusters(t *testing.T) {
	// With no clusters configured (e.g., xDS-only), should be ready
	server := createTestServer(t)

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200 with no clusters, got %d", resp.StatusCode)
	}
}

func TestHandleReady_CustomReadinessCheck(t *testing.T) {
	server := createTestServer(t)

	// Add a failing readiness check
	server.AddReadinessCheck(func() error {
		return fmt.Errorf("database not connected")
	})

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 with failing readiness check, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)
	reasons, ok := body["reasons"].([]any)
	if !ok || len(reasons) == 0 {
		t.Error("expected reasons in not-ready response")
	}
}

func TestHandleReady_CustomReadinessCheckPassing(t *testing.T) {
	server := createTestServer(t)

	// Add a passing readiness check
	server.AddReadinessCheck(func() error {
		return nil
	})

	req := httptest.NewRequest("GET", "/ready", nil)
	w := httptest.NewRecorder()
	server.handleReady(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200 with passing readiness check, got %d", resp.StatusCode)
	}
}

func TestHandleConfigDump_WithConfigProvider(t *testing.T) {
	server := createTestServer(t)

	mockConfig := map[string]string{"node_id": "test-node"}
	server.SetConfigProvider(func() any {
		return mockConfig
	})

	req := httptest.NewRequest("GET", "/config_dump", nil)
	w := httptest.NewRecorder()
	server.handleConfigDump(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var dump ConfigDump
	json.NewDecoder(resp.Body).Decode(&dump)

	// Should have bootstrap entry
	found := false
	for _, c := range dump.Configs {
		if c.Type == "bootstrap" {
			found = true
		}
	}
	if !found {
		t.Error("expected bootstrap config entry in dump")
	}
}

func TestVersionEndpoint(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	// Set known build info
	SetBuildInfo("1.2.3", "abc123", "2026-01-01T00:00:00Z")

	server := NewServer(DefaultConfig(), clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/v1/version", nil)
	w := httptest.NewRecorder()
	server.mux.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", w.Code)
	}

	var info VersionInfo
	if err := json.NewDecoder(w.Body).Decode(&info); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if info.Version != "1.2.3" {
		t.Errorf("expected version 1.2.3, got %s", info.Version)
	}
	if info.GitCommit != "abc123" {
		t.Errorf("expected commit abc123, got %s", info.GitCommit)
	}
	if info.BuildDate != "2026-01-01T00:00:00Z" {
		t.Errorf("expected build date 2026-01-01T00:00:00Z, got %s", info.BuildDate)
	}
	if info.GoVersion == "" {
		t.Error("expected non-empty Go version")
	}
}

func TestLegacyEndpoints_DeprecationHeaders(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	server := NewServer(DefaultConfig(), clusterMgr, metrics, logger)

	legacyPaths := []struct {
		legacy    string
		versioned string
	}{
		{"/server_info", "/v1/server_info"},
		{"/clusters", "/v1/clusters"},
		{"/routes", "/v1/routes"},
		{"/stats", "/v1/stats"},
		{"/runtime", "/v1/runtime"},
		{"/logging", "/v1/logging"},
		{"/filters", "/v1/filters"},
	}

	for _, tc := range legacyPaths {
		t.Run(tc.legacy, func(t *testing.T) {
			req := httptest.NewRequest("GET", tc.legacy, nil)
			w := httptest.NewRecorder()
			server.mux.ServeHTTP(w, req)

			if dep := w.Header().Get("Deprecation"); dep != "true" {
				t.Errorf("expected Deprecation: true header, got %q", dep)
			}
			link := w.Header().Get("Link")
			if link == "" {
				t.Error("expected Link header with successor-version")
			}
			if !strings.Contains(link, tc.versioned) {
				t.Errorf("expected Link to contain %q, got %q", tc.versioned, link)
			}
		})
	}
}

func TestVersionedEndpoints_NoDeprecationHeaders(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	server := NewServer(DefaultConfig(), clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/v1/clusters", nil)
	w := httptest.NewRecorder()
	server.mux.ServeHTTP(w, req)

	if dep := w.Header().Get("Deprecation"); dep != "" {
		t.Errorf("versioned endpoint should not have Deprecation header, got %q", dep)
	}
}

func TestCORSMiddleware_Disabled(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	server := NewServer(&Config{
		Address: ":0",
		CORS:    CORSConfig{Enabled: false},
	}, clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/v1/health", nil)
	req.Header.Set("Origin", "http://example.com")
	w := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w, req)

	if w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Error("expected no CORS headers when disabled")
	}
}

func TestCORSMiddleware_Enabled(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	server := NewServer(&Config{
		Address: ":0",
		CORS: CORSConfig{
			Enabled:        true,
			AllowedOrigins: []string{"http://dashboard.example.com"},
			AllowedMethods: []string{"GET", "POST"},
			AllowedHeaders: []string{"Content-Type", "X-API-Key"},
			MaxAge:         3600,
		},
	}, clusterMgr, metrics, logger)

	// Test: allowed origin
	req := httptest.NewRequest("GET", "/v1/health", nil)
	req.Header.Set("Origin", "http://dashboard.example.com")
	w := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w, req)

	if w.Header().Get("Access-Control-Allow-Origin") != "http://dashboard.example.com" {
		t.Errorf("expected allowed origin, got %q", w.Header().Get("Access-Control-Allow-Origin"))
	}
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	// Test: disallowed origin
	req2 := httptest.NewRequest("GET", "/v1/health", nil)
	req2.Header.Set("Origin", "http://evil.com")
	w2 := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w2, req2)

	if w2.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Error("expected no CORS headers for disallowed origin")
	}

	// Test: preflight OPTIONS request
	req3 := httptest.NewRequest("OPTIONS", "/v1/clusters", nil)
	req3.Header.Set("Origin", "http://dashboard.example.com")
	w3 := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w3, req3)

	if w3.Code != http.StatusNoContent {
		t.Errorf("expected 204 for preflight, got %d", w3.Code)
	}
	if w3.Header().Get("Access-Control-Allow-Methods") != "GET, POST" {
		t.Errorf("expected allowed methods, got %q", w3.Header().Get("Access-Control-Allow-Methods"))
	}
	if w3.Header().Get("Access-Control-Max-Age") != "3600" {
		t.Errorf("expected max age 3600, got %q", w3.Header().Get("Access-Control-Max-Age"))
	}
}

func TestCORSMiddleware_Wildcard(t *testing.T) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("test")
	clusterMgr := cluster.NewManager()

	server := NewServer(&Config{
		Address: ":0",
		CORS: CORSConfig{
			Enabled:        true,
			AllowedOrigins: []string{"*"},
		},
	}, clusterMgr, metrics, logger)

	req := httptest.NewRequest("GET", "/v1/health", nil)
	req.Header.Set("Origin", "http://any-origin.com")
	w := httptest.NewRecorder()
	server.server.Handler.ServeHTTP(w, req)

	if w.Header().Get("Access-Control-Allow-Origin") != "http://any-origin.com" {
		t.Errorf("expected wildcard to match any origin, got %q", w.Header().Get("Access-Control-Allow-Origin"))
	}
}

func TestHandleFilters(t *testing.T) {
	server := createTestServer(t)

	// Without provider: should return empty list
	req := httptest.NewRequest("GET", "/v1/filters", nil)
	w := httptest.NewRecorder()
	server.handleFilters(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)
	chains, ok := body["filter_chains"].([]any)
	if !ok || len(chains) != 0 {
		t.Errorf("expected empty filter_chains array, got %v", body["filter_chains"])
	}

	// With provider
	server.SetFilterProvider(func() []FilterChainInfo {
		return []FilterChainInfo{
			{Name: "default", Filters: []FilterInfo{{Name: "rate_limit"}, {Name: "auth"}}},
		}
	})

	req = httptest.NewRequest("GET", "/v1/filters", nil)
	w = httptest.NewRecorder()
	server.handleFilters(w, req)

	resp = w.Result()
	json.NewDecoder(resp.Body).Decode(&body)
	chains, _ = body["filter_chains"].([]any)
	if len(chains) != 1 {
		t.Errorf("expected 1 filter chain, got %d", len(chains))
	}
}

func TestHandleFilters_MethodNotAllowed(t *testing.T) {
	server := createTestServer(t)

	req := httptest.NewRequest("POST", "/v1/filters", nil)
	w := httptest.NewRecorder()
	server.handleFilters(w, req)

	if w.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", w.Result().StatusCode)
	}
}

func TestHandleHealth_Verbose(t *testing.T) {
	server := createTestServer(t)

	// Add a healthy component
	server.AddHealthCheck("database", func() error { return nil })
	// Add an unhealthy component
	server.AddHealthCheck("cache", func() error { return fmt.Errorf("connection refused") })

	req := httptest.NewRequest("GET", "/health?verbose=true", nil)
	w := httptest.NewRecorder()
	server.handleHealth(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 for degraded health, got %d", resp.StatusCode)
	}

	var body map[string]any
	json.NewDecoder(resp.Body).Decode(&body)

	if body["status"] != "degraded" {
		t.Errorf("expected status degraded, got %v", body["status"])
	}

	components, ok := body["components"].(map[string]any)
	if !ok {
		t.Fatal("expected components map")
	}
	if components["database"] != "healthy" {
		t.Errorf("expected database healthy, got %v", components["database"])
	}
	if components["cache"] != "connection refused" {
		t.Errorf("expected cache error, got %v", components["cache"])
	}
}

func TestHandleHealth_VerboseAllHealthy(t *testing.T) {
	server := createTestServer(t)
	server.AddHealthCheck("database", func() error { return nil })

	req := httptest.NewRequest("GET", "/health?verbose=true", nil)
	w := httptest.NewRecorder()
	server.handleHealth(w, req)

	var body map[string]any
	json.NewDecoder(w.Result().Body).Decode(&body)

	if body["status"] != "healthy" {
		t.Errorf("expected status healthy, got %v", body["status"])
	}
}
