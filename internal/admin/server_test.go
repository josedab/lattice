package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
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

	if _, ok := body["listeners"]; !ok {
		t.Error("expected listeners key in response")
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

	if _, ok := body["routes"]; !ok {
		t.Error("expected routes key in response")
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
