package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestRequestHandler_DrainRejectsRequests(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Set draining flag
	atomic.StoreInt32(&server.draining, 1)

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", w.Code)
	}

	// Check Connection: close header is set
	if w.Header().Get("Connection") != "close" {
		t.Error("expected Connection: close header when draining")
	}
}

func TestRequestHandler_ActiveConnectionsTracking(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Initial active connections should be 0
	if server.ActiveConnections() != 0 {
		t.Errorf("expected 0 active connections, got %d", server.ActiveConnections())
	}

	// Make a request - counter should increment then decrement
	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	// After request completes, should be back to 0
	if server.ActiveConnections() != 0 {
		t.Errorf("expected 0 active connections after request, got %d", server.ActiveConnections())
	}
}

func TestRequestHandler_ClusterNotFound(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add a route pointing to a non-existent cluster
	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "test-route",
					Match: &types.RouteMatch{
						PathPrefix: "/",
					},
					Action: &types.RouteAction{
						Cluster: "non-existent-cluster",
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusBadGateway {
		t.Errorf("expected status 502, got %d", w.Code)
	}
}

func TestRequestHandler_NoHealthyEndpoints(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add a cluster with an endpoint
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 9999},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	// Mark all endpoints as unhealthy
	cluster := server.clusterManager.GetCluster("test-cluster")
	if cluster != nil {
		endpoints := cluster.GetEndpoints()
		for _, ep := range endpoints {
			ep.SetHealthy(false)
		}
	}

	// Add a route to the cluster
	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "test-route",
					Match: &types.RouteMatch{
						PathPrefix: "/",
					},
					Action: &types.RouteAction{
						Cluster: "test-cluster",
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 for no healthy endpoints, got %d", w.Code)
	}
}

func TestRequestHandler_RouteWithEmptyCluster(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add a route with an empty cluster name
	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "test-route",
					Match: &types.RouteMatch{
						PathPrefix: "/",
					},
					Action: &types.RouteAction{
						Cluster: "", // Empty cluster
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusBadGateway {
		t.Errorf("expected status 502 for empty cluster, got %d", w.Code)
	}
}

func TestRequestHandler_BackendError(t *testing.T) {
	// Create a backend that returns a 500 error
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("Internal Server Error"))
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "error-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: host, Port: port},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "test-route",
					Match: &types.RouteMatch{
						PathPrefix: "/",
					},
					Action: &types.RouteAction{
						Cluster: "error-backend",
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	// Backend error should be forwarded
	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected status 500, got %d", w.Code)
	}
}

func TestRequestHandler_MultipleRoutes(t *testing.T) {
	// Create two backends
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "1")
		w.WriteHeader(http.StatusOK)
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "2")
		w.WriteHeader(http.StatusOK)
	}))
	defer backend2.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add clusters
	host1, port1 := parseHostPort(backend1.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "backend-1",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host1, Port: port1}},
	})

	host2, port2 := parseHostPort(backend2.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "backend-2",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host2, Port: port2}},
	})

	// Add routes with different prefixes
	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "api-route",
					Match:  &types.RouteMatch{PathPrefix: "/api"},
					Action: &types.RouteAction{Cluster: "backend-1"},
				},
				{
					Name:   "default-route",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "backend-2"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	// Test /api goes to backend-1
	req1 := httptest.NewRequest("GET", "/api/users", nil)
	w1 := httptest.NewRecorder()
	server.ServeHTTP(w1, req1)

	if w1.Header().Get("X-Backend") != "1" {
		t.Errorf("expected /api to go to backend-1, got backend %s", w1.Header().Get("X-Backend"))
	}

	// Test / goes to backend-2
	req2 := httptest.NewRequest("GET", "/other", nil)
	w2 := httptest.NewRecorder()
	server.ServeHTTP(w2, req2)

	if w2.Header().Get("X-Backend") != "2" {
		t.Errorf("expected / to go to backend-2, got backend %s", w2.Header().Get("X-Backend"))
	}
}

func TestRequestHandler_IsDraining(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Initially not draining
	if server.IsDraining() {
		t.Error("expected server not to be draining initially")
	}

	// Set draining
	atomic.StoreInt32(&server.draining, 1)

	if !server.IsDraining() {
		t.Error("expected server to be draining after flag set")
	}

	// Clear draining
	atomic.StoreInt32(&server.draining, 0)

	if server.IsDraining() {
		t.Error("expected server not to be draining after flag cleared")
	}
}

func TestNewRequestHandler(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	if handler == nil {
		t.Fatal("expected handler to be created")
	}

	if handler.server != server {
		t.Error("expected handler to reference the server")
	}
}

func TestRequestHandler_RequestIDGeneration(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Request without X-Request-Id should get one generated
	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	rid := w.Header().Get(requestIDHeader)
	if rid == "" {
		t.Fatal("expected X-Request-Id header in response")
	}
	if len(rid) != 32 { // 16 bytes hex-encoded
		t.Errorf("expected 32-char request ID, got %d chars: %s", len(rid), rid)
	}

	// Request with existing X-Request-Id should preserve it
	req2 := httptest.NewRequest("GET", "/test", nil)
	req2.Header.Set(requestIDHeader, "my-custom-id-123")
	w2 := httptest.NewRecorder()
	server.ServeHTTP(w2, req2)

	if w2.Header().Get(requestIDHeader) != "my-custom-id-123" {
		t.Errorf("expected preserved request ID, got %s", w2.Header().Get(requestIDHeader))
	}
}

func TestGenerateRequestID_Uniqueness(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id := generateRequestID()
		if seen[id] {
			t.Fatalf("duplicate request ID generated: %s", id)
		}
		seen[id] = true
	}
}

func TestRequestHandler_TimeoutReturns504(t *testing.T) {
	// Create a slow backend that takes longer than the timeout
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
		Server: config.ServerConfig{
			DefaultRequestTimeout: 100 * time.Millisecond,
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "slow-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: host, Port: port},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "test-route",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						Cluster: "slow-backend",
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusGatewayTimeout {
		t.Errorf("expected status 504 for timed out request, got %d", w.Code)
	}
}

func TestRequestHandler_RetryOn5xx(t *testing.T) {
	// Backend that fails twice then succeeds
	var attempts int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("unavailable"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "retry-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: host, Port: port},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "retry-route",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						Cluster: "retry-backend",
					},
					RetryPolicy: &types.RetryPolicy{
						NumRetries: 3,
						RetryOn:    []string{"5xx"},
						RetryBackoff: &types.BackoffConfig{
							BaseInterval: 1 * time.Millisecond,
							MaxInterval:  5 * time.Millisecond,
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200 after retries, got %d", w.Code)
	}
	totalAttempts := atomic.LoadInt32(&attempts)
	if totalAttempts != 3 {
		t.Errorf("expected 3 total attempts (1 initial + 2 retries), got %d", totalAttempts)
	}
}

func TestRequestHandler_RetryExhausted(t *testing.T) {
	// Backend that always fails
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "fail-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "fail-route",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						Cluster: "fail-backend",
					},
					RetryPolicy: &types.RetryPolicy{
						NumRetries: 2,
						RetryOn:    []string{"5xx"},
						RetryBackoff: &types.BackoffConfig{
							BaseInterval: 1 * time.Millisecond,
							MaxInterval:  5 * time.Millisecond,
						},
					},
				},
			},
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	// Should still get 502 after exhausting retries
	if w.Code != http.StatusBadGateway {
		t.Errorf("expected status 502 after exhausted retries, got %d", w.Code)
	}
}

func TestRequestHandler_NoRetryOnPOST(t *testing.T) {
	// Backend that fails on first call then succeeds
	var attempts int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&attempts, 1)
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "post-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "post-route",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						Cluster: "post-backend",
					},
					RetryPolicy: &types.RetryPolicy{
						NumRetries: 3,
						RetryOn:    []string{"5xx"},
						RetryBackoff: &types.BackoffConfig{
							BaseInterval: 1 * time.Millisecond,
							MaxInterval:  5 * time.Millisecond,
						},
					},
				},
			},
		},
	})

	// POST should NOT retry
	req := httptest.NewRequest("POST", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	// POST should return 503 without retrying
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status 503 (no retry on POST), got %d", w.Code)
	}
	totalAttempts := atomic.LoadInt32(&attempts)
	if totalAttempts != 1 {
		t.Errorf("expected exactly 1 attempt for POST (no retry), got %d", totalAttempts)
	}
}

func TestRequestHandler_PerRouteTimeout(t *testing.T) {
	// Backend that takes 500ms to respond
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
		Server: config.ServerConfig{
			DefaultRequestTimeout: 5 * time.Second, // long server timeout
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "slow-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:           "timeout-route",
					Match:          &types.RouteMatch{PathPrefix: "/"},
					Action:         &types.RouteAction{Cluster: "slow-backend"},
					RequestTimeout: 50 * time.Millisecond, // short route timeout
				},
			},
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	// Per-route timeout (50ms) should cause 504 even though server timeout is 5s
	if w.Code != http.StatusGatewayTimeout {
		t.Errorf("expected status 504 from per-route timeout, got %d", w.Code)
	}
}

func TestIsGRPCWebRequest(t *testing.T) {
	tests := []struct {
		contentType string
		want        bool
	}{
		{"application/grpc-web", true},
		{"application/grpc-web+proto", true},
		{"application/grpc-web-text", true},
		{"application/grpc-web-text+proto", true},
		{"application/json", false},
		{"application/grpc", false},
		{"text/html", false},
		{"", false},
	}
	for _, tt := range tests {
		t.Run(tt.contentType, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/service/Method", nil)
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			got := isGRPCWebRequest(req)
			if got != tt.want {
				t.Errorf("isGRPCWebRequest(Content-Type=%q) = %v, want %v", tt.contentType, got, tt.want)
			}
		})
	}
}

func TestIsRetryableStatus(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		policy     *types.RetryPolicy
		want       bool
	}{
		{"nil policy", 503, nil, false},
		{"empty retry_on", 503, &types.RetryPolicy{RetryOn: []string{}}, false},
		{"5xx matches 500", 500, &types.RetryPolicy{RetryOn: []string{"5xx"}}, true},
		{"5xx matches 503", 503, &types.RetryPolicy{RetryOn: []string{"5xx"}}, true},
		{"5xx no match 404", 404, &types.RetryPolicy{RetryOn: []string{"5xx"}}, false},
		{"gateway-error matches 502", 502, &types.RetryPolicy{RetryOn: []string{"gateway-error"}}, true},
		{"gateway-error matches 503", 503, &types.RetryPolicy{RetryOn: []string{"gateway-error"}}, true},
		{"gateway-error matches 504", 504, &types.RetryPolicy{RetryOn: []string{"gateway-error"}}, true},
		{"gateway-error no match 500", 500, &types.RetryPolicy{RetryOn: []string{"gateway-error"}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isRetryableStatus(tt.statusCode, tt.policy)
			if got != tt.want {
				t.Errorf("isRetryableStatus(%d) = %v, want %v", tt.statusCode, got, tt.want)
			}
		})
	}
}

func TestIsConnectFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil error", nil, false},
		{"generic error", fmt.Errorf("something failed"), false},
		{"connection refused", fmt.Errorf("dial tcp 127.0.0.1:9001: connect: connection refused"), true},
		{"no such host", fmt.Errorf("dial tcp: lookup unknown.host: no such host"), true},
		{"net.OpError", &net.OpError{Op: "dial", Err: fmt.Errorf("connection refused")}, true},
		{"wrapped net.OpError", fmt.Errorf("request failed: %w", &net.OpError{Op: "dial", Err: fmt.Errorf("timeout")}), true},
		{"i/o timeout", fmt.Errorf("read tcp 127.0.0.1:8080->10.0.0.1:9001: i/o timeout"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isConnectFailure(tt.err)
			if got != tt.want {
				t.Errorf("isConnectFailure(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestHasRetryCondition(t *testing.T) {
	tests := []struct {
		name      string
		policy    *types.RetryPolicy
		condition string
		want      bool
	}{
		{"nil policy", nil, "connect-failure", false},
		{"has condition", &types.RetryPolicy{RetryOn: []string{"5xx", "connect-failure"}}, "connect-failure", true},
		{"missing condition", &types.RetryPolicy{RetryOn: []string{"5xx"}}, "connect-failure", false},
		{"empty retry_on", &types.RetryPolicy{RetryOn: []string{}}, "5xx", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := hasRetryCondition(tt.policy, tt.condition)
			if got != tt.want {
				t.Errorf("hasRetryCondition() = %v, want %v", got, tt.want)
			}
		})
	}
}
