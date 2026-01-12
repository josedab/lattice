package proxy

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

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
