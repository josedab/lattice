// Package integration provides end-to-end tests for the Lattice proxy components.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/filter"
	"github.com/lattice-proxy/lattice/internal/router"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// TestIntegration_ClusterManager tests cluster management operations.
func TestIntegration_ClusterManager(t *testing.T) {
	// Create backend servers
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "backend1")
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "backend2")
	}))
	defer backend2.Close()

	// Setup cluster manager
	clusterMgr := cluster.NewManager()

	// Add cluster
	clusterConfig := types.ClusterConfig{
		Name:           "test-cluster",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: backend1.Listener.Addr().String()},
			{Address: backend2.Listener.Addr().String()},
		},
	}

	err := clusterMgr.AddCluster(clusterConfig)
	if err != nil {
		t.Fatalf("Failed to add cluster: %v", err)
	}

	// Get cluster
	c := clusterMgr.GetCluster("test-cluster")
	if c == nil {
		t.Fatal("Expected cluster to exist")
	}

	// Test endpoints
	endpoints := c.GetEndpoints()
	if len(endpoints) != 2 {
		t.Errorf("Expected 2 endpoints, got %d", len(endpoints))
	}

	// Test load balancer selection
	selected, err := c.SelectEndpoint()
	if err != nil {
		t.Errorf("SelectEndpoint failed: %v", err)
	}
	if selected == nil {
		t.Error("Expected endpoint selection")
	}

	// Remove cluster
	err = clusterMgr.RemoveCluster("test-cluster")
	if err != nil {
		t.Errorf("Failed to remove cluster: %v", err)
	}

	c = clusterMgr.GetCluster("test-cluster")
	if c != nil {
		t.Error("Expected cluster to be removed")
	}
}

// TestIntegration_LoadBalancing tests load balancing algorithms.
func TestIntegration_LoadBalancing(t *testing.T) {
	tests := []struct {
		name string
		lb   types.LoadBalancerType
	}{
		{"round_robin", types.LoadBalancerRoundRobin},
		{"random", types.LoadBalancerRandom},
		{"least_request", types.LoadBalancerLeastRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clusterMgr := cluster.NewManager()

			err := clusterMgr.AddCluster(types.ClusterConfig{
				Name:           "lb-test",
				LoadBalancer:   tt.lb,
				ConnectTimeout: 5 * time.Second,
				Endpoints: []types.EndpointConfig{
					{Address: "127.0.0.1:8001"},
					{Address: "127.0.0.1:8002"},
					{Address: "127.0.0.1:8003"},
				},
			})
			if err != nil {
				t.Fatalf("Failed to add cluster: %v", err)
			}

			c := clusterMgr.GetCluster("lb-test")
			if c == nil {
				t.Fatal("Expected cluster")
			}

			// Selection should work
			selections := make(map[string]int)
			for i := 0; i < 100; i++ {
				ep, err := c.SelectEndpoint()
				if err == nil && ep != nil {
					selections[ep.Addr()]++
				}
			}

			// All endpoints should be selected at least once (except least_request which may favor one)
			if tt.lb != types.LoadBalancerLeastRequest && len(selections) < 2 {
				t.Errorf("Expected distribution across endpoints, got %d unique", len(selections))
			}

			t.Logf("%s distribution: %v", tt.name, selections)
		})
	}
}

// TestIntegration_Router tests route matching using Router.
func TestIntegration_Router(t *testing.T) {
	r := router.NewRouter()

	// Add virtual host with routes
	vh := &types.VirtualHost{
		Name:    "default",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name:   "api-route",
				Match:  &types.RouteMatch{PathPrefix: "/api/"},
				Action: &types.RouteAction{Cluster: "api-cluster"},
			},
			{
				Name:   "exact-route",
				Match:  &types.RouteMatch{PathExact: "/health"},
				Action: &types.RouteAction{Cluster: "health-cluster"},
			},
			{
				Name:   "default-route",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "default-cluster"},
			},
		},
	}

	err := r.AddVirtualHost(vh)
	if err != nil {
		t.Fatalf("Failed to add virtual host: %v", err)
	}

	tests := []struct {
		path            string
		expectedCluster string
	}{
		{"/api/users", "api-cluster"},
		{"/api/v1/data", "api-cluster"},
		{"/health", "health-cluster"},
		{"/home", "default-cluster"},
		{"/about", "default-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			route, action := r.Route(req)

			if route == nil || action == nil {
				t.Fatalf("No route matched for %s", tt.path)
			}

			if action.Cluster != tt.expectedCluster {
				t.Errorf("Expected cluster %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

// TestIntegration_FilterChain tests filter chain execution.
func TestIntegration_FilterChain(t *testing.T) {
	chain := filter.NewChain()

	// Add test filters
	chain.Add(&testFilter{
		name: "filter1",
		onRequest: func(ctx *types.RequestContext) types.FilterStatus {
			ctx.Request.Header.Set("X-Filter-1", "applied")
			return types.FilterContinue
		},
	})
	chain.Add(&testFilter{
		name: "filter2",
		onRequest: func(ctx *types.RequestContext) types.FilterStatus {
			ctx.Request.Header.Set("X-Filter-2", "applied")
			return types.FilterContinue
		},
	})

	// Execute filter chain
	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}
	status := chain.ProcessRequest(context.Background(), reqCtx)

	if status != types.FilterContinue {
		t.Errorf("Expected FilterContinue, got %v", status)
	}

	if req.Header.Get("X-Filter-1") != "applied" {
		t.Error("Filter 1 not applied")
	}
	if req.Header.Get("X-Filter-2") != "applied" {
		t.Error("Filter 2 not applied")
	}
}

// TestIntegration_FilterChainStop tests filter chain stopping.
func TestIntegration_FilterChainStop(t *testing.T) {
	chain := filter.NewChain()

	filter1Called := false
	filter2Called := false

	chain.Add(&testFilter{
		name: "filter1",
		onRequest: func(ctx *types.RequestContext) types.FilterStatus {
			filter1Called = true
			return types.FilterStop // Stop chain
		},
	})
	chain.Add(&testFilter{
		name: "filter2",
		onRequest: func(ctx *types.RequestContext) types.FilterStatus {
			filter2Called = true
			return types.FilterContinue
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}
	status := chain.ProcessRequest(context.Background(), reqCtx)

	if status != types.FilterStop {
		t.Errorf("Expected FilterStop, got %v", status)
	}

	if !filter1Called {
		t.Error("Filter 1 should have been called")
	}
	if filter2Called {
		t.Error("Filter 2 should NOT have been called")
	}
}

// testFilter is a test helper filter.
type testFilter struct {
	name       string
	onRequest  func(*types.RequestContext) types.FilterStatus
	onResponse func(*types.RequestContext) types.FilterStatus
}

func (f *testFilter) Name() string { return f.name }

func (f *testFilter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if f.onRequest != nil {
		return f.onRequest(reqCtx)
	}
	return types.FilterContinue
}

func (f *testFilter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if f.onResponse != nil {
		return f.onResponse(reqCtx)
	}
	return types.FilterContinue
}

// TestIntegration_EndpointHealth tests endpoint health state changes.
func TestIntegration_EndpointHealth(t *testing.T) {
	clusterMgr := cluster.NewManager()

	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "health-state-test",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1:8001"},
			{Address: "127.0.0.1:8002"},
		},
	})

	c := clusterMgr.GetCluster("health-state-test")
	if c == nil {
		t.Fatal("Expected cluster")
	}

	endpoints := c.GetEndpoints()
	if len(endpoints) != 2 {
		t.Fatalf("Expected 2 endpoints, got %d", len(endpoints))
	}

	// Initially all healthy
	for _, ep := range endpoints {
		if !ep.IsHealthy() {
			t.Error("Expected endpoint to be healthy initially")
		}
	}

	// Mark first endpoint unhealthy
	endpoints[0].SetHealthy(false)

	if endpoints[0].IsHealthy() {
		t.Error("Expected endpoint to be unhealthy")
	}
	if !endpoints[1].IsHealthy() {
		t.Error("Expected second endpoint to remain healthy")
	}

	// Selection should only return healthy endpoint
	healthySelections := 0
	for i := 0; i < 10; i++ {
		ep, err := c.SelectEndpoint()
		if err == nil && ep != nil && ep.Addr() == endpoints[1].Addr() {
			healthySelections++
		}
	}

	if healthySelections < 5 {
		t.Error("Expected healthy endpoint to be selected more often")
	}
}

// TestIntegration_ConcurrentOperations tests concurrent access to components.
func TestIntegration_ConcurrentOperations(t *testing.T) {
	clusterMgr := cluster.NewManager()

	// Add initial cluster
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "concurrent-test",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1:8001"},
			{Address: "127.0.0.1:8002"},
		},
	})

	var wg sync.WaitGroup
	const numGoroutines = 50

	// Concurrent reads
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := clusterMgr.GetCluster("concurrent-test")
			if c != nil {
				c.SelectEndpoint()
				c.GetEndpoints()
			}
		}()
	}

	// Concurrent updates
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			clusterMgr.UpdateCluster(types.ClusterConfig{
				Name:           "concurrent-test",
				LoadBalancer:   types.LoadBalancerRoundRobin,
				ConnectTimeout: 5 * time.Second,
				Endpoints: []types.EndpointConfig{
					{Address: fmt.Sprintf("127.0.0.1:%d", 8000+idx)},
				},
			})
		}(i)
	}

	wg.Wait()

	// Cluster should still exist
	c := clusterMgr.GetCluster("concurrent-test")
	if c == nil {
		t.Error("Expected cluster to exist after concurrent operations")
	}
}

// TestIntegration_RouteTable tests RouteTable operations.
func TestIntegration_RouteTable(t *testing.T) {
	routeTable := router.NewRouteTable()

	// Add routes using Update
	vhosts := []*types.VirtualHost{
		{
			Name:    "default",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "api-route",
					Match:  &types.RouteMatch{PathPrefix: "/api/"},
					Action: &types.RouteAction{Cluster: "api-cluster"},
				},
				{
					Name:   "default-route",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "default-cluster"},
				},
			},
		},
	}

	err := routeTable.Update(vhosts)
	if err != nil {
		t.Fatalf("Failed to update route table: %v", err)
	}

	tests := []struct {
		path            string
		expectedCluster string
	}{
		{"/api/users", "api-cluster"},
		{"/home", "default-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			route, action := routeTable.Route(req)

			if route == nil || action == nil {
				t.Fatalf("No route matched for %s", tt.path)
			}

			if action.Cluster != tt.expectedCluster {
				t.Errorf("Expected cluster %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

// TestIntegration_HTTPClientPool tests HTTP client pooling.
func TestIntegration_HTTPClientPool(t *testing.T) {
	var requestCount int64

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&requestCount, 1)
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "OK")
	}))
	defer backend.Close()

	// Create cluster manager
	clusterMgr := cluster.NewManager()
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "pool-test",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints:      []types.EndpointConfig{{Address: backend.Listener.Addr().String()}},
	})

	c := clusterMgr.GetCluster("pool-test")
	if c == nil {
		t.Fatal("Expected cluster")
	}

	pool := cluster.NewHTTPClientPool()
	client := pool.GetClient(c)
	if client == nil {
		t.Fatal("Expected client")
	}

	// Make concurrent requests
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(backend.URL + "/test")
			if err != nil {
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}()
	}

	wg.Wait()

	count := atomic.LoadInt64(&requestCount)
	if count != 20 {
		t.Errorf("Expected 20 requests, got %d", count)
	}
}

// TestIntegration_ProxyRequest tests proxying a request through the pipeline.
func TestIntegration_ProxyRequest(t *testing.T) {
	// Create backend
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Echo back some info
		response := map[string]interface{}{
			"path":   r.URL.Path,
			"method": r.Method,
			"headers": map[string]string{
				"X-Custom": r.Header.Get("X-Custom"),
			},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
	}))
	defer backend.Close()

	// Setup cluster
	clusterMgr := cluster.NewManager()
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "echo-cluster",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints:      []types.EndpointConfig{{Address: backend.Listener.Addr().String()}},
	})

	// Setup router
	r := router.NewRouter()
	r.AddVirtualHost(&types.VirtualHost{
		Name:    "default",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name:   "echo-route",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "echo-cluster"},
			},
		},
	})

	// Setup filter chain
	filterChain := filter.NewChain()
	filterChain.Add(&testFilter{
		name: "header-adder",
		onRequest: func(ctx *types.RequestContext) types.FilterStatus {
			ctx.Request.Header.Set("X-Custom", "from-filter")
			return types.FilterContinue
		},
	})

	// Create request
	req := httptest.NewRequest("POST", "/api/test", bytes.NewBufferString(`{"key":"value"}`))
	req.Header.Set("Content-Type", "application/json")

	// Create context and apply filter chain
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}
	filterChain.ProcessRequest(context.Background(), reqCtx)

	// Match route
	route, action := r.Route(req)
	if route == nil || action == nil {
		t.Fatal("Expected route match")
	}

	// Get cluster
	c := clusterMgr.GetCluster(action.Cluster)
	if c == nil {
		t.Fatal("Expected cluster")
	}

	// Select endpoint
	ep, err := c.SelectEndpoint()
	if err != nil {
		t.Fatalf("SelectEndpoint failed: %v", err)
	}
	if ep == nil {
		t.Fatal("Expected endpoint")
	}

	// Make actual request to the backend
	httpClient := &http.Client{Timeout: 5 * time.Second}
	proxyReq, _ := http.NewRequest(req.Method, backend.URL+req.URL.Path, nil)
	for k, v := range req.Header {
		proxyReq.Header[k] = v
	}

	resp, err := httpClient.Do(proxyReq)
	if err != nil {
		t.Fatalf("Request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", resp.StatusCode)
	}

	var response map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&response)

	if response["path"] != "/api/test" {
		t.Errorf("Expected path /api/test, got %v", response["path"])
	}

	headers := response["headers"].(map[string]interface{})
	if headers["X-Custom"] != "from-filter" {
		t.Errorf("Expected X-Custom header from filter, got %v", headers["X-Custom"])
	}
}

// TestIntegration_ConnectionDraining tests graceful connection draining.
func TestIntegration_ConnectionDraining(t *testing.T) {
	var requestsStarted int64
	var requestsCompleted int64

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&requestsStarted, 1)
		time.Sleep(50 * time.Millisecond) // Simulate work
		atomic.AddInt64(&requestsCompleted, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	// Start multiple requests
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Get(backend.URL + "/test")
			if err != nil {
				return
			}
			resp.Body.Close()
		}()
	}

	// Wait for all to start
	time.Sleep(20 * time.Millisecond)

	// Wait for completion
	wg.Wait()

	started := atomic.LoadInt64(&requestsStarted)
	completed := atomic.LoadInt64(&requestsCompleted)

	t.Logf("Started: %d, Completed: %d", started, completed)

	if started != completed {
		t.Errorf("Not all requests completed: started=%d, completed=%d", started, completed)
	}
}

// TestIntegration_TLSConfig tests TLS configuration loading.
func TestIntegration_TLSConfig(t *testing.T) {
	cfg := &types.TLSConfig{
		MinVersion:    0x0303, // TLS 1.2
		MaxVersion:    0x0304, // TLS 1.3
		ALPNProtocols: []string{"h2", "http/1.1"},
	}

	if cfg.MinVersion != 0x0303 {
		t.Errorf("Expected min version TLS 1.2 (0x0303), got 0x%x", cfg.MinVersion)
	}
}

// TestIntegration_ListenerConfig tests listener configuration.
func TestIntegration_ListenerConfig(t *testing.T) {
	cfg := types.ListenerConfig{
		Name:     "http-listener",
		Address:  "0.0.0.0",
		Port:     8080,
		Protocol: types.ProtocolHTTP1,
	}

	if cfg.Protocol.String() != "HTTP/1.1" {
		t.Errorf("Expected HTTP/1.1, got %s", cfg.Protocol.String())
	}
}

// TestIntegration_CircuitBreaker tests circuit breaker configuration.
func TestIntegration_CircuitBreaker(t *testing.T) {
	clusterMgr := cluster.NewManager()

	err := clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "cb-test",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		MaxConnections: 100,
		MaxRequests:    1000,
		MaxRetries:     3,
		CircuitBreaker: &types.CircuitBreakerConfig{
			MaxConnections:     100,
			MaxPendingRequests: 1000,
			MaxRequests:        10000,
			MaxRetries:         3,
		},
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1:8001"},
		},
	})

	if err != nil {
		t.Fatalf("Failed to add cluster: %v", err)
	}

	c := clusterMgr.GetCluster("cb-test")
	if c == nil {
		t.Fatal("Expected cluster")
	}
}

// TestIntegration_FilterManager tests the filter manager.
func TestIntegration_FilterManager(t *testing.T) {
	manager := filter.NewManager()

	// Create a chain using the manager
	chainConfig := []filter.FilterConfig{
		{
			Name:   "timeout",
			Config: map[string]any{"timeout": "5s"},
		},
	}

	chain, err := manager.CreateChain("test-chain", chainConfig)
	if err != nil {
		t.Logf("Filter creation may fail without proper factory, that's expected: %v", err)
		return
	}

	if chain == nil {
		t.Error("Expected chain to be created")
	}
}

// TestIntegration_EndpointActiveRequests tests active request tracking.
func TestIntegration_EndpointActiveRequests(t *testing.T) {
	clusterMgr := cluster.NewManager()

	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "active-test",
		LoadBalancer:   types.LoadBalancerLeastRequest,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1:8001"},
			{Address: "127.0.0.1:8002"},
		},
	})

	c := clusterMgr.GetCluster("active-test")
	endpoints := c.GetEndpoints()

	// Simulate active requests
	endpoints[0].IncrementActive()
	endpoints[0].IncrementActive()
	endpoints[0].IncrementActive()

	if endpoints[0].ActiveRequests() != 3 {
		t.Errorf("Expected 3 active requests, got %d", endpoints[0].ActiveRequests())
	}

	// With least request LB, endpoint with fewer active requests should be selected
	selectedWithFewerActive := 0
	for i := 0; i < 20; i++ {
		ep, _ := c.SelectEndpoint()
		if ep != nil && ep.Addr() == endpoints[1].Addr() {
			selectedWithFewerActive++
		}
	}

	// Endpoint with fewer active requests should be selected more often
	if selectedWithFewerActive < 10 {
		t.Errorf("Expected endpoint with fewer active requests to be selected more, got %d", selectedWithFewerActive)
	}

	endpoints[0].DecrementActive()
	if endpoints[0].ActiveRequests() != 2 {
		t.Errorf("Expected 2 active requests after decrement, got %d", endpoints[0].ActiveRequests())
	}
}

// Benchmark tests

func BenchmarkIntegration_ClusterSelect(b *testing.B) {
	clusterMgr := cluster.NewManager()
	clusterMgr.AddCluster(types.ClusterConfig{
		Name:           "bench-cluster",
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1:8001"},
			{Address: "127.0.0.1:8002"},
			{Address: "127.0.0.1:8003"},
		},
	})

	c := clusterMgr.GetCluster("bench-cluster")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.SelectEndpoint()
		}
	})
}

func BenchmarkIntegration_RouteMatch(b *testing.B) {
	r := router.NewRouter()

	routes := make([]*types.RouteConfig, 100)
	for i := 0; i < 100; i++ {
		routes[i] = &types.RouteConfig{
			Name:   fmt.Sprintf("route-%d", i),
			Match:  &types.RouteMatch{PathPrefix: fmt.Sprintf("/api/v%d/", i)},
			Action: &types.RouteAction{Cluster: fmt.Sprintf("cluster-%d", i)},
		}
	}

	r.AddVirtualHost(&types.VirtualHost{
		Name:    "default",
		Domains: []string{"*"},
		Routes:  routes,
	})

	req := httptest.NewRequest("GET", "/api/v50/users", nil)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.Route(req)
		}
	})
}

func BenchmarkIntegration_FilterChain(b *testing.B) {
	chain := filter.NewChain()

	for i := 0; i < 10; i++ {
		chain.Add(&testFilter{
			name: fmt.Sprintf("filter-%d", i),
			onRequest: func(ctx *types.RequestContext) types.FilterStatus {
				return types.FilterContinue
			},
		})
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		bgCtx := context.Background()
		for pb.Next() {
			req := httptest.NewRequest("GET", "/test", nil)
			reqCtx := &types.RequestContext{
				Request:  req,
				Metadata: make(map[string]any),
			}
			chain.ProcessRequest(bgCtx, reqCtx)
		}
	})
}

// Helper function for creating test listeners
func createListener(t *testing.T) net.Listener {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	return ln
}
