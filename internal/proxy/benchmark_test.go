package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// BenchmarkServeHTTP benchmarks the full request handling path.
func BenchmarkServeHTTP(b *testing.B) {
	// Create a mock backend
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "bench-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		b.Fatalf("failed to create server: %v", err)
	}

	// Add cluster
	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "bench-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	// Add route
	server.router.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "bench-route",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "bench-backend"},
				},
			},
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			b.Fatalf("unexpected status: %d", w.Code)
		}
	}
}

// BenchmarkServeHTTP_Parallel benchmarks concurrent request handling.
func BenchmarkServeHTTP_Parallel(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "bench-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		b.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "bench-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	server.router.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "bench-route",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "bench-backend"},
				},
			},
		},
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := httptest.NewRequest("GET", "/test", nil)
			w := httptest.NewRecorder()
			server.ServeHTTP(w, req)
		}
	})
}

// BenchmarkRouting benchmarks route matching only.
func BenchmarkRouting(b *testing.B) {
	cfg := &config.Config{
		Node: config.NodeConfig{ID: "bench-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		b.Fatalf("failed to create server: %v", err)
	}

	// Add multiple routes to make routing more realistic
	routes := []*types.RouteConfig{
		{Name: "api-v1", Match: &types.RouteMatch{PathPrefix: "/api/v1/"}, Action: &types.RouteAction{Cluster: "api-v1"}},
		{Name: "api-v2", Match: &types.RouteMatch{PathPrefix: "/api/v2/"}, Action: &types.RouteAction{Cluster: "api-v2"}},
		{Name: "static", Match: &types.RouteMatch{PathPrefix: "/static/"}, Action: &types.RouteAction{Cluster: "static"}},
		{Name: "health", Match: &types.RouteMatch{PathExact: "/health"}, Action: &types.RouteAction{Cluster: "health"}},
		{Name: "default", Match: &types.RouteMatch{PathPrefix: "/"}, Action: &types.RouteAction{Cluster: "default"}},
	}

	server.router.Update([]*types.VirtualHost{
		{Name: "bench", Domains: []string{"*"}, Routes: routes},
	})

	req := httptest.NewRequest("GET", "/api/v1/users", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		server.router.Route(req)
	}
}

// BenchmarkLargeResponse benchmarks handling large response bodies.
func BenchmarkLargeResponse(b *testing.B) {
	// Create response of various sizes
	sizes := []struct {
		name string
		size int
	}{
		{"1KB", 1024},
		{"10KB", 10 * 1024},
		{"100KB", 100 * 1024},
		{"1MB", 1024 * 1024},
	}

	for _, size := range sizes {
		b.Run(size.name, func(b *testing.B) {
			responseBody := make([]byte, size.size)
			for i := range responseBody {
				responseBody[i] = byte(i % 256)
			}

			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				w.Write(responseBody)
			}))
			defer backend.Close()

			cfg := &config.Config{
				Node: config.NodeConfig{ID: "bench-node"},
			}

			server, err := NewServer(cfg)
			if err != nil {
				b.Fatalf("failed to create server: %v", err)
			}

			host, port := parseHostPort(backend.Listener.Addr().String())
			server.clusterManager.AddCluster(types.ClusterConfig{
				Name:         "bench-backend",
				LoadBalancer: types.LoadBalancerRoundRobin,
				Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
			})

			server.router.Update([]*types.VirtualHost{
				{
					Name:    "bench",
					Domains: []string{"*"},
					Routes: []*types.RouteConfig{
						{
							Name:   "bench-route",
							Match:  &types.RouteMatch{PathPrefix: "/"},
							Action: &types.RouteAction{Cluster: "bench-backend"},
						},
					},
				},
			})

			req := httptest.NewRequest("GET", "/test", nil)

			b.ResetTimer()
			b.ReportAllocs()
			b.SetBytes(int64(size.size))

			for i := 0; i < b.N; i++ {
				w := httptest.NewRecorder()
				server.ServeHTTP(w, req)
				io.Copy(io.Discard, w.Body)
			}
		})
	}
}
