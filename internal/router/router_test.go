package router

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestRouter_Route(t *testing.T) {
	router := NewRouter()

	// Add virtual host
	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "test-host",
		Domains: []string{"example.com", "*"},
		Routes: []*types.RouteConfig{
			{
				Name: "api-v1",
				Match: &types.RouteMatch{
					PathPrefix: "/api/v1",
				},
				Action: &types.RouteAction{
					Cluster: "api-v1-cluster",
				},
			},
			{
				Name: "api-v2",
				Match: &types.RouteMatch{
					PathExact: "/api/v2/users",
				},
				Action: &types.RouteAction{
					Cluster: "api-v2-cluster",
				},
			},
			{
				Name: "default",
				Match: &types.RouteMatch{
					PathPrefix: "/",
				},
				Action: &types.RouteAction{
					Cluster: "default-cluster",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		path            string
		host            string
		expectedRoute   string
		expectedCluster string
	}{
		{
			name:            "match prefix /api/v1",
			path:            "/api/v1/users",
			host:            "example.com",
			expectedRoute:   "api-v1",
			expectedCluster: "api-v1-cluster",
		},
		{
			name:            "match exact /api/v2/users",
			path:            "/api/v2/users",
			host:            "example.com",
			expectedRoute:   "api-v2",
			expectedCluster: "api-v2-cluster",
		},
		{
			name:            "match default",
			path:            "/other",
			host:            "example.com",
			expectedRoute:   "default",
			expectedCluster: "default-cluster",
		},
		{
			name:            "wildcard host",
			path:            "/api/v1/test",
			host:            "other.com",
			expectedRoute:   "api-v1",
			expectedCluster: "api-v1-cluster",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Host: tt.host,
				URL:  &url.URL{Path: tt.path},
			}

			route, action := router.Route(req)

			if route == nil {
				t.Fatal("expected route, got nil")
			}

			if route.Name != tt.expectedRoute {
				t.Errorf("expected route %s, got %s", tt.expectedRoute, route.Name)
			}

			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected cluster %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestRouter_HeaderMatching(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "test-host",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "canary",
				Match: &types.RouteMatch{
					PathPrefix: "/api",
					Headers:    map[string]string{"X-Canary": "true"},
				},
				Action: &types.RouteAction{
					Cluster: "canary-cluster",
				},
			},
			{
				Name: "stable",
				Match: &types.RouteMatch{
					PathPrefix: "/api",
				},
				Action: &types.RouteAction{
					Cluster: "stable-cluster",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		headers         map[string]string
		expectedCluster string
	}{
		{
			name:            "canary header present",
			headers:         map[string]string{"X-Canary": "true"},
			expectedCluster: "canary-cluster",
		},
		{
			name:            "no canary header",
			headers:         map[string]string{},
			expectedCluster: "stable-cluster",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Host:   "example.com",
				URL:    &url.URL{Path: "/api/test"},
				Header: make(http.Header),
			}
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}

			_, action := router.Route(req)

			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected cluster %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestSelectWeightedCluster(t *testing.T) {
	clusters := []types.WeightedCluster{
		{Name: "cluster-a", Weight: 90},
		{Name: "cluster-b", Weight: 10},
	}

	// Run multiple selections and check distribution
	counts := make(map[string]int)
	iterations := 10000

	for i := 0; i < iterations; i++ {
		selected := selectWeightedCluster(clusters)
		counts[selected]++
	}

	// Check that cluster-a gets roughly 90% (with some tolerance)
	ratioA := float64(counts["cluster-a"]) / float64(iterations)
	if ratioA < 0.85 || ratioA > 0.95 {
		t.Errorf("cluster-a ratio out of expected range: %.2f", ratioA)
	}
}

func TestRouteTable_AtomicUpdate(t *testing.T) {
	rt := NewRouteTable()

	// Initial routes
	err := rt.Update([]*types.VirtualHost{
		{
			Name:    "v1",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "route-v1",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "cluster-v1"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// Verify initial route
	req := &http.Request{Host: "test.com", URL: &url.URL{Path: "/test"}}
	_, action := rt.Route(req)
	if action.Cluster != "cluster-v1" {
		t.Errorf("expected cluster-v1, got %s", action.Cluster)
	}

	// Update routes
	err = rt.Update([]*types.VirtualHost{
		{
			Name:    "v2",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:   "route-v2",
					Match:  &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{Cluster: "cluster-v2"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// Verify updated route
	_, action = rt.Route(req)
	if action.Cluster != "cluster-v2" {
		t.Errorf("expected cluster-v2, got %s", action.Cluster)
	}
}
