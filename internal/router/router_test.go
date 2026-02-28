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

func TestRouter_RegexPathMatching(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "regex-host",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "user-by-id",
				Match: &types.RouteMatch{
					PathRegex: `^/api/v[0-9]+/users/[0-9]+$`,
				},
				Action: &types.RouteAction{Cluster: "users-cluster"},
			},
			{
				Name:   "fallback",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "default-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		path            string
		expectedCluster string
	}{
		{"regex match", "/api/v1/users/123", "users-cluster"},
		{"regex no match", "/api/v1/users/abc", "default-cluster"},
		{"regex no match trailing slash", "/api/v1/users/123/", "default-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{Host: "test.com", URL: &url.URL{Path: tt.path}}
			_, action := router.Route(req)
			if action == nil {
				t.Fatal("expected action, got nil")
			}
			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestRouter_InvalidRegex(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "bad-regex",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name:   "bad",
				Match:  &types.RouteMatch{PathRegex: "[invalid"},
				Action: &types.RouteAction{Cluster: "cluster"},
			},
		},
	})
	if err == nil {
		t.Fatal("expected error for invalid regex, got nil")
	}
}

func TestRouter_HeaderRegexMatching(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "header-regex-host",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "versioned",
				Match: &types.RouteMatch{
					PathPrefix:  "/api",
					HeaderRegex: map[string]string{"X-Request-ID": `^[a-f0-9-]{36}$`},
				},
				Action: &types.RouteAction{Cluster: "versioned-cluster"},
			},
			{
				Name:   "default",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "default-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		headerVal       string
		expectedCluster string
	}{
		{"regex header match", "550e8400-e29b-41d4-a716-446655440000", "versioned-cluster"},
		{"regex header no match", "not-a-uuid", "default-cluster"},
		{"regex header empty", "", "default-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Host:   "test.com",
				URL:    &url.URL{Path: "/api/test"},
				Header: make(http.Header),
			}
			if tt.headerVal != "" {
				req.Header.Set("X-Request-ID", tt.headerVal)
			}
			_, action := router.Route(req)
			if action == nil {
				t.Fatal("expected action, got nil")
			}
			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestRouter_InvalidHeaderRegex(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "bad-header-regex",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "bad",
				Match: &types.RouteMatch{
					PathPrefix:  "/",
					HeaderRegex: map[string]string{"X-Bad": "[invalid"},
				},
				Action: &types.RouteAction{Cluster: "cluster"},
			},
		},
	})
	if err == nil {
		t.Fatal("expected error for invalid header regex, got nil")
	}
}

func TestRouter_MethodMatching(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "method-host",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "post-only",
				Match: &types.RouteMatch{
					PathPrefix: "/api",
					Methods:    []string{"POST", "PUT"},
				},
				Action: &types.RouteAction{Cluster: "write-cluster"},
			},
			{
				Name:   "default",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "read-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		method          string
		expectedCluster string
	}{
		{"POST matches", "POST", "write-cluster"},
		{"PUT matches", "PUT", "write-cluster"},
		{"GET falls through", "GET", "read-cluster"},
		{"DELETE falls through", "DELETE", "read-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Method: tt.method,
				Host:   "test.com",
				URL:    &url.URL{Path: "/api/users"},
			}
			_, action := router.Route(req)
			if action == nil {
				t.Fatal("expected action, got nil")
			}
			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestRouter_QueryParamMatching(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "query-host",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "debug-route",
				Match: &types.RouteMatch{
					PathPrefix:  "/api",
					QueryParams: map[string]string{"debug": "true"},
				},
				Action: &types.RouteAction{Cluster: "debug-cluster"},
			},
			{
				Name:   "default",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "prod-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name            string
		rawQuery        string
		expectedCluster string
	}{
		{"query param match", "debug=true", "debug-cluster"},
		{"query param wrong value", "debug=false", "prod-cluster"},
		{"query param missing", "", "prod-cluster"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &http.Request{
				Host: "test.com",
				URL:  &url.URL{Path: "/api/test", RawQuery: tt.rawQuery},
			}
			_, action := router.Route(req)
			if action == nil {
				t.Fatal("expected action, got nil")
			}
			if action.Cluster != tt.expectedCluster {
				t.Errorf("expected %s, got %s", tt.expectedCluster, action.Cluster)
			}
		})
	}
}

func TestRouter_NoMatchReturnsNil(t *testing.T) {
	router := NewRouter()

	// Empty router — no virtual hosts
	req := &http.Request{Host: "test.com", URL: &url.URL{Path: "/anything"}}
	route, action := router.Route(req)
	if route != nil || action != nil {
		t.Errorf("expected nil route and action from empty router")
	}
}

func TestRouter_HostPortStripping(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "port-host",
		Domains: []string{"example.com"},
		Routes: []*types.RouteConfig{
			{
				Name:   "root",
				Match:  &types.RouteMatch{PathPrefix: "/"},
				Action: &types.RouteAction{Cluster: "main-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	// Host header with port should still match
	req := &http.Request{Host: "example.com:8080", URL: &url.URL{Path: "/test"}}
	_, action := router.Route(req)
	if action == nil {
		t.Fatal("expected action, got nil — port stripping failed")
	}
	if action.Cluster != "main-cluster" {
		t.Errorf("expected main-cluster, got %s", action.Cluster)
	}
}

func TestRouteTable_RouteAction(t *testing.T) {
	rt := NewRouteTable()

	err := rt.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "weighted",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						WeightedClusters: []types.WeightedCluster{
							{Name: "cluster-a", Weight: 100},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	req := &http.Request{Host: "test.com", URL: &url.URL{Path: "/test"}}
	_, action := rt.Route(req)
	if action == nil {
		t.Fatal("expected action")
	}

	// RouteAction through RouteTable
	cluster := rt.RouteAction(action)
	if cluster != "cluster-a" {
		t.Errorf("expected cluster-a, got %s", cluster)
	}

	// RouteAction with nil action
	cluster = rt.RouteAction(nil)
	if cluster != "" {
		t.Errorf("expected empty string for nil action, got %s", cluster)
	}
}

func TestRouteTable_RouteAction_NilRouter(t *testing.T) {
	rt := &RouteTable{}
	// router pointer is nil (zero value)
	cluster := rt.RouteAction(nil)
	if cluster != "" {
		t.Errorf("expected empty string, got %s", cluster)
	}

	route, action := rt.Route(&http.Request{Host: "test.com", URL: &url.URL{Path: "/"}})
	if route != nil || action != nil {
		t.Error("expected nil from nil router")
	}
}

func TestSelectWeightedCluster_EdgeCases(t *testing.T) {
	t.Run("empty list", func(t *testing.T) {
		result := selectWeightedCluster(nil)
		if result != "" {
			t.Errorf("expected empty string, got %s", result)
		}
	})

	t.Run("single cluster", func(t *testing.T) {
		result := selectWeightedCluster([]types.WeightedCluster{
			{Name: "only", Weight: 50},
		})
		if result != "only" {
			t.Errorf("expected only, got %s", result)
		}
	})

	t.Run("all zero weights", func(t *testing.T) {
		clusters := []types.WeightedCluster{
			{Name: "a", Weight: 0},
			{Name: "b", Weight: 0},
		}
		result := selectWeightedCluster(clusters)
		if result != "a" && result != "b" {
			t.Errorf("expected a or b, got %s", result)
		}
	})
}

func TestRouter_RouteAction_Direct(t *testing.T) {
	router := NewRouter()

	// Direct cluster (no weighted clusters)
	action := &types.RouteAction{Cluster: "direct-cluster"}
	result := router.RouteAction(action)
	if result != "direct-cluster" {
		t.Errorf("expected direct-cluster, got %s", result)
	}

	// Nil action
	result = router.RouteAction(nil)
	if result != "" {
		t.Errorf("expected empty string for nil action, got %s", result)
	}

	// Weighted clusters
	action = &types.RouteAction{
		WeightedClusters: []types.WeightedCluster{
			{Name: "w1", Weight: 100},
		},
	}
	result = router.RouteAction(action)
	if result != "w1" {
		t.Errorf("expected w1, got %s", result)
	}
}

func TestRouter_NilMatch(t *testing.T) {
	router := NewRouter()

	// Route with nil Match should match everything
	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "nil-match",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name:   "catch-all",
				Match:  nil,
				Action: &types.RouteAction{Cluster: "catch-all-cluster"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	req := &http.Request{Host: "test.com", URL: &url.URL{Path: "/anything"}}
	route, _ := router.Route(req)
	if route == nil {
		t.Fatal("expected route with nil match to match everything")
	}
	if route.Name != "catch-all" {
		t.Errorf("expected catch-all, got %s", route.Name)
	}
}

func TestRouter_QueryParamRegex(t *testing.T) {
	router := NewRouter()

	err := router.AddVirtualHost(&types.VirtualHost{
		Name:    "api",
		Domains: []string{"*"},
		Routes: []*types.RouteConfig{
			{
				Name: "versioned-api",
				Match: &types.RouteMatch{
					PathPrefix:      "/api",
					QueryParamRegex: map[string]string{"version": "^v[0-9]+$"},
				},
				Action: &types.RouteAction{Cluster: "api-versioned"},
			},
			{
				Name: "api-default",
				Match: &types.RouteMatch{
					PathPrefix: "/api",
				},
				Action: &types.RouteAction{Cluster: "api-default"},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddVirtualHost failed: %v", err)
	}

	tests := []struct {
		name      string
		path      string
		query     string
		wantRoute string
	}{
		{"regex match v1", "/api/users", "version=v1", "versioned-api"},
		{"regex match v2", "/api/users", "version=v2", "versioned-api"},
		{"regex no match", "/api/users", "version=latest", "api-default"},
		{"no version param", "/api/users", "", "api-default"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := &url.URL{Path: tt.path, RawQuery: tt.query}
			req := &http.Request{Host: "api.example.com", URL: u, Method: "GET"}
			route, _ := router.Route(req)
			if route == nil {
				t.Fatal("expected route match")
			}
			if route.Name != tt.wantRoute {
				t.Errorf("expected route %q, got %q", tt.wantRoute, route.Name)
			}
		})
	}
}
