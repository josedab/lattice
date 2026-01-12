package router

import (
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// BenchmarkRouteExactPath benchmarks exact path matching.
func BenchmarkRouteExactPath(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "exact", Match: &types.RouteMatch{PathExact: "/api/v1/users"}, Action: &types.RouteAction{Cluster: "users"}},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/v1/users", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRoutePrefixPath benchmarks prefix path matching.
func BenchmarkRoutePrefixPath(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "prefix", Match: &types.RouteMatch{PathPrefix: "/api/"}, Action: &types.RouteAction{Cluster: "api"}},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/v1/users/123", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRouteWithHeaders benchmarks header-based routing.
func BenchmarkRouteWithHeaders(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "with-headers",
					Match: &types.RouteMatch{
						PathPrefix: "/api/",
						Headers: map[string]string{
							"X-API-Version": "v2",
						},
					},
					Action: &types.RouteAction{Cluster: "api-v2"},
				},
				{Name: "default", Match: &types.RouteMatch{PathPrefix: "/api/"}, Action: &types.RouteAction{Cluster: "api-v1"}},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/users", nil)
	req.Header.Set("X-API-Version", "v2")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRouteManyRoutes benchmarks routing with many routes.
func BenchmarkRouteManyRoutes(b *testing.B) {
	rt := NewRouteTable()

	// Create many routes
	routes := make([]*types.RouteConfig, 100)
	for i := 0; i < 100; i++ {
		routes[i] = &types.RouteConfig{
			Name:   fmt.Sprintf("route-%d", i),
			Match:  &types.RouteMatch{PathPrefix: fmt.Sprintf("/api/v%d/", i)},
			Action: &types.RouteAction{Cluster: fmt.Sprintf("cluster-%d", i)},
		}
	}

	rt.Update([]*types.VirtualHost{
		{Name: "bench", Domains: []string{"*"}, Routes: routes},
	})

	// Test matching the 50th route (middle of the list)
	req := httptest.NewRequest("GET", "/api/v50/users", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRouteManyVirtualHosts benchmarks routing with many virtual hosts.
func BenchmarkRouteManyVirtualHosts(b *testing.B) {
	rt := NewRouteTable()

	// Create many virtual hosts
	vhosts := make([]*types.VirtualHost, 100)
	for i := 0; i < 100; i++ {
		vhosts[i] = &types.VirtualHost{
			Name:    fmt.Sprintf("vhost-%d", i),
			Domains: []string{fmt.Sprintf("service%d.example.com", i)},
			Routes: []*types.RouteConfig{
				{Name: "default", Match: &types.RouteMatch{PathPrefix: "/"}, Action: &types.RouteAction{Cluster: fmt.Sprintf("cluster-%d", i)}},
			},
		}
	}

	rt.Update(vhosts)

	req := httptest.NewRequest("GET", "/api/users", nil)
	req.Host = "service50.example.com"

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRoute_Parallel benchmarks concurrent routing.
func BenchmarkRoute_Parallel(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "api", Match: &types.RouteMatch{PathPrefix: "/api/"}, Action: &types.RouteAction{Cluster: "api"}},
				{Name: "static", Match: &types.RouteMatch{PathPrefix: "/static/"}, Action: &types.RouteAction{Cluster: "static"}},
				{Name: "default", Match: &types.RouteMatch{PathPrefix: "/"}, Action: &types.RouteAction{Cluster: "default"}},
			},
		},
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest("GET", "/api/v1/users", nil)
		for pb.Next() {
			rt.Route(req)
		}
	})
}

// BenchmarkRouteRegexPath benchmarks regex path matching.
func BenchmarkRouteRegexPath(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "regex", Match: &types.RouteMatch{PathRegex: "^/api/v[0-9]+/users/[0-9]+$"}, Action: &types.RouteAction{Cluster: "users"}},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/v1/users/12345", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRouteRegexPath_Complex benchmarks complex regex path matching.
func BenchmarkRouteRegexPath_Complex(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "regex", Match: &types.RouteMatch{PathRegex: "^/api/(users|products|orders)/[a-z0-9-]{36}/(details|summary)$"}, Action: &types.RouteAction{Cluster: "api"}},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/users/550e8400-e29b-41d4-a716-446655440000/details", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}

// BenchmarkRouteRegexPath_Parallel benchmarks concurrent regex path matching.
func BenchmarkRouteRegexPath_Parallel(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{Name: "regex", Match: &types.RouteMatch{PathRegex: "^/api/v[0-9]+/users/[0-9]+$"}, Action: &types.RouteAction{Cluster: "users"}},
			},
		},
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest("GET", "/api/v1/users/12345", nil)
		for pb.Next() {
			rt.Route(req)
		}
	})
}

// BenchmarkRoute_PrefixVsRegex compares prefix and regex performance.
func BenchmarkRoute_PrefixVsRegex(b *testing.B) {
	b.Run("Prefix", func(b *testing.B) {
		rt := NewRouteTable()
		rt.Update([]*types.VirtualHost{
			{
				Name:    "bench",
				Domains: []string{"*"},
				Routes: []*types.RouteConfig{
					{Name: "prefix", Match: &types.RouteMatch{PathPrefix: "/api/v1/users/"}, Action: &types.RouteAction{Cluster: "users"}},
				},
			},
		})

		req := httptest.NewRequest("GET", "/api/v1/users/12345", nil)

		b.ResetTimer()
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			rt.Route(req)
		}
	})

	b.Run("Regex", func(b *testing.B) {
		rt := NewRouteTable()
		rt.Update([]*types.VirtualHost{
			{
				Name:    "bench",
				Domains: []string{"*"},
				Routes: []*types.RouteConfig{
					{Name: "regex", Match: &types.RouteMatch{PathRegex: "^/api/v1/users/[0-9]+$"}, Action: &types.RouteAction{Cluster: "users"}},
				},
			},
		})

		req := httptest.NewRequest("GET", "/api/v1/users/12345", nil)

		b.ResetTimer()
		b.ReportAllocs()

		for i := 0; i < b.N; i++ {
			rt.Route(req)
		}
	})
}

// BenchmarkRouteHeaderRegex benchmarks regex header matching.
func BenchmarkRouteHeaderRegex(b *testing.B) {
	rt := NewRouteTable()
	rt.Update([]*types.VirtualHost{
		{
			Name:    "bench",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "header-regex",
					Match: &types.RouteMatch{
						PathPrefix:  "/api/",
						HeaderRegex: map[string]string{"X-Request-ID": "^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$"},
					},
					Action: &types.RouteAction{Cluster: "api"},
				},
			},
		},
	})

	req := httptest.NewRequest("GET", "/api/users", nil)
	req.Header.Set("X-Request-ID", "550e8400-e29b-41d4-a716-446655440000")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		rt.Route(req)
	}
}
