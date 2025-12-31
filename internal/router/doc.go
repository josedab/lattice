// Package router implements request routing and matching for Lattice.
//
// The router matches incoming requests to backend clusters based on
// configurable rules including path, headers, and virtual hosts.
//
// # Route Matching
//
// Routes are matched in order of specificity:
//
//  1. Exact path match (/api/v1/users)
//  2. Prefix path match (/api/)
//  3. Regex path match (^/users/\d+$)
//  4. Header matches (X-API-Version: v2)
//
// Example configuration:
//
//	route := types.RouteConfig{
//	    Name: "api-route",
//	    Match: types.RouteMatch{
//	        PathPrefix: "/api/",
//	        Headers: []types.HeaderMatch{
//	            {Name: "X-API-Version", Value: "v2"},
//	        },
//	    },
//	    Cluster: "backend-v2",
//	}
//
// # Virtual Hosts
//
// Routes can be organized into virtual hosts for domain-based routing:
//
//	vhost := types.VirtualHostConfig{
//	    Name:    "api.example.com",
//	    Domains: []string{"api.example.com", "api.example.org"},
//	    Routes:  []types.RouteConfig{...},
//	}
//
// # Weighted Routing
//
// Routes can distribute traffic across multiple clusters using weights:
//
//	route := types.RouteConfig{
//	    Name: "canary-route",
//	    WeightedClusters: []types.WeightedCluster{
//	        {Cluster: "production", Weight: 90},
//	        {Cluster: "canary", Weight: 10},
//	    },
//	}
//
// # Route Table
//
// The RouteTable type provides thread-safe route configuration with
// atomic updates:
//
//	table := router.NewRouteTable()
//	table.Update(routes)
//
//	match := table.Match(req)
//	if match != nil {
//	    cluster := match.Cluster
//	}
//
// # Thread Safety
//
// The RouteTable uses atomic.Pointer for lock-free reads during request
// processing. Updates atomically swap the entire route configuration.
package router
