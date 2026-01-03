// Package admin implements the administrative API server for Lattice.
//
// The admin server provides HTTP endpoints for monitoring, debugging,
// and runtime configuration of the proxy.
//
// # Starting the Admin Server
//
//	config := &admin.Config{
//	    Address:       ":15000",
//	    AuthEnabled:   true,
//	    APIKey:        os.Getenv("ADMIN_API_KEY"),
//	    AllowedIPs:    []string{"10.0.0.0/8"},
//	    EnablePprof:   false,
//	}
//
//	server := admin.NewServer(config, clusterManager, routeTable, metrics)
//	go server.ListenAndServe()
//
// # API Endpoints
//
// Monitoring endpoints:
//
//	GET /health     - Liveness check (always returns 200)
//	GET /ready      - Readiness check (returns 200 when ready to serve)
//	GET /stats      - Prometheus metrics
//
// Configuration endpoints (require authentication):
//
//	GET /v1/clusters           - List all clusters
//	GET /v1/clusters/:name     - Get cluster details
//	POST /v1/clusters          - Add new cluster
//	DELETE /v1/clusters/:name  - Remove cluster
//
//	GET /v1/routes             - List all routes
//	GET /v1/config_dump        - Full configuration dump
//
// Debug endpoints (require authentication, disabled by default):
//
//	GET /debug/pprof/          - Go profiling (when enabled)
//	GET /debug/pprof/profile   - CPU profile
//	GET /debug/pprof/heap      - Memory profile
//
// # Authentication
//
// When AuthEnabled is true, protected endpoints require authentication
// via the X-API-Key header:
//
//	curl -H "X-API-Key: secret" http://localhost:15000/v1/clusters
//
// IP-based allowlisting provides additional security:
//
//	config := &admin.Config{
//	    AuthEnabled: true,
//	    AllowedIPs:  []string{"10.0.0.0/8", "172.16.0.0/12"},
//	}
//
// The /health and /ready endpoints are always accessible without
// authentication for load balancer health checks.
//
// # Response Format
//
// All endpoints return JSON responses:
//
//	// Success response
//	{
//	    "clusters": [...],
//	    "total_count": 5
//	}
//
//	// Error response
//	{
//	    "error": "cluster not found",
//	    "code": "not_found"
//	}
//
// # Profiling
//
// The pprof endpoints are disabled by default for security. Enable
// only in development or with proper authentication:
//
//	config := &admin.Config{
//	    EnablePprof: true, // WARNING: Not for production
//	}
package admin
