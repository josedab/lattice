// Package health implements active and passive health checking for
// upstream endpoints in Lattice.
//
// Health checking monitors the availability of backend services and
// automatically removes unhealthy endpoints from load balancing pools.
//
// # Active Health Checking
//
// The Checker type performs periodic health checks against endpoints:
//
//	checker := health.NewChecker(&health.Config{
//	    Interval:           10 * time.Second,
//	    Timeout:            5 * time.Second,
//	    UnhealthyThreshold: 3,
//	    HealthyThreshold:   2,
//	    Jitter:             time.Second,
//	})
//
//	checker.AddCheck("backend", endpoints, &health.HTTPCheck{
//	    Path:            "/health",
//	    Host:            "localhost",
//	    ExpectedStatus:  []int{200, 204},
//	})
//
//	ctx, cancel := context.WithCancel(context.Background())
//	go checker.Run(ctx)
//
// # Health Check Types
//
// Supported health check types:
//
//   - HTTP: GET request expecting specific status codes
//   - gRPC: Uses grpc.health.v1.Health service
//   - TCP: Establishes TCP connection
//
// Example HTTP health check:
//
//	check := &health.HTTPCheck{
//	    Path:           "/health",
//	    Host:           "api.example.com",
//	    ExpectedStatus: []int{200},
//	    Headers: map[string]string{
//	        "X-Health-Check": "true",
//	    },
//	}
//
// Example gRPC health check:
//
//	check := &health.GRPCCheck{
//	    ServiceName: "my.service.v1",
//	}
//
// # Passive Health Checking
//
// The PassiveChecker tracks request failures and ejects endpoints
// that exceed failure thresholds:
//
//	passive := health.NewPassiveChecker(&health.PassiveConfig{
//	    ConsecutiveFailures: 5,
//	    Interval:            30 * time.Second,
//	    BaseEjectionTime:    30 * time.Second,
//	    MaxEjectionPercent:  50,
//	})
//
//	// Record successful/failed requests
//	passive.RecordSuccess(endpoint)
//	passive.RecordFailure(endpoint, err)
//
// # Endpoint State
//
// Endpoints transition between states based on check results:
//
//   - Healthy: Endpoint is serving traffic
//   - Unhealthy: Endpoint failed health checks, removed from pool
//   - Ejected: Temporarily removed due to passive check failures
//
// # Thread Safety
//
// All types in this package are thread-safe. Health state updates
// use atomic operations to avoid locking during the critical path.
package health
