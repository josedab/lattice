// Package cluster implements cluster management, load balancing, and
// connection pooling for Lattice.
//
// A cluster represents a group of upstream endpoints that can handle
// requests. The cluster manager maintains cluster state, health status,
// and connection pools.
//
// # Cluster Manager
//
// The Manager type provides thread-safe cluster registration and lookup:
//
//	manager := cluster.NewManager()
//
//	cfg := types.ClusterConfig{
//	    Name:           "backend",
//	    LoadBalancer:   types.LoadBalancerRoundRobin,
//	    ConnectTimeout: 5 * time.Second,
//	    Endpoints: []types.EndpointConfig{
//	        {Address: "10.0.0.1", Port: 8080, Weight: 100},
//	        {Address: "10.0.0.2", Port: 8080, Weight: 100},
//	    },
//	}
//
//	manager.AddCluster(cfg)
//	cluster := manager.GetCluster("backend")
//
// # Load Balancers
//
// The package includes several load balancing algorithms:
//
//   - RoundRobin: Cycles through endpoints sequentially
//   - LeastRequest: Selects endpoint with fewest active requests
//   - Random: Randomly selects an endpoint
//   - WeightedRoundRobin: Round-robin with endpoint weights
//   - RingHash: Consistent hashing for session affinity
//
// Load balancers implement the LoadBalancer interface:
//
//	type LoadBalancer interface {
//	    Select(endpoints []*Endpoint) *Endpoint
//	}
//
// # Ring Hash Load Balancer
//
// The RingHashLB provides consistent hashing using Ketama-style virtual
// nodes. This ensures minimal redistribution when endpoints are added
// or removed:
//
//	lb := cluster.NewRingHashLB(100) // 100 virtual nodes per endpoint
//	endpoint := lb.Select(endpoints)
//
// The ring hash uses FNV-1a hashing with 4 hash points per virtual node
// for even distribution.
//
// # Endpoints
//
// The Endpoint type represents a single upstream server:
//
//	endpoint := &cluster.Endpoint{
//	    Address: "10.0.0.1",
//	    Port:    8080,
//	    Weight:  100,
//	}
//
//	endpoint.IsHealthy()        // Check health status
//	endpoint.SetHealthy(false)  // Mark unhealthy
//	endpoint.IncrementActive()  // Track active requests
//	endpoint.DecrementActive()
//
// # Connection Pooling
//
// Clusters maintain connection pools for efficient connection reuse:
//
//	pool := cluster.NewConnectionPool(cluster, config)
//	conn, err := pool.Get(ctx)
//	defer pool.Put(conn)
//
// # Thread Safety
//
// All types in this package are thread-safe and can be used concurrently.
// The Manager uses sync.RWMutex for cluster access, and atomic operations
// for endpoint health and active request tracking.
package cluster
