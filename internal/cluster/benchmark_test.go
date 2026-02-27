package cluster

import (
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// BenchmarkRoundRobinLB benchmarks round-robin load balancing.
func BenchmarkRoundRobinLB(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewRoundRobinLB()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.Select(endpoints)
	}
}

// BenchmarkRoundRobinLB_Parallel benchmarks concurrent round-robin selection.
func BenchmarkRoundRobinLB_Parallel(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewRoundRobinLB()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lb.Select(endpoints)
		}
	})
}

// BenchmarkLeastRequestLB benchmarks least-request load balancing.
func BenchmarkLeastRequestLB(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewLeastRequestLB()

	// Simulate some active requests
	for i, ep := range endpoints {
		for j := 0; j < i; j++ {
			ep.IncrementActive()
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.Select(endpoints)
	}
}

// BenchmarkRandomLB benchmarks random load balancing.
func BenchmarkRandomLB(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewRandomLB()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.Select(endpoints)
	}
}

// BenchmarkRandomLB_Parallel benchmarks concurrent random selection.
func BenchmarkRandomLB_Parallel(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewRandomLB()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lb.Select(endpoints)
		}
	})
}

// BenchmarkWeightedRoundRobinLB benchmarks weighted round-robin.
func BenchmarkWeightedRoundRobinLB(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	// Assign different weights
	for i, ep := range endpoints {
		ep.Weight = uint32(i + 1)
	}
	lb := NewWeightedRoundRobinLB()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.Select(endpoints)
	}
}

// BenchmarkClusterSelectEndpoint benchmarks full endpoint selection.
func BenchmarkClusterSelectEndpoint(b *testing.B) {
	cluster, _ := NewCluster(types.ClusterConfig{
		Name:         "bench-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    createBenchEndpointConfigs(10),
	})

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cluster.SelectEndpoint()
	}
}

// BenchmarkClusterSelectEndpoint_Parallel benchmarks concurrent endpoint selection.
func BenchmarkClusterSelectEndpoint_Parallel(b *testing.B) {
	cluster, _ := NewCluster(types.ClusterConfig{
		Name:         "bench-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    createBenchEndpointConfigs(10),
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cluster.SelectEndpoint()
		}
	})
}

// BenchmarkMaglevLB benchmarks Maglev load balancing.
func BenchmarkMaglevLB(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewMaglevLB()
	lb.Select(endpoints) // prime the table

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.Select(endpoints)
	}
}

// BenchmarkMaglevLB_Parallel benchmarks concurrent Maglev selection.
func BenchmarkMaglevLB_Parallel(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewMaglevLB()
	lb.Select(endpoints) // prime the table

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lb.Select(endpoints)
		}
	})
}

// BenchmarkMaglevLB_SelectWithKey benchmarks Maglev keyed selection.
func BenchmarkMaglevLB_SelectWithKey(b *testing.B) {
	endpoints := createBenchEndpoints(10)
	lb := NewMaglevLB()
	lb.Select(endpoints) // prime the table

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		lb.SelectWithKey(endpoints, "key-"+string(rune(i%256)))
	}
}

// BenchmarkManagerGetCluster benchmarks cluster lookup.
func BenchmarkManagerGetCluster(b *testing.B) {
	manager := NewManager()

	// Add multiple clusters
	for i := 0; i < 100; i++ {
		manager.AddCluster(types.ClusterConfig{
			Name:         "cluster-" + string(rune(i)),
			LoadBalancer: types.LoadBalancerRoundRobin,
			Endpoints:    createBenchEndpointConfigs(5),
		})
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		manager.GetCluster("cluster-" + string(rune(i%100)))
	}
}

// createBenchEndpoints creates test endpoints for benchmarking.
func createBenchEndpoints(n int) []*Endpoint {
	endpoints := make([]*Endpoint, n)
	for i := 0; i < n; i++ {
		endpoints[i] = &Endpoint{
			Address: "127.0.0.1",
			Port:    uint16(8080 + i),
			Weight:  1,
			healthy: 1,
		}
	}
	return endpoints
}

// createBenchEndpointConfigs creates endpoint configs for benchmarking.
func createBenchEndpointConfigs(n int) []types.EndpointConfig {
	configs := make([]types.EndpointConfig, n)
	for i := 0; i < n; i++ {
		configs[i] = types.EndpointConfig{
			Address: "127.0.0.1",
			Port:    uint16(8080 + i),
		}
	}
	return configs
}
