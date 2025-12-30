package cluster

import (
	"sync"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestClusterManager_AddCluster(t *testing.T) {
	manager := NewManager()

	cfg := types.ClusterConfig{
		Name:           "test-cluster",
		Type:           types.ClusterTypeStatic,
		LoadBalancer:   types.LoadBalancerRoundRobin,
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001, Weight: 100},
			{Address: "127.0.0.1", Port: 8002, Weight: 100},
		},
	}

	err := manager.AddCluster(cfg)
	if err != nil {
		t.Fatalf("AddCluster failed: %v", err)
	}

	// Verify cluster exists
	cluster := manager.GetCluster("test-cluster")
	if cluster == nil {
		t.Fatal("GetCluster returned nil")
	}

	// Try to add duplicate
	err = manager.AddCluster(cfg)
	if err == nil {
		t.Error("expected error for duplicate cluster")
	}
}

func TestClusterManager_RemoveCluster(t *testing.T) {
	manager := NewManager()

	cfg := types.ClusterConfig{
		Name: "test-cluster",
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
		},
	}

	manager.AddCluster(cfg)

	err := manager.RemoveCluster("test-cluster")
	if err != nil {
		t.Fatalf("RemoveCluster failed: %v", err)
	}

	// Verify cluster removed
	cluster := manager.GetCluster("test-cluster")
	if cluster != nil {
		t.Error("cluster should be removed")
	}

	// Try to remove non-existent
	err = manager.RemoveCluster("non-existent")
	if err == nil {
		t.Error("expected error for non-existent cluster")
	}
}

func TestCluster_SelectEndpoint(t *testing.T) {
	cfg := types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001, Weight: 100},
			{Address: "127.0.0.1", Port: 8002, Weight: 100},
			{Address: "127.0.0.1", Port: 8003, Weight: 100},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	// Test round-robin selection
	seen := make(map[string]int)
	for i := 0; i < 9; i++ {
		ep, err := cluster.SelectEndpoint()
		if err != nil {
			t.Fatalf("SelectEndpoint failed: %v", err)
		}
		seen[ep.Addr()]++
	}

	// Each endpoint should be selected 3 times
	for addr, count := range seen {
		if count != 3 {
			t.Errorf("endpoint %s selected %d times, expected 3", addr, count)
		}
	}
}

func TestCluster_NoHealthyEndpoints(t *testing.T) {
	cfg := types.ClusterConfig{
		Name: "test-cluster",
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
		},
	}

	cluster, _ := NewCluster(cfg)

	// Mark all endpoints unhealthy
	for _, ep := range cluster.endpoints {
		ep.SetHealthy(false)
	}

	_, err := cluster.SelectEndpoint()
	if err == nil {
		t.Error("expected error for no healthy endpoints")
	}
}

func TestEndpoint_HealthStatus(t *testing.T) {
	ep := &Endpoint{
		Address: "127.0.0.1",
		Port:    8001,
		healthy: 1,
	}

	if !ep.IsHealthy() {
		t.Error("endpoint should be healthy initially")
	}

	ep.SetHealthy(false)
	if ep.IsHealthy() {
		t.Error("endpoint should be unhealthy")
	}

	ep.SetHealthy(true)
	if !ep.IsHealthy() {
		t.Error("endpoint should be healthy again")
	}
}

func TestEndpoint_ActiveRequests(t *testing.T) {
	ep := &Endpoint{
		Address: "127.0.0.1",
		Port:    8001,
		healthy: 1,
	}

	if ep.ActiveRequests() != 0 {
		t.Error("active requests should be 0 initially")
	}

	ep.IncrementActive()
	ep.IncrementActive()
	if ep.ActiveRequests() != 2 {
		t.Errorf("expected 2 active requests, got %d", ep.ActiveRequests())
	}

	ep.DecrementActive()
	if ep.ActiveRequests() != 1 {
		t.Errorf("expected 1 active request, got %d", ep.ActiveRequests())
	}
}

func TestRoundRobinLB(t *testing.T) {
	lb := NewRoundRobinLB()

	endpoints := []*Endpoint{
		{Address: "a", Port: 1},
		{Address: "b", Port: 2},
		{Address: "c", Port: 3},
	}

	// Verify sequential selection
	results := make([]string, 6)
	for i := 0; i < 6; i++ {
		ep := lb.Select(endpoints)
		results[i] = ep.Address
	}

	// Should cycle through: b, c, a, b, c, a (starts at 1 due to pre-increment)
	expected := []string{"b", "c", "a", "b", "c", "a"}
	for i, r := range results {
		if r != expected[i] {
			t.Errorf("position %d: expected %s, got %s", i, expected[i], r)
		}
	}
}

func TestLeastRequestLB(t *testing.T) {
	lb := NewLeastRequestLB()

	endpoints := []*Endpoint{
		{Address: "a", Port: 1, activeRequests: 5},
		{Address: "b", Port: 2, activeRequests: 2},
		{Address: "c", Port: 3, activeRequests: 10},
	}

	// Should always select endpoint with least requests
	for i := 0; i < 10; i++ {
		ep := lb.Select(endpoints)
		if ep.Address != "b" {
			t.Errorf("expected b (least requests), got %s", ep.Address)
		}
	}
}

func TestRingHashLB(t *testing.T) {
	lb := NewRingHashLB(100)

	endpoints := []*Endpoint{
		{Address: "a", Port: 1},
		{Address: "b", Port: 2},
		{Address: "c", Port: 3},
	}

	// Verify consistent selection
	selections := make(map[string]int)
	for i := 0; i < 300; i++ {
		ep := lb.Select(endpoints)
		selections[ep.Address]++
	}

	// All endpoints should receive traffic (distribution test)
	for _, addr := range []string{"a", "b", "c"} {
		if selections[addr] == 0 {
			t.Errorf("endpoint %s received no traffic", addr)
		}
	}

	// Verify distribution is reasonably balanced (each should get ~100 ± 50)
	for addr, count := range selections {
		if count < 50 || count > 150 {
			t.Errorf("endpoint %s has unbalanced distribution: %d (expected ~100)", addr, count)
		}
	}
}

func TestRingHashLB_EmptyEndpoints(t *testing.T) {
	lb := NewRingHashLB(100)

	ep := lb.Select([]*Endpoint{})
	if ep != nil {
		t.Error("expected nil for empty endpoints")
	}
}

func TestRingHashLB_Consistency(t *testing.T) {
	lb := NewRingHashLB(100)

	endpoints := []*Endpoint{
		{Address: "a", Port: 1},
		{Address: "b", Port: 2},
		{Address: "c", Port: 3},
	}

	// First selection to build the ring
	lb.Select(endpoints)

	// The ring should be built once and reused
	// Ring size = 3 endpoints * 100 virtual nodes * 4 hash points per virtual node
	expectedSize := 3 * 100 * 4
	if len(lb.ring) != expectedSize {
		t.Errorf("expected ring size %d, got %d", expectedSize, len(lb.ring))
	}

	// Verify that the same key hash maps to the same endpoint
	// (This tests consistency of the hash function and ring lookup)
	seen := make(map[uint64]*Endpoint)
	for i := uint64(0); i < 100; i++ {
		key := lb.hashCounter(i)
		idx := lb.search(key)
		ep := lb.ring[idx].endpoint
		if prev, ok := seen[i]; ok {
			if prev != ep {
				t.Errorf("inconsistent mapping for key %d: got %s, expected %s", i, ep.Address, prev.Address)
			}
		}
		seen[i] = ep
	}
}

func TestCluster_ConcurrentAccess(t *testing.T) {
	cfg := types.ClusterConfig{
		Name: "test-cluster",
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
			{Address: "127.0.0.1", Port: 8002},
		},
	}

	cluster, _ := NewCluster(cfg)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_, err := cluster.SelectEndpoint()
				if err != nil {
					t.Error(err)
				}
			}
		}()
	}

	wg.Wait()
}
