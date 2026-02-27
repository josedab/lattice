package cluster

import (
	"context"
	"net"
	"net/http"
	"strconv"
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

func TestHTTPClientPool_GetClient(t *testing.T) {
	pool := NewHTTPClientPool()

	cfg := types.ClusterConfig{
		Name:           "test-cluster",
		ConnectTimeout: 5 * time.Second,
		MaxConnections: 100,
		IdleTimeout:    30 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	// Get client should create one
	client1 := pool.GetClient(cluster)
	if client1 == nil {
		t.Fatal("GetClient returned nil")
	}

	// Getting again should return same client
	client2 := pool.GetClient(cluster)
	if client1 != client2 {
		t.Error("GetClient should return same client for same cluster")
	}
}

func TestHTTPClientPool_RemoveClient(t *testing.T) {
	pool := NewHTTPClientPool()

	cfg := types.ClusterConfig{
		Name:           "test-cluster",
		ConnectTimeout: 5 * time.Second,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
		},
	}

	cluster, _ := NewCluster(cfg)

	// Get client to create it
	client1 := pool.GetClient(cluster)
	if client1 == nil {
		t.Fatal("GetClient returned nil")
	}

	// Remove client
	pool.RemoveClient("test-cluster")

	// Getting again should create new client
	client2 := pool.GetClient(cluster)
	if client1 == client2 {
		t.Error("GetClient should return new client after removal")
	}
}

func TestHTTPClientPool_RemoveClient_NonExistent(t *testing.T) {
	pool := NewHTTPClientPool()

	// Should not panic
	pool.RemoveClient("non-existent")
}

func TestHTTPClientPool_Close(t *testing.T) {
	pool := NewHTTPClientPool()

	// Create multiple clients
	clusters := []types.ClusterConfig{
		{
			Name:           "cluster-1",
			ConnectTimeout: 5 * time.Second,
			Endpoints:      []types.EndpointConfig{{Address: "127.0.0.1", Port: 8001}},
		},
		{
			Name:           "cluster-2",
			ConnectTimeout: 5 * time.Second,
			Endpoints:      []types.EndpointConfig{{Address: "127.0.0.1", Port: 8002}},
		},
	}

	for _, cfg := range clusters {
		cluster, _ := NewCluster(cfg)
		pool.GetClient(cluster)
	}

	// Close all clients
	pool.Close()

	// Verify clients are removed (getting will create new ones)
	cfg := types.ClusterConfig{
		Name:           "cluster-1",
		ConnectTimeout: 5 * time.Second,
		Endpoints:      []types.EndpointConfig{{Address: "127.0.0.1", Port: 8001}},
	}
	cluster, _ := NewCluster(cfg)
	client := pool.GetClient(cluster)
	if client == nil {
		t.Fatal("GetClient should create new client after Close")
	}
}

func TestHTTPClientPool_WithTLS(t *testing.T) {
	pool := NewHTTPClientPool()

	cfg := types.ClusterConfig{
		Name:           "tls-cluster",
		ConnectTimeout: 5 * time.Second,
		TLS: &types.TLSConfig{
			MinVersion: 0x0303, // TLS 1.2
		},
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	client := pool.GetClient(cluster)
	if client == nil {
		t.Fatal("GetClient returned nil")
	}

	// Verify cluster reports TLS enabled
	if !cluster.UseTLS() {
		t.Error("UseTLS should return true for cluster with TLS config")
	}
}

func TestCluster_UseTLS(t *testing.T) {
	t.Run("without TLS", func(t *testing.T) {
		cfg := types.ClusterConfig{
			Name:      "no-tls",
			Endpoints: []types.EndpointConfig{{Address: "127.0.0.1", Port: 8001}},
		}

		cluster, _ := NewCluster(cfg)
		if cluster.UseTLS() {
			t.Error("UseTLS should return false without TLS config")
		}
	})

	t.Run("with TLS", func(t *testing.T) {
		cfg := types.ClusterConfig{
			Name:      "with-tls",
			TLS:       &types.TLSConfig{MinVersion: 0x0303},
			Endpoints: []types.EndpointConfig{{Address: "127.0.0.1", Port: 8001}},
		}

		cluster, _ := NewCluster(cfg)
		if !cluster.UseTLS() {
			t.Error("UseTLS should return true with TLS config")
		}
	})
}

// Session Affinity Tests

func TestRingHashLB_SelectWithKey(t *testing.T) {
	lb := NewRingHashLB(100)

	endpoints := []*Endpoint{
		{Address: "a", Port: 1, addrCache: "a:1"},
		{Address: "b", Port: 2, addrCache: "b:2"},
		{Address: "c", Port: 3, addrCache: "c:3"},
	}

	t.Run("same key returns same endpoint", func(t *testing.T) {
		// Same key should always return the same endpoint
		key := "user-session-123"
		first := lb.SelectWithKey(endpoints, key)

		for i := 0; i < 100; i++ {
			ep := lb.SelectWithKey(endpoints, key)
			if ep != first {
				t.Errorf("iteration %d: expected %s, got %s", i, first.Address, ep.Address)
			}
		}
	})

	t.Run("different keys may route to different endpoints", func(t *testing.T) {
		// Test with many different keys to verify distribution
		// Using truly unique keys for each iteration
		distribution := make(map[string]int)
		for i := 0; i < 1000; i++ {
			key := "unique-user-key-" + strconv.Itoa(i)
			ep := lb.SelectWithKey(endpoints, key)
			distribution[ep.Address]++
		}

		// All endpoints should receive some traffic
		// With 1000 keys across 3 endpoints, each should get meaningful traffic
		for _, addr := range []string{"a", "b", "c"} {
			if distribution[addr] == 0 {
				t.Errorf("endpoint %s received no traffic", addr)
			}
		}
	})

	t.Run("empty endpoints returns nil", func(t *testing.T) {
		ep := lb.SelectWithKey([]*Endpoint{}, "some-key")
		if ep != nil {
			t.Error("expected nil for empty endpoints")
		}
	})
}

func TestRingHashLB_KeyConsistency(t *testing.T) {
	lb := NewRingHashLB(100)

	endpoints := []*Endpoint{
		{Address: "server1", Port: 8001, addrCache: "server1:8001"},
		{Address: "server2", Port: 8002, addrCache: "server2:8002"},
		{Address: "server3", Port: 8003, addrCache: "server3:8003"},
		{Address: "server4", Port: 8004, addrCache: "server4:8004"},
	}

	// Build initial ring
	lb.SelectWithKey(endpoints, "test")

	// Store mappings for various keys
	keyToEndpoint := make(map[string]*Endpoint)
	keys := []string{
		"192.168.1.1",
		"192.168.1.2",
		"user-alice",
		"user-bob",
		"session-abc123",
		"session-xyz789",
	}

	for _, key := range keys {
		keyToEndpoint[key] = lb.SelectWithKey(endpoints, key)
	}

	// Verify consistency across multiple calls
	for i := 0; i < 10; i++ {
		for _, key := range keys {
			ep := lb.SelectWithKey(endpoints, key)
			expected := keyToEndpoint[key]
			if ep != expected {
				t.Errorf("key %q: iteration %d returned %s, expected %s",
					key, i, ep.Address, expected.Address)
			}
		}
	}
}

func TestCluster_SelectEndpointWithKey(t *testing.T) {
	cfg := types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRingHash,
		Endpoints: []types.EndpointConfig{
			{Address: "a", Port: 1},
			{Address: "b", Port: 2},
			{Address: "c", Port: 3},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	t.Run("consistent routing with key", func(t *testing.T) {
		key := "client-ip-10.0.0.1"
		first, err := cluster.SelectEndpointWithKey(key)
		if err != nil {
			t.Fatalf("SelectEndpointWithKey failed: %v", err)
		}

		// Same key should return same endpoint
		for i := 0; i < 50; i++ {
			ep, err := cluster.SelectEndpointWithKey(key)
			if err != nil {
				t.Fatalf("iteration %d: SelectEndpointWithKey failed: %v", i, err)
			}
			if ep != first {
				t.Errorf("iteration %d: expected %s, got %s", i, first.Address, ep.Address)
			}
		}
	})

	t.Run("empty key falls back to Select", func(t *testing.T) {
		// With empty key, should use round-robin-like selection
		_, err := cluster.SelectEndpointWithKey("")
		if err != nil {
			t.Fatalf("SelectEndpointWithKey with empty key failed: %v", err)
		}
	})

	t.Run("no healthy endpoints returns error", func(t *testing.T) {
		// Mark all endpoints unhealthy
		for _, ep := range cluster.endpoints {
			ep.SetHealthy(false)
		}

		_, err := cluster.SelectEndpointWithKey("some-key")
		if err == nil {
			t.Error("expected error for no healthy endpoints")
		}

		// Restore health
		for _, ep := range cluster.endpoints {
			ep.SetHealthy(true)
		}
	})
}

func TestCluster_SupportsSessionAffinity(t *testing.T) {
	tests := []struct {
		name         string
		loadBalancer types.LoadBalancerType
		expected     bool
	}{
		{"RingHash supports affinity", types.LoadBalancerRingHash, true},
		{"RoundRobin does not support affinity", types.LoadBalancerRoundRobin, false},
		{"LeastRequest does not support affinity", types.LoadBalancerLeastRequest, false},
		{"Random does not support affinity", types.LoadBalancerRandom, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := types.ClusterConfig{
				Name:         "test-cluster",
				LoadBalancer: tt.loadBalancer,
				Endpoints: []types.EndpointConfig{
					{Address: "127.0.0.1", Port: 8001},
				},
			}

			cluster, err := NewCluster(cfg)
			if err != nil {
				t.Fatalf("NewCluster failed: %v", err)
			}

			if got := cluster.SupportsSessionAffinity(); got != tt.expected {
				t.Errorf("SupportsSessionAffinity() = %v, expected %v", got, tt.expected)
			}
		})
	}
}

func TestExtractHashKey_SourceIP(t *testing.T) {
	policy := &types.HashPolicyConfig{
		Type: types.HashPolicySourceIP,
	}

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		xri        string
		expected   string
	}{
		{
			name:       "from RemoteAddr",
			remoteAddr: "192.168.1.100:12345",
			expected:   "192.168.1.100",
		},
		{
			name:       "from X-Forwarded-For single",
			remoteAddr: "127.0.0.1:1234",
			xff:        "10.0.0.1",
			expected:   "10.0.0.1",
		},
		{
			name:       "from X-Forwarded-For multiple",
			remoteAddr: "127.0.0.1:1234",
			xff:        "10.0.0.1, 10.0.0.2, 10.0.0.3",
			expected:   "10.0.0.1",
		},
		{
			name:       "from X-Real-IP",
			remoteAddr: "127.0.0.1:1234",
			xri:        "172.16.0.1",
			expected:   "172.16.0.1",
		},
		{
			name:       "X-Forwarded-For takes precedence over X-Real-IP",
			remoteAddr: "127.0.0.1:1234",
			xff:        "10.0.0.1",
			xri:        "172.16.0.1",
			expected:   "10.0.0.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://example.com/", nil)
			req.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				req.Header.Set("X-Forwarded-For", tt.xff)
			}
			if tt.xri != "" {
				req.Header.Set("X-Real-IP", tt.xri)
			}

			key := ExtractHashKey(req, policy)
			if key != tt.expected {
				t.Errorf("ExtractHashKey() = %q, expected %q", key, tt.expected)
			}
		})
	}
}

func TestExtractHashKey_Header(t *testing.T) {
	policy := &types.HashPolicyConfig{
		Type:       types.HashPolicyHeader,
		HeaderName: "X-User-ID",
	}

	t.Run("header present", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/", nil)
		req.Header.Set("X-User-ID", "user-12345")

		key := ExtractHashKey(req, policy)
		if key != "user-12345" {
			t.Errorf("ExtractHashKey() = %q, expected %q", key, "user-12345")
		}
	})

	t.Run("header absent", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/", nil)

		key := ExtractHashKey(req, policy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})

	t.Run("empty header name", func(t *testing.T) {
		emptyPolicy := &types.HashPolicyConfig{
			Type:       types.HashPolicyHeader,
			HeaderName: "",
		}
		req, _ := http.NewRequest("GET", "http://example.com/", nil)

		key := ExtractHashKey(req, emptyPolicy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})
}

func TestExtractHashKey_Cookie(t *testing.T) {
	policy := &types.HashPolicyConfig{
		Type:       types.HashPolicyCookie,
		CookieName: "session_id",
	}

	t.Run("cookie present", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/", nil)
		req.AddCookie(&http.Cookie{Name: "session_id", Value: "sess-abc123"})

		key := ExtractHashKey(req, policy)
		if key != "sess-abc123" {
			t.Errorf("ExtractHashKey() = %q, expected %q", key, "sess-abc123")
		}
	})

	t.Run("cookie absent", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/", nil)

		key := ExtractHashKey(req, policy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})

	t.Run("empty cookie name", func(t *testing.T) {
		emptyPolicy := &types.HashPolicyConfig{
			Type:       types.HashPolicyCookie,
			CookieName: "",
		}
		req, _ := http.NewRequest("GET", "http://example.com/", nil)

		key := ExtractHashKey(req, emptyPolicy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})
}

func TestExtractHashKey_QueryParam(t *testing.T) {
	policy := &types.HashPolicyConfig{
		Type:           types.HashPolicyQueryParam,
		QueryParamName: "user_id",
	}

	t.Run("query param present", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/api?user_id=12345&other=value", nil)

		key := ExtractHashKey(req, policy)
		if key != "12345" {
			t.Errorf("ExtractHashKey() = %q, expected %q", key, "12345")
		}
	})

	t.Run("query param absent", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/api?other=value", nil)

		key := ExtractHashKey(req, policy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})

	t.Run("empty query param name", func(t *testing.T) {
		emptyPolicy := &types.HashPolicyConfig{
			Type:           types.HashPolicyQueryParam,
			QueryParamName: "",
		}
		req, _ := http.NewRequest("GET", "http://example.com/api?foo=bar", nil)

		key := ExtractHashKey(req, emptyPolicy)
		if key != "" {
			t.Errorf("ExtractHashKey() = %q, expected empty string", key)
		}
	})
}

func TestExtractHashKey_NilPolicy(t *testing.T) {
	req, _ := http.NewRequest("GET", "http://example.com/", nil)
	req.RemoteAddr = "192.168.1.1:1234"

	key := ExtractHashKey(req, nil)
	if key != "" {
		t.Errorf("ExtractHashKey(nil policy) = %q, expected empty string", key)
	}
}

func TestExtractClientIP(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		xri        string
		expected   string
	}{
		{
			name:       "RemoteAddr with port",
			remoteAddr: "192.168.1.1:12345",
			expected:   "192.168.1.1",
		},
		{
			name:       "RemoteAddr without port (fallback)",
			remoteAddr: "192.168.1.1",
			expected:   "192.168.1.1",
		},
		{
			name:       "IPv6 RemoteAddr",
			remoteAddr: "[::1]:12345",
			expected:   "::1",
		},
		{
			name:       "X-Forwarded-For with spaces",
			remoteAddr: "127.0.0.1:1234",
			xff:        " 10.0.0.1 , 10.0.0.2 ",
			expected:   "10.0.0.1",
		},
		{
			name:       "X-Real-IP with spaces",
			remoteAddr: "127.0.0.1:1234",
			xri:        " 172.16.0.1 ",
			expected:   "172.16.0.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://example.com/", nil)
			req.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				req.Header.Set("X-Forwarded-For", tt.xff)
			}
			if tt.xri != "" {
				req.Header.Set("X-Real-IP", tt.xri)
			}

			ip := extractClientIP(req)
			if ip != tt.expected {
				t.Errorf("extractClientIP() = %q, expected %q", ip, tt.expected)
			}
		})
	}
}

func TestKeyedLoadBalancer_Interface(t *testing.T) {
	// Verify RingHashLB implements KeyedLoadBalancer
	var _ KeyedLoadBalancer = &RingHashLB{}

	// Verify other load balancers do NOT implement KeyedLoadBalancer
	var lb LoadBalancer

	lb = NewRoundRobinLB()
	if _, ok := lb.(KeyedLoadBalancer); ok {
		t.Error("RoundRobinLB should not implement KeyedLoadBalancer")
	}

	lb = NewLeastRequestLB()
	if _, ok := lb.(KeyedLoadBalancer); ok {
		t.Error("LeastRequestLB should not implement KeyedLoadBalancer")
	}

	lb = NewRandomLB()
	if _, ok := lb.(KeyedLoadBalancer); ok {
		t.Error("RandomLB should not implement KeyedLoadBalancer")
	}
}

func TestCluster_SessionAffinityWithNonKeyedLB(t *testing.T) {
	// Test that SelectEndpointWithKey falls back to Select for non-keyed LBs
	cfg := types.ClusterConfig{
		Name:         "round-robin-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "a", Port: 1},
			{Address: "b", Port: 2},
			{Address: "c", Port: 3},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	// With round-robin, even the same key should cycle through endpoints
	seen := make(map[string]int)
	for i := 0; i < 9; i++ {
		ep, err := cluster.SelectEndpointWithKey("same-key")
		if err != nil {
			t.Fatalf("SelectEndpointWithKey failed: %v", err)
		}
		seen[ep.Address]++
	}

	// Each endpoint should be selected 3 times (round-robin behavior)
	for addr, count := range seen {
		if count != 3 {
			t.Errorf("endpoint %s selected %d times, expected 3 (round-robin)", addr, count)
		}
	}
}

func TestRandomLB_Select(t *testing.T) {
	lb := NewRandomLB()

	t.Run("empty endpoints", func(t *testing.T) {
		ep := lb.Select([]*Endpoint{})
		if ep != nil {
			t.Error("expected nil for empty endpoints")
		}
	})

	t.Run("single endpoint", func(t *testing.T) {
		endpoints := []*Endpoint{
			{Address: "a", Port: 1},
		}

		for i := 0; i < 10; i++ {
			ep := lb.Select(endpoints)
			if ep != endpoints[0] {
				t.Errorf("expected single endpoint, got %v", ep)
			}
		}
	})

	t.Run("multiple endpoints distribution", func(t *testing.T) {
		endpoints := []*Endpoint{
			{Address: "a", Port: 1},
			{Address: "b", Port: 2},
			{Address: "c", Port: 3},
		}

		selections := make(map[string]int)
		for i := 0; i < 300; i++ {
			ep := lb.Select(endpoints)
			selections[ep.Address]++
		}

		// All endpoints should receive traffic
		for _, addr := range []string{"a", "b", "c"} {
			if selections[addr] == 0 {
				t.Errorf("endpoint %s received no traffic", addr)
			}
		}
	})
}

func TestWeightedRoundRobinLB(t *testing.T) {
	lb := NewWeightedRoundRobinLB()

	t.Run("empty endpoints", func(t *testing.T) {
		ep := lb.Select([]*Endpoint{})
		if ep != nil {
			t.Error("expected nil for empty endpoints")
		}
	})

	t.Run("weighted selection", func(t *testing.T) {
		endpoints := []*Endpoint{
			{Address: "a", Port: 1, Weight: 5},
			{Address: "b", Port: 2, Weight: 3},
			{Address: "c", Port: 3, Weight: 2},
		}

		// With weights 5:3:2, over 100 selections the proportions should roughly match
		selections := make(map[string]int)
		for i := 0; i < 100; i++ {
			ep := lb.Select(endpoints)
			if ep == nil {
				t.Fatal("Select returned nil")
			}
			selections[ep.Address]++
		}

		// Verify all endpoints received traffic
		for _, addr := range []string{"a", "b", "c"} {
			if selections[addr] == 0 {
				t.Errorf("endpoint %s received no traffic", addr)
			}
		}

		// Endpoint "a" with weight 5 should receive the most traffic
		if selections["a"] < selections["b"] || selections["a"] < selections["c"] {
			t.Errorf("expected 'a' (weight 5) to receive most traffic, got a=%d, b=%d, c=%d",
				selections["a"], selections["b"], selections["c"])
		}
	})

	t.Run("equal weights", func(t *testing.T) {
		lb2 := NewWeightedRoundRobinLB()
		endpoints := []*Endpoint{
			{Address: "x", Port: 1, Weight: 1},
			{Address: "y", Port: 2, Weight: 1},
		}

		selections := make(map[string]int)
		for i := 0; i < 20; i++ {
			ep := lb2.Select(endpoints)
			if ep == nil {
				t.Fatal("Select returned nil")
			}
			selections[ep.Address]++
		}

		// With equal weights, distribution should be roughly even
		if selections["x"] == 0 || selections["y"] == 0 {
			t.Errorf("expected both endpoints to receive traffic: x=%d, y=%d",
				selections["x"], selections["y"])
		}
	})

	t.Run("endpoints change triggers recalculation", func(t *testing.T) {
		lb3 := NewWeightedRoundRobinLB()
		endpoints1 := []*Endpoint{
			{Address: "a", Port: 1, Weight: 1},
		}
		endpoints2 := []*Endpoint{
			{Address: "a", Port: 1, Weight: 1},
			{Address: "b", Port: 2, Weight: 1},
		}

		// First selection with 1 endpoint
		ep := lb3.Select(endpoints1)
		if ep.Address != "a" {
			t.Errorf("expected 'a', got %s", ep.Address)
		}

		// Selection with different endpoint count should trigger recalculate
		ep = lb3.Select(endpoints2)
		if ep == nil {
			t.Error("Select returned nil after endpoints change")
		}
	})
}

func TestGcd(t *testing.T) {
	tests := []struct {
		a, b, expected uint32
	}{
		{10, 5, 5},
		{5, 10, 5},
		{12, 8, 4},
		{17, 13, 1},
		{100, 100, 100},
		{1, 1, 1},
		{0, 5, 5}, // gcd(0, n) = n
		{5, 0, 5}, // gcd terminates when b = 0
	}

	for _, tt := range tests {
		result := gcd(tt.a, tt.b)
		if result != tt.expected {
			t.Errorf("gcd(%d, %d) = %d, expected %d", tt.a, tt.b, result, tt.expected)
		}
	}
}

func TestRingHashLB_HashBytes(t *testing.T) {
	lb := NewRingHashLB(100)

	t.Run("consistent hashing", func(t *testing.T) {
		data := []byte("test data")
		hash1 := lb.hashBytes(data)
		hash2 := lb.hashBytes(data)

		if hash1 != hash2 {
			t.Errorf("hashBytes not consistent: %d != %d", hash1, hash2)
		}
	})

	t.Run("different data produces different hashes", func(t *testing.T) {
		hash1 := lb.hashBytes([]byte("data1"))
		hash2 := lb.hashBytes([]byte("data2"))

		if hash1 == hash2 {
			t.Error("different data should produce different hashes")
		}
	})

	t.Run("empty data", func(t *testing.T) {
		hash := lb.hashBytes([]byte{})
		// Should not panic and should return a valid hash
		if hash == 0 {
			t.Log("empty data produces zero hash, which is valid")
		}
	})
}

func TestConnectionPool_GetPut(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		pool2 := NewConnectionPool(0, 0)
		if pool2.maxConns != 100 {
			t.Errorf("expected default maxConns 100, got %d", pool2.maxConns)
		}
		if pool2.idleTimeout != 90*time.Second {
			t.Errorf("expected default idleTimeout 90s, got %v", pool2.idleTimeout)
		}
	})

	t.Run("close empty pool", func(t *testing.T) {
		emptyPool := NewConnectionPool(10, time.Second)
		emptyPool.Close() // Should not panic
	})
}

func TestConnectionPool_Close_WithConnections(t *testing.T) {
	// Create a simple test server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer listener.Close()

	// Accept connections in background
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			// Keep connection open until closed by pool
			go func(c net.Conn) {
				buf := make([]byte, 1)
				c.Read(buf) // Block until closed
			}(conn)
		}
	}()

	// Get the listener address
	addr := listener.Addr().(*net.TCPAddr)

	pool := NewConnectionPool(10, time.Minute)

	// Create and put some connections
	ctx := context.Background()
	conn1, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	pool.Put(conn1, addr.IP.String(), uint16(addr.Port))

	conn2, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get second connection: %v", err)
	}
	pool.Put(conn2, addr.IP.String(), uint16(addr.Port))

	// Close should clean up all connections
	pool.Close()
}

func TestConnectionPool_Put_MaxConns(t *testing.T) {
	// Create a simple test server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer listener.Close()

	// Accept connections in background
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				buf := make([]byte, 1)
				c.Read(buf)
			}(conn)
		}
	}()

	addr := listener.Addr().(*net.TCPAddr)

	// Pool with max 1 connection
	pool := NewConnectionPool(1, time.Minute)
	defer pool.Close()

	ctx := context.Background()

	// Get first connection
	conn1, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	pool.Put(conn1, addr.IP.String(), uint16(addr.Port))

	// Get second connection (creates new)
	conn2, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get second connection: %v", err)
	}

	// Put second connection - should be closed since pool is at max
	pool.Put(conn2, addr.IP.String(), uint16(addr.Port))
}

func TestConnectionPool_IdleTimeout(t *testing.T) {
	// Create a simple test server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				buf := make([]byte, 1)
				c.Read(buf)
			}(conn)
		}
	}()

	addr := listener.Addr().(*net.TCPAddr)

	// Pool with very short idle timeout
	pool := NewConnectionPool(10, 50*time.Millisecond)
	defer pool.Close()

	ctx := context.Background()

	// Get and put a connection
	conn1, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	pool.Put(conn1, addr.IP.String(), uint16(addr.Port))

	// Wait for idle timeout to expire
	time.Sleep(100 * time.Millisecond)

	// Next Get should create a new connection since the old one expired
	conn2, err := pool.Get(ctx, addr.IP.String(), uint16(addr.Port))
	if err != nil {
		t.Fatalf("failed to get connection after timeout: %v", err)
	}
	defer conn2.Close()

	// conn1 and conn2 should be different (old was expired)
	// Note: we can't directly compare since conn1 was closed
}

func TestLeastRequestLB_EmptyEndpoints(t *testing.T) {
	lb := NewLeastRequestLB()
	ep := lb.Select([]*Endpoint{})
	if ep != nil {
		t.Error("expected nil for empty endpoints")
	}
}

func TestRoundRobinLB_EmptyEndpoints(t *testing.T) {
	lb := NewRoundRobinLB()
	ep := lb.Select([]*Endpoint{})
	if ep != nil {
		t.Error("expected nil for empty endpoints")
	}
}

func TestNewCluster_AllLoadBalancers(t *testing.T) {
	loadBalancers := []types.LoadBalancerType{
		types.LoadBalancerRoundRobin,
		types.LoadBalancerLeastRequest,
		types.LoadBalancerRandom,
		types.LoadBalancerRingHash,
		types.LoadBalancerMaglev,
	}

	for _, lb := range loadBalancers {
		t.Run(lb.String(), func(t *testing.T) {
			cfg := types.ClusterConfig{
				Name:         "test-" + lb.String(),
				LoadBalancer: lb,
				Endpoints: []types.EndpointConfig{
					{Address: "127.0.0.1", Port: 8001, Weight: 10},
					{Address: "127.0.0.1", Port: 8002, Weight: 20},
				},
			}

			cluster, err := NewCluster(cfg)
			if err != nil {
				t.Fatalf("NewCluster failed for %s: %v", lb, err)
			}

			// Should be able to select endpoint
			ep, err := cluster.SelectEndpoint()
			if err != nil {
				t.Fatalf("SelectEndpoint failed for %s: %v", lb, err)
			}
			if ep == nil {
				t.Errorf("SelectEndpoint returned nil for %s", lb)
			}
		})
	}
}

func TestCluster_GetEndpoints(t *testing.T) {
	cfg := types.ClusterConfig{
		Name: "test-cluster",
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8001},
			{Address: "127.0.0.1", Port: 8002},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	endpoints := cluster.GetEndpoints()
	if len(endpoints) != 2 {
		t.Errorf("expected 2 endpoints, got %d", len(endpoints))
	}
}

func TestEndpoint_Addr(t *testing.T) {
	ep := &Endpoint{
		Address: "192.168.1.1",
		Port:    8080,
	}

	// First call should compute and cache
	addr1 := ep.Addr()
	if addr1 != "192.168.1.1:8080" {
		t.Errorf("expected 192.168.1.1:8080, got %s", addr1)
	}

	// Second call should return cached value
	addr2 := ep.Addr()
	if addr2 != addr1 {
		t.Error("Addr() should return cached value")
	}
}

func TestMaglevLB_Select(t *testing.T) {
	lb := NewMaglevLB()
	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.2:8080"},
		{Address: "10.0.0.3", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.3:8080"},
	}

	// Select should not return nil
	for i := 0; i < 100; i++ {
		ep := lb.Select(endpoints)
		if ep == nil {
			t.Fatalf("Select returned nil on iteration %d", i)
		}
	}

	// Should return nil for empty endpoints
	if ep := lb.Select(nil); ep != nil {
		t.Error("expected nil for empty endpoints")
	}
}

func TestMaglevLB_SelectWithKey_Consistency(t *testing.T) {
	lb := NewMaglevLB()
	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.2:8080"},
		{Address: "10.0.0.3", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.3:8080"},
	}

	// Same key should always select the same endpoint
	first := lb.SelectWithKey(endpoints, "user-123")
	for i := 0; i < 100; i++ {
		ep := lb.SelectWithKey(endpoints, "user-123")
		if ep != first {
			t.Fatalf("SelectWithKey inconsistent: iteration %d got %s, expected %s", i, ep.Addr(), first.Addr())
		}
	}

	// Different keys should distribute across endpoints
	seen := make(map[string]int)
	for i := 0; i < 1000; i++ {
		ep := lb.SelectWithKey(endpoints, "key-"+strconv.Itoa(i))
		seen[ep.Addr()]++
	}
	if len(seen) < 2 {
		t.Errorf("expected distribution across endpoints, got %d unique", len(seen))
	}
}

func TestMaglevLB_MinimalDisruption(t *testing.T) {
	lb := NewMaglevLB()
	endpoints3 := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.2:8080"},
		{Address: "10.0.0.3", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.3:8080"},
	}

	// Record selections with 3 endpoints
	keys := make([]string, 100)
	selections3 := make([]string, 100)
	for i := 0; i < 100; i++ {
		keys[i] = "session-" + strconv.Itoa(i)
		ep := lb.SelectWithKey(endpoints3, keys[i])
		selections3[i] = ep.Addr()
	}

	// Remove one endpoint (simulate failure)
	lb2 := NewMaglevLB()
	endpoints2 := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.3", Port: 8080, Weight: 1, healthy: 1, addrCache: "10.0.0.3:8080"},
	}

	// Count disruptions — keys that were going to remaining endpoints should mostly stay
	disruptions := 0
	for i := 0; i < 100; i++ {
		ep := lb2.SelectWithKey(endpoints2, keys[i])
		// If the key was going to a surviving endpoint and now goes somewhere else, that's a disruption
		if selections3[i] != "10.0.0.2:8080" && ep.Addr() != selections3[i] {
			disruptions++
		}
	}

	// Maglev guarantees minimal disruption — most surviving mappings should be preserved
	// Allow up to 25% disruption of surviving endpoint mappings as reasonable threshold
	survivingKeys := 0
	for _, s := range selections3 {
		if s != "10.0.0.2:8080" {
			survivingKeys++
		}
	}
	maxAllowed := survivingKeys / 4
	if maxAllowed < 5 {
		maxAllowed = 5
	}
	if disruptions > maxAllowed {
		t.Errorf("too many disruptions: %d/%d surviving keys disrupted (max allowed: %d)", disruptions, survivingKeys, maxAllowed)
	}
}

func TestZoneAwareLB_PrefersLocalZone(t *testing.T) {
	inner := NewRoundRobinLB()
	lb := NewZoneAwareLB(inner, "us-east-1a")

	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.2:8080"},
		{Address: "10.0.0.3", Port: 8080, Zone: "us-east-1b", healthy: 1, addrCache: "10.0.0.3:8080"},
		{Address: "10.0.0.4", Port: 8080, Zone: "us-west-2a", healthy: 1, addrCache: "10.0.0.4:8080"},
	}

	// With local endpoints available, should only select from local zone
	localZones := map[string]bool{"10.0.0.1:8080": true, "10.0.0.2:8080": true}
	for i := 0; i < 100; i++ {
		ep := lb.Select(endpoints)
		if ep == nil {
			t.Fatal("Select returned nil")
		}
		if !localZones[ep.Addr()] {
			t.Errorf("iteration %d: selected non-local endpoint %s", i, ep.Addr())
		}
	}
}

func TestZoneAwareLB_FallsBackWhenNoLocal(t *testing.T) {
	inner := NewRoundRobinLB()
	lb := NewZoneAwareLB(inner, "us-west-2a")

	// No endpoints in us-west-2a
	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1b", healthy: 1, addrCache: "10.0.0.2:8080"},
	}

	// Should fall back to all endpoints
	for i := 0; i < 10; i++ {
		ep := lb.Select(endpoints)
		if ep == nil {
			t.Fatal("Select returned nil")
		}
	}
}

func TestZoneAwareLB_NoZoneConfigured(t *testing.T) {
	inner := NewRoundRobinLB()
	lb := NewZoneAwareLB(inner, "")

	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1b", healthy: 1, addrCache: "10.0.0.2:8080"},
	}

	// Without local zone, should use all endpoints normally
	seen := make(map[string]bool)
	for i := 0; i < 20; i++ {
		ep := lb.Select(endpoints)
		if ep == nil {
			t.Fatal("Select returned nil")
		}
		seen[ep.Addr()] = true
	}
	if len(seen) < 2 {
		t.Error("expected round-robin across all endpoints")
	}
}

func TestZoneAwareLB_WithKeyedInner(t *testing.T) {
	inner := NewRingHashLB(100)
	lb := NewZoneAwareLB(inner, "us-east-1a")

	endpoints := []*Endpoint{
		{Address: "10.0.0.1", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.1:8080"},
		{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1a", healthy: 1, addrCache: "10.0.0.2:8080"},
		{Address: "10.0.0.3", Port: 8080, Zone: "us-east-1b", healthy: 1, addrCache: "10.0.0.3:8080"},
	}

	// Same key should consistently select same local endpoint
	first := lb.SelectWithKey(endpoints, "session-42")
	for i := 0; i < 50; i++ {
		ep := lb.SelectWithKey(endpoints, "session-42")
		if ep != first {
			t.Fatalf("inconsistent selection: got %s, expected %s", ep.Addr(), first.Addr())
		}
	}
	// Should be a local endpoint
	if first.Zone != "us-east-1a" {
		t.Errorf("expected local zone endpoint, got zone %s", first.Zone)
	}
}

func TestNewCluster_ZoneAware(t *testing.T) {
	cfg := types.ClusterConfig{
		Name:         "zone-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		LocalZone:    "us-east-1a",
		Endpoints: []types.EndpointConfig{
			{Address: "10.0.0.1", Port: 8080, Zone: "us-east-1a"},
			{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1b"},
		},
	}

	cl, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("NewCluster failed: %v", err)
	}

	// Should get endpoints (zone-aware routing is an implementation detail)
	ep, err := cl.SelectEndpoint()
	if err != nil {
		t.Fatalf("SelectEndpoint failed: %v", err)
	}
	if ep == nil {
		t.Fatal("expected non-nil endpoint")
	}
	// With zone-aware routing, should prefer local zone
	if ep.Zone != "us-east-1a" {
		t.Errorf("expected local zone endpoint, got zone %q", ep.Zone)
	}
}
