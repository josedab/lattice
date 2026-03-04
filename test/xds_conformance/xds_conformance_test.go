// Package xds_conformance provides conformance tests for Lattice's xDS implementation.
//
// These tests verify that the xDS client correctly handles resource types
// per the Envoy xDS transport protocol specification.
package xds_conformance

import (
	"sync"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/xds"
)

// testCallbacks captures xDS resource updates.
type testCallbacks struct {
	listeners []*xds.ListenerResource
	routes    []*xds.RouteResource
	clusters  []*xds.ClusterResource
	endpoints []*xds.EndpointResource
	secrets   []*xds.SecretResource
	errors    []error
}

func (tc *testCallbacks) OnListenerUpdate(l []*xds.ListenerResource) { tc.listeners = l }
func (tc *testCallbacks) OnRouteUpdate(r []*xds.RouteResource)       { tc.routes = r }
func (tc *testCallbacks) OnClusterUpdate(c []*xds.ClusterResource)   { tc.clusters = c }
func (tc *testCallbacks) OnEndpointUpdate(e []*xds.EndpointResource) { tc.endpoints = e }
func (tc *testCallbacks) OnSecretUpdate(s []*xds.SecretResource)     { tc.secrets = s }
func (tc *testCallbacks) OnError(err error)                          { tc.errors = append(tc.errors, err) }

// TestXDS_ClientCreation verifies that an xDS client can be created with valid config.
func TestXDS_ClientCreation(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "test-node",
		NodeCluster:      "test-cluster",
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_ClientDeltaMode verifies delta xDS can be enabled.
func TestXDS_ClientDeltaMode(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_ResourceCacheCreation verifies the resource cache initializes correctly.
func TestXDS_ResourceCacheCreation(t *testing.T) {
	cache := xds.NewResourceCache()
	if cache == nil {
		t.Fatal("expected non-nil cache")
	}
}

// TestXDS_ClientWithSubscriptions verifies initial resource subscriptions.
func TestXDS_ClientWithSubscriptions(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "sub-node",
		NodeCluster:      "sub-cluster",
		InitialListeners: []string{"listener-1"},
		InitialClusters:  []string{"cluster-1", "cluster-2"},
		InitialEndpoints: []string{"cluster-1"},
		ReconnectBackoff: 100 * time.Millisecond,
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_CallbackInterface verifies the callback interface contract.
func TestXDS_CallbackInterface(t *testing.T) {
	cb := &testCallbacks{}

	// Verify all callback methods can be called without panic
	cb.OnListenerUpdate([]*xds.ListenerResource{{Name: "test", Address: "0.0.0.0", Port: 8080}})
	cb.OnRouteUpdate([]*xds.RouteResource{{Name: "test-route"}})
	cb.OnClusterUpdate([]*xds.ClusterResource{{Name: "test-cluster"}})
	cb.OnEndpointUpdate([]*xds.EndpointResource{{Address: "127.0.0.1", Port: 8080}})
	cb.OnError(nil)

	if len(cb.listeners) != 1 || cb.listeners[0].Name != "test" {
		t.Error("listener callback not invoked correctly")
	}
	if len(cb.routes) != 1 || cb.routes[0].Name != "test-route" {
		t.Error("route callback not invoked correctly")
	}
	if len(cb.clusters) != 1 || cb.clusters[0].Name != "test-cluster" {
		t.Error("cluster callback not invoked correctly")
	}
	if len(cb.endpoints) != 1 || cb.endpoints[0].Address != "127.0.0.1" {
		t.Error("endpoint callback not invoked correctly")
	}
}

// --- Subscription Manager Tests ---

// TestXDS_SubscriptionLifecycle verifies subscribe/unsubscribe resource tracking.
func TestXDS_SubscriptionLifecycle(t *testing.T) {
	sm := xds.NewSubscriptionManager()

	// Subscribe to resources
	sm.Subscribe(xds.ClusterType, "cluster-a")
	sm.Subscribe(xds.ClusterType, "cluster-b")
	sm.Subscribe(xds.ListenerType, "listener-1")

	// Verify subscriptions
	clusters := sm.GetSubscriptions(xds.ClusterType)
	if len(clusters) != 2 {
		t.Fatalf("expected 2 cluster subscriptions, got %d", len(clusters))
	}

	listeners := sm.GetSubscriptions(xds.ListenerType)
	if len(listeners) != 1 {
		t.Fatalf("expected 1 listener subscription, got %d", len(listeners))
	}

	// Check individual subscriptions
	if !sm.IsSubscribed(xds.ClusterType, "cluster-a") {
		t.Error("expected cluster-a to be subscribed")
	}
	if sm.IsSubscribed(xds.ClusterType, "cluster-c") {
		t.Error("expected cluster-c to not be subscribed")
	}

	// Unsubscribe
	sm.Unsubscribe(xds.ClusterType, "cluster-a")
	if sm.IsSubscribed(xds.ClusterType, "cluster-a") {
		t.Error("expected cluster-a to be unsubscribed after removal")
	}
	clusters = sm.GetSubscriptions(xds.ClusterType)
	if len(clusters) != 1 {
		t.Errorf("expected 1 cluster subscription after unsubscribe, got %d", len(clusters))
	}
}

// TestXDS_ResourceVersionTracking verifies version tracking per resource.
func TestXDS_ResourceVersionTracking(t *testing.T) {
	sm := xds.NewSubscriptionManager()

	// Set versions
	sm.Subscribe(xds.ClusterType, "cluster-a")
	sm.Subscribe(xds.ClusterType, "cluster-b")
	sm.SetResourceVersion(xds.ClusterType, "cluster-a", "v1")
	sm.SetResourceVersion(xds.ClusterType, "cluster-b", "v2")

	// Verify individual versions
	if v := sm.GetResourceVersion(xds.ClusterType, "cluster-a"); v != "v1" {
		t.Errorf("expected version v1 for cluster-a, got %q", v)
	}
	if v := sm.GetResourceVersion(xds.ClusterType, "cluster-b"); v != "v2" {
		t.Errorf("expected version v2 for cluster-b, got %q", v)
	}

	// Verify unknown resource version returns empty
	if v := sm.GetResourceVersion(xds.ClusterType, "unknown"); v != "" {
		t.Errorf("expected empty version for unknown resource, got %q", v)
	}

	// Verify bulk version retrieval
	versions := sm.GetResourceVersions(xds.ClusterType)
	if len(versions) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(versions))
	}
	if versions["cluster-a"] != "v1" || versions["cluster-b"] != "v2" {
		t.Errorf("unexpected versions: %v", versions)
	}

	// Version update
	sm.SetResourceVersion(xds.ClusterType, "cluster-a", "v3")
	if v := sm.GetResourceVersion(xds.ClusterType, "cluster-a"); v != "v3" {
		t.Errorf("expected version v3 after update, got %q", v)
	}
}

// --- Delta xDS Tests ---

// TestXDS_DeltaSubscriptionBuild verifies delta subscription message construction.
func TestXDS_DeltaSubscriptionBuild(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Subscribe to resources
	client.Subscribe(xds.ClusterType, "cluster-a")
	client.Subscribe(xds.ClusterType, "cluster-b")

	// Build delta subscription
	delta := client.BuildDeltaSubscription(xds.ClusterType, []string{"cluster-old"})

	if delta.TypeURL != xds.ClusterType {
		t.Errorf("expected type %s, got %s", xds.ClusterType, delta.TypeURL)
	}
	if len(delta.SubscribedResources) != 2 {
		t.Errorf("expected 2 subscribed resources, got %d", len(delta.SubscribedResources))
	}
	if len(delta.UnsubscribedResources) != 1 || delta.UnsubscribedResources[0] != "cluster-old" {
		t.Errorf("expected unsubscribed [cluster-old], got %v", delta.UnsubscribedResources)
	}
}

// TestXDS_DeltaResponseAddResources verifies adding resources via delta response.
func TestXDS_DeltaResponseAddResources(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Process delta response with new cluster
	err = client.HandleDeltaResponse(&xds.DeltaResponse{
		TypeURL: xds.ClusterType,
		Resources: []xds.DeltaResource{
			{
				Name:     "new-cluster",
				Version:  "v1",
				Resource: &xds.ClusterResource{Name: "new-cluster", LBPolicy: "ROUND_ROBIN"},
			},
		},
		Nonce:         "nonce-1",
		SystemVersion: "system-v1",
	})
	if err != nil {
		t.Fatalf("HandleDeltaResponse error: %v", err)
	}

	// Verify cluster was added
	clusters := client.GetClusters()
	if len(clusters) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(clusters))
	}
	if clusters[0].Name != "new-cluster" {
		t.Errorf("expected cluster name 'new-cluster', got %q", clusters[0].Name)
	}

	// Verify callback was invoked
	if len(cb.clusters) != 1 {
		t.Errorf("expected callback with 1 cluster, got %d", len(cb.clusters))
	}

	// Verify nonce was stored
	nonce := client.GetNonce(xds.ClusterType)
	if nonce != "nonce-1" {
		t.Errorf("expected nonce 'nonce-1', got %q", nonce)
	}
}

// TestXDS_DeltaResponseRemoveResources verifies removing resources via delta response.
func TestXDS_DeltaResponseRemoveResources(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Add two clusters
	client.HandleDeltaResponse(&xds.DeltaResponse{
		TypeURL: xds.ClusterType,
		Resources: []xds.DeltaResource{
			{Name: "cluster-a", Version: "v1", Resource: &xds.ClusterResource{Name: "cluster-a"}},
			{Name: "cluster-b", Version: "v1", Resource: &xds.ClusterResource{Name: "cluster-b"}},
		},
		Nonce: "nonce-1",
	})

	if len(client.GetClusters()) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(client.GetClusters()))
	}

	// Remove one cluster
	err = client.HandleDeltaResponse(&xds.DeltaResponse{
		TypeURL:          xds.ClusterType,
		RemovedResources: []string{"cluster-a"},
		Nonce:            "nonce-2",
	})
	if err != nil {
		t.Fatalf("HandleDeltaResponse error: %v", err)
	}

	// Verify cluster was removed
	clusters := client.GetClusters()
	if len(clusters) != 1 {
		t.Fatalf("expected 1 cluster after removal, got %d", len(clusters))
	}
	if clusters[0].Name != "cluster-b" {
		t.Errorf("expected remaining cluster 'cluster-b', got %q", clusters[0].Name)
	}

	// Verify nonce was updated
	if nonce := client.GetNonce(xds.ClusterType); nonce != "nonce-2" {
		t.Errorf("expected nonce 'nonce-2', got %q", nonce)
	}
}

// TestXDS_DeltaResponseMultipleResourceTypes verifies delta responses across types.
func TestXDS_DeltaResponseMultipleResourceTypes(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Add a listener
	client.HandleDeltaResponse(&xds.DeltaResponse{
		TypeURL: xds.ListenerType,
		Resources: []xds.DeltaResource{
			{Name: "http-listener", Version: "v1", Resource: &xds.ListenerResource{Name: "http-listener", Address: "0.0.0.0", Port: 8080}},
		},
		Nonce: "listener-nonce-1",
	})

	// Add a route
	client.HandleDeltaResponse(&xds.DeltaResponse{
		TypeURL: xds.RouteType,
		Resources: []xds.DeltaResource{
			{Name: "default-route", Version: "v1", Resource: &xds.RouteResource{Name: "default-route"}},
		},
		Nonce: "route-nonce-1",
	})

	// Verify both types stored independently
	if len(client.GetListeners()) != 1 {
		t.Errorf("expected 1 listener, got %d", len(client.GetListeners()))
	}
	if len(client.GetRoutes()) != 1 {
		t.Errorf("expected 1 route, got %d", len(client.GetRoutes()))
	}

	// Verify nonces are per-type
	if nonce := client.GetNonce(xds.ListenerType); nonce != "listener-nonce-1" {
		t.Errorf("expected listener nonce, got %q", nonce)
	}
	if nonce := client.GetNonce(xds.RouteType); nonce != "route-nonce-1" {
		t.Errorf("expected route nonce, got %q", nonce)
	}

	// Verify callbacks were invoked for each type
	if len(cb.listeners) != 1 {
		t.Errorf("expected listener callback with 1 listener, got %d", len(cb.listeners))
	}
	if len(cb.routes) != 1 {
		t.Errorf("expected route callback with 1 route, got %d", len(cb.routes))
	}
}

// TestXDS_NonceTracking verifies that nonces are tracked per type URL for ACK/NACK.
func TestXDS_NonceTracking(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "nonce-node",
		NodeCluster:      "nonce-cluster",
	}, cb)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Initially no nonces
	if nonce := client.GetNonce(xds.ClusterType); nonce != "" {
		t.Errorf("expected empty nonce initially, got %q", nonce)
	}

	// Set nonce
	client.SetNonce(xds.ClusterType, "abc-123")
	if nonce := client.GetNonce(xds.ClusterType); nonce != "abc-123" {
		t.Errorf("expected nonce 'abc-123', got %q", nonce)
	}

	// Different type URL has different nonce
	client.SetNonce(xds.ListenerType, "def-456")
	if nonce := client.GetNonce(xds.ListenerType); nonce != "def-456" {
		t.Errorf("expected listener nonce 'def-456', got %q", nonce)
	}
	if nonce := client.GetNonce(xds.ClusterType); nonce != "abc-123" {
		t.Errorf("cluster nonce should be unchanged, got %q", nonce)
	}
}

// TestXDS_DuplicateSubscription verifies idempotent subscriptions.
func TestXDS_DuplicateSubscription(t *testing.T) {
	sm := xds.NewSubscriptionManager()

	sm.Subscribe(xds.ClusterType, "cluster-a")
	sm.Subscribe(xds.ClusterType, "cluster-a") // duplicate

	subs := sm.GetSubscriptions(xds.ClusterType)
	if len(subs) != 1 {
		t.Errorf("expected 1 subscription after duplicate, got %d", len(subs))
	}
}

// TestXDS_ConcurrentSubscriptions verifies thread safety of subscription operations.
func TestXDS_ConcurrentSubscriptions(t *testing.T) {
	sm := xds.NewSubscriptionManager()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := "cluster-" + string(rune('a'+i%26))
			sm.Subscribe(xds.ClusterType, name)
			sm.IsSubscribed(xds.ClusterType, name)
			sm.GetSubscriptions(xds.ClusterType)
			sm.SetResourceVersion(xds.ClusterType, name, "v1")
			sm.GetResourceVersion(xds.ClusterType, name)
		}(i)
	}
	wg.Wait()

	// Should not panic — concurrent access is safe
	subs := sm.GetSubscriptions(xds.ClusterType)
	if len(subs) == 0 {
		t.Error("expected some subscriptions after concurrent access")
	}
}

// TestXDS_ResourceConversion verifies xDS resources convert to types correctly.
func TestXDS_ResourceConversion(t *testing.T) {
	// Test ListenerResource conversion
	listener := &xds.ListenerResource{
		Name:    "http-listener",
		Address: "0.0.0.0",
		Port:    8080,
	}
	lc := listener.ToListenerConfig()
	if lc.Name != "http-listener" {
		t.Errorf("expected listener name 'http-listener', got %q", lc.Name)
	}

	// Test ClusterResource conversion
	cluster := &xds.ClusterResource{
		Name:     "backend",
		LBPolicy: "ROUND_ROBIN",
		Type:     "STATIC",
	}
	cc := cluster.ToClusterConfig()
	if cc.Name != "backend" {
		t.Errorf("expected cluster name 'backend', got %q", cc.Name)
	}
}
