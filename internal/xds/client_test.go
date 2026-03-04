package xds

import (
	"context"
	"crypto/tls"
	"testing"
	"time"
)

func TestNewResourceCache(t *testing.T) {
	cache := NewResourceCache()

	if cache == nil {
		t.Fatal("expected non-nil cache")
	}
	if cache.listeners == nil {
		t.Error("expected initialized listeners map")
	}
	if cache.routes == nil {
		t.Error("expected initialized routes map")
	}
	if cache.clusters == nil {
		t.Error("expected initialized clusters map")
	}
	if cache.endpoints == nil {
		t.Error("expected initialized endpoints map")
	}
	if cache.versions == nil {
		t.Error("expected initialized versions map")
	}
}

func TestNewClient(t *testing.T) {
	cfg := &Config{
		ControlPlaneAddr:    "localhost:15010",
		NodeID:              "test-node",
		NodeCluster:         "test-cluster",
		ReconnectBackoff:    time.Second,
		MaxReconnectBackoff: 30 * time.Second,
	}

	callbacks := &testCallbacks{}
	client, err := NewClient(cfg, callbacks)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	if client.config != cfg {
		t.Error("expected config to be set")
	}
	if client.callbacks != callbacks {
		t.Error("expected callbacks to be set")
	}
	if client.resources == nil {
		t.Error("expected non-nil resource cache")
	}
}

func TestClient_GetListeners(t *testing.T) {
	client := createTestClient(t)

	// Initially empty
	listeners := client.GetListeners()
	if len(listeners) != 0 {
		t.Errorf("expected 0 listeners, got %d", len(listeners))
	}

	// Add some listeners to the cache
	client.resources.mu.Lock()
	client.resources.listeners["listener-1"] = &ListenerResource{
		Name:    "listener-1",
		Address: "0.0.0.0",
		Port:    8080,
	}
	client.resources.listeners["listener-2"] = &ListenerResource{
		Name:    "listener-2",
		Address: "0.0.0.0",
		Port:    8443,
	}
	client.resources.mu.Unlock()

	listeners = client.GetListeners()
	if len(listeners) != 2 {
		t.Errorf("expected 2 listeners, got %d", len(listeners))
	}
}

func TestClient_GetRoutes(t *testing.T) {
	client := createTestClient(t)

	// Initially empty
	routes := client.GetRoutes()
	if len(routes) != 0 {
		t.Errorf("expected 0 routes, got %d", len(routes))
	}

	// Add routes to the cache
	client.resources.mu.Lock()
	client.resources.routes["route-1"] = &RouteResource{
		Name: "route-1",
		VirtualHosts: []VirtualHostResource{
			{Name: "vh-1", Domains: []string{"example.com"}},
		},
	}
	client.resources.mu.Unlock()

	routes = client.GetRoutes()
	if len(routes) != 1 {
		t.Errorf("expected 1 route, got %d", len(routes))
	}
}

func TestClient_GetClusters(t *testing.T) {
	client := createTestClient(t)

	// Initially empty
	clusters := client.GetClusters()
	if len(clusters) != 0 {
		t.Errorf("expected 0 clusters, got %d", len(clusters))
	}

	// Add clusters to the cache
	client.resources.mu.Lock()
	client.resources.clusters["cluster-1"] = &ClusterResource{
		Name:     "cluster-1",
		Type:     "STATIC",
		LBPolicy: "ROUND_ROBIN",
	}
	client.resources.mu.Unlock()

	clusters = client.GetClusters()
	if len(clusters) != 1 {
		t.Errorf("expected 1 cluster, got %d", len(clusters))
	}
}

func TestClient_GetEndpoints(t *testing.T) {
	client := createTestClient(t)

	// Initially empty
	endpoints := client.GetEndpoints()
	if len(endpoints) != 0 {
		t.Errorf("expected 0 endpoints, got %d", len(endpoints))
	}

	// Add endpoints to the cache
	client.resources.mu.Lock()
	client.resources.endpoints["cluster-1"] = &LoadAssignmentResource{
		ClusterName: "cluster-1",
		Endpoints: []LocalityEndpointsResource{
			{
				Locality: LocalityResource{Region: "us-west-1"},
				Endpoints: []EndpointResource{
					{Address: "10.0.0.1", Port: 8080},
				},
			},
		},
	}
	client.resources.mu.Unlock()

	endpoints = client.GetEndpoints()
	if len(endpoints) != 1 {
		t.Errorf("expected 1 endpoint assignment, got %d", len(endpoints))
	}
}

func TestListenerResource_ToListenerConfig(t *testing.T) {
	lr := &ListenerResource{
		Name:    "test-listener",
		Address: "0.0.0.0",
		Port:    8080,
		FilterChains: []FilterChainResource{
			{
				Name:    "default",
				Filters: []string{"envoy.filters.network.http_connection_manager"},
			},
		},
	}

	cfg := lr.ToListenerConfig()

	if cfg.Name != "test-listener" {
		t.Errorf("expected name test-listener, got %s", cfg.Name)
	}
	if cfg.Address != "0.0.0.0" {
		t.Errorf("expected address 0.0.0.0, got %s", cfg.Address)
	}
	if cfg.Port != 8080 {
		t.Errorf("expected port 8080, got %d", cfg.Port)
	}
}

func TestRouteResource_ToVirtualHosts(t *testing.T) {
	rr := &RouteResource{
		Name: "test-route",
		VirtualHosts: []VirtualHostResource{
			{
				Name:    "vh-1",
				Domains: []string{"example.com", "*.example.com"},
				Routes: []RouteConfigResource{
					{
						Match: RouteMatchResource{
							PathPrefix: "/api",
							Headers:    map[string]string{"x-version": "v1"},
						},
						Action: RouteActionResource{
							Cluster: "backend",
							Timeout: 30 * time.Second,
						},
					},
					{
						Match: RouteMatchResource{
							PathExact: "/health",
						},
						Action: RouteActionResource{
							WeightedClusters: []WeightedClusterResource{
								{Name: "backend-v1", Weight: 80},
								{Name: "backend-v2", Weight: 20},
							},
						},
					},
				},
			},
		},
	}

	vhs := rr.ToVirtualHosts()

	if len(vhs) != 1 {
		t.Fatalf("expected 1 virtual host, got %d", len(vhs))
	}

	vh := vhs[0]
	if vh.Name != "vh-1" {
		t.Errorf("expected name vh-1, got %s", vh.Name)
	}
	if len(vh.Domains) != 2 {
		t.Errorf("expected 2 domains, got %d", len(vh.Domains))
	}
	if len(vh.Routes) != 2 {
		t.Errorf("expected 2 routes, got %d", len(vh.Routes))
	}

	// Check first route
	r1 := vh.Routes[0]
	if r1.Match.PathPrefix != "/api" {
		t.Errorf("expected path prefix /api, got %s", r1.Match.PathPrefix)
	}
	if r1.Action.Cluster != "backend" {
		t.Errorf("expected cluster backend, got %s", r1.Action.Cluster)
	}
	if r1.Action.Timeout != 30*time.Second {
		t.Errorf("expected timeout 30s, got %v", r1.Action.Timeout)
	}

	// Check second route with weighted clusters
	r2 := vh.Routes[1]
	if r2.Match.PathExact != "/health" {
		t.Errorf("expected path exact /health, got %s", r2.Match.PathExact)
	}
	if len(r2.Action.WeightedClusters) != 2 {
		t.Errorf("expected 2 weighted clusters, got %d", len(r2.Action.WeightedClusters))
	}
}

func TestClusterResource_ToClusterConfig(t *testing.T) {
	tests := []struct {
		name     string
		resource *ClusterResource
		check    func(*testing.T, interface{})
	}{
		{
			name: "static cluster with all fields",
			resource: &ClusterResource{
				Name:           "backend",
				Type:           "STATIC",
				LBPolicy:       "ROUND_ROBIN",
				ConnectTimeout: 5 * time.Second,
				CircuitBreakers: &CircuitBreakersResource{
					MaxConnections:     100,
					MaxPendingRequests: 50,
					MaxRequests:        1000,
					MaxRetries:         3,
				},
				HealthChecks: []HealthCheckResource{
					{
						Timeout:            5 * time.Second,
						Interval:           10 * time.Second,
						UnhealthyThreshold: 3,
						HealthyThreshold:   2,
						HTTPPath:           "/health",
					},
				},
				LoadAssignment: &LoadAssignmentResource{
					ClusterName: "backend",
					Endpoints: []LocalityEndpointsResource{
						{
							Endpoints: []EndpointResource{
								{Address: "10.0.0.1", Port: 8080, LoadBalancingWeight: 100},
								{Address: "10.0.0.2", Port: 8080, LoadBalancingWeight: 100},
							},
						},
					},
				},
			},
			check: func(t *testing.T, c interface{}) {
				// Verify basic conversion works
			},
		},
		{
			name: "dns cluster",
			resource: &ClusterResource{
				Name:     "dns-backend",
				Type:     "STRICT_DNS",
				LBPolicy: "LEAST_REQUEST",
			},
		},
		{
			name: "eds cluster",
			resource: &ClusterResource{
				Name:     "eds-backend",
				Type:     "EDS",
				LBPolicy: "RANDOM",
			},
		},
		{
			name: "cluster with grpc health check",
			resource: &ClusterResource{
				Name: "grpc-backend",
				HealthChecks: []HealthCheckResource{
					{
						GRPCServiceName: "grpc.health.v1.Health",
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.resource.ToClusterConfig()

			if cfg.Name != tt.resource.Name {
				t.Errorf("expected name %s, got %s", tt.resource.Name, cfg.Name)
			}

			if tt.check != nil {
				tt.check(t, cfg)
			}
		})
	}
}

func TestClient_Stop(t *testing.T) {
	client := createTestClient(t)

	// Stop should not error when not started
	err := client.Stop()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestResourceTypeConstants(t *testing.T) {
	// Verify type URLs are correct Envoy v3 format
	expectedTypes := map[string]string{
		"listener": ListenerType,
		"route":    RouteType,
		"cluster":  ClusterType,
		"endpoint": EndpointType,
		"secret":   SecretType,
	}

	for name, typeURL := range expectedTypes {
		if typeURL == "" {
			t.Errorf("expected non-empty type URL for %s", name)
		}
		if len(typeURL) < 20 {
			t.Errorf("type URL for %s seems too short: %s", name, typeURL)
		}
	}
}

func TestConfig_TLSConfig(t *testing.T) {
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		TLSConfig: &tls.Config{
			InsecureSkipVerify: true,
		},
	}

	client, err := NewClient(cfg, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if client.config.TLSConfig == nil {
		t.Error("expected TLS config to be set")
	}
}

func TestClient_Subscribe(t *testing.T) {
	client := createTestClient(t)

	// Subscribe is a no-op in current implementation
	err := client.subscribe(ListenerType, []string{"listener-1"})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestClient_ConnectWithTLS(t *testing.T) {
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		TLSConfig: &tls.Config{
			InsecureSkipVerify: true,
		},
	}

	client, err := NewClient(cfg, nil)
	if err != nil {
		t.Fatalf("unexpected error creating client: %v", err)
	}

	// Connection will fail but we're testing the TLS path
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Expect error since there's no server
	err = client.Connect(ctx)
	// We expect an error since there's no server, but the TLS config path should be exercised
	_ = err
}

func TestClient_ConnectWithoutTLS(t *testing.T) {
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		// No TLS config - should use insecure
	}

	client, err := NewClient(cfg, nil)
	if err != nil {
		t.Fatalf("unexpected error creating client: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Expect error since there's no server, but insecure path should be exercised
	_ = client.Connect(ctx)
}

// testCallbacks implements Callbacks for testing
type testCallbacks struct {
	listeners []*ListenerResource
	routes    []*RouteResource
	clusters  []*ClusterResource
	endpoints []*EndpointResource
	secrets   []*SecretResource
	errors    []error
}

func (c *testCallbacks) OnListenerUpdate(listeners []*ListenerResource) {
	c.listeners = listeners
}

func (c *testCallbacks) OnRouteUpdate(routes []*RouteResource) {
	c.routes = routes
}

func (c *testCallbacks) OnClusterUpdate(clusters []*ClusterResource) {
	c.clusters = clusters
}

func (c *testCallbacks) OnEndpointUpdate(endpoints []*EndpointResource) {
	c.endpoints = endpoints
}

func (c *testCallbacks) OnSecretUpdate(secrets []*SecretResource) {
	c.secrets = secrets
}

func (c *testCallbacks) OnError(err error) {
	c.errors = append(c.errors, err)
}

func createTestClient(t *testing.T) *Client {
	t.Helper()

	cfg := &Config{
		ControlPlaneAddr:    "localhost:15010",
		NodeID:              "test-node",
		NodeCluster:         "test-cluster",
		ReconnectBackoff:    time.Second,
		MaxReconnectBackoff: 30 * time.Second,
	}

	client, err := NewClient(cfg, &testCallbacks{})
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}

	return client
}

// Tests for incremental xDS support

func TestSubscriptionManager_Subscribe(t *testing.T) {
	m := NewSubscriptionManager()

	// Subscribe to a resource
	m.Subscribe(ClusterType, "cluster-1")
	m.Subscribe(ClusterType, "cluster-2")
	m.Subscribe(ListenerType, "listener-1")

	// Check subscriptions
	clusterSubs := m.GetSubscriptions(ClusterType)
	if len(clusterSubs) != 2 {
		t.Errorf("expected 2 cluster subscriptions, got %d", len(clusterSubs))
	}

	listenerSubs := m.GetSubscriptions(ListenerType)
	if len(listenerSubs) != 1 {
		t.Errorf("expected 1 listener subscription, got %d", len(listenerSubs))
	}

	// Check IsSubscribed
	if !m.IsSubscribed(ClusterType, "cluster-1") {
		t.Error("expected cluster-1 to be subscribed")
	}
	if m.IsSubscribed(ClusterType, "cluster-3") {
		t.Error("expected cluster-3 to not be subscribed")
	}
}

func TestSubscriptionManager_Unsubscribe(t *testing.T) {
	m := NewSubscriptionManager()

	// Subscribe and then unsubscribe
	m.Subscribe(ClusterType, "cluster-1")
	m.Subscribe(ClusterType, "cluster-2")
	m.SetResourceVersion(ClusterType, "cluster-1", "v1")

	m.Unsubscribe(ClusterType, "cluster-1")

	// Check subscription is removed
	if m.IsSubscribed(ClusterType, "cluster-1") {
		t.Error("expected cluster-1 to be unsubscribed")
	}
	if !m.IsSubscribed(ClusterType, "cluster-2") {
		t.Error("expected cluster-2 to still be subscribed")
	}

	// Check version is cleared
	if v := m.GetResourceVersion(ClusterType, "cluster-1"); v != "" {
		t.Errorf("expected version to be cleared, got %q", v)
	}
}

func TestSubscriptionManager_ResourceVersions(t *testing.T) {
	m := NewSubscriptionManager()

	// Set versions
	m.SetResourceVersion(ClusterType, "cluster-1", "v1")
	m.SetResourceVersion(ClusterType, "cluster-2", "v2")
	m.SetResourceVersion(ListenerType, "listener-1", "v3")

	// Get individual version
	if v := m.GetResourceVersion(ClusterType, "cluster-1"); v != "v1" {
		t.Errorf("expected version v1, got %q", v)
	}

	// Get all versions for a type
	versions := m.GetResourceVersions(ClusterType)
	if len(versions) != 2 {
		t.Errorf("expected 2 cluster versions, got %d", len(versions))
	}
	if versions["cluster-1"] != "v1" || versions["cluster-2"] != "v2" {
		t.Error("version mismatch")
	}

	// Non-existent type
	if versions := m.GetResourceVersions(RouteType); versions != nil {
		t.Error("expected nil for non-existent type")
	}
}

func TestClient_DeltaEnabled(t *testing.T) {
	// Test with delta disabled
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		DeltaEnabled:     false,
	}
	client, _ := NewClient(cfg, nil)
	if client.IsDeltaEnabled() {
		t.Error("expected delta to be disabled")
	}

	// Test with delta enabled
	cfg.DeltaEnabled = true
	client, _ = NewClient(cfg, nil)
	if !client.IsDeltaEnabled() {
		t.Error("expected delta to be enabled")
	}
}

func TestClient_BuildDeltaSubscription(t *testing.T) {
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		DeltaEnabled:     true,
	}
	client, _ := NewClient(cfg, nil)

	// Subscribe to resources
	client.Subscribe(ClusterType, "cluster-1")
	client.Subscribe(ClusterType, "cluster-2")
	client.subscriptions.SetResourceVersion(ClusterType, "cluster-1", "v1")

	// Build delta subscription
	delta := client.BuildDeltaSubscription(ClusterType, []string{"old-cluster"})

	if delta.TypeURL != ClusterType {
		t.Errorf("expected type URL %s, got %s", ClusterType, delta.TypeURL)
	}
	if len(delta.SubscribedResources) != 2 {
		t.Errorf("expected 2 subscribed resources, got %d", len(delta.SubscribedResources))
	}
	if len(delta.UnsubscribedResources) != 1 {
		t.Errorf("expected 1 unsubscribed resource, got %d", len(delta.UnsubscribedResources))
	}
	if delta.InitialResourceVersions["cluster-1"] != "v1" {
		t.Error("expected version v1 for cluster-1")
	}
}

func TestClient_HandleDeltaResponse(t *testing.T) {
	callbacks := &testCallbacks{}
	cfg := &Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		DeltaEnabled:     true,
	}
	client, _ := NewClient(cfg, callbacks)

	// Add initial cluster
	client.resources.clusters["cluster-1"] = &ClusterResource{
		Name:     "cluster-1",
		Type:     "STATIC",
		LBPolicy: "ROUND_ROBIN",
	}

	// Handle delta response with updates and removals
	resp := &DeltaResponse{
		TypeURL: ClusterType,
		Resources: []DeltaResource{
			{
				Name:     "cluster-2",
				Version:  "v2",
				Resource: &ClusterResource{Name: "cluster-2", Type: "EDS"},
			},
		},
		RemovedResources: []string{"cluster-1"},
		Nonce:            "nonce-1",
		SystemVersion:    "sys-v1",
	}

	err := client.HandleDeltaResponse(resp)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	// Verify cluster-1 was removed
	if _, ok := client.resources.clusters["cluster-1"]; ok {
		t.Error("expected cluster-1 to be removed")
	}

	// Verify cluster-2 was added
	if _, ok := client.resources.clusters["cluster-2"]; !ok {
		t.Error("expected cluster-2 to be added")
	}

	// Verify nonce was stored
	if nonce := client.GetNonce(ClusterType); nonce != "nonce-1" {
		t.Errorf("expected nonce nonce-1, got %s", nonce)
	}

	// Verify callback was triggered
	if len(callbacks.clusters) != 1 {
		t.Errorf("expected 1 cluster in callback, got %d", len(callbacks.clusters))
	}
}

func TestClient_NoncesAndVersions(t *testing.T) {
	client := createTestClient(t)

	// Test nonce management
	client.SetNonce(ClusterType, "nonce-1")
	if n := client.GetNonce(ClusterType); n != "nonce-1" {
		t.Errorf("expected nonce nonce-1, got %s", n)
	}

	// Test version management
	client.SetVersion(ClusterType, "v1")
	if v := client.GetVersion(ClusterType); v != "v1" {
		t.Errorf("expected version v1, got %s", v)
	}
}

func TestClient_SDS_SecretResource(t *testing.T) {
	callbacks := &testCallbacks{}
	client, err := NewClient(&Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
		InitialSecrets:   []string{"server-cert", "client-cert"},
	}, callbacks)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	// Initially no secrets
	secrets := client.GetSecrets()
	if len(secrets) != 0 {
		t.Errorf("expected 0 secrets, got %d", len(secrets))
	}

	// Add a secret
	client.UpdateSecret(&SecretResource{
		Name:             "server-cert",
		CertificateChain: "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----",
		PrivateKey:       "-----BEGIN PRIVATE KEY-----\ntest\n-----END PRIVATE KEY-----",
	})

	// Should be cached
	secrets = client.GetSecrets()
	if len(secrets) != 1 {
		t.Fatalf("expected 1 secret, got %d", len(secrets))
	}
	if secrets[0].Name != "server-cert" {
		t.Errorf("expected server-cert, got %s", secrets[0].Name)
	}

	// GetSecret by name
	s := client.GetSecret("server-cert")
	if s == nil {
		t.Fatal("expected non-nil secret")
	}
	if s.CertificateChain == "" {
		t.Error("expected certificate chain")
	}

	// Non-existent secret
	if client.GetSecret("nonexistent") != nil {
		t.Error("expected nil for nonexistent secret")
	}

	// Callback should have been called
	if len(callbacks.secrets) != 1 {
		t.Errorf("expected 1 callback secret, got %d", len(callbacks.secrets))
	}
}

func TestClient_SDS_SubscribeSecret(t *testing.T) {
	client := createTestClient(t)

	client.SubscribeSecret("dynamic-cert")

	if !client.subscriptions.IsSubscribed(SecretType, "dynamic-cert") {
		t.Error("expected dynamic-cert to be subscribed")
	}
}

func TestClient_SDS_UpdateMultipleSecrets(t *testing.T) {
	callbacks := &testCallbacks{}
	client, _ := NewClient(&Config{
		ControlPlaneAddr: "localhost:15010",
		NodeID:           "test-node",
	}, callbacks)

	// Add multiple secrets
	client.UpdateSecret(&SecretResource{
		Name:             "cert-a",
		CertificateChain: "chain-a",
		PrivateKey:       "key-a",
	})
	client.UpdateSecret(&SecretResource{
		Name:      "trusted-ca",
		TrustedCA: "-----BEGIN CERTIFICATE-----\nca\n-----END CERTIFICATE-----",
	})

	secrets := client.GetSecrets()
	if len(secrets) != 2 {
		t.Errorf("expected 2 secrets, got %d", len(secrets))
	}

	// Verify CA-only secret
	ca := client.GetSecret("trusted-ca")
	if ca == nil {
		t.Fatal("expected trusted-ca secret")
	}
	if ca.TrustedCA == "" {
		t.Error("expected trusted CA content")
	}
	if ca.CertificateChain != "" {
		t.Error("expected no cert chain for CA-only secret")
	}
}
