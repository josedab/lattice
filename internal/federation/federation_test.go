package federation

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestNewFederationManager(t *testing.T) {
	t.Run("with default config", func(t *testing.T) {
		manager := NewFederationManager(nil)
		if manager == nil {
			t.Fatal("expected manager to be created")
		}
		if manager.localCluster != "local" {
			t.Errorf("expected local cluster 'local', got %s", manager.localCluster)
		}
	})

	t.Run("with custom config", func(t *testing.T) {
		config := &FederationConfig{
			LocalClusterName: "us-east-1",
			LocalRegion:      "us-east",
			LocalZone:        "us-east-1a",
		}
		manager := NewFederationManager(config)
		if manager.localCluster != "us-east-1" {
			t.Errorf("expected cluster 'us-east-1', got %s", manager.localCluster)
		}
	})
}

func TestDefaultFederationConfig(t *testing.T) {
	config := DefaultFederationConfig()
	if config.LocalClusterName != "local" {
		t.Errorf("expected LocalClusterName 'local', got %s", config.LocalClusterName)
	}
	if config.HeartbeatInterval != 10*time.Second {
		t.Errorf("expected HeartbeatInterval 10s, got %v", config.HeartbeatInterval)
	}
	if config.SyncInterval != 30*time.Second {
		t.Errorf("expected SyncInterval 30s, got %v", config.SyncInterval)
	}
	if !config.EnableLocalityAware {
		t.Error("expected EnableLocalityAware to be true")
	}
}

func TestAddCluster(t *testing.T) {
	manager := NewFederationManager(nil)

	t.Run("add valid cluster", func(t *testing.T) {
		err := manager.AddCluster(&ClusterConfig{
			Name:               "cluster-1",
			Region:             "us-west",
			Zone:               "us-west-1a",
			FederationEndpoint: "127.0.0.1:9999",
		})
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("add cluster without name", func(t *testing.T) {
		err := manager.AddCluster(&ClusterConfig{})
		if err == nil {
			t.Fatal("expected error for missing name")
		}
	})

	t.Run("add duplicate cluster", func(t *testing.T) {
		err := manager.AddCluster(&ClusterConfig{
			Name:               "cluster-1",
			FederationEndpoint: "127.0.0.1:9998",
		})
		if err == nil {
			t.Fatal("expected error for duplicate cluster")
		}
	})
}

func TestRemoveCluster(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.AddCluster(&ClusterConfig{
		Name:               "cluster-1",
		FederationEndpoint: "127.0.0.1:9999",
	})

	t.Run("remove existing cluster", func(t *testing.T) {
		err := manager.RemoveCluster("cluster-1")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("remove non-existent cluster", func(t *testing.T) {
		err := manager.RemoveCluster("non-existent")
		if err != ErrClusterNotFound {
			t.Fatalf("expected ErrClusterNotFound, got %v", err)
		}
	})
}

func TestGetCluster(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.AddCluster(&ClusterConfig{
		Name:               "cluster-1",
		Region:             "us-west",
		Zone:               "us-west-1a",
		FederationEndpoint: "127.0.0.1:9999",
	})

	t.Run("get existing cluster", func(t *testing.T) {
		cluster, err := manager.GetCluster("cluster-1")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if cluster.config.Name != "cluster-1" {
			t.Errorf("expected cluster name 'cluster-1', got %s", cluster.config.Name)
		}
	})

	t.Run("get non-existent cluster", func(t *testing.T) {
		_, err := manager.GetCluster("non-existent")
		if err != ErrClusterNotFound {
			t.Fatalf("expected ErrClusterNotFound, got %v", err)
		}
	})
}

func TestListClusters(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.AddCluster(&ClusterConfig{Name: "cluster-1", FederationEndpoint: "127.0.0.1:9999"})
	manager.AddCluster(&ClusterConfig{Name: "cluster-2", FederationEndpoint: "127.0.0.1:9998"})

	clusters := manager.ListClusters()
	if len(clusters) != 2 {
		t.Errorf("expected 2 clusters, got %d", len(clusters))
	}
}

func TestExportService(t *testing.T) {
	manager := NewFederationManager(nil)

	t.Run("export valid service", func(t *testing.T) {
		err := manager.ExportService(&ExportedService{
			Name:      "my-service",
			Namespace: "default",
			Ports: []ServicePort{
				{Name: "http", Port: 8080, Protocol: "TCP"},
			},
		})
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("export service without name", func(t *testing.T) {
		err := manager.ExportService(&ExportedService{
			Namespace: "default",
		})
		if err == nil {
			t.Fatal("expected error for missing name")
		}
	})

	t.Run("export service without namespace", func(t *testing.T) {
		err := manager.ExportService(&ExportedService{
			Name: "my-service",
		})
		if err == nil {
			t.Fatal("expected error for missing namespace")
		}
	})
}

func TestUnexportService(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.ExportService(&ExportedService{
		Name:      "my-service",
		Namespace: "default",
	})

	t.Run("unexport existing service", func(t *testing.T) {
		err := manager.UnexportService("default", "my-service")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("unexport non-existent service", func(t *testing.T) {
		err := manager.UnexportService("default", "non-existent")
		if err != ErrServiceNotExported {
			t.Fatalf("expected ErrServiceNotExported, got %v", err)
		}
	})
}

func TestGetExportedServices(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.ExportService(&ExportedService{Name: "svc-1", Namespace: "default"})
	manager.ExportService(&ExportedService{Name: "svc-2", Namespace: "default"})

	services := manager.GetExportedServices()
	if len(services) != 2 {
		t.Errorf("expected 2 services, got %d", len(services))
	}
}

func TestResolveService(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName:    "local",
		LocalRegion:         "us-west",
		LocalZone:           "us-west-1a",
		EnableLocalityAware: true,
	})

	// Export service with endpoints
	manager.ExportService(&ExportedService{
		Name:      "my-service",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 8080, Zone: "us-west-1a", Region: "us-west", Healthy: true},
			{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1a", Region: "us-east", Healthy: true},
		},
	})

	t.Run("resolve existing service", func(t *testing.T) {
		endpoints, err := manager.ResolveService("default", "my-service")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if len(endpoints) != 2 {
			t.Errorf("expected 2 endpoints, got %d", len(endpoints))
		}
		// With locality-aware sorting, local zone should be first
		if endpoints[0].Zone != "us-west-1a" {
			t.Errorf("expected local zone first, got %s", endpoints[0].Zone)
		}
	})

	t.Run("resolve non-existent service", func(t *testing.T) {
		_, err := manager.ResolveService("default", "non-existent")
		if err != ErrServiceNotExported {
			t.Fatalf("expected ErrServiceNotExported, got %v", err)
		}
	})
}

func TestSelectEndpoint(t *testing.T) {
	config := &FederationConfig{
		LocalClusterName:   "local",
		LocalRegion:        "us-west",
		LocalZone:          "us-west-1a",
		PreferLocalCluster: true,
	}
	manager := NewFederationManager(config)

	manager.ExportService(&ExportedService{
		Name:      "my-service",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 8080, Zone: "us-west-1a", Region: "us-west", Healthy: true},
			{Address: "10.0.0.2", Port: 8080, Zone: "us-east-1a", Region: "us-east", Healthy: true},
		},
	})

	t.Run("select with local preference", func(t *testing.T) {
		endpoint, err := manager.SelectEndpoint("default", "my-service")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if endpoint.Zone != "us-west-1a" {
			t.Errorf("expected local zone endpoint, got zone %s", endpoint.Zone)
		}
	})
}

func TestSelectEndpointNoHealthy(t *testing.T) {
	manager := NewFederationManager(nil)
	manager.ExportService(&ExportedService{
		Name:      "my-service",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 8080, Healthy: false},
			{Address: "10.0.0.2", Port: 8080, Healthy: false},
		},
	})

	_, err := manager.SelectEndpoint("default", "my-service")
	if err == nil {
		t.Fatal("expected error for no healthy endpoints")
	}
}

func TestClusterStatus(t *testing.T) {
	tests := []struct {
		status ClusterStatus
		want   string
	}{
		{ClusterStatusUnknown, "unknown"},
		{ClusterStatusHealthy, "healthy"},
		{ClusterStatusDegraded, "degraded"},
		{ClusterStatusUnhealthy, "unhealthy"},
		{ClusterStatusDisconnected, "disconnected"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.status.String(); got != tt.want {
				t.Errorf("ClusterStatus.String() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestClusterInfo(t *testing.T) {
	cluster := &Cluster{
		config: &ClusterConfig{
			Name:     "test-cluster",
			Region:   "us-west",
			Zone:     "us-west-1a",
			Priority: 1,
			Weight:   100,
			Labels:   map[string]string{"env": "prod"},
		},
	}
	cluster.status.Store(int32(ClusterStatusHealthy))
	cluster.latency.Store(int64(5 * time.Millisecond))
	cluster.lastSeen.Store(time.Now().UnixNano())

	info := cluster.Info()
	if info["name"] != "test-cluster" {
		t.Errorf("expected name 'test-cluster', got %v", info["name"])
	}
	if info["status"] != "healthy" {
		t.Errorf("expected status 'healthy', got %v", info["status"])
	}
}

func TestFederationRouter(t *testing.T) {
	config := &FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	}
	manager := NewFederationManager(config)
	router := NewFederationRouter(manager)

	manager.ExportService(&ExportedService{
		Name:      "my-service",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 8080, Zone: "us-west-1a", Region: "us-west", Healthy: true},
		},
	})

	t.Run("route to existing service", func(t *testing.T) {
		endpoint, err := router.Route("default", "my-service")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if endpoint.Address != "10.0.0.1" {
			t.Errorf("expected address '10.0.0.1', got %s", endpoint.Address)
		}
	})

	t.Run("route to non-existent service", func(t *testing.T) {
		_, err := router.Route("default", "non-existent")
		if err == nil {
			t.Fatal("expected error for non-existent service")
		}
	})

	t.Run("router stats", func(t *testing.T) {
		stats := router.GetStats()
		if _, ok := stats["local_requests"]; !ok {
			t.Error("expected local_requests in stats")
		}
	})
}

func TestGetStats(t *testing.T) {
	manager := NewFederationManager(nil)
	stats := manager.GetStats()

	expectedKeys := []string{
		"clusters_connected",
		"clusters_disconnected",
		"services_exported",
		"services_imported",
		"cross_cluster_requests",
		"cross_cluster_errors",
	}

	for _, key := range expectedKeys {
		if _, ok := stats[key]; !ok {
			t.Errorf("expected key %s in stats", key)
		}
	}
}

func TestEvents(t *testing.T) {
	manager := NewFederationManager(nil)
	events := manager.Events()
	if events == nil {
		t.Fatal("expected events channel")
	}

	// Add a cluster which should emit an event
	manager.AddCluster(&ClusterConfig{
		Name:               "cluster-1",
		FederationEndpoint: "127.0.0.1:9999",
	})

	select {
	case event := <-events:
		if event.Type != EventClusterJoined {
			t.Errorf("expected EventClusterJoined, got %s", event.Type)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("expected event within timeout")
	}
}

func TestStartStop(t *testing.T) {
	config := &FederationConfig{
		LocalClusterName:  "local",
		HeartbeatInterval: 100 * time.Millisecond,
		SyncInterval:      100 * time.Millisecond,
	}
	manager := NewFederationManager(config)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := manager.Start(ctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Let it run briefly
	time.Sleep(50 * time.Millisecond)

	manager.Stop()
}

func TestExportedServiceJSON(t *testing.T) {
	service := &ExportedService{
		Name:      "my-service",
		Namespace: "default",
		Ports: []ServicePort{
			{Name: "http", Port: 8080, Protocol: "TCP"},
		},
	}

	data, err := service.ToJSON()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var parsed ExportedService
	err = parsed.FromJSON(data)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if parsed.Name != "my-service" {
		t.Errorf("expected name 'my-service', got %s", parsed.Name)
	}
}

func TestFederationConnectionClose(t *testing.T) {
	conn := &FederationConnection{}

	// First close should succeed
	err := conn.Close()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Second close should be no-op
	err = conn.Close()
	if err != nil {
		t.Fatalf("expected no error on second close, got %v", err)
	}
}

func TestClusterHealthCheckWithLiveServer(t *testing.T) {
	// Start a test server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start listener: %v", err)
	}
	defer listener.Close()

	config := &FederationConfig{
		LocalClusterName:  "local",
		ConnectionTimeout: 1 * time.Second,
	}
	manager := NewFederationManager(config)

	// Add cluster pointing to our test server
	err = manager.AddCluster(&ClusterConfig{
		Name:               "test-cluster",
		FederationEndpoint: listener.Addr().String(),
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	// Wait for health check to run
	time.Sleep(100 * time.Millisecond)

	cluster, _ := manager.GetCluster("test-cluster")
	// The ping should have succeeded since our listener is accepting connections
	status := ClusterStatus(cluster.status.Load())
	if status != ClusterStatusHealthy {
		t.Errorf("expected healthy status, got %s", status.String())
	}
}

func TestGetHealthyClusters(t *testing.T) {
	manager := NewFederationManager(nil)

	// Add a healthy cluster (with a live server)
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	defer listener.Close()

	manager.AddCluster(&ClusterConfig{
		Name:               "healthy-cluster",
		FederationEndpoint: listener.Addr().String(),
	})

	// Add an unhealthy cluster
	manager.AddCluster(&ClusterConfig{
		Name:               "unhealthy-cluster",
		FederationEndpoint: "127.0.0.1:59999", // Non-existent port
	})

	// Wait for health checks
	time.Sleep(150 * time.Millisecond)

	healthyClusters := manager.GetHealthyClusters()
	// At least the healthy cluster should be in the list
	found := false
	for _, c := range healthyClusters {
		if c.config.Name == "healthy-cluster" {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected healthy-cluster to be in healthy clusters list")
	}
}

func TestClusterServiceCount(t *testing.T) {
	cluster := &Cluster{
		config: &ClusterConfig{Name: "test"},
	}

	if cluster.ServiceCount() != 0 {
		t.Error("expected 0 services initially")
	}

	cluster.services.Store("default/svc-1", &ExportedService{Name: "svc-1"})
	cluster.services.Store("default/svc-2", &ExportedService{Name: "svc-2"})

	if cluster.ServiceCount() != 2 {
		t.Errorf("expected 2 services, got %d", cluster.ServiceCount())
	}
}

// --- ImportService tests ---

func TestImportService(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	})

	// Set up a cluster with an exported service
	cluster := &Cluster{
		config: &ClusterConfig{
			Name:               "remote-1",
			Region:             "us-east",
			Zone:               "us-east-1a",
			FederationEndpoint: "127.0.0.1:9999",
		},
	}
	cluster.status.Store(int32(ClusterStatusHealthy))
	svc := &ExportedService{
		Name:        "api-service",
		Namespace:   "prod",
		ClusterName: "remote-1",
		Ports:       []ServicePort{{Name: "http", Port: 8080, Protocol: "TCP"}},
		Endpoints: []*Endpoint{
			{Address: "10.1.0.1", Port: 8080, Zone: "us-east-1a", Region: "us-east", Healthy: true},
		},
	}
	cluster.services.Store("prod/api-service", svc)
	manager.clusters.Store("remote-1", cluster)

	t.Run("import with policy", func(t *testing.T) {
		policy := &ImportPolicy{
			LocalName:       "remote-api",
			Priority:        10,
			ClusterSelector: map[string]string{"region": "us-east"},
			ServiceSelector: map[string]string{"type": "api"},
		}
		err := manager.ImportService("remote-1", "prod", "api-service", policy)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		imported := manager.GetImportedServices()
		if len(imported) != 1 {
			t.Fatalf("expected 1 imported service, got %d", len(imported))
		}
		if imported[0].LocalName != "remote-api" {
			t.Errorf("expected local name 'remote-api', got %s", imported[0].LocalName)
		}
		if imported[0].ImportPolicy.Priority != 10 {
			t.Errorf("expected priority 10, got %d", imported[0].ImportPolicy.Priority)
		}
	})

	t.Run("import with default local name", func(t *testing.T) {
		policy := &ImportPolicy{LocalName: ""}
		err := manager.ImportService("remote-1", "prod", "api-service", policy)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		// The import key is different (same cluster/ns/svc) so it overwrites.
		// LocalName should default to the service name.
		imported := manager.GetImportedServices()
		foundDefault := false
		for _, imp := range imported {
			if imp.LocalName == "api-service" {
				foundDefault = true
			}
		}
		if !foundDefault {
			t.Error("expected imported service with default local name 'api-service'")
		}
	})

	t.Run("import from non-existent cluster", func(t *testing.T) {
		err := manager.ImportService("nonexistent", "prod", "api-service", &ImportPolicy{})
		if err != ErrClusterNotFound {
			t.Fatalf("expected ErrClusterNotFound, got %v", err)
		}
	})

	t.Run("import non-existent service", func(t *testing.T) {
		err := manager.ImportService("remote-1", "prod", "missing-service", &ImportPolicy{})
		if err != ErrServiceNotExported {
			t.Fatalf("expected ErrServiceNotExported, got %v", err)
		}
	})

	t.Run("duplicate import overwrites", func(t *testing.T) {
		policy1 := &ImportPolicy{LocalName: "name-v1", Priority: 1}
		err := manager.ImportService("remote-1", "prod", "api-service", policy1)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		policy2 := &ImportPolicy{LocalName: "name-v2", Priority: 2}
		err = manager.ImportService("remote-1", "prod", "api-service", policy2)
		if err != nil {
			t.Fatalf("expected no error on duplicate import, got %v", err)
		}

		// The second import should overwrite the first (same key)
		imported := manager.GetImportedServices()
		found := false
		for _, imp := range imported {
			if imp.LocalName == "name-v2" && imp.ImportPolicy.Priority == 2 {
				found = true
			}
		}
		if !found {
			t.Error("expected duplicate import to overwrite with updated policy")
		}
	})

	t.Run("stats incremented on import", func(t *testing.T) {
		before := manager.GetStats()["services_imported"]
		manager.ImportService("remote-1", "prod", "api-service", &ImportPolicy{LocalName: "for-stats"})
		after := manager.GetStats()["services_imported"]
		if after <= before {
			t.Errorf("expected services_imported to increase, before=%d after=%d", before, after)
		}
	})
}

// --- Tunnel tests ---

func TestTunnelState(t *testing.T) {
	tests := []struct {
		state TunnelState
		want  string
	}{
		{TunnelStateDisconnected, "disconnected"},
		{TunnelStateConnecting, "connecting"},
		{TunnelStateConnected, "connected"},
		{TunnelStateDraining, "draining"},
		{TunnelState(99), "unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Errorf("TunnelState.String() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestDefaultTunnelConfig(t *testing.T) {
	cfg := DefaultTunnelConfig()
	if cfg.KeepAliveInterval != 15*time.Second {
		t.Errorf("expected KeepAliveInterval 15s, got %v", cfg.KeepAliveInterval)
	}
	if cfg.ReconnectInterval != 5*time.Second {
		t.Errorf("expected ReconnectInterval 5s, got %v", cfg.ReconnectInterval)
	}
	if cfg.MaxConcurrentStreams != 100 {
		t.Errorf("expected MaxConcurrentStreams 100, got %d", cfg.MaxConcurrentStreams)
	}
}

func TestNewTunnel(t *testing.T) {
	t.Run("with nil config uses defaults", func(t *testing.T) {
		tunnel := NewTunnel("test-cluster", nil)
		if tunnel.clusterName != "test-cluster" {
			t.Errorf("expected cluster name 'test-cluster', got %s", tunnel.clusterName)
		}
		if tunnel.config.MaxConcurrentStreams != 100 {
			t.Errorf("expected default MaxConcurrentStreams 100, got %d", tunnel.config.MaxConcurrentStreams)
		}
		if tunnel.State() != TunnelStateDisconnected {
			t.Errorf("expected initial state disconnected, got %s", tunnel.State())
		}
	})

	t.Run("with custom config", func(t *testing.T) {
		cfg := &TunnelConfig{
			RemoteAddress:        "10.0.0.1:443",
			MaxConcurrentStreams: 50,
			KeepAliveInterval:    30 * time.Second,
		}
		tunnel := NewTunnel("custom", cfg)
		if tunnel.config.RemoteAddress != "10.0.0.1:443" {
			t.Errorf("expected remote address '10.0.0.1:443', got %s", tunnel.config.RemoteAddress)
		}
	})
}

func TestTunnelConnectContextCancelled(t *testing.T) {
	tunnel := NewTunnel("unreachable", &TunnelConfig{
		RemoteAddress:     "192.0.2.1:443", // RFC 5737 TEST-NET, non-routable
		KeepAliveInterval: 15 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := tunnel.Connect(ctx)
	if err == nil {
		t.Fatal("expected error when context is cancelled")
	}
	if tunnel.State() != TunnelStateDisconnected {
		t.Errorf("expected state disconnected after failed connect, got %s", tunnel.State())
	}
	stats := tunnel.GetStats()
	if stats["error_count"] != 1 {
		t.Errorf("expected error_count 1, got %d", stats["error_count"])
	}
}

func TestTunnelConnectBadAddress(t *testing.T) {
	tunnel := NewTunnel("bad", &TunnelConfig{
		RemoteAddress:     "127.0.0.1:1", // Port 1 - almost certainly refused
		KeepAliveInterval: 15 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := tunnel.Connect(ctx)
	if err == nil {
		t.Fatal("expected error for unreachable address")
	}
	if tunnel.State() != TunnelStateDisconnected {
		t.Errorf("expected state disconnected, got %s", tunnel.State())
	}
}

func TestTunnelDisconnectWhenNotConnected(t *testing.T) {
	tunnel := NewTunnel("not-connected", nil)

	err := tunnel.Disconnect()
	if err != nil {
		t.Fatalf("expected no error disconnecting unconnected tunnel, got %v", err)
	}
	if tunnel.State() != TunnelStateDisconnected {
		t.Errorf("expected state disconnected, got %s", tunnel.State())
	}
}

func TestTunnelGetStats(t *testing.T) {
	tunnel := NewTunnel("stats-test", nil)
	stats := tunnel.GetStats()

	expectedKeys := []string{
		"bytes_sent", "bytes_received", "streams_opened",
		"streams_closed", "reconnect_count", "error_count", "avg_latency_ns",
	}
	for _, key := range expectedKeys {
		if _, ok := stats[key]; !ok {
			t.Errorf("expected key %s in tunnel stats", key)
		}
	}
	// All values should be zero for a fresh tunnel
	for key, val := range stats {
		if val != 0 {
			t.Errorf("expected %s=0 for fresh tunnel, got %d", key, val)
		}
	}
}

func TestTunnelCloseInterface(t *testing.T) {
	tunnel := NewTunnel("closer", nil)
	// Tunnel implements io.Closer via Close() -> Disconnect()
	err := tunnel.Close()
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if tunnel.State() != TunnelStateDisconnected {
		t.Errorf("expected disconnected after Close, got %s", tunnel.State())
	}
}

// --- TunnelManager tests ---

func TestTunnelManagerCreateAndRemove(t *testing.T) {
	tm := NewTunnelManager(nil)

	t.Run("create tunnel fails on connect error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		err := tm.CreateTunnel(ctx, "cluster-a", &TunnelConfig{
			RemoteAddress:     "127.0.0.1:1",
			KeepAliveInterval: 15 * time.Second,
		})
		if err == nil {
			t.Fatal("expected error for connection failure")
		}
		// Tunnel should not be stored on failure
		tunnels := tm.ListTunnels()
		if _, exists := tunnels["cluster-a"]; exists {
			t.Error("failed tunnel should not be stored")
		}
	})

	t.Run("remove non-existent tunnel", func(t *testing.T) {
		err := tm.RemoveTunnel("nonexistent")
		if err == nil {
			t.Fatal("expected error removing non-existent tunnel")
		}
	})

	t.Run("get non-existent tunnel", func(t *testing.T) {
		_, err := tm.GetTunnel("nonexistent")
		if err == nil {
			t.Fatal("expected error getting non-existent tunnel")
		}
	})
}

func TestTunnelManagerDuplicateCreate(t *testing.T) {
	tm := NewTunnelManager(nil)

	// Manually store a tunnel to simulate an existing connection
	tunnel := NewTunnel("dup-cluster", nil)
	tm.tunnels.Store("dup-cluster", tunnel)

	ctx := context.Background()
	err := tm.CreateTunnel(ctx, "dup-cluster", &TunnelConfig{
		RemoteAddress:     "127.0.0.1:1",
		KeepAliveInterval: 15 * time.Second,
	})
	if err == nil {
		t.Fatal("expected error for duplicate tunnel creation")
	}

	// Clean up
	tm.CloseAll()
}

func TestTunnelManagerListTunnels(t *testing.T) {
	tm := NewTunnelManager(nil)

	t.Run("empty list", func(t *testing.T) {
		tunnels := tm.ListTunnels()
		if len(tunnels) != 0 {
			t.Errorf("expected 0 tunnels, got %d", len(tunnels))
		}
	})
}

func TestTunnelManagerCloseAll(t *testing.T) {
	tm := NewTunnelManager(nil)

	// Manually store tunnels (bypassing connect) to test CloseAll
	t1 := NewTunnel("c1", nil)
	t2 := NewTunnel("c2", nil)
	tm.tunnels.Store("c1", t1)
	tm.tunnels.Store("c2", t2)
	tm.stats.ActiveTunnels.Store(2)

	tm.CloseAll()

	tunnels := tm.ListTunnels()
	if len(tunnels) != 0 {
		t.Errorf("expected 0 tunnels after CloseAll, got %d", len(tunnels))
	}
	if tm.stats.ActiveTunnels.Load() != 0 {
		t.Errorf("expected ActiveTunnels 0, got %d", tm.stats.ActiveTunnels.Load())
	}
}

func TestTunnelManagerRemoveTunnel(t *testing.T) {
	tm := NewTunnelManager(nil)

	tunnel := NewTunnel("removable", nil)
	tm.tunnels.Store("removable", tunnel)
	tm.stats.ActiveTunnels.Store(1)

	err := tm.RemoveTunnel("removable")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if tm.stats.ActiveTunnels.Load() != 0 {
		t.Errorf("expected ActiveTunnels 0 after remove, got %d", tm.stats.ActiveTunnels.Load())
	}

	_, err = tm.GetTunnel("removable")
	if err == nil {
		t.Error("expected error getting removed tunnel")
	}
}

func TestTunnelManagerDefaultTLSConfig(t *testing.T) {
	// Verify that CreateTunnel applies default TLS config when tunnel config has none
	tm := NewTunnelManager(&TunnelManagerConfig{
		AutoReconnect:       true,
		HealthCheckInterval: 15 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// This will fail to connect but we can verify the code path runs
	err := tm.CreateTunnel(ctx, "tls-test", &TunnelConfig{
		RemoteAddress:     "127.0.0.1:1",
		KeepAliveInterval: 15 * time.Second,
	})
	// Expect connection error, not a panic
	if err == nil {
		t.Fatal("expected connection error")
	}
}

// --- UnifiedObserver tests ---

func TestNewUnifiedObserver(t *testing.T) {
	t.Run("with nil config uses defaults", func(t *testing.T) {
		obs := NewUnifiedObserver(nil)
		if obs == nil {
			t.Fatal("expected observer to be created")
		}
		if obs.config.AggregationInterval != 30*time.Second {
			t.Errorf("expected default AggregationInterval 30s, got %v", obs.config.AggregationInterval)
		}
		if !obs.config.EnableTraceCorrelation {
			t.Error("expected EnableTraceCorrelation to default to true")
		}
	})

	t.Run("with custom config", func(t *testing.T) {
		cfg := &ObserverConfig{
			AggregationInterval:    10 * time.Second,
			RetentionPeriod:        1 * time.Hour,
			EnableTraceCorrelation: false,
		}
		obs := NewUnifiedObserver(cfg)
		if obs.config.AggregationInterval != 10*time.Second {
			t.Errorf("expected AggregationInterval 10s, got %v", obs.config.AggregationInterval)
		}
	})
}

func TestUnifiedObserverReportAndGetMetrics(t *testing.T) {
	obs := NewUnifiedObserver(nil)

	metrics := &ClusterHealthMetrics{
		RequestsPerSecond:  1500.0,
		ErrorRate:          0.02,
		AvgLatencyMs:       12.5,
		P50LatencyMs:       8.0,
		P99LatencyMs:       45.0,
		ActiveConnections:  200,
		HealthyEndpoints:   8,
		TotalEndpoints:     10,
		CPUUsagePercent:    35.0,
		MemoryUsagePercent: 60.0,
	}

	t.Run("report and retrieve metrics", func(t *testing.T) {
		obs.ReportMetrics("cluster-east", metrics)

		result, err := obs.GetClusterMetrics("cluster-east")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if result.ClusterName != "cluster-east" {
			t.Errorf("expected cluster name 'cluster-east', got %s", result.ClusterName)
		}
		if result.Metrics.RequestsPerSecond != 1500.0 {
			t.Errorf("expected RPS 1500, got %f", result.Metrics.RequestsPerSecond)
		}
		if result.Metrics.HealthyEndpoints != 8 {
			t.Errorf("expected 8 healthy endpoints, got %d", result.Metrics.HealthyEndpoints)
		}
		if result.LastUpdated.IsZero() {
			t.Error("expected LastUpdated to be set")
		}
	})

	t.Run("get metrics for unknown cluster", func(t *testing.T) {
		_, err := obs.GetClusterMetrics("nonexistent")
		if err == nil {
			t.Fatal("expected error for unknown cluster")
		}
	})

	t.Run("report overwrites previous metrics", func(t *testing.T) {
		updated := &ClusterHealthMetrics{
			RequestsPerSecond: 3000.0,
			ErrorRate:         0.01,
		}
		obs.ReportMetrics("cluster-east", updated)

		result, _ := obs.GetClusterMetrics("cluster-east")
		if result.Metrics.RequestsPerSecond != 3000.0 {
			t.Errorf("expected updated RPS 3000, got %f", result.Metrics.RequestsPerSecond)
		}
	})
}

func TestUnifiedObserverGetFederationOverview(t *testing.T) {
	obs := NewUnifiedObserver(nil)

	t.Run("empty overview", func(t *testing.T) {
		overview := obs.GetFederationOverview()
		if overview.ClusterCount != 0 {
			t.Errorf("expected 0 clusters, got %d", overview.ClusterCount)
		}
		if overview.TotalRPS != 0 {
			t.Errorf("expected 0 total RPS, got %f", overview.TotalRPS)
		}
		if len(overview.Clusters) != 0 {
			t.Errorf("expected empty clusters slice, got %d", len(overview.Clusters))
		}
	})

	t.Run("overview with multiple clusters", func(t *testing.T) {
		obs.ReportMetrics("east", &ClusterHealthMetrics{
			RequestsPerSecond: 1000.0,
			ErrorRate:         0.01,
			AvgLatencyMs:      10.0,
			HealthyEndpoints:  5,
			TotalEndpoints:    6,
		})
		obs.ReportMetrics("west", &ClusterHealthMetrics{
			RequestsPerSecond: 2000.0,
			ErrorRate:         0.02,
			AvgLatencyMs:      15.0,
			HealthyEndpoints:  8,
			TotalEndpoints:    10,
		})

		overview := obs.GetFederationOverview()
		if overview.ClusterCount != 2 {
			t.Errorf("expected 2 clusters, got %d", overview.ClusterCount)
		}
		if overview.TotalRPS != 3000.0 {
			t.Errorf("expected total RPS 3000, got %f", overview.TotalRPS)
		}
		if overview.TotalEndpoints != 16 {
			t.Errorf("expected 16 total endpoints, got %d", overview.TotalEndpoints)
		}
		if overview.TotalHealthyEndpoints != 13 {
			t.Errorf("expected 13 healthy endpoints, got %d", overview.TotalHealthyEndpoints)
		}
	})

	t.Run("overview serializes to JSON", func(t *testing.T) {
		overview := obs.GetFederationOverview()
		data, err := overview.ToJSON()
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if len(data) == 0 {
			t.Error("expected non-empty JSON output")
		}
	})
}

// --- ServiceDiscovery tests ---

func TestNewServiceDiscovery(t *testing.T) {
	manager := NewFederationManager(nil)

	t.Run("default TTL", func(t *testing.T) {
		sd := NewServiceDiscovery(manager, 0)
		if sd.cacheTTL != 30*time.Second {
			t.Errorf("expected default cacheTTL 30s, got %v", sd.cacheTTL)
		}
	})

	t.Run("custom TTL", func(t *testing.T) {
		sd := NewServiceDiscovery(manager, 5*time.Minute)
		if sd.cacheTTL != 5*time.Minute {
			t.Errorf("expected cacheTTL 5m, got %v", sd.cacheTTL)
		}
	})
}

func TestServiceDiscoveryDiscover(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName:    "local",
		LocalRegion:         "us-west",
		LocalZone:           "us-west-1a",
		EnableLocalityAware: false,
	})
	manager.ExportService(&ExportedService{
		Name:      "web",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 80, Region: "us-west", Zone: "us-west-1a", Healthy: true},
			{Address: "10.0.0.2", Port: 80, Region: "us-east", Zone: "us-east-1a", Healthy: true},
		},
	})

	sd := NewServiceDiscovery(manager, 1*time.Hour)
	ctx := context.Background()

	t.Run("discover existing service", func(t *testing.T) {
		result, err := sd.Discover(ctx, "default", "web")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if result.ServiceName != "web" {
			t.Errorf("expected service name 'web', got %s", result.ServiceName)
		}
		if result.Namespace != "default" {
			t.Errorf("expected namespace 'default', got %s", result.Namespace)
		}
		if len(result.Endpoints) != 2 {
			t.Errorf("expected 2 endpoints, got %d", len(result.Endpoints))
		}
		if result.CachedAt.IsZero() {
			t.Error("expected CachedAt to be set")
		}
	})

	t.Run("discover returns cached result", func(t *testing.T) {
		result1, _ := sd.Discover(ctx, "default", "web")
		result2, _ := sd.Discover(ctx, "default", "web")
		if !result1.CachedAt.Equal(result2.CachedAt) {
			t.Error("expected second call to return cached result with same CachedAt")
		}
	})

	t.Run("discover non-existent service", func(t *testing.T) {
		_, err := sd.Discover(ctx, "default", "missing")
		if err == nil {
			t.Fatal("expected error for non-existent service")
		}
	})
}

func TestServiceDiscoveryCacheExpiry(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	})
	manager.ExportService(&ExportedService{
		Name:      "cache-svc",
		Namespace: "ns",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 80, Region: "us-west", Healthy: true},
		},
	})

	// Use a very short TTL
	sd := NewServiceDiscovery(manager, 1*time.Millisecond)
	ctx := context.Background()

	result1, _ := sd.Discover(ctx, "ns", "cache-svc")
	time.Sleep(5 * time.Millisecond) // Let cache expire
	result2, _ := sd.Discover(ctx, "ns", "cache-svc")

	if result1.CachedAt.Equal(result2.CachedAt) {
		t.Error("expected cache to expire and re-fetch with new CachedAt")
	}
}

func TestServiceDiscoveryInvalidateCache(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	})
	manager.ExportService(&ExportedService{
		Name:      "inv-svc",
		Namespace: "ns",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 80, Region: "us-west", Healthy: true},
		},
	})

	sd := NewServiceDiscovery(manager, 1*time.Hour)
	ctx := context.Background()

	result1, _ := sd.Discover(ctx, "ns", "inv-svc")

	sd.InvalidateCache("ns", "inv-svc")

	result2, _ := sd.Discover(ctx, "ns", "inv-svc")
	if result1.CachedAt.Equal(result2.CachedAt) {
		t.Error("expected new CachedAt after cache invalidation")
	}
}

func TestServiceDiscoveryInvalidateAll(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	})
	manager.ExportService(&ExportedService{
		Name:      "svc-a",
		Namespace: "ns",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 80, Region: "us-west", Healthy: true},
		},
	})
	manager.ExportService(&ExportedService{
		Name:      "svc-b",
		Namespace: "ns",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.2", Port: 80, Region: "us-west", Healthy: true},
		},
	})

	sd := NewServiceDiscovery(manager, 1*time.Hour)
	ctx := context.Background()

	r1, _ := sd.Discover(ctx, "ns", "svc-a")
	r2, _ := sd.Discover(ctx, "ns", "svc-b")

	sd.InvalidateAll()

	r3, _ := sd.Discover(ctx, "ns", "svc-a")
	r4, _ := sd.Discover(ctx, "ns", "svc-b")

	if r1.CachedAt.Equal(r3.CachedAt) {
		t.Error("expected svc-a to be re-fetched after InvalidateAll")
	}
	if r2.CachedAt.Equal(r4.CachedAt) {
		t.Error("expected svc-b to be re-fetched after InvalidateAll")
	}
}

// --- FederationRouter error paths ---

func TestFederationRouterErrorPaths(t *testing.T) {
	config := &FederationConfig{
		LocalClusterName: "local",
		LocalRegion:      "us-west",
		LocalZone:        "us-west-1a",
	}
	manager := NewFederationManager(config)
	router := NewFederationRouter(manager)

	t.Run("route to non-existent service increments failures", func(t *testing.T) {
		beforeStats := router.GetStats()
		beforeFailures := beforeStats["failures"]

		_, err := router.Route("default", "nonexistent")
		if err == nil {
			t.Fatal("expected error")
		}

		afterStats := router.GetStats()
		if afterStats["failures"] != beforeFailures+1 {
			t.Errorf("expected failures to increment, before=%d after=%d", beforeFailures, afterStats["failures"])
		}
	})

	t.Run("route to unhealthy-only endpoints increments failures", func(t *testing.T) {
		manager.ExportService(&ExportedService{
			Name:      "unhealthy-svc",
			Namespace: "default",
			Endpoints: []*Endpoint{
				{Address: "10.0.0.1", Port: 80, Healthy: false},
			},
		})

		_, err := router.Route("default", "unhealthy-svc")
		if err == nil {
			t.Fatal("expected error for no healthy endpoints")
		}

		stats := router.GetStats()
		if stats["failures"] < 2 {
			t.Errorf("expected at least 2 failures, got %d", stats["failures"])
		}
	})

	t.Run("route to remote endpoint tracks remote requests", func(t *testing.T) {
		manager.ExportService(&ExportedService{
			Name:      "remote-svc",
			Namespace: "default",
			Endpoints: []*Endpoint{
				{Address: "10.0.0.1", Port: 80, Zone: "eu-west-1a", Region: "eu-west", Healthy: true},
			},
		})

		endpoint, err := router.Route("default", "remote-svc")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if endpoint.Region != "eu-west" {
			t.Errorf("expected region 'eu-west', got %s", endpoint.Region)
		}

		stats := router.GetStats()
		if stats["remote_requests"] < 1 {
			t.Errorf("expected remote_requests >= 1, got %d", stats["remote_requests"])
		}
	})

	t.Run("route to local endpoint tracks local requests", func(t *testing.T) {
		manager.ExportService(&ExportedService{
			Name:      "local-svc",
			Namespace: "default",
			Endpoints: []*Endpoint{
				{Address: "10.0.0.1", Port: 80, Zone: "us-west-1a", Region: "us-west", Healthy: true},
			},
		})

		endpoint, err := router.Route("default", "local-svc")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if endpoint.Zone != "us-west-1a" {
			t.Errorf("expected zone 'us-west-1a', got %s", endpoint.Zone)
		}

		stats := router.GetStats()
		if stats["local_requests"] < 1 {
			t.Errorf("expected local_requests >= 1, got %d", stats["local_requests"])
		}
	})
}

// --- Locality sorting tests ---

func TestSortByLocality(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName:    "local",
		LocalRegion:         "us-west",
		LocalZone:           "us-west-1a",
		EnableLocalityAware: true,
	})

	manager.ExportService(&ExportedService{
		Name:      "locality-svc",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.3", Port: 80, Zone: "eu-west-1a", Region: "eu-west", Healthy: true},
			{Address: "10.0.0.2", Port: 80, Zone: "us-west-1b", Region: "us-west", Healthy: true},
			{Address: "10.0.0.1", Port: 80, Zone: "us-west-1a", Region: "us-west", Healthy: true},
		},
	})

	endpoints, err := manager.ResolveService("default", "locality-svc")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Same zone (score 100) should be first
	if endpoints[0].Zone != "us-west-1a" {
		t.Errorf("expected local zone first, got %s", endpoints[0].Zone)
	}
	// Same region (score 50) should be second
	if endpoints[1].Region != "us-west" {
		t.Errorf("expected same region second, got region %s", endpoints[1].Region)
	}
	// Different region (score 0) should be last
	if endpoints[2].Region != "eu-west" {
		t.Errorf("expected different region last, got region %s", endpoints[2].Region)
	}
}

// --- ResolveService with imports ---

func TestResolveServiceWithImports(t *testing.T) {
	manager := NewFederationManager(&FederationConfig{
		LocalClusterName:    "local",
		LocalRegion:         "us-west",
		LocalZone:           "us-west-1a",
		EnableLocalityAware: false,
	})

	// Export a local service
	manager.ExportService(&ExportedService{
		Name:      "shared-svc",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.0.0.1", Port: 80, Healthy: true},
		},
	})

	// Set up remote cluster with same service
	cluster := &Cluster{config: &ClusterConfig{Name: "remote"}}
	remoteSvc := &ExportedService{
		Name:      "shared-svc",
		Namespace: "default",
		Endpoints: []*Endpoint{
			{Address: "10.1.0.1", Port: 80, Healthy: true},
		},
	}
	cluster.services.Store("default/shared-svc", remoteSvc)
	manager.clusters.Store("remote", cluster)

	// Import the remote service with matching LocalName
	manager.ImportService("remote", "default", "shared-svc", &ImportPolicy{
		LocalName: "shared-svc",
	})

	// Resolve should return endpoints from both local and imported
	endpoints, err := manager.ResolveService("default", "shared-svc")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if len(endpoints) != 2 {
		t.Errorf("expected 2 endpoints (local + imported), got %d", len(endpoints))
	}
}
