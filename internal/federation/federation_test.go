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
