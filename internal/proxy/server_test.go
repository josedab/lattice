package proxy

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNewServer(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID:      "test-node",
			Cluster: "test-cluster",
		},
		Admin: config.AdminConfig{
			Address: ":15000",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	if server == nil {
		t.Fatal("expected server to be created")
	}

	if server.clusterManager == nil {
		t.Error("expected cluster manager to be created")
	}

	if server.router == nil {
		t.Error("expected router to be created")
	}

	if server.filterManager == nil {
		t.Error("expected filter manager to be created")
	}
}

func TestServer_ServeHTTP_NoRoute(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	req := httptest.NewRequest("GET", "/unknown", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", w.Code)
	}
}

func TestServer_ServeHTTP_WithBackend(t *testing.T) {
	// Create a mock backend server
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "true")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Hello from backend"))
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add cluster
	host, port := parseHostPort(backend.Listener.Addr().String())
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "test-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: host, Port: port},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	// Add route
	err = server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name: "test-route",
					Match: &types.RouteMatch{
						PathPrefix: "/",
					},
					Action: &types.RouteAction{
						Cluster: "test-backend",
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to update routes: %v", err)
	}

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	if w.Header().Get("X-Backend") != "true" {
		t.Error("expected X-Backend header from backend")
	}

	body, _ := io.ReadAll(w.Body)
	if string(body) != "Hello from backend" {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestServer_ServeHTTP_ForwardHeaders(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	host, port := parseHostPort(backend.Listener.Addr().String())
	server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "test-backend",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})

	server.router.Update([]*types.VirtualHost{
		{
			Name:    "test",
			Domains: []string{"*"},
			Routes: []*types.RouteConfig{
				{
					Name:  "test-route",
					Match: &types.RouteMatch{PathPrefix: "/"},
					Action: &types.RouteAction{
						Cluster: "test-backend",
					},
				},
			},
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Custom", "custom-value")
	req.RemoteAddr = "192.168.1.100:12345"
	w := httptest.NewRecorder()

	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	// Check forwarded headers
	if receivedHeaders.Get("X-Custom") != "custom-value" {
		t.Error("expected X-Custom header to be forwarded")
	}

	if receivedHeaders.Get("X-Forwarded-For") == "" {
		t.Error("expected X-Forwarded-For header")
	}

	if receivedHeaders.Get("X-Forwarded-Host") == "" {
		t.Error("expected X-Forwarded-Host header")
	}
}

func TestServer_GetMetrics(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	metrics := server.GetMetrics()
	if metrics == nil {
		t.Error("expected metrics to be returned")
	}
}

func TestServer_GetLogger(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	logger := server.GetLogger()
	if logger == nil {
		t.Error("expected logger to be returned")
	}
}

func TestServer_GetClusterManager(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	cm := server.GetClusterManager()
	if cm == nil {
		t.Error("expected cluster manager to be returned")
	}
}

func TestSingleConnListener(t *testing.T) {
	// Create a pipe for testing
	server, client := makeTestConnPair()
	defer server.Close()
	defer client.Close()

	listener := &singleConnListener{conn: server}

	// First accept should succeed
	conn, err := listener.Accept()
	if err != nil {
		t.Fatalf("first accept failed: %v", err)
	}
	if conn == nil {
		t.Fatal("expected connection")
	}

	// Second accept should fail
	_, err = listener.Accept()
	if err == nil {
		t.Error("expected second accept to fail")
	}

	// Close should work
	if err := listener.Close(); err != nil {
		t.Errorf("close failed: %v", err)
	}
}

// Helper functions

func parseHostPort(addr string) (string, uint16) {
	var host string
	var port uint16

	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			host = addr[:i]
			for j := i + 1; j < len(addr); j++ {
				port = port*10 + uint16(addr[j]-'0')
			}
			break
		}
	}

	return host, port
}

type testConn struct {
	r *io.PipeReader
	w *io.PipeWriter
}

func (c *testConn) Read(b []byte) (int, error)  { return c.r.Read(b) }
func (c *testConn) Write(b []byte) (int, error) { return c.w.Write(b) }
func (c *testConn) Close() error {
	c.r.Close()
	c.w.Close()
	return nil
}
func (c *testConn) LocalAddr() net.Addr                { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0} }
func (c *testConn) RemoteAddr() net.Addr               { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0} }
func (c *testConn) SetDeadline(t time.Time) error      { return nil }
func (c *testConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *testConn) SetWriteDeadline(t time.Time) error { return nil }

func makeTestConnPair() (net.Conn, net.Conn) {
	r1, w1 := io.Pipe()
	r2, w2 := io.Pipe()

	conn1 := &testConn{r: r1, w: w2}
	conn2 := &testConn{r: r2, w: w1}

	return conn1, conn2
}

func TestServer_ReloadConfig(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Add initial cluster
	err = server.clusterManager.AddCluster(types.ClusterConfig{
		Name:         "original-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8080},
		},
	})
	if err != nil {
		t.Fatalf("failed to add cluster: %v", err)
	}

	// Reload with new config that has a different cluster
	newCfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
		StaticResources: config.StaticResources{
			Clusters: []config.ClusterConfig{
				{
					Name:     "new-cluster",
					Type:     "STATIC",
					LBPolicy: "ROUND_ROBIN",
					LoadAssignment: &config.LoadAssignmentConfig{
						Endpoints: []config.EndpointConfig{
							{Address: "10.0.0.1", Port: 9090},
						},
					},
				},
			},
		},
	}

	err = server.ReloadConfig(newCfg)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}

	// Original cluster should be removed
	if server.clusterManager.GetCluster("original-cluster") != nil {
		t.Error("expected original-cluster to be removed after reload")
	}

	// New cluster should exist
	if server.clusterManager.GetCluster("new-cluster") == nil {
		t.Error("expected new-cluster to exist after reload")
	}
}

func TestServer_ReloadConfig_UpdateExisting(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
		StaticResources: config.StaticResources{
			Clusters: []config.ClusterConfig{
				{
					Name:     "my-cluster",
					Type:     "STATIC",
					LBPolicy: "ROUND_ROBIN",
					LoadAssignment: &config.LoadAssignmentConfig{
						Endpoints: []config.EndpointConfig{
							{Address: "127.0.0.1", Port: 8080},
						},
					},
				},
			},
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	server.loadStaticConfig()

	// Reload with updated endpoints
	newCfg := &config.Config{
		Node: config.NodeConfig{ID: "test-node"},
		StaticResources: config.StaticResources{
			Clusters: []config.ClusterConfig{
				{
					Name:     "my-cluster",
					Type:     "STATIC",
					LBPolicy: "ROUND_ROBIN",
					LoadAssignment: &config.LoadAssignmentConfig{
						Endpoints: []config.EndpointConfig{
							{Address: "10.0.0.1", Port: 9090},
							{Address: "10.0.0.2", Port: 9090},
						},
					},
				},
			},
		},
	}

	err = server.ReloadConfig(newCfg)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}

	cl := server.clusterManager.GetCluster("my-cluster")
	if cl == nil {
		t.Fatal("expected my-cluster to exist after reload")
	}

	endpoints := cl.GetEndpoints()
	if len(endpoints) != 2 {
		t.Errorf("expected 2 endpoints after reload, got %d", len(endpoints))
	}
}
