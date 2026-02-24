package adminclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	c := New("http://localhost:15000")
	if c.baseURL != "http://localhost:15000" {
		t.Errorf("expected baseURL http://localhost:15000, got %s", c.baseURL)
	}
	if c.apiKey != "" {
		t.Error("expected empty apiKey by default")
	}
	if c.httpClient == nil {
		t.Error("expected non-nil httpClient")
	}
}

func TestNewWithOptions(t *testing.T) {
	custom := &http.Client{Timeout: 30 * time.Second}
	c := New("http://example.com",
		WithAPIKey("test-key"),
		WithHTTPClient(custom),
	)
	if c.apiKey != "test-key" {
		t.Errorf("expected apiKey test-key, got %s", c.apiKey)
	}
	if c.httpClient != custom {
		t.Error("expected custom http client")
	}
}

func TestHealth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/health" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Accept") != "application/json" {
			t.Error("expected Accept: application/json header")
		}
		json.NewEncoder(w).Encode(HealthResponse{Status: "ok"})
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.Health(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Status != "ok" {
		t.Errorf("expected status ok, got %s", resp.Status)
	}
}

func TestServerInfoGet(t *testing.T) {
	expected := ServerInfo{
		Version: "0.1.0",
		State:   "LIVE",
		Uptime:  "10s",
		Node:    NodeInfo{ID: "node-1", Cluster: "test-cluster", Zone: "us-east-1"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/server_info" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(expected)
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.ServerInfoGet(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Version != expected.Version {
		t.Errorf("expected version %s, got %s", expected.Version, resp.Version)
	}
	if resp.Node.ID != expected.Node.ID {
		t.Errorf("expected node ID %s, got %s", expected.Node.ID, resp.Node.ID)
	}
	if resp.Node.Zone != expected.Node.Zone {
		t.Errorf("expected zone %s, got %s", expected.Node.Zone, resp.Node.Zone)
	}
}

func TestClusters(t *testing.T) {
	expected := ListResponse[ClusterInfo]{
		Items: []ClusterInfo{
			{
				Name:             "backend",
				Type:             "STATIC",
				HealthyEndpoints: 2,
				TotalEndpoints:   3,
				Endpoints: []EndpointInfo{
					{Address: "10.0.0.1", Port: 8080, Healthy: true, Weight: 100},
				},
			},
		},
		TotalCount: 1,
		Offset:     0,
		Limit:      100,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/clusters" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(expected)
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.Clusters(context.Background(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp.Items) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(resp.Items))
	}
	if resp.Items[0].Name != "backend" {
		t.Errorf("expected cluster name backend, got %s", resp.Items[0].Name)
	}
}

func TestClustersWithPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		limit := r.URL.Query().Get("limit")
		offset := r.URL.Query().Get("offset")
		if limit != "10" {
			t.Errorf("expected limit=10, got %s", limit)
		}
		if offset != "5" {
			t.Errorf("expected offset=5, got %s", offset)
		}
		json.NewEncoder(w).Encode(ListResponse[ClusterInfo]{
			Items:      []ClusterInfo{},
			TotalCount: 0,
			Offset:     5,
			Limit:      10,
		})
	}))
	defer srv.Close()

	c := New(srv.URL)
	_, err := c.Clusters(context.Background(), &ListOptions{Limit: 10, Offset: 5})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRoutes(t *testing.T) {
	expected := []RouteInfo{
		{Name: "default", Domains: []string{"*"}, Match: "/api/*", Cluster: "backend"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/routes" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(map[string]any{"routes": expected})
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.Routes(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp) != 1 {
		t.Fatalf("expected 1 route, got %d", len(resp))
	}
	if resp[0].Cluster != "backend" {
		t.Errorf("expected cluster backend, got %s", resp[0].Cluster)
	}
}

func TestListeners(t *testing.T) {
	expected := []ListenerInfo{
		{Name: "http", Address: "0.0.0.0:8080", State: "ACTIVE", Connections: 42},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/listeners" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(map[string]any{"listeners": expected})
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.Listeners(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resp) != 1 {
		t.Fatalf("expected 1 listener, got %d", len(resp))
	}
	if resp[0].Connections != 42 {
		t.Errorf("expected 42 connections, got %d", resp[0].Connections)
	}
}

func TestStatsGet(t *testing.T) {
	expected := Stats{
		Server: ServerStats{TotalConnections: 1000, ActiveConnections: 50, TotalRequests: 5000},
		Memory: MemoryStats{Allocated: 1024 * 1024, TotalAlloc: 2048 * 1024, Sys: 4096 * 1024, NumGC: 10},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/stats" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(expected)
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.StatsGet(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Server.TotalRequests != 5000 {
		t.Errorf("expected 5000 total requests, got %d", resp.Server.TotalRequests)
	}
	if resp.Memory.NumGC != 10 {
		t.Errorf("expected 10 GCs, got %d", resp.Memory.NumGC)
	}
}

func TestRuntimeInfoGet(t *testing.T) {
	expected := RuntimeInfo{
		GOOS:         "linux",
		GOARCH:       "amd64",
		NumCPU:       8,
		NumGoroutine: 42,
		GoVersion:    "go1.25",
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/runtime" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(expected)
	}))
	defer srv.Close()

	c := New(srv.URL)
	resp, err := c.RuntimeInfoGet(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.NumCPU != 8 {
		t.Errorf("expected 8 CPUs, got %d", resp.NumCPU)
	}
	if resp.GoVersion != "go1.25" {
		t.Errorf("expected go1.25, got %s", resp.GoVersion)
	}
}

func TestAPIKeyHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key != "secret-key" {
			t.Errorf("expected API key secret-key, got %s", key)
		}
		json.NewEncoder(w).Encode(HealthResponse{Status: "ok"})
	}))
	defer srv.Close()

	c := New(srv.URL, WithAPIKey("secret-key"))
	_, err := c.Health(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNoAPIKeyHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key != "" {
			t.Errorf("expected no API key header, got %s", key)
		}
		json.NewEncoder(w).Encode(HealthResponse{Status: "ok"})
	}))
	defer srv.Close()

	c := New(srv.URL)
	_, err := c.Health(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestErrorResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal server error"))
	}))
	defer srv.Close()

	c := New(srv.URL)
	_, err := c.Health(context.Background())
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
}

func TestNotFoundError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte("not found"))
	}))
	defer srv.Close()

	c := New(srv.URL)
	_, err := c.ServerInfoGet(context.Background())
	if err == nil {
		t.Fatal("expected error for 404 response")
	}
}

func TestConnectionError(t *testing.T) {
	c := New("http://127.0.0.1:1") // nothing listening on port 1
	_, err := c.Health(context.Background())
	if err == nil {
		t.Fatal("expected connection error")
	}
}

func TestCancelledContext(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Second)
		json.NewEncoder(w).Encode(HealthResponse{Status: "ok"})
	}))
	defer srv.Close()

	c := New(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := c.Health(ctx)
	if err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

func TestInvalidJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("not json"))
	}))
	defer srv.Close()

	c := New(srv.URL)
	_, err := c.Health(context.Background())
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestGetDashboardData(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/server_info", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(ServerInfo{
			Version: "0.1.0",
			Node:    NodeInfo{ID: "node-1"},
		})
	})
	mux.HandleFunc("/v1/clusters", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(ListResponse[ClusterInfo]{
			Items: []ClusterInfo{
				{Name: "backend", TotalEndpoints: 3, HealthyEndpoints: 2, Type: "ROUND_ROBIN"},
			},
		})
	})
	mux.HandleFunc("/v1/routes", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"routes": []RouteInfo{{Name: "default", Match: "/", Cluster: "backend"}},
		})
	})
	mux.HandleFunc("/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(Stats{
			Server: ServerStats{ActiveConnections: 10, TotalRequests: 100},
			Memory: MemoryStats{Allocated: 50 * 1024 * 1024},
		})
	})
	mux.HandleFunc("/v1/runtime", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(RuntimeInfo{NumGoroutine: 25})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New(srv.URL)
	data, err := c.GetDashboardData()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data.Version != "0.1.0" {
		t.Errorf("expected version 0.1.0, got %s", data.Version)
	}
	if data.NodeID != "node-1" {
		t.Errorf("expected node-1, got %s", data.NodeID)
	}
	if len(data.Clusters) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(data.Clusters))
	}
	if data.Clusters[0].Healthy != 2 {
		t.Errorf("expected 2 healthy, got %d", data.Clusters[0].Healthy)
	}
	if len(data.Routes) != 1 {
		t.Fatalf("expected 1 route, got %d", len(data.Routes))
	}
	if data.ActiveConns != 10 {
		t.Errorf("expected 10 active conns, got %d", data.ActiveConns)
	}
	if data.Metrics.Goroutines != 25 {
		t.Errorf("expected 25 goroutines, got %d", data.Metrics.Goroutines)
	}
}

func TestGetDashboardDataPartialFailure(t *testing.T) {
	// Only server_info works, others return errors
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/server_info", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(ServerInfo{Version: "0.1.0", Node: NodeInfo{ID: "node-1"}})
	})
	mux.HandleFunc("/v1/clusters", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/v1/routes", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/v1/runtime", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New(srv.URL)
	data, err := c.GetDashboardData()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should still have server info
	if data.Version != "0.1.0" {
		t.Errorf("expected version 0.1.0, got %s", data.Version)
	}
	// Other fields should be zero-valued
	if len(data.Clusters) != 0 {
		t.Errorf("expected 0 clusters, got %d", len(data.Clusters))
	}
}
