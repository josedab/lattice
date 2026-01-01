package health

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestChecker_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Interval != 10*time.Second {
		t.Errorf("expected interval 10s, got %v", cfg.Interval)
	}
	if cfg.Timeout != 5*time.Second {
		t.Errorf("expected timeout 5s, got %v", cfg.Timeout)
	}
	if cfg.HealthyThreshold != 2 {
		t.Errorf("expected healthy threshold 2, got %d", cfg.HealthyThreshold)
	}
	if cfg.UnhealthyThreshold != 3 {
		t.Errorf("expected unhealthy threshold 3, got %d", cfg.UnhealthyThreshold)
	}
}

func TestChecker_NewChecker(t *testing.T) {
	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	if checker == nil {
		t.Fatal("expected checker to be created")
	}

	if checker.config.Interval != DefaultConfig().Interval {
		t.Error("expected default config to be used")
	}
}

func TestChecker_HTTPHealthCheck(t *testing.T) {
	// Create a test HTTP server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	// Parse server address
	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())

	cm := cluster.NewManager()
	checker := NewChecker(&Config{
		Interval: time.Second,
		Timeout:  time.Second,
	}, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	cfg := &types.HTTPHealthCheck{
		Path: "/health",
	}

	err := checker.httpCheck(context.Background(), ep, cfg, time.Second)
	if err != nil {
		t.Errorf("expected health check to pass, got error: %v", err)
	}
}

func TestChecker_HTTPHealthCheck_Unhealthy(t *testing.T) {
	// Create a test HTTP server that returns 500
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())

	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	cfg := &types.HTTPHealthCheck{
		Path: "/health",
	}

	err := checker.httpCheck(context.Background(), ep, cfg, time.Second)
	if err == nil {
		t.Error("expected health check to fail")
	}
}

func TestChecker_HTTPHealthCheck_ExpectedStatus(t *testing.T) {
	// Create a test HTTP server that returns 503
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())

	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	// Should fail with default (expects 2xx, but gets 503)
	cfg := &types.HTTPHealthCheck{
		Path: "/health",
	}
	err := checker.httpCheck(context.Background(), ep, cfg, time.Second)
	if err == nil {
		t.Error("expected health check to fail with 503 status")
	}

	// Should pass with expected status 503
	cfg.ExpectedStatus = []int{503}
	err = checker.httpCheck(context.Background(), ep, cfg, time.Second)
	if err != nil {
		t.Errorf("expected health check to pass with expected status, got: %v", err)
	}
}

func TestChecker_TCPConnectCheck(t *testing.T) {
	// Create a test TCP listener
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
			conn.Close()
		}
	}()

	host, port, _ := net.SplitHostPort(listener.Addr().String())

	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	err = checker.tcpConnectCheck(context.Background(), ep, time.Second)
	if err != nil {
		t.Errorf("expected TCP check to pass, got: %v", err)
	}
}

func TestChecker_TCPConnectCheck_Failure(t *testing.T) {
	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	// Use a port that's unlikely to be open
	ep := &cluster.Endpoint{
		Address: "127.0.0.1",
		Port:    59999,
	}

	err := checker.tcpConnectCheck(context.Background(), ep, 100*time.Millisecond)
	if err == nil {
		t.Error("expected TCP check to fail")
	}
}

func TestChecker_RegisterUnregisterCluster(t *testing.T) {
	cm := cluster.NewManager()
	checker := NewChecker(nil, cm)

	checker.RegisterCluster("test-cluster", nil)

	if _, ok := checker.checks["test-cluster"]; !ok {
		t.Error("expected cluster to be registered")
	}

	checker.UnregisterCluster("test-cluster")

	if _, ok := checker.checks["test-cluster"]; ok {
		t.Error("expected cluster to be unregistered")
	}
}

func TestChecker_StartStop(t *testing.T) {
	cm := cluster.NewManager()
	checker := NewChecker(&Config{
		Interval: 100 * time.Millisecond,
		Timeout:  50 * time.Millisecond,
	}, cm)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	checker.Start(ctx)

	// Give it time to run
	time.Sleep(50 * time.Millisecond)

	checker.Stop()

	// Should not panic
}

func TestPassiveChecker_RecordFailure(t *testing.T) {
	pc := NewPassiveChecker(3, 10*time.Second, 30*time.Second)

	addr := "127.0.0.1:8080"

	// First two failures should not eject
	if pc.RecordFailure(addr) {
		t.Error("should not be ejected after 1 failure")
	}
	if pc.RecordFailure(addr) {
		t.Error("should not be ejected after 2 failures")
	}

	// Third failure should eject
	if !pc.RecordFailure(addr) {
		t.Error("should be ejected after 3 failures")
	}

	// Should be ejected
	if !pc.IsEjected(addr) {
		t.Error("should be ejected")
	}
}

func TestPassiveChecker_EjectionExpiry(t *testing.T) {
	pc := NewPassiveChecker(1, 10*time.Second, 50*time.Millisecond)

	addr := "127.0.0.1:8080"

	// One failure should eject
	pc.RecordFailure(addr)

	if !pc.IsEjected(addr) {
		t.Error("should be ejected")
	}

	// Wait for ejection to expire
	time.Sleep(100 * time.Millisecond)

	if pc.IsEjected(addr) {
		t.Error("should not be ejected after expiry")
	}
}

func TestPassiveChecker_WindowExpiry(t *testing.T) {
	pc := NewPassiveChecker(2, 50*time.Millisecond, 30*time.Second)

	addr := "127.0.0.1:8080"

	// One failure
	pc.RecordFailure(addr)

	// Wait for window to expire
	time.Sleep(100 * time.Millisecond)

	// This failure should not eject because old failure expired
	if pc.RecordFailure(addr) {
		t.Error("should not be ejected, old failure should have expired")
	}
}

func mustParsePort(s string) uint16 {
	var port uint16
	for _, c := range s {
		port = port*10 + uint16(c-'0')
	}
	return port
}
