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

func TestChecker_GetHealth(t *testing.T) {
	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	// Get health for non-existent cluster
	_, ok := c.GetHealth("non-existent", "localhost:8080")
	if ok {
		t.Error("expected health not to be found")
	}

	// Register and create health entry
	c.RegisterCluster("test-cluster", nil)
	check := c.getOrCreateCheck("test-cluster")
	c.getOrCreateHealth(check, "localhost:8080")

	// Get health for existing entry
	health, ok := c.GetHealth("test-cluster", "localhost:8080")
	if !ok {
		t.Error("expected health to be found")
	}
	if health == nil {
		t.Error("expected health object to be returned")
	}
}

func TestChecker_TCPCheckWithPayload(t *testing.T) {
	// Create echo server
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
			// Echo back what we receive
			buf := make([]byte, 1024)
			n, _ := conn.Read(buf)
			conn.Write(buf[:n])
			conn.Close()
		}
	}()

	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	host, port, _ := net.SplitHostPort(listener.Addr().String())
	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	ctx := context.Background()

	// Test with send/receive
	cfg := &types.TCPHealthCheck{
		Send:    []byte("PING"),
		Receive: []byte("PING"),
	}
	err = c.tcpCheck(ctx, ep, cfg, time.Second)
	if err != nil {
		t.Errorf("expected TCP check with send/receive to succeed: %v", err)
	}

	// Test with wrong expected response
	cfg.Receive = []byte("PONG")
	err = c.tcpCheck(ctx, ep, cfg, time.Second)
	if err == nil {
		t.Error("expected TCP check to fail with wrong expected response")
	}
}

func TestChecker_UpdateHealth(t *testing.T) {
	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: "localhost",
		Port:    8080,
	}

	health := &endpointHealth{}
	cfg := &types.HealthCheckConfig{
		HealthyThreshold:   2,
		UnhealthyThreshold: 2,
	}

	// Record successes
	c.updateHealth(ep, health, nil, cfg)
	if health.consecutiveSuccesses != 1 {
		t.Errorf("expected 1 success, got %d", health.consecutiveSuccesses)
	}

	c.updateHealth(ep, health, nil, cfg)
	if health.consecutiveSuccesses != 2 {
		t.Errorf("expected 2 successes, got %d", health.consecutiveSuccesses)
	}

	// Endpoint should now be healthy
	if !ep.IsHealthy() {
		t.Error("expected endpoint to be healthy")
	}

	// Record failures
	c.updateHealth(ep, health, net.ErrClosed, cfg)
	if health.consecutiveFailures != 1 {
		t.Errorf("expected 1 failure, got %d", health.consecutiveFailures)
	}
	if health.consecutiveSuccesses != 0 {
		t.Errorf("expected successes to be reset, got %d", health.consecutiveSuccesses)
	}

	c.updateHealth(ep, health, net.ErrClosed, cfg)
	// Endpoint should now be unhealthy
	if ep.IsHealthy() {
		t.Error("expected endpoint to be unhealthy")
	}
}

func TestPassiveChecker_RecordSuccess(t *testing.T) {
	p := NewPassiveChecker(3, time.Minute, 30*time.Second)

	// Record failures
	ejected := p.RecordFailure("10.0.0.1:8080")
	if ejected {
		t.Error("should not be ejected after 1 failure")
	}

	ejected = p.RecordFailure("10.0.0.1:8080")
	if ejected {
		t.Error("should not be ejected after 2 failures")
	}

	ejected = p.RecordFailure("10.0.0.1:8080")
	if !ejected {
		t.Error("should be ejected after 3 failures")
	}

	// Check ejection status
	if !p.IsEjected("10.0.0.1:8080") {
		t.Error("endpoint should be ejected")
	}

	// Non-existent endpoint should not be ejected
	if p.IsEjected("10.0.0.2:8080") {
		t.Error("unknown endpoint should not be ejected")
	}

	// Record success (doesn't immediately un-eject)
	p.RecordSuccess("10.0.0.1:8080")
	if !p.IsEjected("10.0.0.1:8080") {
		t.Error("endpoint should still be ejected after success")
	}
}

func TestChecker_GRPCHealthCheck(t *testing.T) {
	// Skip gRPC check - requires actual gRPC server
	// This is a placeholder for when gRPC health check is implemented
	t.Skip("gRPC health check requires gRPC server")
}

func TestChecker_WithCustomConfig(t *testing.T) {
	cm := cluster.NewManager()

	cfg := &Config{
		Interval:           5 * time.Second,
		Timeout:            2 * time.Second,
		HealthyThreshold:   1,
		UnhealthyThreshold: 1,
	}

	c := NewChecker(cfg, cm)
	if c.config.Interval != 5*time.Second {
		t.Errorf("expected custom interval, got %v", c.config.Interval)
	}
	if c.config.HealthyThreshold != 1 {
		t.Errorf("expected healthy threshold 1, got %d", c.config.HealthyThreshold)
	}
}

func TestChecker_MultipleClusterRegistration(t *testing.T) {
	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	// Register multiple clusters
	c.RegisterCluster("cluster-1", nil)
	c.RegisterCluster("cluster-2", nil)
	c.RegisterCluster("cluster-3", nil)

	c.mu.RLock()
	count := len(c.checks)
	c.mu.RUnlock()

	if count != 3 {
		t.Errorf("expected 3 clusters registered, got %d", count)
	}

	// Unregister one
	c.UnregisterCluster("cluster-2")

	c.mu.RLock()
	count = len(c.checks)
	c.mu.RUnlock()

	if count != 2 {
		t.Errorf("expected 2 clusters after unregister, got %d", count)
	}

	// Unregister non-existent (should not panic)
	c.UnregisterCluster("non-existent")
}

func TestChecker_HTTPCheckWithHost(t *testing.T) {
	// Create test server that checks Host header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "custom-host.example.com" {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())

	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	ctx := context.Background()

	// Test with custom Host header
	cfg := &types.HTTPHealthCheck{
		Path: "/health",
		Host: "custom-host.example.com",
	}
	err := c.httpCheck(ctx, ep, cfg, time.Second)
	if err != nil {
		t.Errorf("expected health check to succeed with custom Host: %v", err)
	}
}

func TestChecker_ContextCancellation(t *testing.T) {
	// Create a slow server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Second)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	host, port, _ := net.SplitHostPort(server.Listener.Addr().String())

	cm := cluster.NewManager()
	c := NewChecker(nil, cm)

	ep := &cluster.Endpoint{
		Address: host,
		Port:    mustParsePort(port),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	cfg := &types.HTTPHealthCheck{
		Path: "/health",
	}

	err := c.httpCheck(ctx, ep, cfg, 5*time.Second)
	if err == nil {
		t.Error("expected health check to fail due to context cancellation")
	}
}
