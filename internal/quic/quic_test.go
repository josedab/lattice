package quic

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// generateTestCert generates a self-signed certificate for testing.
func generateTestCert() (*tls.Certificate, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Lattice Test"},
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return nil, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}

	return &cert, nil
}

func TestDefaultServerConfig(t *testing.T) {
	config := DefaultServerConfig()

	if config.Address != ":443" {
		t.Errorf("expected address :443, got %s", config.Address)
	}

	if config.MaxIdleTimeout != 30*time.Second {
		t.Errorf("expected 30s idle timeout, got %v", config.MaxIdleTimeout)
	}

	if config.MaxIncomingStreams != 100 {
		t.Errorf("expected 100 max streams, got %d", config.MaxIncomingStreams)
	}

	if !config.Enable0RTT {
		t.Error("expected 0-RTT to be enabled by default")
	}
}

func TestDefaultClientConfig(t *testing.T) {
	config := DefaultClientConfig()

	if config.MaxIdleTimeout != 30*time.Second {
		t.Errorf("expected 30s idle timeout, got %v", config.MaxIdleTimeout)
	}

	if !config.Enable0RTT {
		t.Error("expected 0-RTT to be enabled by default")
	}

	if len(config.TLSConfig.NextProtos) == 0 || config.TLSConfig.NextProtos[0] != "h3" {
		t.Error("expected h3 in NextProtos")
	}
}

func TestNewServer(t *testing.T) {
	// Without TLS should fail
	_, err := NewServer(&ServerConfig{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err == nil {
		t.Error("expected error without TLS config")
	}

	// With TLS should succeed
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate test cert: %v", err)
	}

	config := DefaultServerConfig()
	config.TLSConfig = &tls.Config{
		Certificates: []tls.Certificate{*cert},
	}

	server, err := NewServer(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	if server == nil {
		t.Fatal("server is nil")
	}
}

func TestNewClient(t *testing.T) {
	client := NewClient(nil) // Default config
	if client == nil {
		t.Fatal("client is nil")
	}

	stats := client.GetStats()
	if stats.TotalRequests != 0 {
		t.Errorf("expected 0 requests, got %d", stats.TotalRequests)
	}
}

func TestConnectionPool(t *testing.T) {
	pool := NewConnectionPool(nil)
	if pool == nil {
		t.Fatal("pool is nil")
	}

	// Get a client
	client, err := pool.GetClient("example.com")
	if err != nil {
		t.Fatalf("failed to get client: %v", err)
	}

	if client == nil {
		t.Fatal("client is nil")
	}

	// Check stats
	stats := pool.GetStats()
	if stats.TotalCreated != 1 {
		t.Errorf("expected 1 created, got %d", stats.TotalCreated)
	}
	if stats.ActiveConnections != 1 {
		t.Errorf("expected 1 active, got %d", stats.ActiveConnections)
	}

	// Release client
	pool.ReleaseClient("example.com")

	stats = pool.GetStats()
	if stats.IdleConnections != 1 {
		t.Errorf("expected 1 idle, got %d", stats.IdleConnections)
	}

	// Get same client (should reuse)
	client2, err := pool.GetClient("example.com")
	if err != nil {
		t.Fatalf("failed to get client: %v", err)
	}

	if client2 != client {
		t.Error("expected to reuse client")
	}

	stats = pool.GetStats()
	if stats.ConnectionReuse != 1 {
		t.Errorf("expected 1 reuse, got %d", stats.ConnectionReuse)
	}

	// Close pool
	err = pool.Close()
	if err != nil {
		t.Errorf("failed to close pool: %v", err)
	}
}

func TestConnectionPool_CleanupIdle(t *testing.T) {
	config := DefaultPoolConfig()
	config.IdleTimeout = 100 * time.Millisecond

	pool := NewConnectionPool(config)

	// Get and release a client
	_, err := pool.GetClient("example.com")
	if err != nil {
		t.Fatalf("failed to get client: %v", err)
	}
	pool.ReleaseClient("example.com")

	// Wait for idle timeout
	time.Sleep(150 * time.Millisecond)

	// Cleanup
	pool.CleanupIdle()

	stats := pool.GetStats()
	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active after cleanup, got %d", stats.ActiveConnections)
	}
	if stats.TotalClosed != 1 {
		t.Errorf("expected 1 closed, got %d", stats.TotalClosed)
	}
}

func TestTransport(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	config := DefaultTransportConfig()
	config.ServerConfig = nil // Don't start server for unit test

	transport, err := NewTransport(config, handler)
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}

	if transport == nil {
		t.Fatal("transport is nil")
	}

	stats := transport.GetStats()
	if stats.HTTP3Requests != 0 {
		t.Errorf("expected 0 requests, got %d", stats.HTTP3Requests)
	}
}

func TestUpstreamChecker(t *testing.T) {
	checker := NewUpstreamChecker(time.Minute)
	if checker == nil {
		t.Fatal("checker is nil")
	}

	// Record a result
	checker.recordResult("example.com", true)

	// Should return cached result
	if !checker.SupportsHTTP3("example.com") {
		t.Error("expected HTTP/3 support")
	}
}

func TestServerStats(t *testing.T) {
	stats := NewServerStats()

	stats.ActiveConnections.Add(5)
	stats.TotalRequests.Add(100)
	stats.TotalBytes.Add(1024)

	if stats.ActiveConnections.Load() != 5 {
		t.Errorf("expected 5 active, got %d", stats.ActiveConnections.Load())
	}

	if stats.TotalRequests.Load() != 100 {
		t.Errorf("expected 100 requests, got %d", stats.TotalRequests.Load())
	}

	if stats.TotalBytes.Load() != 1024 {
		t.Errorf("expected 1024 bytes, got %d", stats.TotalBytes.Load())
	}
}

func TestStatsResponseWriter(t *testing.T) {
	stats := NewServerStats()
	rec := httptest.NewRecorder()

	w := &statsResponseWriter{
		ResponseWriter: rec,
		stats:          stats,
	}

	// Write should update stats
	n, err := w.Write([]byte("test body"))
	if err != nil {
		t.Fatalf("write failed: %v", err)
	}

	if n != 9 {
		t.Errorf("expected 9 bytes written, got %d", n)
	}

	if stats.TotalBytes.Load() != 9 {
		t.Errorf("expected 9 bytes in stats, got %d", stats.TotalBytes.Load())
	}

	if w.statusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.statusCode)
	}
}

func TestServerLatencyRecording(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	config := DefaultServerConfig()
	config.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}

	server, err := NewServer(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Test latency buckets
	testCases := []struct {
		duration time.Duration
		bucket   int
	}{
		{500 * time.Microsecond, 0}, // <1ms
		{3 * time.Millisecond, 1},   // <5ms
		{8 * time.Millisecond, 2},   // <10ms
		{30 * time.Millisecond, 3},  // <50ms
		{80 * time.Millisecond, 4},  // <100ms
		{300 * time.Millisecond, 5}, // <500ms
		{800 * time.Millisecond, 6}, // <1s
		{2 * time.Second, 7},        // >1s
	}

	for _, tc := range testCases {
		server.recordLatency(tc.duration)
	}

	stats := server.GetStats()
	for i, expected := range []int64{1, 1, 1, 1, 1, 1, 1, 1} {
		if stats.LatencyHistogram[i] != expected {
			t.Errorf("bucket %d: expected %d, got %d", i, expected, stats.LatencyHistogram[i])
		}
	}
}

func TestTransportWithFallback(t *testing.T) {
	config := DefaultTransportConfig()
	config.FallbackEnabled = true
	config.PreferHTTP3 = false // Force fallback for testing
	config.ServerConfig = nil

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}

	// Create a test request
	req, _ := http.NewRequest("GET", "https://example.com/test", nil)

	// This will fail (no actual server) but should exercise fallback logic
	_, err = transport.RoundTrip(req)
	// Error is expected since we don't have a real server

	// Check stats show fallback was used (or would be)
	stats := transport.GetStats()
	// PreferHTTP3 is false, so no HTTP/3 attempts
	if stats.HTTP3Requests != 0 {
		t.Errorf("expected 0 HTTP/3 requests with PreferHTTP3=false, got %d", stats.HTTP3Requests)
	}
}

func TestClientStats(t *testing.T) {
	client := NewClient(nil)

	// Initially all zero
	stats := client.GetStats()
	if stats.TotalRequests != 0 {
		t.Errorf("expected 0 total, got %d", stats.TotalRequests)
	}
	if stats.SuccessfulRequests != 0 {
		t.Errorf("expected 0 successful, got %d", stats.SuccessfulRequests)
	}
	if stats.FailedRequests != 0 {
		t.Errorf("expected 0 failed, got %d", stats.FailedRequests)
	}

	client.Close()
}

func TestPoolConfig(t *testing.T) {
	config := DefaultPoolConfig()

	if config.MaxConnectionsPerHost != 10 {
		t.Errorf("expected 10 max connections per host, got %d", config.MaxConnectionsPerHost)
	}

	if config.ConnectionTimeout != 10*time.Second {
		t.Errorf("expected 10s connection timeout, got %v", config.ConnectionTimeout)
	}

	if config.IdleTimeout != 60*time.Second {
		t.Errorf("expected 60s idle timeout, got %v", config.IdleTimeout)
	}
}

func TestAltSvcHandler(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	handler := &altSvcHandler{
		next:   inner,
		altSvc: `h3=":443"; ma=86400`,
	}

	req := httptest.NewRequest("GET", "/test", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	altSvc := rec.Header().Get("Alt-Svc")
	if altSvc != `h3=":443"; ma=86400` {
		t.Errorf("unexpected Alt-Svc header: %s", altSvc)
	}
}

func BenchmarkConnectionPool_GetClient(b *testing.B) {
	pool := NewConnectionPool(nil)
	defer pool.Close()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		client, _ := pool.GetClient("example.com")
		_ = client
		pool.ReleaseClient("example.com")
	}
}

func BenchmarkServerStats_Record(b *testing.B) {
	stats := NewServerStats()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		stats.TotalRequests.Add(1)
		stats.TotalBytes.Add(1024)
	}
}

func BenchmarkLatencyRecording(b *testing.B) {
	cert, _ := generateTestCert()
	config := DefaultServerConfig()
	config.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}
	server, _ := NewServer(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		server.recordLatency(5 * time.Millisecond)
	}
}

func TestTransportStart(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err = transport.Start(ctx)
	if err != nil {
		t.Fatalf("failed to start transport: %v", err)
	}

	if !transport.running.Load() {
		t.Error("transport should be running")
	}

	err = transport.Close()
	if err != nil {
		t.Errorf("failed to close transport: %v", err)
	}
}

// Additional edge case tests

func TestServerConfig_Custom(t *testing.T) {
	config := &ServerConfig{
		Address:                        ":8443",
		MaxIdleTimeout:                 60 * time.Second,
		MaxIncomingStreams:             200,
		MaxIncomingUniStreams:          50,
		InitialStreamReceiveWindow:     1024 * 1024,
		InitialConnectionReceiveWindow: 2 * 1024 * 1024,
		Enable0RTT:                     false,
		AltSvcHeader:                   `h3=":8443"; ma=3600`,
	}

	if config.Address != ":8443" {
		t.Errorf("expected address :8443, got %s", config.Address)
	}

	if config.MaxIdleTimeout != 60*time.Second {
		t.Errorf("expected 60s idle timeout, got %v", config.MaxIdleTimeout)
	}

	if config.MaxIncomingStreams != 200 {
		t.Errorf("expected 200 max streams, got %d", config.MaxIncomingStreams)
	}

	if config.Enable0RTT {
		t.Error("expected 0-RTT to be disabled")
	}
}

func TestConnectionPool_MultipleHosts(t *testing.T) {
	pool := NewConnectionPool(nil)
	defer pool.Close()

	// Get clients for different hosts
	client1, err := pool.GetClient("host1.example.com")
	if err != nil {
		t.Fatalf("failed to get client for host1: %v", err)
	}

	client2, err := pool.GetClient("host2.example.com")
	if err != nil {
		t.Fatalf("failed to get client for host2: %v", err)
	}

	if client1 == client2 {
		t.Error("expected different clients for different hosts")
	}

	stats := pool.GetStats()
	if stats.TotalCreated != 2 {
		t.Errorf("expected 2 created, got %d", stats.TotalCreated)
	}
	if stats.ActiveConnections != 2 {
		t.Errorf("expected 2 active, got %d", stats.ActiveConnections)
	}
}

func TestConnectionPool_MaxConnections(t *testing.T) {
	config := DefaultPoolConfig()
	config.MaxConnectionsPerHost = 2

	pool := NewConnectionPool(config)
	defer pool.Close()

	// Get max number of clients
	_, err := pool.GetClient("example.com")
	if err != nil {
		t.Fatalf("failed to get first client: %v", err)
	}

	_, err = pool.GetClient("example.com")
	if err != nil {
		t.Fatalf("failed to get second client: %v", err)
	}

	stats := pool.GetStats()
	if stats.TotalCreated != 2 {
		t.Errorf("expected 2 created, got %d", stats.TotalCreated)
	}
}

func TestUpstreamChecker_Expiry(t *testing.T) {
	checker := NewUpstreamChecker(100 * time.Millisecond)

	// Record a result
	checker.recordResult("example.com", true)

	// Should be cached
	if !checker.SupportsHTTP3("example.com") {
		t.Error("expected HTTP/3 support to be cached")
	}

	// Wait for cache expiry
	time.Sleep(150 * time.Millisecond)

	// After expiry, should return false (unknown)
	if checker.SupportsHTTP3("example.com") {
		t.Error("expected cache to be expired")
	}
}

func TestUpstreamChecker_NoSupport(t *testing.T) {
	checker := NewUpstreamChecker(time.Minute)

	// Record negative result
	checker.recordResult("legacy.example.com", false)

	// Should return false
	if checker.SupportsHTTP3("legacy.example.com") {
		t.Error("expected no HTTP/3 support")
	}
}

func TestUpstreamChecker_UnknownHost(t *testing.T) {
	checker := NewUpstreamChecker(time.Minute)

	// Unknown host should return false
	if checker.SupportsHTTP3("unknown.example.com") {
		t.Error("expected false for unknown host")
	}
}

func TestStatsResponseWriter_Header(t *testing.T) {
	stats := NewServerStats()
	rec := httptest.NewRecorder()

	w := &statsResponseWriter{
		ResponseWriter: rec,
		stats:          stats,
	}

	// Set header
	w.Header().Set("X-Test", "value")

	// Write header with custom status
	w.WriteHeader(http.StatusCreated)

	if w.statusCode != http.StatusCreated {
		t.Errorf("expected status 201, got %d", w.statusCode)
	}

	if rec.Header().Get("X-Test") != "value" {
		t.Error("expected header to be set")
	}
}

func TestStatsResponseWriter_MultipleWrites(t *testing.T) {
	stats := NewServerStats()
	rec := httptest.NewRecorder()

	w := &statsResponseWriter{
		ResponseWriter: rec,
		stats:          stats,
	}

	// Write multiple times
	w.Write([]byte("part1"))
	w.Write([]byte("part2"))
	w.Write([]byte("part3"))

	// Total should be 15 bytes (5 + 5 + 5)
	if stats.TotalBytes.Load() != 15 {
		t.Errorf("expected 15 bytes, got %d", stats.TotalBytes.Load())
	}
}

func TestServerStats_LatencyHistogram(t *testing.T) {
	stats := NewServerStats()

	if len(stats.latencyHistogram) != 8 {
		t.Errorf("expected 8 buckets, got %d", len(stats.latencyHistogram))
	}

	// All buckets should be zero initially
	for i, v := range stats.latencyHistogram {
		if v != 0 {
			t.Errorf("bucket %d should be 0, got %d", i, v)
		}
	}
}

func TestServerStats_AtomicOperations(t *testing.T) {
	stats := NewServerStats()

	// Test concurrent operations
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func() {
			stats.ActiveConnections.Add(1)
			stats.TotalRequests.Add(1)
			stats.TotalBytes.Add(100)
			done <- true
		}()
	}

	// Wait for all goroutines
	for i := 0; i < 10; i++ {
		<-done
	}

	if stats.ActiveConnections.Load() != 10 {
		t.Errorf("expected 10 active, got %d", stats.ActiveConnections.Load())
	}
	if stats.TotalRequests.Load() != 10 {
		t.Errorf("expected 10 requests, got %d", stats.TotalRequests.Load())
	}
	if stats.TotalBytes.Load() != 1000 {
		t.Errorf("expected 1000 bytes, got %d", stats.TotalBytes.Load())
	}
}

func TestTransportConfig_Defaults(t *testing.T) {
	config := DefaultTransportConfig()

	if !config.FallbackEnabled {
		t.Error("expected fallback to be enabled by default")
	}

	if !config.PreferHTTP3 {
		t.Error("expected HTTP/3 preference by default")
	}

	if config.ServerConfig == nil {
		t.Error("expected server config to be set")
	}

	if config.PoolConfig == nil {
		t.Error("expected pool config to be set")
	}
}

func TestClientConfig_Custom(t *testing.T) {
	config := &ClientConfig{
		MaxIdleTimeout:         60 * time.Second,
		Enable0RTT:             false,
		MaxResponseHeaderBytes: 1024 * 1024,
		DisableCompression:     true,
		TLSConfig:              &tls.Config{},
	}

	if config.MaxIdleTimeout != 60*time.Second {
		t.Errorf("expected 60s timeout, got %v", config.MaxIdleTimeout)
	}

	if config.Enable0RTT {
		t.Error("expected 0-RTT disabled")
	}

	if config.MaxResponseHeaderBytes != 1024*1024 {
		t.Errorf("expected 1MB max header bytes, got %d", config.MaxResponseHeaderBytes)
	}

	if !config.DisableCompression {
		t.Error("expected compression to be disabled")
	}
}

func TestPoolStats_InitialValues(t *testing.T) {
	pool := NewConnectionPool(nil)
	defer pool.Close()

	stats := pool.GetStats()

	if stats.TotalCreated != 0 {
		t.Errorf("expected 0 created initially, got %d", stats.TotalCreated)
	}
	if stats.TotalClosed != 0 {
		t.Errorf("expected 0 closed initially, got %d", stats.TotalClosed)
	}
	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active initially, got %d", stats.ActiveConnections)
	}
	if stats.IdleConnections != 0 {
		t.Errorf("expected 0 idle initially, got %d", stats.IdleConnections)
	}
	if stats.ConnectionReuse != 0 {
		t.Errorf("expected 0 reuse initially, got %d", stats.ConnectionReuse)
	}
}

func TestServer_GetStats(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	config := DefaultServerConfig()
	config.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}

	server, err := NewServer(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	stats := server.GetStats()

	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active connections, got %d", stats.ActiveConnections)
	}
	if stats.TotalRequests != 0 {
		t.Errorf("expected 0 requests, got %d", stats.TotalRequests)
	}
	// ServerStatsSnapshot.Uptime should be set from stats.StartTime
	if stats.Uptime < 0 {
		t.Error("expected non-negative uptime")
	}
}

func TestTransport_Stats(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	stats := transport.GetStats()

	if stats.HTTP3Requests != 0 {
		t.Errorf("expected 0 HTTP/3 requests, got %d", stats.HTTP3Requests)
	}
	if stats.FallbackRequests != 0 {
		t.Errorf("expected 0 fallback requests, got %d", stats.FallbackRequests)
	}
}

func TestServer_Shutdown_NotRunning(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	config := DefaultServerConfig()
	config.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}

	server, err := NewServer(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// Shutdown when not running should return nil
	err = server.Shutdown(context.Background())
	if err != nil {
		t.Errorf("expected nil error for shutdown when not running, got %v", err)
	}
}

func TestTransport_GetServerStats_NilServer(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil // No server configured

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	// Should return nil when no server configured
	stats := transport.GetServerStats()
	if stats != nil {
		t.Error("expected nil server stats when no server configured")
	}
}

func TestTransport_GetServerStats_WithServer(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	config := DefaultTransportConfig()
	config.ServerConfig.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	// Should return non-nil stats when server configured
	stats := transport.GetServerStats()
	if stats == nil {
		t.Error("expected non-nil server stats when server configured")
	}
}

func TestTransport_GetPoolStats(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	stats := transport.GetPoolStats()

	// Initial pool stats should be zero
	if stats.TotalCreated != 0 {
		t.Errorf("expected 0 total created, got %d", stats.TotalCreated)
	}
	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active connections, got %d", stats.ActiveConnections)
	}
}

func TestTransport_Start_AlreadyRunning(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start first time
	err = transport.Start(ctx)
	if err != nil {
		t.Fatalf("failed to start transport: %v", err)
	}

	// Start again should return error
	err = transport.Start(ctx)
	if err == nil {
		t.Error("expected error when starting already running transport")
	}
}

func TestTransport_FallbackDisabled(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil
	config.FallbackEnabled = false
	config.PreferHTTP3 = true

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	// Create a request to a non-existent server
	req, _ := http.NewRequest("GET", "https://nonexistent.example.com/test", nil)

	// This will fail and should return error since fallback is disabled
	_, err = transport.RoundTrip(req)
	if err == nil {
		t.Error("expected error when HTTP/3 fails and fallback is disabled")
	}

	// Error should mention fallback disabled
	if err != nil && !containsString(err.Error(), "fallback disabled") {
		t.Errorf("expected error to mention fallback disabled, got: %v", err)
	}
}

func containsString(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsSubstring(s, substr))
}

func containsSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestNewListener(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	tlsConfig := &tls.Config{Certificates: []tls.Certificate{*cert}}

	tests := []struct {
		name    string
		config  *ListenerConfig
		wantErr bool
	}{
		{
			name: "valid config with Alt-Svc",
			config: &ListenerConfig{
				Address:       ":8443",
				TLSConfig:     tlsConfig,
				Handler:       http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
				AltSvcEnabled: true,
			},
			wantErr: false,
		},
		{
			name: "valid config without Alt-Svc",
			config: &ListenerConfig{
				Address:       ":8443",
				TLSConfig:     tlsConfig,
				Handler:       http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
				AltSvcEnabled: false,
			},
			wantErr: false,
		},
		{
			name: "valid config with custom HTTP3Config",
			config: &ListenerConfig{
				Address:   ":8443",
				TLSConfig: tlsConfig,
				Handler:   http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
				HTTP3Config: &ServerConfig{
					MaxIdleTimeout:     60 * time.Second,
					MaxIncomingStreams: 200,
				},
			},
			wantErr: false,
		},
		{
			name: "missing TLS config",
			config: &ListenerConfig{
				Address: ":8443",
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := NewListener(tt.config)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewListener() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && listener == nil {
				t.Error("expected non-nil listener")
			}
		})
	}
}

func TestListener_Shutdown(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	tlsConfig := &tls.Config{Certificates: []tls.Certificate{*cert}}

	listener, err := NewListener(&ListenerConfig{
		Address:   ":18443",
		TLSConfig: tlsConfig,
		Handler:   http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}),
	})
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}

	// Shutdown without starting should work
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	err = listener.Shutdown(ctx)
	// Error is expected since servers weren't started, but it should not panic
	_ = err
}

func TestClient_Get(t *testing.T) {
	client := NewClient(nil)
	defer client.Close()

	// Get with invalid URL should fail
	_, err := client.Get("invalid-url")
	if err == nil {
		t.Error("expected error for invalid URL")
	}

	// Get with valid but non-existent URL should fail
	_, err = client.Get("https://nonexistent.example.com:12345/path")
	if err == nil {
		t.Error("expected error for non-existent server")
	}

	// Stats should reflect failed requests
	stats := client.GetStats()
	if stats.FailedRequests == 0 {
		t.Error("expected failed requests to be recorded")
	}
}

func TestClient_Post(t *testing.T) {
	client := NewClient(nil)
	defer client.Close()

	// Post with invalid URL should fail
	_, err := client.Post("invalid-url", "application/json", nil)
	if err == nil {
		t.Error("expected error for invalid URL")
	}

	// Post with valid but non-existent URL should fail
	_, err = client.Post("https://nonexistent.example.com:12345/path", "application/json", nil)
	if err == nil {
		t.Error("expected error for non-existent server")
	}

	// Stats should reflect failed requests
	stats := client.GetStats()
	if stats.FailedRequests == 0 {
		t.Error("expected failed requests to be recorded")
	}
}

func TestConnectionTracker(t *testing.T) {
	tracker := newConnectionTracker()

	if tracker == nil {
		t.Fatal("expected non-nil tracker")
	}

	if len(tracker.connections) != 0 {
		t.Errorf("expected empty connections map, got %d", len(tracker.connections))
	}
}

func TestPooledClient_InUse(t *testing.T) {
	pool := NewConnectionPool(nil)
	defer pool.Close()

	// Get a client
	client1, _ := pool.GetClient("example.com")

	// Get another client for same host (should create new one since first is in use)
	client2, _ := pool.GetClient("example.com")

	// Both should be valid
	if client1 == nil || client2 == nil {
		t.Error("expected both clients to be valid")
	}

	stats := pool.GetStats()
	if stats.TotalCreated < 1 {
		t.Errorf("expected at least 1 created, got %d", stats.TotalCreated)
	}
}

func TestTransport_Close_WithServer(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	config := DefaultTransportConfig()
	config.ServerConfig.TLSConfig = &tls.Config{Certificates: []tls.Certificate{*cert}}

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}

	// Close should work without error
	err = transport.Close()
	if err != nil {
		t.Errorf("unexpected error closing transport: %v", err)
	}
}

func TestTransport_RoundTrip_NoPreferHTTP3(t *testing.T) {
	config := DefaultTransportConfig()
	config.ServerConfig = nil
	config.PreferHTTP3 = false

	transport, err := NewTransport(config, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer transport.Close()

	// Create a request
	req, _ := http.NewRequest("GET", "https://example.com/test", nil)

	// Will fail but exercises the non-HTTP3 path
	_, err = transport.RoundTrip(req)
	// Error is expected since we can't actually connect
	_ = err

	stats := transport.GetStats()
	// When PreferHTTP3 is false, no HTTP/3 requests should be attempted
	if stats.HTTP3Requests != 0 {
		t.Errorf("expected 0 HTTP/3 requests when PreferHTTP3=false, got %d", stats.HTTP3Requests)
	}
}

func TestServerConfig_AllFields(t *testing.T) {
	config := &ServerConfig{
		Address:                        ":9443",
		MaxIdleTimeout:                 45 * time.Second,
		MaxIncomingStreams:             150,
		MaxIncomingUniStreams:          75,
		InitialStreamReceiveWindow:     1024 * 1024,
		InitialConnectionReceiveWindow: 2 * 1024 * 1024,
		Enable0RTT:                     false,
		AltSvcHeader:                   `h3=":9443"; ma=3600`,
	}

	if config.MaxIncomingUniStreams != 75 {
		t.Errorf("expected 75 uni streams, got %d", config.MaxIncomingUniStreams)
	}

	if config.InitialStreamReceiveWindow != 1024*1024 {
		t.Errorf("expected 1MB stream window, got %d", config.InitialStreamReceiveWindow)
	}

	if config.InitialConnectionReceiveWindow != 2*1024*1024 {
		t.Errorf("expected 2MB connection window, got %d", config.InitialConnectionReceiveWindow)
	}
}

func TestUpstreamChecker_CheckHost(t *testing.T) {
	checker := NewUpstreamChecker(time.Minute)

	// Checking a non-existent host should return false
	result := checker.SupportsHTTP3("nonexistent.invalid.example")
	if result {
		t.Error("expected false for non-existent host")
	}

	// Should be recorded as not supported
	checker.mu.RLock()
	supported, ok := checker.supported["nonexistent.invalid.example"]
	checker.mu.RUnlock()

	if !ok {
		t.Error("expected host to be recorded")
	}
	if supported {
		t.Error("expected host to be recorded as not supported")
	}
}
