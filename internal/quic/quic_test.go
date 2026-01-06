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
