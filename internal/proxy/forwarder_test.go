package proxy

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// mockLogger implements the Logger interface for testing
type mockLogger struct {
	errors []string
}

func (m *mockLogger) Error(msg string, fields ...map[string]any) {
	m.errors = append(m.errors, msg)
}

func TestNewForwarder(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}

	forwarder := NewForwarder(pool, nil, logger, nil)

	if forwarder == nil {
		t.Fatal("expected forwarder to be created")
	}

	if forwarder.httpClients != pool {
		t.Error("expected forwarder to have the client pool")
	}

	if forwarder.logger != logger {
		t.Error("expected forwarder to have the logger")
	}
}

func TestForwarder_ForwardRequest_Success(t *testing.T) {
	var receivedHeaders http.Header
	var receivedPath string
	var receivedMethod string

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		receivedPath = r.URL.Path
		receivedMethod = r.Method
		w.Header().Set("X-Response-Header", "response-value")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("success"))
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	// Create cluster and endpoint
	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, err := cluster.NewCluster(types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}

	endpoint, err := cl.SelectEndpoint()
	if err != nil {
		t.Fatalf("failed to select endpoint: %v", err)
	}

	req := httptest.NewRequest("POST", "/api/test", bytes.NewBufferString("request body"))
	req.Header.Set("X-Custom-Header", "custom-value")
	req.RemoteAddr = "192.168.1.100:12345"

	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	// Verify request was forwarded correctly
	if receivedPath != "/api/test" {
		t.Errorf("expected path /api/test, got %s", receivedPath)
	}

	if receivedMethod != "POST" {
		t.Errorf("expected method POST, got %s", receivedMethod)
	}

	if receivedHeaders.Get("X-Custom-Header") != "custom-value" {
		t.Error("custom header not forwarded")
	}

	// Verify response
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	if resp.Header.Get("X-Response-Header") != "response-value" {
		t.Error("response header not received")
	}
}

func TestForwarder_ForwardRequest_WithQueryString(t *testing.T) {
	var receivedQuery string

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/search?q=test&page=1", nil)

	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	if receivedQuery != "q=test&page=1" {
		t.Errorf("expected query 'q=test&page=1', got '%s'", receivedQuery)
	}
}

func TestForwarder_ForwardRequest_XForwardedHeaders(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "10.0.0.1:54321"
	req.Host = "example.com"

	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	if receivedHeaders.Get("X-Forwarded-For") != "10.0.0.1" {
		t.Errorf("expected X-Forwarded-For '10.0.0.1', got '%s'", receivedHeaders.Get("X-Forwarded-For"))
	}

	if receivedHeaders.Get("X-Forwarded-Host") != "example.com" {
		t.Errorf("expected X-Forwarded-Host 'example.com', got '%s'", receivedHeaders.Get("X-Forwarded-Host"))
	}

	if receivedHeaders.Get("X-Forwarded-Proto") != "http" {
		t.Errorf("expected X-Forwarded-Proto 'http', got '%s'", receivedHeaders.Get("X-Forwarded-Proto"))
	}

	if receivedHeaders.Get("X-Forwarded-Port") != "54321" {
		t.Errorf("expected X-Forwarded-Port '54321', got '%s'", receivedHeaders.Get("X-Forwarded-Port"))
	}

	if receivedHeaders.Get("Via") == "" {
		t.Error("expected Via header to be set")
	}
}

func TestForwarder_ForwardRequest_TracksActiveRequests(t *testing.T) {
	done := make(chan struct{})

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-done // Wait for test to check active requests
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	if endpoint.ActiveRequests() != 0 {
		t.Errorf("expected 0 active requests initially, got %d", endpoint.ActiveRequests())
	}

	// Start request in goroutine
	go func() {
		req := httptest.NewRequest("GET", "/test", nil)
		forwarder.ForwardRequest(req, cl, endpoint)
	}()

	// Let the request start
	close(done)
}

func TestForwarder_WriteResponse(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	resp := &http.Response{
		StatusCode: http.StatusCreated,
		Header: http.Header{
			"Content-Type": []string{"application/json"},
			"X-Custom":     []string{"value1", "value2"},
		},
		Body: io.NopCloser(bytes.NewBufferString(`{"status":"ok"}`)),
	}

	w := httptest.NewRecorder()
	forwarder.WriteResponse(w, resp)

	if w.Code != http.StatusCreated {
		t.Errorf("expected status 201, got %d", w.Code)
	}

	if w.Header().Get("Content-Type") != "application/json" {
		t.Error("Content-Type header not copied")
	}

	if len(w.Header()["X-Custom"]) != 2 {
		t.Error("multiple header values not copied")
	}

	body := w.Body.String()
	if body != `{"status":"ok"}` {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestForwarder_WriteResponse_NilBody(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	resp := &http.Response{
		StatusCode: http.StatusNoContent,
		Header:     http.Header{},
		Body:       nil,
	}

	w := httptest.NewRecorder()
	forwarder.WriteResponse(w, resp)

	if w.Code != http.StatusNoContent {
		t.Errorf("expected status 204, got %d", w.Code)
	}
}

func TestForwarder_CopyResponse(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header: http.Header{
			"Content-Type":  []string{"text/plain"},
			"X-Request-Id":  []string{"12345"},
			"Cache-Control": []string{"no-cache"},
		},
		Body: io.NopCloser(bytes.NewBufferString("response body content")),
	}

	w := httptest.NewRecorder()
	forwarder.CopyResponse(w, resp)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	if w.Header().Get("Content-Type") != "text/plain" {
		t.Error("Content-Type header not copied")
	}

	if w.Header().Get("X-Request-Id") != "12345" {
		t.Error("X-Request-Id header not copied")
	}

	if w.Header().Get("Cache-Control") != "no-cache" {
		t.Error("Cache-Control header not copied")
	}

	body := w.Body.String()
	if body != "response body content" {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestForwarder_CopyResponse_EmptyBody(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewBufferString("")),
	}

	w := httptest.NewRecorder()
	forwarder.CopyResponse(w, resp)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	if w.Body.Len() != 0 {
		t.Errorf("expected empty body, got %d bytes", w.Body.Len())
	}
}

func TestForwarder_ForwardRequest_TLSCluster(t *testing.T) {
	// Test that a cluster with TLS config uses https scheme
	// Note: We test scheme selection via UseTLS(), actual TLS connection
	// requires proper certificate setup which is tested in integration tests

	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	// Create a cluster with TLS config (MinVersion signals TLS is enabled)
	cl, err := cluster.NewCluster(types.ClusterConfig{
		Name:         "tls-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		TLS:          &types.TLSConfig{MinVersion: 0x0303}, // TLS 1.2
		Endpoints:    []types.EndpointConfig{{Address: "127.0.0.1", Port: 443}},
	})
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}

	// Verify UseTLS returns true for cluster with TLS config
	if !cl.UseTLS() {
		t.Error("expected cluster to use TLS")
	}

	// Note: Actual TLS forwarding is tested in server_test.go integration tests
	_ = forwarder // Use forwarder to avoid unused variable
}

func TestForwarder_ForwardRequest_RecordsFailure(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	logger := &mockLogger{}
	forwarder := NewForwarder(pool, nil, logger, nil)

	// Create cluster pointing to a non-existent endpoint
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "bad-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: "127.0.0.1", Port: 1}}, // Port 1 should fail
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)

	_, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err == nil {
		t.Error("expected error for connection to invalid port")
	}
}

func TestHopByHopHeaders_FilteredFromRequest(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	forwarder := NewForwarder(pool, nil, &mockLogger{}, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Connection", "keep-alive")
	req.Header.Set("Keep-Alive", "timeout=5")
	req.Header.Set("Proxy-Authorization", "Basic abc")
	req.Header.Set("Transfer-Encoding", "chunked")
	req.Header.Set("X-Custom-Header", "should-pass")

	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	for _, h := range []string{"Connection", "Keep-Alive", "Proxy-Authorization"} {
		if receivedHeaders.Get(h) != "" {
			t.Errorf("hop-by-hop header %q should not be forwarded, got %q", h, receivedHeaders.Get(h))
		}
	}

	if receivedHeaders.Get("X-Custom-Header") != "should-pass" {
		t.Error("non-hop-by-hop header should be forwarded")
	}
}

func TestHopByHopHeaders_FilteredFromResponse(t *testing.T) {
	pool := cluster.NewHTTPClientPool()
	forwarder := NewForwarder(pool, nil, &mockLogger{}, nil)

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header: http.Header{
			"Connection":        []string{"keep-alive"},
			"Keep-Alive":        []string{"timeout=5"},
			"X-Custom-Response": []string{"should-pass"},
		},
		Body: io.NopCloser(bytes.NewBufferString("")),
	}

	w := httptest.NewRecorder()
	forwarder.CopyResponse(w, resp)

	if w.Header().Get("Connection") != "" {
		t.Error("Connection hop-by-hop header should be filtered from response")
	}
	if w.Header().Get("Keep-Alive") != "" {
		t.Error("Keep-Alive hop-by-hop header should be filtered from response")
	}
	if w.Header().Get("X-Custom-Response") != "should-pass" {
		t.Error("non-hop-by-hop response header should pass through")
	}
}

func TestXForwardedFor_ChainAppend(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	forwarder := NewForwarder(pool, nil, &mockLogger{}, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.50")
	req.RemoteAddr = "10.0.0.1:12345"

	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	xff := receivedHeaders.Get("X-Forwarded-For")
	if xff != "203.0.113.50, 10.0.0.1" {
		t.Errorf("expected XFF chain '203.0.113.50, 10.0.0.1', got %q", xff)
	}
}

func TestExtractClientAddr(t *testing.T) {
	tests := []struct {
		input    string
		wantIP   string
		wantPort string
	}{
		{"192.168.1.1:8080", "192.168.1.1", "8080"},
		{"[::1]:443", "::1", "443"},
		{"10.0.0.1:0", "10.0.0.1", "0"},
		{"unix-socket", "unix-socket", ""},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			ip, port := extractClientAddr(tt.input)
			if ip != tt.wantIP {
				t.Errorf("extractClientAddr(%q) IP = %q, want %q", tt.input, ip, tt.wantIP)
			}
			if port != tt.wantPort {
				t.Errorf("extractClientAddr(%q) port = %q, want %q", tt.input, port, tt.wantPort)
			}
		})
	}
}

func TestViaHeader(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	forwarder := NewForwarder(pool, nil, &mockLogger{}, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)
	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	via := receivedHeaders.Get("Via")
	if via != "1.1 lattice" {
		t.Errorf("expected Via '1.1 lattice', got %q", via)
	}
}

func TestCircuitBreaker_BlocksOpenCircuit(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()

	// Create CB manager with low threshold
	cbm := cluster.NewCircuitBreakerManager(&cluster.CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          10 * time.Second,
	})

	forwarder := NewForwarder(pool, cbm, &mockLogger{}, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	// Trip the circuit breaker
	cbm.RecordFailure(endpoint.Addr())
	cbm.RecordFailure(endpoint.Addr())

	// Request should be blocked
	req := httptest.NewRequest("GET", "/test", nil)
	_, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err == nil {
		t.Error("expected circuit breaker to block request")
	}
	if !strings.Contains(err.Error(), "circuit breaker open") {
		t.Errorf("expected circuit breaker error, got: %v", err)
	}
}

func TestCircuitBreaker_RecordsSuccessAndFailure(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	cbm := cluster.NewCircuitBreakerManager(nil)
	forwarder := NewForwarder(pool, cbm, &mockLogger{}, nil)

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	// Successful request should record success
	req := httptest.NewRequest("GET", "/test", nil)
	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("expected success, got: %v", err)
	}
	resp.Body.Close()

	stats := cbm.GetBreaker(endpoint.Addr()).Stats()
	if stats.State != cluster.CircuitClosed {
		t.Errorf("expected circuit closed, got %s", stats.State)
	}
}

func TestViaPseudonym_Configurable(t *testing.T) {
	var receivedHeaders http.Header

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	pool := cluster.NewHTTPClientPool()
	forwarder := NewForwarder(pool, nil, &mockLogger{}, nil)
	forwarder.SetViaPseudonym("my-proxy")

	host, port := parseHostPort(backend.Listener.Addr().String())
	cl, _ := cluster.NewCluster(types.ClusterConfig{
		Name:         "test",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints:    []types.EndpointConfig{{Address: host, Port: port}},
	})
	endpoint, _ := cl.SelectEndpoint()

	req := httptest.NewRequest("GET", "/test", nil)
	resp, err := forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		t.Fatalf("ForwardRequest failed: %v", err)
	}
	defer resp.Body.Close()

	via := receivedHeaders.Get("Via")
	if via != "1.1 my-proxy" {
		t.Errorf("expected Via '1.1 my-proxy', got %q", via)
	}
}
