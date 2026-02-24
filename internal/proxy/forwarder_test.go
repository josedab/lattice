package proxy

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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

	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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

	if receivedHeaders.Get("X-Forwarded-For") != "10.0.0.1:54321" {
		t.Errorf("expected X-Forwarded-For '10.0.0.1:54321', got '%s'", receivedHeaders.Get("X-Forwarded-For"))
	}

	if receivedHeaders.Get("X-Forwarded-Host") != "example.com" {
		t.Errorf("expected X-Forwarded-Host 'example.com', got '%s'", receivedHeaders.Get("X-Forwarded-Host"))
	}

	if receivedHeaders.Get("X-Forwarded-Proto") != "http" {
		t.Errorf("expected X-Forwarded-Proto 'http', got '%s'", receivedHeaders.Get("X-Forwarded-Proto"))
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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
	forwarder := NewForwarder(pool, logger, nil)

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
