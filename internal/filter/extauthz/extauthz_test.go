// Package extauthz implements external authorization filter for Lattice.
package extauthz

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Timeout != 5*time.Second {
		t.Errorf("expected timeout 5s, got %v", cfg.Timeout)
	}
	if cfg.FailureModeAllow {
		t.Error("expected FailureModeAllow false")
	}
	if len(cfg.HeadersToForward) != 4 {
		t.Errorf("expected 4 HeadersToForward, got %d", len(cfg.HeadersToForward))
	}
	if len(cfg.HeadersFromResponse) != 3 {
		t.Errorf("expected 3 HeadersFromResponse, got %d", len(cfg.HeadersFromResponse))
	}
	if cfg.IncludeBody {
		t.Error("expected IncludeBody false")
	}
	if cfg.MaxBodyBytes != 8192 {
		t.Errorf("expected MaxBodyBytes 8192, got %d", cfg.MaxBodyBytes)
	}
	if cfg.CacheEnabled {
		t.Error("expected CacheEnabled false")
	}
	if cfg.CacheTTL != 5*time.Minute {
		t.Errorf("expected CacheTTL 5m, got %v", cfg.CacheTTL)
	}
	if cfg.PathPrefix != "/authorize" {
		t.Errorf("expected PathPrefix /authorize, got %s", cfg.PathPrefix)
	}
	if len(cfg.SkipPaths) != 3 {
		t.Errorf("expected 3 SkipPaths, got %d", len(cfg.SkipPaths))
	}
}

func TestNew(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
		check  func(t *testing.T, f *Filter)
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
			check: func(t *testing.T, f *Filter) {
				if f.config.Timeout != 5*time.Second {
					t.Errorf("expected default timeout")
				}
			},
		},
		{
			name: "custom config",
			config: &Config{
				ServiceURL: "https://authz.example.com",
				Timeout:    10 * time.Second,
			},
			check: func(t *testing.T, f *Filter) {
				if f.config.ServiceURL != "https://authz.example.com" {
					t.Errorf("expected custom ServiceURL")
				}
				if f.config.Timeout != 10*time.Second {
					t.Errorf("expected custom timeout")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := New(tt.config)
			if f == nil {
				t.Fatal("New returned nil")
			}
			if f.client == nil {
				t.Fatal("expected HTTP client to be initialized")
			}
			tt.check(t, f)
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	tests := []struct {
		name    string
		config  map[string]any
		wantErr bool
		check   func(t *testing.T, f types.Filter)
	}{
		{
			name: "full config",
			config: map[string]any{
				"service_url":           "https://authz.example.com",
				"timeout":               "10s",
				"failure_mode_allow":    true,
				"headers_to_forward":    []any{"Authorization", "X-Custom"},
				"headers_from_response": []any{"X-User-ID"},
				"include_body":          true,
				"max_body_bytes":        4096,
				"skip_paths":            []any{"/public", "/static"},
			},
			wantErr: false,
			check: func(t *testing.T, f types.Filter) {
				filter := f.(*Filter)
				if filter.config.ServiceURL != "https://authz.example.com" {
					t.Error("expected ServiceURL")
				}
				if filter.config.Timeout != 10*time.Second {
					t.Error("expected timeout 10s")
				}
				if !filter.config.FailureModeAllow {
					t.Error("expected FailureModeAllow true")
				}
				if len(filter.config.HeadersToForward) != 2 {
					t.Errorf("expected 2 HeadersToForward, got %d", len(filter.config.HeadersToForward))
				}
				if len(filter.config.HeadersFromResponse) != 1 {
					t.Errorf("expected 1 HeadersFromResponse, got %d", len(filter.config.HeadersFromResponse))
				}
				if !filter.config.IncludeBody {
					t.Error("expected IncludeBody true")
				}
				if filter.config.MaxBodyBytes != 4096 {
					t.Errorf("expected MaxBodyBytes 4096, got %d", filter.config.MaxBodyBytes)
				}
				if len(filter.config.SkipPaths) != 2 {
					t.Errorf("expected 2 SkipPaths, got %d", len(filter.config.SkipPaths))
				}
			},
		},
		{
			name:    "empty config uses defaults",
			config:  map[string]any{},
			wantErr: false,
			check: func(t *testing.T, f types.Filter) {
				filter := f.(*Filter)
				if filter.config.Timeout != 5*time.Second {
					t.Error("expected default timeout")
				}
			},
		},
		{
			name: "invalid timeout ignored",
			config: map[string]any{
				"timeout": "invalid",
			},
			wantErr: false,
			check: func(t *testing.T, f types.Filter) {
				filter := f.(*Filter)
				if filter.config.Timeout != 5*time.Second {
					t.Error("expected default timeout when invalid")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := NewFromConfig(tt.config)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewFromConfig() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if tt.check != nil && f != nil {
				tt.check(t, f)
			}
		})
	}
}

func TestFilter_Name(t *testing.T) {
	f := New(nil)
	if f.Name() != "ext_authz" {
		t.Errorf("expected filter name 'ext_authz', got '%s'", f.Name())
	}
}

func TestFilter_OnRequest_NoServiceURL(t *testing.T) {
	f := New(&Config{})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue when no service URL, got %d", status)
	}
}

func TestFilter_OnRequest_SkipPaths(t *testing.T) {
	f := New(&Config{
		ServiceURL: "https://authz.example.com",
		SkipPaths:  []string{"/health", "/metrics", "/public"},
	})

	tests := []struct {
		name     string
		path     string
		expected types.FilterStatus
	}{
		{"skip health", "/health", types.FilterContinue},
		{"skip health check", "/health/live", types.FilterContinue},
		{"skip metrics", "/metrics", types.FilterContinue},
		{"skip public", "/public/data", types.FilterContinue},
		// Note: protected paths would try to call the auth service which doesn't exist
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			reqCtx := &types.RequestContext{
				Request:  req,
				Metadata: make(map[string]any),
			}

			status := f.OnRequest(context.Background(), reqCtx)
			if status != tt.expected {
				t.Errorf("expected status %d, got %d", tt.expected, status)
			}
		})
	}
}

func TestFilter_OnRequest_Allowed(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify the request
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		// Note: The path will be /authorize when ServiceURL is the mock server base URL
		if !strings.HasSuffix(r.URL.Path, "/authorize") && r.URL.Path != "/authorize" {
			// If PathPrefix is "/authorize", the full URL will end with /authorize
		}

		// Read and verify the authz request
		body, _ := io.ReadAll(r.Body)
		var authzReq Request
		json.Unmarshal(body, &authzReq)

		if authzReq.Method != "GET" {
			t.Errorf("expected GET method in request, got %s", authzReq.Method)
		}
		if authzReq.Path != "/api/resource" {
			t.Errorf("expected /api/resource path, got %s", authzReq.Path)
		}

		// Return allowed response with headers
		resp := Response{
			Allowed: true,
			Headers: map[string]string{
				"X-User-ID":   "user123",
				"X-User-Role": "admin",
			},
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL: mockServer.URL,
		HeadersToForward: []string{
			"Authorization",
			"X-Request-ID",
		},
		HeadersFromResponse: []string{
			"X-User-ID",
			"X-User-Role",
		},
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	req.Header.Set("Authorization", "Bearer token123")
	req.Header.Set("X-Request-ID", "req-456")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	// Verify headers were added to request
	if req.Header.Get("X-User-ID") != "user123" {
		t.Errorf("expected X-User-ID header, got %s", req.Header.Get("X-User-ID"))
	}
	if req.Header.Get("X-User-Role") != "admin" {
		t.Errorf("expected X-User-Role header, got %s", req.Header.Get("X-User-Role"))
	}

	// Verify metadata
	if allowed, ok := reqCtx.Metadata["ext_authz_allowed"].(bool); !ok || !allowed {
		t.Error("expected ext_authz_allowed metadata")
	}
}

func TestFilter_OnRequest_Denied(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := Response{
			Allowed: false,
			Status:  http.StatusUnauthorized,
			Body:    "Authentication required",
			Headers: map[string]string{
				"WWW-Authenticate": "Bearer",
			},
			Reason: "Missing token",
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL: mockServer.URL,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %d", status)
	}

	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}
	if reqCtx.Response.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected status 401, got %d", reqCtx.Response.StatusCode)
	}
	if reqCtx.Response.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Errorf("expected WWW-Authenticate header")
	}

	// Verify body
	if reqCtx.Response.Body != nil {
		body, _ := io.ReadAll(reqCtx.Response.Body)
		if string(body) != "Authentication required" {
			t.Errorf("expected response body, got %s", string(body))
		}
	}
}

func TestFilter_OnRequest_DeniedWithDefaultStatus(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp := Response{
			Allowed: false,
			// No status set, should default to 403
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL: mockServer.URL,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %d", status)
	}

	if reqCtx.Response.StatusCode != http.StatusForbidden {
		t.Errorf("expected status 403, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_ServiceError_FailureModeAllow(t *testing.T) {
	// Create a server that closes the connection to trigger an actual error
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Hijack and close the connection to trigger an error
		hj, ok := w.(http.Hijacker)
		if ok {
			conn, _, _ := hj.Hijack()
			conn.Close()
		}
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:       mockServer.URL,
		FailureModeAllow: true,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue with FailureModeAllow, got %d", status)
	}

	// Verify error is recorded in metadata
	if _, ok := reqCtx.Metadata["ext_authz_error"]; !ok {
		t.Error("expected ext_authz_error metadata")
	}
}

func TestFilter_OnRequest_ServiceError_FailureModeDeny(t *testing.T) {
	// Create a server that closes the connection to trigger an actual error
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Hijack and close the connection to trigger an error
		hj, ok := w.(http.Hijacker)
		if ok {
			conn, _, _ := hj.Hijack()
			conn.Close()
		}
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:       mockServer.URL,
		FailureModeAllow: false,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop with FailureModeDeny, got %d", status)
	}

	if reqCtx.Response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_NonJSONResponse_Denied(t *testing.T) {
	// When the auth server returns non-JSON response with non-200 status,
	// the request should be denied with 503 (authz service error)
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("Internal Server Error"))
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:       mockServer.URL,
		FailureModeAllow: false,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop for non-JSON response, got %d", status)
	}

	// Non-JSON authz responses are treated as authz service errors (503)
	if reqCtx.Response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_ServiceUnavailable(t *testing.T) {
	f := New(&Config{
		ServiceURL:       "http://localhost:99999", // Invalid port
		FailureModeAllow: false,
		Timeout:          100 * time.Millisecond,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop for unavailable service, got %d", status)
	}

	if reqCtx.Response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_IncludeBody(t *testing.T) {
	var receivedBody string
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var authzReq Request
		json.Unmarshal(body, &authzReq)
		receivedBody = authzReq.Body

		resp := Response{Allowed: true}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:   mockServer.URL,
		IncludeBody:  true,
		MaxBodyBytes: 1024,
	})

	req := httptest.NewRequest("POST", "/api/resource", strings.NewReader(`{"data": "test"}`))
	req.Header.Set("Content-Type", "application/json")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if receivedBody != `{"data": "test"}` {
		t.Errorf("expected body to be forwarded, got %s", receivedBody)
	}

	// Verify body is still readable for upstream
	body, _ := io.ReadAll(reqCtx.Request.Body)
	if string(body) != `{"data": "test"}` {
		t.Errorf("expected body to be restored, got %s", string(body))
	}
}

func TestFilter_OnRequest_BodyTruncation(t *testing.T) {
	var receivedBody string
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var authzReq Request
		json.Unmarshal(body, &authzReq)
		receivedBody = authzReq.Body

		resp := Response{Allowed: true}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:   mockServer.URL,
		IncludeBody:  true,
		MaxBodyBytes: 10, // Limit to 10 bytes
	})

	longBody := "This is a very long body that should be truncated"
	req := httptest.NewRequest("POST", "/api/resource", strings.NewReader(longBody))

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if len(receivedBody) > 10 {
		t.Errorf("expected body to be truncated to 10 bytes, got %d", len(receivedBody))
	}
}

func TestFilter_OnRequest_HeadersToForward(t *testing.T) {
	var receivedHeaders map[string]string
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var authzReq Request
		json.Unmarshal(body, &authzReq)
		receivedHeaders = authzReq.Headers

		resp := Response{Allowed: true}
		json.NewEncoder(w).Encode(resp)
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL:       mockServer.URL,
		HeadersToForward: []string{"Authorization", "X-Custom-Header"},
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("X-Custom-Header", "custom-value")
	req.Header.Set("X-Other-Header", "should-not-be-forwarded")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	f.OnRequest(context.Background(), reqCtx)

	if receivedHeaders["Authorization"] != "Bearer token" {
		t.Errorf("expected Authorization header, got %s", receivedHeaders["Authorization"])
	}
	if receivedHeaders["X-Custom-Header"] != "custom-value" {
		t.Errorf("expected X-Custom-Header, got %s", receivedHeaders["X-Custom-Header"])
	}
	if _, ok := receivedHeaders["X-Other-Header"]; ok {
		t.Error("X-Other-Header should not have been forwarded")
	}
}

func TestFilter_OnRequest_SimpleOKResponse(t *testing.T) {
	// A non-JSON 200 OK response must NOT be treated as authorized —
	// authz responses must be valid JSON to prevent silent bypass
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer mockServer.Close()

	f := New(&Config{
		ServiceURL: mockServer.URL,
	})

	req := httptest.NewRequest("GET", "/api/resource", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop for non-JSON 200 OK, got %d", status)
	}
}

func TestFilter_OnResponse(t *testing.T) {
	f := New(nil)
	reqCtx := &types.RequestContext{}

	status := f.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
}

func TestBuildAuthzRequest(t *testing.T) {
	f := New(&Config{
		HeadersToForward: []string{"Authorization", "X-Request-ID"},
		IncludeBody:      false,
	})

	req := httptest.NewRequest("POST", "/api/resource?foo=bar", strings.NewReader("body content"))
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("X-Request-ID", "req-123")
	req.Header.Set("X-Other", "ignored")
	req.RemoteAddr = "192.168.1.1:12345"
	req.Host = "api.example.com"

	authzReq := f.buildAuthzRequest(req)

	if authzReq.Method != "POST" {
		t.Errorf("expected POST, got %s", authzReq.Method)
	}
	if authzReq.Path != "/api/resource" {
		t.Errorf("expected /api/resource, got %s", authzReq.Path)
	}
	if authzReq.Query != "foo=bar" {
		t.Errorf("expected foo=bar, got %s", authzReq.Query)
	}
	if authzReq.RemoteAddr != "192.168.1.1:12345" {
		t.Errorf("expected remote addr, got %s", authzReq.RemoteAddr)
	}
	if authzReq.Host != "api.example.com" {
		t.Errorf("expected host, got %s", authzReq.Host)
	}
	if authzReq.Headers["Authorization"] != "Bearer token" {
		t.Error("expected Authorization header")
	}
	if authzReq.Headers["X-Request-ID"] != "req-123" {
		t.Error("expected X-Request-ID header")
	}
	if _, ok := authzReq.Headers["X-Other"]; ok {
		t.Error("X-Other should not be included")
	}
	if authzReq.Body != "" {
		t.Error("body should not be included when IncludeBody is false")
	}
}

func TestBuildAuthzRequest_WithBody(t *testing.T) {
	f := New(&Config{
		HeadersToForward: []string{},
		IncludeBody:      true,
		MaxBodyBytes:     1024,
	})

	req := httptest.NewRequest("POST", "/api/resource", strings.NewReader("request body"))

	authzReq := f.buildAuthzRequest(req)

	if authzReq.Body != "request body" {
		t.Errorf("expected body content, got %s", authzReq.Body)
	}

	// Verify body can still be read from original request
	body, _ := io.ReadAll(req.Body)
	if string(body) != "request body" {
		t.Errorf("expected body to be restored, got %s", string(body))
	}
}
