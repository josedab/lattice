package cors

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	filter := New(&Config{
		AllowOrigins:     []string{"https://example.com", "*"},
		AllowMethods:     []string{"GET", "POST"},
		AllowHeaders:     []string{"Authorization", "Content-Type"},
		ExposeHeaders:    []string{"X-Custom"},
		AllowCredentials: true,
		MaxAge:           3600,
	})

	if filter == nil {
		t.Fatal("expected non-nil filter")
	}
	if filter.Name() != "cors" {
		t.Errorf("expected name 'cors', got %s", filter.Name())
	}
	if len(filter.config.AllowOrigins) != 2 {
		t.Errorf("expected 2 origins, got %d", len(filter.config.AllowOrigins))
	}
}

func TestFilter_OnRequest_NoOrigin(t *testing.T) {
	filter := New(&Config{AllowOrigins: []string{"*"}})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for request without Origin")
	}
}

func TestFilter_OnRequest_Preflight(t *testing.T) {
	filter := New(&Config{
		AllowOrigins:     []string{"https://example.com"},
		AllowMethods:     []string{"GET", "POST"},
		AllowHeaders:     []string{"Authorization"},
		AllowCredentials: true,
	})

	req := httptest.NewRequest("OPTIONS", "/test", nil)
	req.Header.Set("Origin", "https://example.com")
	req.Header.Set("Access-Control-Request-Method", "POST")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop for preflight")
	}
	if reqCtx.Response == nil {
		t.Fatal("expected response")
	}
	if reqCtx.Response.StatusCode != http.StatusNoContent {
		t.Errorf("expected 204, got %d", reqCtx.Response.StatusCode)
	}
	if reqCtx.Response.Header.Get("Access-Control-Allow-Origin") != "https://example.com" {
		t.Error("expected Access-Control-Allow-Origin header")
	}
}

func TestFilter_OnRequest_NotAllowed(t *testing.T) {
	filter := New(&Config{AllowOrigins: []string{"https://allowed.com"}})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Origin", "https://notallowed.com")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue (no CORS headers added for unallowed origin)")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{
		AllowOrigins:     []string{"https://example.com"},
		AllowMethods:     []string{"GET"},
		ExposeHeaders:    []string{"X-Custom"},
		AllowCredentials: true,
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Origin", "https://example.com")

	reqCtx := &types.RequestContext{
		Request:  req,
		Response: &http.Response{Header: make(http.Header)},
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
	if reqCtx.Response.Header.Get("Access-Control-Allow-Origin") != "https://example.com" {
		t.Error("expected CORS headers on response")
	}
	if reqCtx.Response.Header.Get("Access-Control-Allow-Credentials") != "true" {
		t.Error("expected credentials header")
	}
}

func TestFilter_OnResponse_NoResponse(t *testing.T) {
	filter := New(&Config{AllowOrigins: []string{"*"}})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: nil,
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue when no response")
	}
}

func TestFilter_OnRequest_Wildcard(t *testing.T) {
	filter := New(&Config{AllowOrigins: []string{"*"}})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Origin", "https://any-origin.com")

	reqCtx := &types.RequestContext{
		Request:  req,
		Response: &http.Response{Header: make(http.Header)},
		Metadata: make(map[string]any),
	}

	// For non-OPTIONS requests, OnRequest should continue
	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for non-preflight request")
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(&Config{
		AllowOrigins: []string{"https://example.com", "https://api.example.com"},
		AllowMethods: []string{"GET", "POST", "PUT", "DELETE"},
		AllowHeaders: []string{"Content-Type", "Authorization"},
		MaxAge:       3600,
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Metadata: make(map[string]any),
		}
		reqCtx.Request.Header.Set("Origin", "https://example.com")
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

func BenchmarkFilter_Preflight(b *testing.B) {
	filter := New(&Config{
		AllowOrigins: []string{"https://example.com"},
		AllowMethods: []string{"GET", "POST", "PUT", "DELETE"},
		AllowHeaders: []string{"Content-Type", "Authorization"},
		MaxAge:       3600,
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("OPTIONS", "/api/users", nil)
		req.Header.Set("Origin", "https://example.com")
		req.Header.Set("Access-Control-Request-Method", "POST")

		reqCtx := &types.RequestContext{
			Request:  req,
			Metadata: make(map[string]any),
		}
		filter.OnRequest(ctx, reqCtx)
	}
}

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg == nil {
		t.Fatal("expected non-nil config")
	}
	if len(cfg.AllowOrigins) != 1 || cfg.AllowOrigins[0] != "*" {
		t.Errorf("expected allow_origins [*], got %v", cfg.AllowOrigins)
	}
	if len(cfg.AllowMethods) != 6 {
		t.Errorf("expected 6 allow methods, got %d", len(cfg.AllowMethods))
	}
	if len(cfg.AllowHeaders) != 3 {
		t.Errorf("expected 3 allow headers, got %d", len(cfg.AllowHeaders))
	}
	if len(cfg.ExposeHeaders) != 0 {
		t.Errorf("expected 0 expose headers, got %d", len(cfg.ExposeHeaders))
	}
	if cfg.AllowCredentials != false {
		t.Error("expected allow_credentials to be false by default")
	}
	if cfg.MaxAge != 86400 {
		t.Errorf("expected max_age 86400, got %d", cfg.MaxAge)
	}
}

func TestNewFromConfig(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]any
		check  func(*testing.T, *Filter)
	}{
		{
			name:   "empty config uses defaults",
			config: map[string]any{},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.AllowOrigins) != 1 || f.config.AllowOrigins[0] != "*" {
					t.Error("expected default allow_origins")
				}
			},
		},
		{
			name: "allow_origins",
			config: map[string]any{
				"allow_origins": []any{"https://example.com", "https://api.example.com"},
			},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.AllowOrigins) != 2 {
					t.Errorf("expected 2 origins, got %d", len(f.config.AllowOrigins))
				}
				if f.config.AllowOrigins[0] != "https://example.com" {
					t.Errorf("expected first origin https://example.com, got %s", f.config.AllowOrigins[0])
				}
			},
		},
		{
			name: "allow_methods",
			config: map[string]any{
				"allow_methods": []any{"GET", "POST", "PUT"},
			},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.AllowMethods) != 3 {
					t.Errorf("expected 3 methods, got %d", len(f.config.AllowMethods))
				}
			},
		},
		{
			name: "allow_headers",
			config: map[string]any{
				"allow_headers": []any{"Authorization", "Content-Type", "X-Custom"},
			},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.AllowHeaders) != 3 {
					t.Errorf("expected 3 headers, got %d", len(f.config.AllowHeaders))
				}
			},
		},
		{
			name: "expose_headers",
			config: map[string]any{
				"expose_headers": []any{"X-Custom-Response", "X-Request-ID"},
			},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.ExposeHeaders) != 2 {
					t.Errorf("expected 2 expose headers, got %d", len(f.config.ExposeHeaders))
				}
			},
		},
		{
			name: "allow_credentials true",
			config: map[string]any{
				"allow_credentials": true,
			},
			check: func(t *testing.T, f *Filter) {
				if !f.config.AllowCredentials {
					t.Error("expected allow_credentials to be true")
				}
			},
		},
		{
			name: "allow_credentials false",
			config: map[string]any{
				"allow_credentials": false,
			},
			check: func(t *testing.T, f *Filter) {
				if f.config.AllowCredentials {
					t.Error("expected allow_credentials to be false")
				}
			},
		},
		{
			name: "max_age int",
			config: map[string]any{
				"max_age": 7200,
			},
			check: func(t *testing.T, f *Filter) {
				if f.config.MaxAge != 7200 {
					t.Errorf("expected max_age 7200, got %d", f.config.MaxAge)
				}
			},
		},
		{
			name: "max_age float64",
			config: map[string]any{
				"max_age": float64(3600.0),
			},
			check: func(t *testing.T, f *Filter) {
				if f.config.MaxAge != 3600 {
					t.Errorf("expected max_age 3600, got %d", f.config.MaxAge)
				}
			},
		},
		{
			name: "all options",
			config: map[string]any{
				"allow_origins":     []any{"https://example.com"},
				"allow_methods":     []any{"GET", "POST"},
				"allow_headers":     []any{"Authorization"},
				"expose_headers":    []any{"X-Custom"},
				"allow_credentials": true,
				"max_age":           3600,
			},
			check: func(t *testing.T, f *Filter) {
				if len(f.config.AllowOrigins) != 1 {
					t.Errorf("expected 1 origin, got %d", len(f.config.AllowOrigins))
				}
				if len(f.config.AllowMethods) != 2 {
					t.Errorf("expected 2 methods, got %d", len(f.config.AllowMethods))
				}
				if len(f.config.AllowHeaders) != 1 {
					t.Errorf("expected 1 header, got %d", len(f.config.AllowHeaders))
				}
				if len(f.config.ExposeHeaders) != 1 {
					t.Errorf("expected 1 expose header, got %d", len(f.config.ExposeHeaders))
				}
				if !f.config.AllowCredentials {
					t.Error("expected allow_credentials true")
				}
				if f.config.MaxAge != 3600 {
					t.Errorf("expected max_age 3600, got %d", f.config.MaxAge)
				}
			},
		},
		{
			name: "non-string values in arrays are skipped",
			config: map[string]any{
				"allow_origins": []any{"https://example.com", 123, true, "https://other.com"},
			},
			check: func(t *testing.T, f *Filter) {
				// Only string values should be included
				if len(f.config.AllowOrigins) != 2 {
					t.Errorf("expected 2 origins (non-strings skipped), got %d", len(f.config.AllowOrigins))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter, err := NewFromConfig(tt.config)
			if err != nil {
				t.Fatalf("NewFromConfig failed: %v", err)
			}

			f, ok := filter.(*Filter)
			if !ok {
				t.Fatal("expected *Filter type")
			}

			tt.check(t, f)
		})
	}
}

func TestNew_NilConfig(t *testing.T) {
	filter := New(nil)

	if filter == nil {
		t.Fatal("expected non-nil filter")
	}
	// Should use default config
	if len(filter.config.AllowOrigins) != 1 || filter.config.AllowOrigins[0] != "*" {
		t.Error("expected default allow_origins when nil config passed")
	}
}

func TestFilter_setCORSHeaders_AllOptions(t *testing.T) {
	filter := New(&Config{
		AllowOrigins:     []string{"https://example.com"},
		AllowMethods:     []string{"GET", "POST"},
		AllowHeaders:     []string{"Authorization", "Content-Type"},
		ExposeHeaders:    []string{"X-Custom", "X-Request-ID"},
		AllowCredentials: true,
		MaxAge:           7200,
	})

	h := make(http.Header)
	filter.setCORSHeaders(h, "https://example.com")

	if h.Get("Access-Control-Allow-Origin") != "https://example.com" {
		t.Error("expected Access-Control-Allow-Origin")
	}
	if h.Get("Access-Control-Allow-Credentials") != "true" {
		t.Error("expected Access-Control-Allow-Credentials")
	}
	if h.Get("Access-Control-Allow-Methods") != "GET, POST" {
		t.Errorf("expected 'GET, POST', got %s", h.Get("Access-Control-Allow-Methods"))
	}
	if h.Get("Access-Control-Allow-Headers") != "Authorization, Content-Type" {
		t.Errorf("expected 'Authorization, Content-Type', got %s", h.Get("Access-Control-Allow-Headers"))
	}
	if h.Get("Access-Control-Expose-Headers") != "X-Custom, X-Request-ID" {
		t.Errorf("expected 'X-Custom, X-Request-ID', got %s", h.Get("Access-Control-Expose-Headers"))
	}
	if h.Get("Access-Control-Max-Age") != "7200" {
		t.Errorf("expected '7200', got %s", h.Get("Access-Control-Max-Age"))
	}
}

func TestFilter_setCORSHeaders_NoCredentials(t *testing.T) {
	filter := New(&Config{
		AllowOrigins:     []string{"*"},
		AllowCredentials: false,
	})

	h := make(http.Header)
	filter.setCORSHeaders(h, "https://example.com")

	if h.Get("Access-Control-Allow-Credentials") != "" {
		t.Error("expected no Access-Control-Allow-Credentials header when false")
	}
}

func TestFilter_setCORSHeaders_NoMaxAge(t *testing.T) {
	filter := New(&Config{
		AllowOrigins: []string{"*"},
		MaxAge:       0,
	})

	h := make(http.Header)
	filter.setCORSHeaders(h, "https://example.com")

	if h.Get("Access-Control-Max-Age") != "" {
		t.Error("expected no Access-Control-Max-Age header when 0")
	}
}

func TestFilter_OnResponse_NoOrigin(t *testing.T) {
	filter := New(&Config{AllowOrigins: []string{"*"}})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{Header: make(http.Header)},
		Metadata: make(map[string]any),
	}
	// No Origin header set

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for request without Origin")
	}
	if reqCtx.Response.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Error("expected no CORS headers when no Origin")
	}
}
