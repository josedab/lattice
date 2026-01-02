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
