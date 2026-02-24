package filter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/filter/accesslog"
	"github.com/lattice-proxy/lattice/internal/filter/circuitbreaker"
	"github.com/lattice-proxy/lattice/internal/filter/compression"
	"github.com/lattice-proxy/lattice/internal/filter/cors"
	"github.com/lattice-proxy/lattice/internal/filter/header"
	"github.com/lattice-proxy/lattice/internal/filter/ratelimit"
	"github.com/lattice-proxy/lattice/internal/filter/retry"
	"github.com/lattice-proxy/lattice/internal/filter/sizelimit"
	"github.com/lattice-proxy/lattice/internal/filter/timeout"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// BenchmarkFilterChain_Empty benchmarks an empty filter chain.
func BenchmarkFilterChain_Empty(b *testing.B) {
	chain := &Chain{filters: []types.Filter{}}
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.ProcessRequest(ctx, reqCtx)
		chain.ProcessResponse(ctx, reqCtx)
	}
}

// BenchmarkFilterChain_Single benchmarks a single filter.
func BenchmarkFilterChain_Single(b *testing.B) {
	chain := &Chain{
		filters: []types.Filter{
			&noopFilter{},
		},
	}
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.ProcessRequest(ctx, reqCtx)
		chain.ProcessResponse(ctx, reqCtx)
	}
}

// BenchmarkFilterChain_Multiple benchmarks multiple filters.
func BenchmarkFilterChain_Multiple(b *testing.B) {
	chain := &Chain{
		filters: []types.Filter{
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
		},
	}
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.ProcessRequest(ctx, reqCtx)
		chain.ProcessResponse(ctx, reqCtx)
	}
}

// BenchmarkFilterChain_RealWorld benchmarks a realistic filter chain.
func BenchmarkFilterChain_RealWorld(b *testing.B) {
	rlFilter := ratelimit.New(&ratelimit.Config{RequestsPerSecond: 10000, Burst: 1000})
	defer rlFilter.Stop()

	chain := &Chain{
		filters: []types.Filter{
			rlFilter,
			timeout.New(&timeout.Config{Timeout: 30 * time.Second}),
			retry.New(&retry.Config{MaxRetries: 3}),
			header.New(&header.Config{RequestAdd: map[string]string{"X-Request-ID": "bench"}}),
		},
	}
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.ProcessRequest(ctx, reqCtx)
		chain.ProcessResponse(ctx, reqCtx)
	}
}

// BenchmarkFilterChain_Parallel benchmarks concurrent filter chain execution.
func BenchmarkFilterChain_Parallel(b *testing.B) {
	rlFilter := ratelimit.New(&ratelimit.Config{RequestsPerSecond: 100000, Burst: 10000})
	defer rlFilter.Stop()

	chain := &Chain{
		filters: []types.Filter{
			rlFilter,
			timeout.New(&timeout.Config{Timeout: 30 * time.Second}),
			header.New(&header.Config{RequestAdd: map[string]string{"X-Request-ID": "bench"}}),
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			reqCtx := createBenchmarkContext()
			chain.ProcessRequest(ctx, reqCtx)
			chain.ProcessResponse(ctx, reqCtx)
		}
	})
}

// BenchmarkRateLimitFilter benchmarks rate limit filter.
func BenchmarkRateLimitFilter(b *testing.B) {
	filter := ratelimit.New(&ratelimit.Config{
		RequestsPerSecond: 100000,
		Burst:             10000,
	})
	defer filter.Stop()

	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		filter.OnRequest(ctx, reqCtx)
	}
}

// BenchmarkRateLimitFilter_Parallel benchmarks concurrent rate limiting.
func BenchmarkRateLimitFilter_Parallel(b *testing.B) {
	filter := ratelimit.New(&ratelimit.Config{
		RequestsPerSecond: 1000000,
		Burst:             100000,
	})
	defer filter.Stop()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			reqCtx := createBenchmarkContext()
			filter.OnRequest(ctx, reqCtx)
		}
	})
}

// BenchmarkHeaderFilter benchmarks header manipulation.
func BenchmarkHeaderFilter(b *testing.B) {
	filter := header.New(&header.Config{
		RequestAdd: map[string]string{
			"X-Request-ID":    "bench-request",
			"X-Forwarded-For": "127.0.0.1",
			"X-Real-IP":       "127.0.0.1",
		},
		ResponseAdd: map[string]string{
			"X-Response-Time": "10ms",
			"X-Served-By":     "bench-node",
		},
	})
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkCompressionFilter_SmallBody benchmarks compression with small body.
func BenchmarkCompressionFilter_SmallBody(b *testing.B) {
	filter := compression.New(&compression.Config{
		MinSize: 100,
		Level:   6,
		Types:   []string{"application/json"},
	})

	body := []byte(`{"message": "Hello, World!", "status": "ok", "timestamp": 1234567890}`)
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := createBenchmarkContextWithResponse("application/json", body)
		reqCtx.Metadata["accept_encoding"] = "gzip"
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkCompressionFilter_LargeBody benchmarks compression with large body.
func BenchmarkCompressionFilter_LargeBody(b *testing.B) {
	filter := compression.New(&compression.Config{
		MinSize: 100,
		Level:   6,
		Types:   []string{"application/json"},
	})

	// Create a large JSON body
	var buf bytes.Buffer
	buf.WriteString(`{"data": [`)
	for i := 0; i < 1000; i++ {
		if i > 0 {
			buf.WriteString(",")
		}
		buf.WriteString(`{"id": 1, "name": "test", "value": 12345}`)
	}
	buf.WriteString(`]}`)
	body := buf.Bytes()
	ctx := context.Background()

	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := createBenchmarkContextWithResponse("application/json", body)
		reqCtx.Metadata["accept_encoding"] = "gzip"
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkCircuitBreakerFilter benchmarks circuit breaker.
func BenchmarkCircuitBreakerFilter(b *testing.B) {
	filter := circuitbreaker.New(&circuitbreaker.Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
	})
	reqCtx := createBenchmarkContext()
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkCircuitBreakerFilter_Parallel benchmarks concurrent circuit breaker access.
func BenchmarkCircuitBreakerFilter_Parallel(b *testing.B) {
	filter := circuitbreaker.New(&circuitbreaker.Config{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			reqCtx := createBenchmarkContext()
			filter.OnRequest(ctx, reqCtx)
			filter.OnResponse(ctx, reqCtx)
		}
	})
}

// BenchmarkCORSFilter benchmarks CORS handling.
func BenchmarkCORSFilter(b *testing.B) {
	filter := cors.New(&cors.Config{
		AllowOrigins:     []string{"https://example.com", "https://api.example.com"},
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE"},
		AllowHeaders:     []string{"Content-Type", "Authorization"},
		AllowCredentials: false,
		MaxAge:           3600,
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := createBenchmarkContext()
		reqCtx.Request.Header.Set("Origin", "https://example.com")
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkCORSFilter_Preflight benchmarks CORS preflight handling.
func BenchmarkCORSFilter_Preflight(b *testing.B) {
	filter := cors.New(&cors.Config{
		AllowOrigins:     []string{"https://example.com"},
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE"},
		AllowHeaders:     []string{"Content-Type", "Authorization"},
		AllowCredentials: false,
		MaxAge:           3600,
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

// BenchmarkSizeLimitFilter benchmarks size limiting.
func BenchmarkSizeLimitFilter(b *testing.B) {
	filter := sizelimit.New(&sizelimit.Config{
		MaxBodySize: 10 * 1024 * 1024,
	})

	body := make([]byte, 1024)
	for i := range body {
		body[i] = byte(i % 256)
	}
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("POST", "/api/data", bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		reqCtx := &types.RequestContext{
			Request:  req,
			Metadata: make(map[string]any),
		}
		filter.OnRequest(ctx, reqCtx)
	}
}

// BenchmarkAccessLogFilter benchmarks access logging.
func BenchmarkAccessLogFilter(b *testing.B) {
	filter := accesslog.New(&accesslog.Config{
		Format: "json",
		Output: "discard",
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := createBenchmarkContextWithResponse("application/json", []byte(`{"ok": true}`))
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

// BenchmarkManager_CreateChain benchmarks filter chain creation.
func BenchmarkManager_CreateChain(b *testing.B) {
	manager := NewManager()

	filterConfigs := []FilterConfig{
		{Type: "rate_limit", Config: map[string]any{"requests_per_second": 1000.0}},
		{Type: "timeout", Config: map[string]any{"timeout": "30s"}},
		{Type: "header", Config: map[string]any{"request_add": map[string]any{"X-Test": "value"}}},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		manager.CreateChain("bench", filterConfigs)
	}
}

// BenchmarkChain_Len benchmarks filter chain length introspection.
func BenchmarkChain_Len(b *testing.B) {
	chain := &Chain{
		filters: []types.Filter{
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
			&noopFilter{},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.Len()
	}
}

// BenchmarkChain_Filters benchmarks filter name listing.
func BenchmarkChain_Filters(b *testing.B) {
	chain := &Chain{
		filters: []types.Filter{
			&mockFilter{name: "rate_limit"},
			&mockFilter{name: "auth"},
			&mockFilter{name: "timeout"},
			&mockFilter{name: "header"},
			&mockFilter{name: "cors"},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		chain.Filters()
	}
}

// BenchmarkChain_Filters_Parallel benchmarks concurrent filter name listing.
func BenchmarkChain_Filters_Parallel(b *testing.B) {
	chain := &Chain{
		filters: []types.Filter{
			&mockFilter{name: "rate_limit"},
			&mockFilter{name: "auth"},
			&mockFilter{name: "timeout"},
			&mockFilter{name: "header"},
			&mockFilter{name: "cors"},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			chain.Filters()
		}
	})
}

// BenchmarkManager_ListChains benchmarks listing all chain names.
func BenchmarkManager_ListChains(b *testing.B) {
	manager := NewManager()
	configs := []FilterConfig{
		{Type: "timeout", Config: map[string]any{"timeout": "5s"}},
	}
	for _, name := range []string{"default", "api", "admin", "internal", "public"} {
		manager.CreateChain(name, configs)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		manager.ListChains()
	}
}

// BenchmarkManager_ListFactories benchmarks listing registered factory names.
func BenchmarkManager_ListFactories(b *testing.B) {
	manager := NewManager()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		manager.ListFactories()
	}
}

// noopFilter is a filter that does nothing (for baseline measurements).
type noopFilter struct {
	BaseFilter
}

func (f *noopFilter) OnRequest(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

func (f *noopFilter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// Helper function to create a benchmark request context.
func createBenchmarkContext() *types.RequestContext {
	req := httptest.NewRequest("GET", "/api/users", nil)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	return &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}
}

// Helper function to create a context with response body.
func createBenchmarkContextWithResponse(contentType string, body []byte) *types.RequestContext {
	req := httptest.NewRequest("GET", "/api/users", nil)
	req.Header.Set("Accept-Encoding", "gzip")

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", contentType)

	return &types.RequestContext{
		Request:  req,
		Response: resp,
		Metadata: make(map[string]any),
	}
}
