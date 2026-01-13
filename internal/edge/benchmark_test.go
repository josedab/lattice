package edge

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// BenchmarkCacheGet benchmarks cache lookup performance.
func BenchmarkCacheGet(b *testing.B) {
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
		MaxSize:    100 * 1024 * 1024,
		MaxEntries: 10000,
	}, nil)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/users", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	resp.Header.Set("Content-Type", "application/json")

	body := []byte(`{"users": [{"id": 1, "name": "test"}]}`)
	cache.Set(ctx, req, resp, body)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.Get(ctx, req)
	}
}

// BenchmarkCacheSet benchmarks cache store performance.
func BenchmarkCacheSet(b *testing.B) {
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
		MaxSize:    100 * 1024 * 1024,
		MaxEntries: 10000,
	}, nil)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/users", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	resp.Header.Set("Content-Type", "application/json")

	body := []byte(`{"users": [{"id": 1, "name": "test"}]}`)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.Set(ctx, req, resp, body)
	}
}

// BenchmarkCacheGet_Parallel benchmarks concurrent cache lookups.
func BenchmarkCacheGet_Parallel(b *testing.B) {
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
		MaxSize:    100 * 1024 * 1024,
		MaxEntries: 10000,
	}, nil)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/users", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	resp.Header.Set("Content-Type", "application/json")

	body := []byte(`{"users": [{"id": 1, "name": "test"}]}`)
	cache.Set(ctx, req, resp, body)

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		r := httptest.NewRequest("GET", "/api/v1/users", nil)
		for pb.Next() {
			cache.Get(ctx, r)
		}
	})
}

// BenchmarkGeoRouterRoute benchmarks geo-routing decision.
func BenchmarkGeoRouterRoute(b *testing.B) {
	router := NewGeoRouter(&GeoRouterConfig{
		DefaultRegion: "us-east",
	})

	router.AddRegion(&Region{
		ID: "us-east",
		Endpoints: []*RegionEndpoint{
			{ID: "us-east-1", Address: "us-east-1.example.com:8080", Weight: 1, Healthy: true},
			{ID: "us-east-2", Address: "us-east-2.example.com:8080", Weight: 1, Healthy: true},
		},
	})
	router.AddRegion(&Region{
		ID: "us-west",
		Endpoints: []*RegionEndpoint{
			{ID: "us-west-1", Address: "us-west-1.example.com:8080", Weight: 1, Healthy: true},
			{ID: "us-west-2", Address: "us-west-2.example.com:8080", Weight: 1, Healthy: true},
		},
	})
	router.AddRegion(&Region{
		ID: "eu-west",
		Endpoints: []*RegionEndpoint{
			{ID: "eu-west-1", Address: "eu-west-1.example.com:8080", Weight: 1, Healthy: true},
		},
	})

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/data", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		router.Route(ctx, req)
	}
}

// BenchmarkGeoRouterRoute_Parallel benchmarks concurrent geo-routing.
func BenchmarkGeoRouterRoute_Parallel(b *testing.B) {
	router := NewGeoRouter(&GeoRouterConfig{
		DefaultRegion: "us-east",
	})

	router.AddRegion(&Region{
		ID: "us-east",
		Endpoints: []*RegionEndpoint{
			{ID: "us-east-1", Address: "us-east-1.example.com:8080", Weight: 1, Healthy: true},
			{ID: "us-east-2", Address: "us-east-2.example.com:8080", Weight: 1, Healthy: true},
		},
	})

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest("GET", "/api/v1/data", nil)
		for pb.Next() {
			router.Route(ctx, req)
		}
	})
}

// BenchmarkFunctionRuntimeDeploy benchmarks function deployment.
func BenchmarkFunctionRuntimeDeploy(b *testing.B) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		MaxConcurrency:    100,
		DefaultTimeout:    5 * time.Second,
		ColdStartPoolSize: 0, // Disable prewarming for benchmark
	})

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		fn := &EdgeFunction{
			ID:      fmt.Sprintf("fn-%d", i),
			Name:    fmt.Sprintf("Function %d", i),
			Runtime: RuntimeJavaScript,
			Handler: "handleRequest",
			Code:    "function handleRequest(req) { return { status: 200 }; }",
			Triggers: []FunctionTrigger{
				{
					Type:   TriggerHTTP,
					Path:   fmt.Sprintf("/api/v%d/", i),
					Method: "GET",
				},
			},
		}
		runtime.Deploy(ctx, fn)
	}
}

// BenchmarkFunctionRuntimeGet benchmarks function retrieval.
func BenchmarkFunctionRuntimeGet(b *testing.B) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		MaxConcurrency:    100,
		DefaultTimeout:    5 * time.Second,
		ColdStartPoolSize: 0,
	})

	ctx := context.Background()
	// Register multiple functions
	for i := 0; i < 100; i++ {
		fn := &EdgeFunction{
			ID:      fmt.Sprintf("fn-%d", i),
			Name:    fmt.Sprintf("Function %d", i),
			Runtime: RuntimeJavaScript,
			Handler: "handleRequest",
			Code:    "function handleRequest(req) { return { status: 200 }; }",
			Triggers: []FunctionTrigger{
				{
					Type:   TriggerHTTP,
					Path:   fmt.Sprintf("/api/v%d/", i),
					Method: "GET",
				},
			},
		}
		runtime.Deploy(ctx, fn)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		runtime.Get(fmt.Sprintf("fn-%d", i%100))
	}
}

// BenchmarkFunctionRuntimeList benchmarks function listing.
func BenchmarkFunctionRuntimeList(b *testing.B) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		MaxConcurrency:    100,
		DefaultTimeout:    5 * time.Second,
		ColdStartPoolSize: 0,
	})

	ctx := context.Background()
	// Register multiple functions
	for i := 0; i < 100; i++ {
		fn := &EdgeFunction{
			ID:      fmt.Sprintf("fn-%d", i),
			Name:    fmt.Sprintf("Function %d", i),
			Runtime: RuntimeJavaScript,
			Handler: "handleRequest",
			Code:    "function handleRequest(req) { return { status: 200 }; }",
			Triggers: []FunctionTrigger{
				{
					Type:   TriggerHTTP,
					Path:   fmt.Sprintf("/api/v%d/", i),
					Method: "GET",
				},
			},
		}
		runtime.Deploy(ctx, fn)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		runtime.List()
	}
}

// BenchmarkCacheKeyGeneration benchmarks cache key generation.
func BenchmarkCacheKeyGeneration(b *testing.B) {
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
	}, nil)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/users?page=1&limit=10", nil)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")

	// Warm up by doing a cache set
	resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
	cache.Set(ctx, req, resp, []byte("test"))

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.Get(ctx, req)
	}
}

// BenchmarkMemoryCacheStore benchmarks in-memory cache store operations.
func BenchmarkMemoryCacheStore(b *testing.B) {
	store := NewMemoryCacheStore(100*1024*1024, 10000)
	ctx := context.Background()

	entry := &CacheEntry{
		Key:        "test-key",
		StatusCode: 200,
		Body:       []byte(`{"test": "data"}`),
		Size:       16,
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i%1000)
		entry.Key = key
		store.Set(ctx, key, entry)
	}
}

// BenchmarkMemoryCacheStoreGet benchmarks in-memory cache store retrieval.
func BenchmarkMemoryCacheStoreGet(b *testing.B) {
	store := NewMemoryCacheStore(100*1024*1024, 10000)
	ctx := context.Background()

	// Pre-populate the store
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%d", i)
		entry := &CacheEntry{
			Key:        key,
			StatusCode: 200,
			Body:       []byte(`{"test": "data"}`),
			Size:       16,
		}
		store.Set(ctx, key, entry)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i%1000)
		store.Get(ctx, key)
	}
}
