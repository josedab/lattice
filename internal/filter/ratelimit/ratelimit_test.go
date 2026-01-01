package ratelimit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestDefaultKeyExtractor_Secure(t *testing.T) {
	// DefaultKeyExtractor should now use RemoteAddr and ignore headers for security
	tests := []struct {
		name  string
		setup func(*http.Request)
		want  string
	}{
		{
			name: "ignores X-Forwarded-For for security",
			setup: func(r *http.Request) {
				r.RemoteAddr = "192.168.1.1:8080"
				r.Header.Set("X-Forwarded-For", "1.2.3.4")
			},
			want: "192.168.1.1", // Uses RemoteAddr, ignores header
		},
		{
			name: "ignores X-Real-IP for security",
			setup: func(r *http.Request) {
				r.RemoteAddr = "192.168.1.2:8080"
				r.Header.Set("X-Real-IP", "5.6.7.8")
			},
			want: "192.168.1.2", // Uses RemoteAddr, ignores header
		},
		{
			name: "extracts IP from RemoteAddr with port",
			setup: func(r *http.Request) {
				r.RemoteAddr = "9.10.11.12:8080"
			},
			want: "9.10.11.12",
		},
		{
			name: "handles RemoteAddr without port",
			setup: func(r *http.Request) {
				r.RemoteAddr = "9.10.11.12"
			},
			want: "9.10.11.12",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/test", nil)
			tt.setup(req)
			got := DefaultKeyExtractor(req)
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNew(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 100,
		Burst:             10,
	})
	defer filter.Stop()

	if filter == nil {
		t.Fatal("expected non-nil filter")
	}
	if filter.config.StatusCode != http.StatusTooManyRequests {
		t.Errorf("expected status 429, got %d", filter.config.StatusCode)
	}
	if filter.config.KeyExtractor == nil {
		t.Error("expected default key extractor")
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"requests_per_second": 50.0,
		"burst":               5,
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer filter.(*Filter).Stop()

	rlFilter := filter.(*Filter)
	if rlFilter.config.RequestsPerSecond != 50.0 {
		t.Errorf("expected 50 RPS, got %f", rlFilter.config.RequestsPerSecond)
	}
}

func TestNewFromConfig_WithAlgorithm(t *testing.T) {
	tests := []struct {
		name      string
		algorithm string
	}{
		{"token_bucket", "token_bucket"},
		{"sliding_window", "sliding_window"},
		{"leaky_bucket", "leaky_bucket"},
		{"fixed_window", "fixed_window"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := map[string]any{
				"requests_per_second": 100.0,
				"burst":               10,
				"algorithm":           tt.algorithm,
			}

			filter, err := NewFromConfig(config)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			defer filter.(*Filter).Stop()

			if filter.Name() != "rate_limit" {
				t.Errorf("expected name 'rate_limit', got %s", filter.Name())
			}
		})
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 1,
		Burst:             1,
	})
	defer filter.Stop()

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}
	reqCtx.Request.RemoteAddr = "192.168.1.1:8080"

	// First request should pass
	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("first request should continue")
	}

	// Second request should be rate limited
	status = filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("second request should be rate limited")
	}
	if reqCtx.Response.StatusCode != http.StatusTooManyRequests {
		t.Errorf("expected 429, got %d", reqCtx.Response.StatusCode)
	}
	if reqCtx.Response.Header.Get("Retry-After") == "" {
		t.Error("expected Retry-After header")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 100,
		Burst:             10,
	})
	defer filter.Stop()

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 200},
		Metadata: make(map[string]any),
	}

	// OnResponse should always continue
	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("OnResponse should always continue")
	}
}

func TestFilter_CustomStatusCode(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 1,
		Burst:             1,
		StatusCode:        http.StatusServiceUnavailable,
	})
	defer filter.Stop()

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}
	reqCtx.Request.RemoteAddr = "10.0.0.1:8080"

	// First request
	filter.OnRequest(context.Background(), reqCtx)

	// Second request should get custom status code
	filter.OnRequest(context.Background(), reqCtx)
	if reqCtx.Response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_ResponseHeaders(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 1,
		Burst:             1,
		ResponseHeaders: map[string]string{
			"X-Custom-Header": "custom-value",
		},
	})
	defer filter.Stop()

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}
	reqCtx.Request.RemoteAddr = "10.0.0.2:8080"

	// First request
	filter.OnRequest(context.Background(), reqCtx)

	// Second request should get custom headers
	filter.OnRequest(context.Background(), reqCtx)
	if reqCtx.Response.Header.Get("X-Custom-Header") != "custom-value" {
		t.Error("expected custom header to be set")
	}
}

func TestFilter_GetStats(t *testing.T) {
	filter := New(&Config{
		RequestsPerSecond: 100,
		Burst:             10,
	})
	defer filter.Stop()

	// Make some requests
	for i := 0; i < 5; i++ {
		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Metadata: make(map[string]any),
		}
		reqCtx.Request.RemoteAddr = "192.168.1.1:8080"
		filter.OnRequest(context.Background(), reqCtx)
	}

	stats := filter.GetStats()
	if stats == nil {
		t.Fatal("expected non-nil stats")
	}

	if stats.TotalRequests.Load() < 5 {
		t.Errorf("expected at least 5 total requests, got %d", stats.TotalRequests.Load())
	}
}

func TestSecureKeyExtractor(t *testing.T) {
	trustedProxies := parseTrustedProxies([]string{"10.0.0.0/8"})
	extractor := CreateSecureKeyExtractor(trustedProxies)

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		want       string
	}{
		{
			name:       "trusted proxy with X-Forwarded-For",
			remoteAddr: "10.0.0.1:8080",
			xff:        "1.2.3.4",
			want:       "1.2.3.4",
		},
		{
			name:       "untrusted source ignores X-Forwarded-For",
			remoteAddr: "192.168.1.1:8080",
			xff:        "1.2.3.4",
			want:       "192.168.1.1",
		},
		{
			name:       "trusted proxy with multiple IPs in X-Forwarded-For",
			remoteAddr: "10.0.0.1:8080",
			xff:        "1.2.3.4, 5.6.7.8",
			want:       "1.2.3.4", // Takes first IP
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/test", nil)
			req.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				req.Header.Set("X-Forwarded-For", tt.xff)
			}

			got := extractor(req)
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(&Config{
		RequestsPerSecond: 1000000, // High limit to avoid rate limiting during benchmark
		Burst:             100000,
	})
	defer filter.Stop()

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}
	reqCtx.Request.RemoteAddr = "192.168.1.1:8080"
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filter.OnRequest(ctx, reqCtx)
	}
}
