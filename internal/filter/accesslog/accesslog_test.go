package accesslog

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
		},
		{
			name: "custom config",
			config: &Config{
				Format: "json",
				Output: "stdout",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "access_log" {
				t.Errorf("expected name 'access_log', got %s", filter.Name())
			}
		})
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{
		Format: "json",
		Output: "stdout",
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if _, ok := reqCtx.Metadata["access_log_start"].(time.Time); !ok {
		t.Error("expected access_log_start to be stored in metadata")
	}
}

func TestFilter_OnResponse_SkipPaths(t *testing.T) {
	filter := New(&Config{
		Format:    "json",
		Output:    "stdout",
		SkipPaths: []string{"/health", "/ready"},
	})

	tests := []struct {
		path string
	}{
		{"/health"},
		{"/health/check"},
		{"/ready"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			reqCtx := &types.RequestContext{
				Request:  httptest.NewRequest("GET", tt.path, nil),
				Response: &http.Response{StatusCode: 200},
				Metadata: map[string]any{
					"access_log_start": time.Now(),
				},
			}

			status := filter.OnResponse(context.Background(), reqCtx)
			if status != types.FilterContinue {
				t.Error("expected FilterContinue for skipped path")
			}
		})
	}
}

func TestFilter_OnResponse_SkipSuccessful(t *testing.T) {
	filter := New(&Config{
		Format:             "json",
		Output:             "stdout",
		SkipSuccessful:     true,
		SuccessStatusCodes: []int{200, 201, 204},
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 200},
		Metadata: map[string]any{
			"access_log_start": time.Now(),
		},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
}

func TestEntry_Build(t *testing.T) {
	filter := New(&Config{
		Format:       "json",
		Output:       "stdout",
		IncludeQuery: true,
	})

	req := httptest.NewRequest("GET", "/test?foo=bar", nil)
	req.Header.Set("User-Agent", "test-agent")
	req.Header.Set("X-Request-ID", "req-123")

	reqCtx := &types.RequestContext{
		Request: req,
		Response: &http.Response{
			StatusCode:    200,
			ContentLength: 1234,
		},
		Metadata: make(map[string]any),
	}

	entry := filter.buildEntry(reqCtx, 200, 100*time.Millisecond)

	if entry.Method != "GET" {
		t.Errorf("expected GET, got %s", entry.Method)
	}
	if entry.Path != "/test" {
		t.Errorf("expected /test, got %s", entry.Path)
	}
	if entry.Query != "foo=bar" {
		t.Errorf("expected foo=bar, got %s", entry.Query)
	}
	if entry.StatusCode != 200 {
		t.Errorf("expected 200, got %d", entry.StatusCode)
	}
	if entry.RequestID != "req-123" {
		t.Errorf("expected req-123, got %s", entry.RequestID)
	}
	if entry.UserAgent != "test-agent" {
		t.Errorf("expected test-agent, got %s", entry.UserAgent)
	}
}

func TestFilter_ExtractHeaders(t *testing.T) {
	filter := New(&Config{
		IncludeHeaders: true,
		HeadersToLog:   []string{"X-Request-ID", "Content-Type"},
		ExcludeHeaders: []string{"Authorization", "Cookie"},
	})

	headers := http.Header{
		"X-Request-ID":  []string{"req-123"},
		"Content-Type":  []string{"application/json"},
		"Authorization": []string{"Bearer token"},
		"Cookie":        []string{"session=abc"},
		"X-Other":       []string{"ignored"},
	}

	result := filter.extractHeaders(headers)

	// HTTP header keys are canonicalized (e.g., X-Request-Id)
	if result["X-Request-Id"] != "req-123" && result["X-Request-ID"] != "req-123" {
		t.Errorf("expected X-Request-ID to be included, got keys: %v", result)
	}
	if result["Content-Type"] != "application/json" {
		t.Error("expected Content-Type to be included")
	}
	if _, ok := result["Authorization"]; ok {
		t.Error("Authorization should be excluded")
	}
	if _, ok := result["Cookie"]; ok {
		t.Error("Cookie should be excluded")
	}
	if _, ok := result["X-Other"]; ok {
		t.Error("X-Other should not be included (not in HeadersToLog)")
	}
}

func TestFilter_FormatCustom(t *testing.T) {
	filter := New(&Config{
		Format:       "custom",
		CustomFormat: "$method $path - $status ($duration ms)",
	})

	entry := &Entry{
		Method:     "GET",
		Path:       "/api/users",
		StatusCode: 200,
		Duration:   15.5,
	}

	result := filter.formatCustom(entry)
	expected := "GET /api/users - 200 (15.500 ms)"
	if result != expected {
		t.Errorf("expected %q, got %q", expected, result)
	}
}

func BenchmarkFilter_OnResponse(b *testing.B) {
	// Create a filter that writes to a discard writer
	filter := &Filter{
		config: &Config{
			Format:    "json",
			SkipPaths: []string{"/health"},
		},
		writer: io.Discard,
	}

	ctx := context.Background()
	body := []byte(`{"ok": true}`)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request: httptest.NewRequest("GET", "/api/test", nil),
			Response: &http.Response{
				StatusCode: 200,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader(body)),
			},
			Metadata: map[string]any{
				"access_log_start": time.Now(),
			},
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}
