package compression

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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
				MinSize: 100,
				Level:   6,
				Types:   []string{"application/json"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "compression" {
				t.Errorf("expected name 'compression', got %s", filter.Name())
			}
		})
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{
		MinSize: 100,
		Level:   6,
		Types:   []string{"application/json"},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Accept-Encoding", "gzip")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if reqCtx.Metadata["accept_encoding"] != "gzip" {
		t.Error("expected accept_encoding to be stored in metadata")
	}
}

func TestFilter_OnResponse_NoBody(t *testing.T) {
	filter := New(DefaultConfig())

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

func TestFilter_OnResponse_AlreadyEncoded(t *testing.T) {
	filter := New(DefaultConfig())

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte("test"))),
	}
	resp.Header.Set("Content-Encoding", "gzip")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "gzip"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for already encoded response")
	}
}

func TestFilter_OnResponse_SmallBody(t *testing.T) {
	filter := New(&Config{
		MinSize: 1000,
		Level:   6,
		Types:   []string{"application/json"},
	})

	body := []byte(`{"small": "body"}`)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", "application/json")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "gzip"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should not be compressed (too small)
	if resp.Header.Get("Content-Encoding") == "gzip" {
		t.Error("small body should not be compressed")
	}
}

func TestFilter_ShouldCompress(t *testing.T) {
	filter := New(&Config{
		Types: []string{"text/html", "application/json", "text/*"},
	})

	tests := []struct {
		contentType string
		want        bool
	}{
		{"text/html", true},
		{"text/html; charset=utf-8", true},
		{"application/json", true},
		{"text/plain", true},
		{"text/css", true},
		{"application/octet-stream", false},
		{"image/png", false},
		{"", false},
	}

	for _, tt := range tests {
		t.Run(tt.contentType, func(t *testing.T) {
			got := filter.shouldCompress(tt.contentType)
			if got != tt.want {
				t.Errorf("shouldCompress(%q) = %v, want %v", tt.contentType, got, tt.want)
			}
		})
	}
}

func TestFilter_SelectAlgorithm(t *testing.T) {
	filter := New(&Config{
		Algorithms: []string{"gzip", "deflate"},
	})

	tests := []struct {
		acceptEncoding string
		want           string
	}{
		{"gzip", "gzip"},
		{"deflate", "deflate"},
		{"gzip, deflate", "gzip"},
		{"br, gzip", "gzip"},
		{"", ""},
		{"br", ""},
	}

	for _, tt := range tests {
		t.Run(tt.acceptEncoding, func(t *testing.T) {
			got := filter.selectAlgorithm(tt.acceptEncoding)
			if got != tt.want {
				t.Errorf("selectAlgorithm(%q) = %q, want %q", tt.acceptEncoding, got, tt.want)
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]any
	}{
		{
			name:   "empty config",
			config: map[string]any{},
		},
		{
			name: "with min_size",
			config: map[string]any{
				"min_size": 2048,
			},
		},
		{
			name: "with level",
			config: map[string]any{
				"level": 9,
			},
		},
		{
			name: "with content_types",
			config: map[string]any{
				"content_types": []any{"application/json", "text/html"},
			},
		},
		{
			name: "with algorithms",
			config: map[string]any{
				"algorithms": []any{"gzip"},
			},
		},
		{
			name: "all options",
			config: map[string]any{
				"min_size":      512,
				"level":         3,
				"content_types": []any{"application/json"},
				"algorithms":    []any{"deflate", "gzip"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter, err := NewFromConfig(tt.config)
			if err != nil {
				t.Fatalf("NewFromConfig failed: %v", err)
			}
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "compression" {
				t.Errorf("expected name 'compression', got %s", filter.Name())
			}
		})
	}
}

func TestNew_InvalidLevel(t *testing.T) {
	tests := []struct {
		name  string
		level int
	}{
		{"level 0", 0},
		{"level -1", -1},
		{"level 10", 10},
		{"level 100", 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(&Config{Level: tt.level})
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			// Invalid levels should be corrected to default (6)
			if filter.config.Level != 6 {
				t.Errorf("expected level 6 (default), got %d", filter.config.Level)
			}
		})
	}
}

func TestFilter_OnResponse_GzipCompression(t *testing.T) {
	filter := New(&Config{
		MinSize:    10,
		Level:      6,
		Types:      []string{"application/json"},
		Algorithms: []string{"gzip"},
	})

	// Create a body large enough to compress
	body := bytes.Repeat([]byte(`{"key": "value"}`), 100)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", "application/json")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "gzip"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should be compressed
	if resp.Header.Get("Content-Encoding") != "gzip" {
		t.Error("expected Content-Encoding to be gzip")
	}

	// Verify Vary header was set
	if resp.Header.Get("Vary") != "Accept-Encoding" {
		t.Errorf("expected Vary header to contain Accept-Encoding, got %s", resp.Header.Get("Vary"))
	}
}

func TestFilter_OnResponse_DeflateCompression(t *testing.T) {
	filter := New(&Config{
		MinSize:    10,
		Level:      6,
		Types:      []string{"text/html"},
		Algorithms: []string{"deflate"},
	})

	// Create a body large enough to compress
	body := bytes.Repeat([]byte("<html><body>test</body></html>"), 100)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", "text/html")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "deflate"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should be compressed
	if resp.Header.Get("Content-Encoding") != "deflate" {
		t.Error("expected Content-Encoding to be deflate")
	}
}

func TestFilter_OnResponse_NonCompressibleContentType(t *testing.T) {
	filter := New(&Config{
		MinSize:    10,
		Level:      6,
		Types:      []string{"application/json"},
		Algorithms: []string{"gzip"},
	})

	body := bytes.Repeat([]byte("binary data"), 100)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", "image/png")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "gzip"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should NOT be compressed
	if resp.Header.Get("Content-Encoding") == "gzip" {
		t.Error("non-compressible content type should not be compressed")
	}
}

func TestFilter_OnResponse_NoAcceptEncoding(t *testing.T) {
	filter := New(&Config{
		MinSize:    10,
		Level:      6,
		Types:      []string{"application/json"},
		Algorithms: []string{"gzip"},
	})

	body := bytes.Repeat([]byte(`{"key": "value"}`), 100)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
	resp.Header.Set("Content-Type", "application/json")

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{}, // No accept_encoding
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should NOT be compressed (no accept-encoding)
	if resp.Header.Get("Content-Encoding") == "gzip" {
		t.Error("should not compress without accept-encoding")
	}
}

func TestFilter_OnResponse_NilResponseBody(t *testing.T) {
	filter := New(DefaultConfig())

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       nil, // nil body
	}

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: resp,
		Metadata: map[string]any{"accept_encoding": "gzip"},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for nil body")
	}
}

func TestFilter_Compress_UnknownAlgorithm(t *testing.T) {
	filter := New(DefaultConfig())

	data := []byte("test data")
	result, err := filter.compress(data, "unknown")

	// Unknown algorithm returns nil, nil
	if err != nil {
		t.Errorf("expected no error for unknown algorithm, got %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result for unknown algorithm, got %v", result)
	}
}

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()

	if config.MinSize != 1024 {
		t.Errorf("expected MinSize 1024, got %d", config.MinSize)
	}
	if config.Level != 6 {
		t.Errorf("expected Level 6, got %d", config.Level)
	}
	if len(config.Types) == 0 {
		t.Error("expected non-empty Types")
	}
	if len(config.Algorithms) != 2 {
		t.Errorf("expected 2 algorithms, got %d", len(config.Algorithms))
	}
	if config.Algorithms[0] != "gzip" {
		t.Errorf("expected first algorithm to be gzip, got %s", config.Algorithms[0])
	}
}

func TestFilter_OnRequest_NoAcceptEncoding(t *testing.T) {
	filter := New(DefaultConfig())

	req := httptest.NewRequest("GET", "/test", nil)
	// No Accept-Encoding header

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	// Should still store empty value
	if reqCtx.Metadata["accept_encoding"] != "" {
		t.Error("expected empty accept_encoding in metadata")
	}
}

func TestFilter_SelectAlgorithm_DeflatePreferred(t *testing.T) {
	filter := New(&Config{
		Algorithms: []string{"deflate", "gzip"}, // Deflate preferred
	})

	got := filter.selectAlgorithm("gzip, deflate")
	if got != "deflate" {
		t.Errorf("expected deflate (preferred), got %s", got)
	}
}

func TestFilter_SelectAlgorithm_CaseInsensitive(t *testing.T) {
	filter := New(&Config{
		Algorithms: []string{"gzip"},
	})

	tests := []struct {
		acceptEncoding string
		want           string
	}{
		{"GZIP", "gzip"},
		{"GZip", "gzip"},
		{"Gzip", "gzip"},
	}

	for _, tt := range tests {
		t.Run(tt.acceptEncoding, func(t *testing.T) {
			got := filter.selectAlgorithm(tt.acceptEncoding)
			if got != tt.want {
				t.Errorf("selectAlgorithm(%q) = %q, want %q", tt.acceptEncoding, got, tt.want)
			}
		})
	}
}

func BenchmarkFilter_SmallBody(b *testing.B) {
	filter := New(&Config{
		MinSize: 100,
		Level:   6,
		Types:   []string{"application/json"},
	})

	body := []byte(`{"message": "Hello, World!", "status": "ok", "timestamp": 1234567890}`)
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader(body)),
		}
		resp.Header.Set("Content-Type", "application/json")

		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Response: resp,
			Metadata: map[string]any{"accept_encoding": "gzip"},
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

func BenchmarkFilter_LargeBody(b *testing.B) {
	filter := New(&Config{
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
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader(body)),
		}
		resp.Header.Set("Content-Type", "application/json")

		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Response: resp,
			Metadata: map[string]any{"accept_encoding": "gzip"},
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}
