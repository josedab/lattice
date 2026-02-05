package sizelimit

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MaxBodySize != 10*1024*1024 {
		t.Errorf("expected 10MB body size, got %d", cfg.MaxBodySize)
	}
	if cfg.MaxHeaderSize != 64*1024 {
		t.Errorf("expected 64KB header size, got %d", cfg.MaxHeaderSize)
	}
	if cfg.MaxURILength != 8*1024 {
		t.Errorf("expected 8KB URI length, got %d", cfg.MaxURILength)
	}
	if cfg.MaxHeaderCount != 100 {
		t.Errorf("expected 100 headers, got %d", cfg.MaxHeaderCount)
	}
}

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
			name:   "zero values get defaults",
			config: &Config{},
		},
		{
			name: "custom config",
			config: &Config{
				MaxBodySize:    1024,
				MaxHeaderSize:  512,
				MaxURILength:   256,
				MaxHeaderCount: 50,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.config.MaxBodySize == 0 {
				t.Error("MaxBodySize should not be 0")
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"max_body_size":    float64(1024),
		"max_header_size":  float64(512),
		"max_uri_length":   float64(256),
		"max_header_count": float64(50),
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	slFilter := filter.(*Filter)
	if slFilter.config.MaxBodySize != 1024 {
		t.Errorf("expected 1024, got %d", slFilter.config.MaxBodySize)
	}
}

func TestFilter_OnRequest_URITooLong(t *testing.T) {
	filter := New(&Config{
		MaxURILength:   50,
		MaxBodySize:    1024 * 1024,
		MaxHeaderSize:  64 * 1024,
		MaxHeaderCount: 100,
	})

	longURI := "/" + strings.Repeat("a", 100)
	req := httptest.NewRequest("GET", longURI, nil)
	req.RequestURI = longURI

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop for long URI")
	}
	if reqCtx.Response.StatusCode != 414 {
		t.Errorf("expected 414, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_TooManyHeaders(t *testing.T) {
	filter := New(&Config{
		MaxHeaderCount: 5,
		MaxBodySize:    1024 * 1024,
		MaxHeaderSize:  64 * 1024,
		MaxURILength:   8 * 1024,
	})

	req := httptest.NewRequest("GET", "/test", nil)
	for i := 0; i < 10; i++ {
		req.Header.Add("X-Header"+string(rune('A'+i)), "value")
	}

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop for too many headers")
	}
	if reqCtx.Response.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("expected 431, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_HeadersTooLarge(t *testing.T) {
	filter := New(&Config{
		MaxHeaderSize:  100,
		MaxBodySize:    1024 * 1024,
		MaxHeaderCount: 100,
		MaxURILength:   8 * 1024,
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Large-Header", strings.Repeat("x", 200))

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop for large headers")
	}
	if reqCtx.Response.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("expected 431, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_BodyTooLarge(t *testing.T) {
	filter := New(&Config{
		MaxBodySize:    100,
		MaxHeaderSize:  64 * 1024,
		MaxHeaderCount: 100,
		MaxURILength:   8 * 1024,
	})

	body := strings.Repeat("x", 200)
	req := httptest.NewRequest("POST", "/test", strings.NewReader(body))
	req.ContentLength = int64(len(body))

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop for large body")
	}
	if reqCtx.Response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("expected 413, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_ValidRequest(t *testing.T) {
	filter := New(&Config{
		MaxBodySize:    1024,
		MaxHeaderSize:  64 * 1024,
		MaxHeaderCount: 100,
		MaxURILength:   8 * 1024,
	})

	body := "small body"
	req := httptest.NewRequest("POST", "/test", strings.NewReader(body))
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Type", "text/plain")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue for valid request")
	}
}

func TestLimitedReader(t *testing.T) {
	original := io.NopCloser(bytes.NewReader([]byte("hello world")))
	reader := &limitedReader{
		reader: original.(interface {
			Read([]byte) (int, error)
			Close() error
		}),
		remaining: 5,
	}

	// Read within limit
	buf := make([]byte, 10)
	n, err := reader.Read(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 5 {
		t.Errorf("expected 5 bytes, got %d", n)
	}

	// Try to read more - should error
	n, err = reader.Read(buf)
	if err == nil {
		t.Error("expected error after exceeding limit")
	}
	if !reader.Exceeded() {
		t.Error("expected Exceeded() to be true")
	}
}

func TestLimitedReader_Close(t *testing.T) {
	original := io.NopCloser(bytes.NewReader([]byte("test")))
	reader := &limitedReader{
		reader: original.(interface {
			Read([]byte) (int, error)
			Close() error
		}),
		remaining: 100,
	}

	err := reader.Close()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(DefaultConfig())

	body := strings.Repeat("x", 1000)
	req := httptest.NewRequest("POST", "/test", strings.NewReader(body))
	req.ContentLength = int64(len(body))

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filter.OnRequest(ctx, reqCtx)
	}
}
