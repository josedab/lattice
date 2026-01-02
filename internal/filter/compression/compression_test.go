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
