// Package sizelimit implements request size limiting filter for Lattice.
package sizelimit

import (
	"context"
	"fmt"
	"net/http"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements request size limiting for DoS protection.
type Filter struct {
	config *Config
}

// Config configures request size limits.
type Config struct {
	// MaxBodySize is the maximum request body size in bytes (default: 10MB).
	MaxBodySize int64

	// MaxHeaderSize is the maximum total header size in bytes (default: 64KB).
	MaxHeaderSize int64

	// MaxURILength is the maximum URI length in bytes (default: 8KB).
	MaxURILength int

	// MaxHeaderCount is the maximum number of headers (default: 100).
	MaxHeaderCount int
}

// DefaultConfig returns default size limit configuration.
func DefaultConfig() *Config {
	return &Config{
		MaxBodySize:    10 * 1024 * 1024, // 10MB
		MaxHeaderSize:  64 * 1024,        // 64KB
		MaxURILength:   8 * 1024,         // 8KB
		MaxHeaderCount: 100,
	}
}

// New creates a new size limit filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	if config.MaxBodySize == 0 {
		config.MaxBodySize = 10 * 1024 * 1024
	}
	if config.MaxHeaderSize == 0 {
		config.MaxHeaderSize = 64 * 1024
	}
	if config.MaxURILength == 0 {
		config.MaxURILength = 8 * 1024
	}
	if config.MaxHeaderCount == 0 {
		config.MaxHeaderCount = 100
	}

	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a size limit filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := DefaultConfig()

	if v, ok := config["max_body_size"].(float64); ok {
		cfg.MaxBodySize = int64(v)
	}
	if v, ok := config["max_header_size"].(float64); ok {
		cfg.MaxHeaderSize = int64(v)
	}
	if v, ok := config["max_uri_length"].(float64); ok {
		cfg.MaxURILength = int(v)
	}
	if v, ok := config["max_header_count"].(float64); ok {
		cfg.MaxHeaderCount = int(v)
	}

	return New(cfg), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "size_limit"
}

// OnRequest checks request size limits.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	req := reqCtx.Request

	// Check URI length
	if len(req.RequestURI) > f.config.MaxURILength {
		reqCtx.Response = &http.Response{
			StatusCode: 414, // URI Too Long
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("X-Error-Reason", "URI too long")
		return types.FilterStop
	}

	// Check header count
	if len(req.Header) > f.config.MaxHeaderCount {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusRequestHeaderFieldsTooLarge,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("X-Error-Reason", "Too many headers")
		return types.FilterStop
	}

	// Check total header size
	headerSize := f.calculateHeaderSize(req.Header)
	if headerSize > f.config.MaxHeaderSize {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusRequestHeaderFieldsTooLarge,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("X-Error-Reason", "Headers too large")
		return types.FilterStop
	}

	// Check content length if provided
	if req.ContentLength > f.config.MaxBodySize {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusRequestEntityTooLarge,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("X-Error-Reason", fmt.Sprintf("Body too large: %d > %d", req.ContentLength, f.config.MaxBodySize))
		return types.FilterStop
	}

	// Wrap the body with a size-limited reader if body exists
	if req.Body != nil && req.Body != http.NoBody {
		req.Body = &limitedReader{
			reader:    req.Body,
			remaining: f.config.MaxBodySize,
			exceeded:  false,
		}
	}

	return types.FilterContinue
}

// OnResponse is a no-op for size limit filter.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// calculateHeaderSize calculates the total size of headers.
func (f *Filter) calculateHeaderSize(headers http.Header) int64 {
	var size int64
	for name, values := range headers {
		size += int64(len(name))
		for _, value := range values {
			size += int64(len(value))
		}
	}
	return size
}

// limitedReader wraps an io.ReadCloser with size limiting.
type limitedReader struct {
	reader interface {
		Read([]byte) (int, error)
		Close() error
	}
	remaining int64
	exceeded  bool
}

// Read implements io.Reader with size limiting.
func (r *limitedReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		r.exceeded = true
		return 0, fmt.Errorf("request body too large")
	}

	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}

	n, err := r.reader.Read(p)
	r.remaining -= int64(n)

	return n, err
}

// Close implements io.Closer.
func (r *limitedReader) Close() error {
	return r.reader.Close()
}

// Exceeded returns true if the size limit was exceeded.
func (r *limitedReader) Exceeded() bool {
	return r.exceeded
}
