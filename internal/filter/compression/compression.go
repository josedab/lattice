// Package compression implements response compression filter for Lattice.
package compression

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter compresses response bodies.
type Filter struct {
	config      *Config
	gzPool      sync.Pool
	deflatePool sync.Pool
	bufPool     sync.Pool
}

// Config configures compression behavior.
type Config struct {
	// MinSize is the minimum response size to compress (default: 1024).
	MinSize int

	// Level is the compression level (1-9, default: 6).
	Level int

	// Types are content types to compress.
	Types []string

	// Algorithms are supported compression algorithms in order of preference.
	Algorithms []string
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		MinSize: 1024,
		Level:   6,
		Types: []string{
			"text/html",
			"text/css",
			"text/plain",
			"text/javascript",
			"text/xml",
			"application/json",
			"application/javascript",
			"application/xml",
			"application/xhtml+xml",
			"image/svg+xml",
		},
		Algorithms: []string{"gzip", "deflate"},
	}
}

// New creates a new compression filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	if config.Level < 1 || config.Level > 9 {
		config.Level = 6
	}

	f := &Filter{
		config: config,
	}

	f.gzPool = sync.Pool{
		New: func() any {
			w, _ := gzip.NewWriterLevel(nil, config.Level)
			return w
		},
	}

	f.deflatePool = sync.Pool{
		New: func() any {
			w, _ := flate.NewWriter(nil, config.Level)
			return w
		},
	}

	f.bufPool = sync.Pool{
		New: func() any {
			return new(bytes.Buffer)
		},
	}

	return f
}

// NewFromConfig creates a compression filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cc := DefaultConfig()

	if minSize, ok := config["min_size"].(int); ok {
		cc.MinSize = minSize
	}
	if level, ok := config["level"].(int); ok {
		cc.Level = level
	}
	if t, ok := config["content_types"].([]any); ok {
		cc.Types = make([]string, 0, len(t))
		for _, v := range t {
			if s, ok := v.(string); ok {
				cc.Types = append(cc.Types, s)
			}
		}
	}
	if a, ok := config["algorithms"].([]any); ok {
		cc.Algorithms = make([]string, 0, len(a))
		for _, v := range a {
			if s, ok := v.(string); ok {
				cc.Algorithms = append(cc.Algorithms, s)
			}
		}
	}

	return New(cc), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "compression"
}

// OnRequest marks that the client accepts compression.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	acceptEncoding := reqCtx.Request.Header.Get("Accept-Encoding")
	reqCtx.Metadata["accept_encoding"] = acceptEncoding
	return types.FilterContinue
}

// OnResponse compresses the response if applicable.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if reqCtx.Response == nil || reqCtx.Response.Body == nil {
		return types.FilterContinue
	}

	if reqCtx.Response.Header.Get("Content-Encoding") != "" {
		return types.FilterContinue
	}

	contentType := reqCtx.Response.Header.Get("Content-Type")
	if !f.shouldCompress(contentType) {
		return types.FilterContinue
	}

	acceptEncoding, _ := reqCtx.Metadata["accept_encoding"].(string)
	algorithm := f.selectAlgorithm(acceptEncoding)
	if algorithm == "" {
		return types.FilterContinue
	}

	body, err := io.ReadAll(io.LimitReader(reqCtx.Response.Body, 10*1024*1024)) // 10MB limit
	reqCtx.Response.Body.Close()
	if err != nil {
		return types.FilterContinue
	}

	if len(body) < f.config.MinSize {
		reqCtx.Response.Body = io.NopCloser(bytes.NewReader(body))
		return types.FilterContinue
	}

	compressed, err := f.compress(body, algorithm)
	if err != nil {
		reqCtx.Response.Body = io.NopCloser(bytes.NewReader(body))
		return types.FilterContinue
	}

	if len(compressed) >= len(body) {
		reqCtx.Response.Body = io.NopCloser(bytes.NewReader(body))
		return types.FilterContinue
	}

	reqCtx.Response.Body = io.NopCloser(bytes.NewReader(compressed))
	reqCtx.Response.Header.Set("Content-Encoding", algorithm)
	reqCtx.Response.Header.Set("Content-Length", strconv.Itoa(len(compressed)))
	reqCtx.Response.Header.Del("Content-Length")
	reqCtx.Response.Header.Add("Vary", "Accept-Encoding")
	reqCtx.Response.ContentLength = int64(len(compressed))

	return types.FilterContinue
}

// shouldCompress checks if the content type should be compressed.
func (f *Filter) shouldCompress(contentType string) bool {
	if contentType == "" {
		return false
	}

	if idx := strings.Index(contentType, ";"); idx > 0 {
		contentType = strings.TrimSpace(contentType[:idx])
	}

	for _, t := range f.config.Types {
		if strings.HasSuffix(t, "/*") {
			prefix := t[:len(t)-1]
			if strings.HasPrefix(contentType, prefix) {
				return true
			}
		} else if t == contentType {
			return true
		}
	}

	return false
}

// selectAlgorithm selects the best compression algorithm.
func (f *Filter) selectAlgorithm(acceptEncoding string) string {
	if acceptEncoding == "" {
		return ""
	}

	acceptEncoding = strings.ToLower(acceptEncoding)
	for _, alg := range f.config.Algorithms {
		if strings.Contains(acceptEncoding, alg) {
			return alg
		}
	}

	return ""
}

// compress compresses data with the specified algorithm.
func (f *Filter) compress(data []byte, algorithm string) ([]byte, error) {
	buf := f.bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		buf.Reset()
		f.bufPool.Put(buf)
	}()

	switch algorithm {
	case "gzip":
		w := f.gzPool.Get().(*gzip.Writer)
		w.Reset(buf)
		_, err := w.Write(data)
		if err != nil {
			f.gzPool.Put(w)
			return nil, err
		}
		err = w.Close()
		f.gzPool.Put(w)
		if err != nil {
			return nil, err
		}

	case "deflate":
		w := f.deflatePool.Get().(*flate.Writer)
		w.Reset(buf)
		_, err := w.Write(data)
		if err != nil {
			f.deflatePool.Put(w)
			return nil, err
		}
		err = w.Close()
		f.deflatePool.Put(w)
		if err != nil {
			return nil, err
		}

	default:
		return nil, nil
	}

	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())
	return result, nil
}
