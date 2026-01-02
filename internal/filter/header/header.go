// Package header implements header manipulation filter for Lattice.
package header

import (
	"context"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter adds/removes/modifies headers.
type Filter struct {
	config *Config
}

// Config configures header manipulation.
type Config struct {
	// RequestAdd are headers to add to the request.
	RequestAdd map[string]string

	// RequestRemove are headers to remove from the request.
	RequestRemove []string

	// ResponseAdd are headers to add to the response.
	ResponseAdd map[string]string

	// ResponseRemove are headers to remove from the response.
	ResponseRemove []string
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		RequestAdd:     make(map[string]string),
		RequestRemove:  []string{},
		ResponseAdd:    make(map[string]string),
		ResponseRemove: []string{},
	}
}

// New creates a new header filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a header filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := DefaultConfig()

	if ra, ok := config["request_add"].(map[string]any); ok {
		cfg.RequestAdd = make(map[string]string)
		for k, v := range ra {
			if s, ok := v.(string); ok {
				cfg.RequestAdd[k] = s
			}
		}
	}

	if rr, ok := config["request_remove"].([]any); ok {
		cfg.RequestRemove = make([]string, 0, len(rr))
		for _, v := range rr {
			if s, ok := v.(string); ok {
				cfg.RequestRemove = append(cfg.RequestRemove, s)
			}
		}
	}

	if rsa, ok := config["response_add"].(map[string]any); ok {
		cfg.ResponseAdd = make(map[string]string)
		for k, v := range rsa {
			if s, ok := v.(string); ok {
				cfg.ResponseAdd[k] = s
			}
		}
	}

	if rsr, ok := config["response_remove"].([]any); ok {
		cfg.ResponseRemove = make([]string, 0, len(rsr))
		for _, v := range rsr {
			if s, ok := v.(string); ok {
				cfg.ResponseRemove = append(cfg.ResponseRemove, s)
			}
		}
	}

	return New(cfg), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "header"
}

// OnRequest modifies request headers.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	for k, v := range f.config.RequestAdd {
		// Sanitize both key and value to prevent header injection
		reqCtx.Request.Header.Set(sanitizeHeaderName(k), sanitizeHeaderValue(v))
	}
	for _, k := range f.config.RequestRemove {
		reqCtx.Request.Header.Del(k)
	}
	return types.FilterContinue
}

// OnResponse modifies response headers.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if reqCtx.Response == nil {
		return types.FilterContinue
	}
	for k, v := range f.config.ResponseAdd {
		// Sanitize both key and value to prevent header injection
		reqCtx.Response.Header.Set(sanitizeHeaderName(k), sanitizeHeaderValue(v))
	}
	for _, k := range f.config.ResponseRemove {
		reqCtx.Response.Header.Del(k)
	}
	return types.FilterContinue
}

// sanitizeHeaderValue removes CRLF characters from header values to prevent
// HTTP header injection attacks.
func sanitizeHeaderValue(value string) string {
	// Remove carriage return and line feed characters
	result := make([]byte, 0, len(value))
	for i := 0; i < len(value); i++ {
		if value[i] != '\r' && value[i] != '\n' {
			result = append(result, value[i])
		}
	}
	return string(result)
}

// sanitizeHeaderName removes CRLF and colon characters from header names.
func sanitizeHeaderName(name string) string {
	result := make([]byte, 0, len(name))
	for i := 0; i < len(name); i++ {
		if name[i] != '\r' && name[i] != '\n' && name[i] != ':' {
			result = append(result, name[i])
		}
	}
	return string(result)
}
