// Package cors implements CORS (Cross-Origin Resource Sharing) filter for Lattice.
package cors

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter handles CORS preflight and response headers.
type Filter struct {
	config *Config
}

// Config configures CORS behavior.
type Config struct {
	// AllowOrigins are the allowed origins (default: ["*"]).
	AllowOrigins []string

	// AllowMethods are the allowed HTTP methods.
	AllowMethods []string

	// AllowHeaders are the allowed request headers.
	AllowHeaders []string

	// ExposeHeaders are the headers exposed to the browser.
	ExposeHeaders []string

	// AllowCredentials indicates whether credentials are allowed.
	AllowCredentials bool

	// MaxAge is the preflight cache duration in seconds.
	MaxAge int
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		AllowOrigins:     []string{"*"},
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"},
		AllowHeaders:     []string{"Content-Type", "Authorization", "X-Requested-With"},
		ExposeHeaders:    []string{},
		AllowCredentials: false,
		MaxAge:           86400, // 24 hours
	}
}

// New creates a new CORS filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}
	return &Filter{
		config: config,
	}
}

// NewFromConfig creates a CORS filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := DefaultConfig()

	if o, ok := config["allow_origins"].([]any); ok {
		cfg.AllowOrigins = make([]string, 0, len(o))
		for _, v := range o {
			if s, ok := v.(string); ok {
				cfg.AllowOrigins = append(cfg.AllowOrigins, s)
			}
		}
	}
	if m, ok := config["allow_methods"].([]any); ok {
		cfg.AllowMethods = make([]string, 0, len(m))
		for _, v := range m {
			if s, ok := v.(string); ok {
				cfg.AllowMethods = append(cfg.AllowMethods, s)
			}
		}
	}
	if h, ok := config["allow_headers"].([]any); ok {
		cfg.AllowHeaders = make([]string, 0, len(h))
		for _, v := range h {
			if s, ok := v.(string); ok {
				cfg.AllowHeaders = append(cfg.AllowHeaders, s)
			}
		}
	}
	if e, ok := config["expose_headers"].([]any); ok {
		cfg.ExposeHeaders = make([]string, 0, len(e))
		for _, v := range e {
			if s, ok := v.(string); ok {
				cfg.ExposeHeaders = append(cfg.ExposeHeaders, s)
			}
		}
	}
	if c, ok := config["allow_credentials"].(bool); ok {
		cfg.AllowCredentials = c
	}
	if a, ok := config["max_age"].(int); ok {
		cfg.MaxAge = a
	}
	if a, ok := config["max_age"].(float64); ok {
		cfg.MaxAge = int(a)
	}

	return New(cfg), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "cors"
}

// OnRequest handles CORS preflight requests.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	origin := reqCtx.Request.Header.Get("Origin")
	if origin == "" {
		return types.FilterContinue
	}

	// Check if origin is allowed
	allowed := false
	for _, o := range f.config.AllowOrigins {
		if o == "*" || o == origin {
			allowed = true
			break
		}
	}

	if !allowed {
		return types.FilterContinue
	}

	// Handle preflight
	if reqCtx.Request.Method == http.MethodOptions {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusNoContent,
			Header:     make(http.Header),
		}
		f.setCORSHeaders(reqCtx.Response.Header, origin)
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse adds CORS headers to the response.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	origin := reqCtx.Request.Header.Get("Origin")
	if origin == "" || reqCtx.Response == nil {
		return types.FilterContinue
	}

	f.setCORSHeaders(reqCtx.Response.Header, origin)
	return types.FilterContinue
}

func (f *Filter) setCORSHeaders(h http.Header, origin string) {
	// When wildcard is configured, use literal "*" instead of reflecting origin
	// to prevent credential-inclusive CORS bypass
	allowOrigin := origin
	for _, o := range f.config.AllowOrigins {
		if o == "*" {
			allowOrigin = "*"
			break
		}
	}
	h.Set("Access-Control-Allow-Origin", allowOrigin)
	if f.config.AllowCredentials {
		h.Set("Access-Control-Allow-Credentials", "true")
	}
	if len(f.config.AllowMethods) > 0 {
		h.Set("Access-Control-Allow-Methods", strings.Join(f.config.AllowMethods, ", "))
	}
	if len(f.config.AllowHeaders) > 0 {
		h.Set("Access-Control-Allow-Headers", strings.Join(f.config.AllowHeaders, ", "))
	}
	if len(f.config.ExposeHeaders) > 0 {
		h.Set("Access-Control-Expose-Headers", strings.Join(f.config.ExposeHeaders, ", "))
	}
	if f.config.MaxAge > 0 {
		h.Set("Access-Control-Max-Age", strconv.Itoa(f.config.MaxAge))
	}
}
