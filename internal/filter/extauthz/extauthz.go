// Package extauthz implements external authorization filter for Lattice.
package extauthz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements external authorization.
type Filter struct {
	config *Config
	client *http.Client
}

// Config configures external authorization.
type Config struct {
	// ServiceURL is the URL of the external authorization service.
	ServiceURL string

	// Timeout for authorization requests.
	Timeout time.Duration

	// FailureModeAllow allows requests if authz service is unavailable.
	FailureModeAllow bool

	// HeadersToForward are request headers to send to authz service.
	HeadersToForward []string

	// HeadersFromResponse are headers from authz response to add to upstream request.
	HeadersFromResponse []string

	// IncludeBody includes request body in authz request.
	IncludeBody bool

	// MaxBodyBytes limits body size sent to authz service.
	MaxBodyBytes int

	// CacheEnabled enables caching of authz decisions.
	CacheEnabled bool

	// CacheTTL is the TTL for cached decisions.
	CacheTTL time.Duration

	// PathPrefix is the path prefix for the authz endpoint.
	PathPrefix string

	// SkipPaths are paths that bypass authorization.
	SkipPaths []string
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Timeout:          5 * time.Second,
		FailureModeAllow: false,
		HeadersToForward: []string{
			"Authorization",
			"Cookie",
			"X-Forwarded-For",
			"X-Request-ID",
		},
		HeadersFromResponse: []string{
			"X-User-ID",
			"X-User-Role",
			"X-Auth-Token",
		},
		IncludeBody:  false,
		MaxBodyBytes: 8192,
		CacheEnabled: false,
		CacheTTL:     5 * time.Minute,
		PathPrefix:   "/authorize",
		SkipPaths:    []string{"/health", "/ready", "/metrics"},
	}
}

// Request is sent to the external authorization service.
type Request struct {
	Method     string            `json:"method"`
	Path       string            `json:"path"`
	Query      string            `json:"query,omitempty"`
	Headers    map[string]string `json:"headers"`
	Body       string            `json:"body,omitempty"`
	RemoteAddr string            `json:"remote_addr"`
	Host       string            `json:"host"`
}

// Response is received from the external authorization service.
type Response struct {
	Allowed bool              `json:"allowed"`
	Status  int               `json:"status,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
	Reason  string            `json:"reason,omitempty"`
}

// New creates a new external authorization filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}

	return &Filter{
		config: config,
		client: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// NewFromConfig creates an external authz filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	ec := DefaultConfig()

	if url, ok := config["service_url"].(string); ok {
		ec.ServiceURL = url
	}
	if t, ok := config["timeout"].(string); ok {
		if d, err := time.ParseDuration(t); err == nil {
			ec.Timeout = d
		}
	}
	if fma, ok := config["failure_mode_allow"].(bool); ok {
		ec.FailureModeAllow = fma
	}
	if htf, ok := config["headers_to_forward"].([]any); ok {
		ec.HeadersToForward = make([]string, 0, len(htf))
		for _, v := range htf {
			if s, ok := v.(string); ok {
				ec.HeadersToForward = append(ec.HeadersToForward, s)
			}
		}
	}
	if hfr, ok := config["headers_from_response"].([]any); ok {
		ec.HeadersFromResponse = make([]string, 0, len(hfr))
		for _, v := range hfr {
			if s, ok := v.(string); ok {
				ec.HeadersFromResponse = append(ec.HeadersFromResponse, s)
			}
		}
	}
	if ib, ok := config["include_body"].(bool); ok {
		ec.IncludeBody = ib
	}
	if mb, ok := config["max_body_bytes"].(int); ok {
		ec.MaxBodyBytes = mb
	}
	if sp, ok := config["skip_paths"].([]any); ok {
		ec.SkipPaths = make([]string, 0, len(sp))
		for _, v := range sp {
			if s, ok := v.(string); ok {
				ec.SkipPaths = append(ec.SkipPaths, s)
			}
		}
	}

	return New(ec), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "ext_authz"
}

// OnRequest performs external authorization.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if f.config.ServiceURL == "" {
		return types.FilterContinue
	}

	cleanPath := path.Clean(reqCtx.Request.URL.Path)
	for _, p := range f.config.SkipPaths {
		if strings.HasPrefix(cleanPath, p) {
			return types.FilterContinue
		}
	}

	authzReq := f.buildAuthzRequest(reqCtx.Request)

	allowed, resp, err := f.authorize(ctx, authzReq)
	if err != nil {
		if f.config.FailureModeAllow {
			reqCtx.Metadata["ext_authz_error"] = err.Error()
			return types.FilterContinue
		}
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     make(http.Header),
		}
		return types.FilterStop
	}

	if !allowed {
		status := http.StatusForbidden
		if resp != nil && resp.Status > 0 {
			status = resp.Status
		}

		reqCtx.Response = &http.Response{
			StatusCode: status,
			Header:     make(http.Header),
		}

		if resp != nil && resp.Headers != nil {
			for k, v := range resp.Headers {
				reqCtx.Response.Header.Set(k, v)
			}
		}

		if resp != nil && resp.Body != "" {
			reqCtx.Response.Body = io.NopCloser(strings.NewReader(resp.Body))
		}

		return types.FilterStop
	}

	if resp != nil && resp.Headers != nil {
		for _, h := range f.config.HeadersFromResponse {
			if v, ok := resp.Headers[h]; ok {
				reqCtx.Request.Header.Set(h, v)
			}
		}
	}

	reqCtx.Metadata["ext_authz_allowed"] = true
	return types.FilterContinue
}

// OnResponse is a no-op for external authz.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// buildAuthzRequest builds the authorization request.
func (f *Filter) buildAuthzRequest(req *http.Request) *Request {
	authzReq := &Request{
		Method:     req.Method,
		Path:       req.URL.Path,
		Query:      req.URL.RawQuery,
		Headers:    make(map[string]string),
		RemoteAddr: req.RemoteAddr,
		Host:       req.Host,
	}

	for _, h := range f.config.HeadersToForward {
		if v := req.Header.Get(h); v != "" {
			authzReq.Headers[h] = v
		}
	}

	if f.config.IncludeBody && req.Body != nil {
		body, err := io.ReadAll(io.LimitReader(req.Body, int64(f.config.MaxBodyBytes)))
		if err == nil {
			authzReq.Body = string(body)
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
	}

	return authzReq
}

// authorize makes the authorization request.
func (f *Filter) authorize(ctx context.Context, authzReq *Request) (bool, *Response, error) {
	body, err := json.Marshal(authzReq)
	if err != nil {
		return false, nil, fmt.Errorf("encoding authz request: %w", err)
	}

	url := f.config.ServiceURL + f.config.PathPrefix
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false, nil, fmt.Errorf("creating authz request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := f.client.Do(req)
	if err != nil {
		return false, nil, fmt.Errorf("authz request failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024)) // 1MB limit
	if err != nil {
		return false, nil, fmt.Errorf("reading authz response: %w", err)
	}

	var authzResp Response
	if err := json.Unmarshal(respBody, &authzResp); err != nil {
		// Reject responses that aren't valid JSON — prevents silent authz bypass
		return false, nil, fmt.Errorf("authz response is not valid JSON (status %d): %w", resp.StatusCode, err)
	}

	return authzResp.Allowed, &authzResp, nil
}
