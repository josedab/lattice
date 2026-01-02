package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name         string
		config       *Config
		expectHeader string
	}{
		{
			name:         "default token header",
			config:       &Config{},
			expectHeader: "Authorization",
		},
		{
			name: "custom token header",
			config: &Config{
				TokenHeader: "X-Auth-Token",
			},
			expectHeader: "X-Auth-Token",
		},
		{
			name: "with JWKS URI",
			config: &Config{
				JWKSURI: "https://example.com/.well-known/jwks.json",
			},
			expectHeader: "Authorization",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "auth" {
				t.Errorf("expected name 'auth', got %s", filter.Name())
			}
			if filter.config.TokenHeader != tt.expectHeader {
				t.Errorf("expected header %s, got %s", tt.expectHeader, filter.config.TokenHeader)
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"issuer":       "https://issuer.example.com",
		"jwks_uri":     "https://jwks.example.com/.well-known/jwks.json",
		"token_header": "X-Custom-Auth",
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if filter == nil {
		t.Fatal("expected non-nil filter")
	}

	authFilter := filter.(*Filter)
	if authFilter.config.Issuer != "https://issuer.example.com" {
		t.Errorf("expected issuer, got %s", authFilter.config.Issuer)
	}
}

func TestFilter_OnRequest_SkipPaths(t *testing.T) {
	filter := New(&Config{
		SkipPaths: []string{"/health", "/public"},
	})

	tests := []struct {
		path   string
		expect types.FilterStatus
	}{
		{"/health", types.FilterContinue},
		{"/health/check", types.FilterContinue},
		{"/public/data", types.FilterContinue},
		{"/api/users", types.FilterStop}, // No token, should stop
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			reqCtx := &types.RequestContext{
				Request:  httptest.NewRequest("GET", tt.path, nil),
				Metadata: make(map[string]any),
			}
			status := filter.OnRequest(context.Background(), reqCtx)
			if status != tt.expect {
				t.Errorf("path %s: expected %d, got %d", tt.path, tt.expect, status)
			}
		})
	}
}

func TestFilter_OnRequest_NoToken(t *testing.T) {
	filter := New(&Config{})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/api/data", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)

	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %d", status)
	}
	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}
	if reqCtx.Response.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401, got %d", reqCtx.Response.StatusCode)
	}
	if reqCtx.Response.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Error("expected WWW-Authenticate header")
	}
}

func TestFilter_ExtractToken(t *testing.T) {
	filter := New(&Config{
		TokenHeader: "Authorization",
		TokenCookie: "auth_token",
	})

	tests := []struct {
		name     string
		setup    func(*http.Request)
		expected string
	}{
		{
			name: "bearer token",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer mytoken123")
			},
			expected: "mytoken123",
		},
		{
			name: "bearer lowercase",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "bearer mytoken456")
			},
			expected: "mytoken456",
		},
		{
			name: "raw token",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "rawtoken789")
			},
			expected: "rawtoken789",
		},
		{
			name: "from cookie",
			setup: func(r *http.Request) {
				r.AddCookie(&http.Cookie{Name: "auth_token", Value: "cookietoken"})
			},
			expected: "cookietoken",
		},
		{
			name:     "no token",
			setup:    func(r *http.Request) {},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/test", nil)
			tt.setup(req)
			token := filter.extractToken(req)
			if token != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, token)
			}
		})
	}
}

func TestFilter_ValidateToken(t *testing.T) {
	filter := New(&Config{
		Issuer:    "https://issuer.example.com",
		Audiences: []string{"test-audience"},
	})

	tests := []struct {
		name    string
		token   string
		wantErr bool
	}{
		{
			name:    "invalid format - no dots",
			token:   "invalidtoken",
			wantErr: true,
		},
		{
			name:    "invalid format - one dot",
			token:   "header.payload",
			wantErr: true,
		},
		{
			name:    "invalid base64 header",
			token:   "!!!.payload.signature",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := filter.validateToken(tt.token)
			if tt.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestNewJWKS(t *testing.T) {
	jwks := NewJWKS("https://example.com/.well-known/jwks.json")
	if jwks == nil {
		t.Fatal("expected non-nil JWKS")
	}
	if jwks.uri != "https://example.com/.well-known/jwks.json" {
		t.Errorf("unexpected URI: %s", jwks.uri)
	}
	if jwks.ttl != 1*time.Hour {
		t.Errorf("expected 1 hour TTL, got %v", jwks.ttl)
	}
}

func TestLoadPublicKeyFromPEM(t *testing.T) {
	tests := []struct {
		name    string
		pem     string
		wantErr bool
	}{
		{
			name:    "invalid PEM",
			pem:     "not valid pem data",
			wantErr: true,
		},
		{
			name: "empty PEM block",
			pem: `-----BEGIN PUBLIC KEY-----
-----END PUBLIC KEY-----`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadPublicKeyFromPEM([]byte(tt.pem))
			if tt.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
		})
	}
}
