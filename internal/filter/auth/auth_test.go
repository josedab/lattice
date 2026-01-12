package auth

import (
	"context"
	"crypto"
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

func TestNewFromConfig_AllOptions(t *testing.T) {
	config := map[string]any{
		"issuer":       "https://issuer.example.com",
		"jwks_uri":     "https://jwks.example.com/.well-known/jwks.json",
		"token_header": "X-Custom-Auth",
		"token_cookie": "auth_cookie",
		"audiences":    []any{"aud1", "aud2"},
		"skip_paths":   []any{"/health", "/public"},
		"claims_headers": map[string]any{
			"sub":   "X-User-ID",
			"email": "X-User-Email",
		},
		"required_claims": map[string]any{
			"role": "admin",
		},
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	authFilter := filter.(*Filter)

	if authFilter.config.Issuer != "https://issuer.example.com" {
		t.Errorf("expected issuer, got %s", authFilter.config.Issuer)
	}
	if authFilter.config.TokenHeader != "X-Custom-Auth" {
		t.Errorf("expected token header X-Custom-Auth, got %s", authFilter.config.TokenHeader)
	}
	if authFilter.config.TokenCookie != "auth_cookie" {
		t.Errorf("expected token cookie auth_cookie, got %s", authFilter.config.TokenCookie)
	}
	if len(authFilter.config.Audiences) != 2 {
		t.Errorf("expected 2 audiences, got %d", len(authFilter.config.Audiences))
	}
	if len(authFilter.config.SkipPaths) != 2 {
		t.Errorf("expected 2 skip paths, got %d", len(authFilter.config.SkipPaths))
	}
	if len(authFilter.config.ClaimsHeaders) != 2 {
		t.Errorf("expected 2 claims headers, got %d", len(authFilter.config.ClaimsHeaders))
	}
	if authFilter.config.ClaimsHeaders["sub"] != "X-User-ID" {
		t.Error("expected sub claim to map to X-User-ID")
	}
	if len(authFilter.config.RequiredClaims) != 1 {
		t.Errorf("expected 1 required claim, got %d", len(authFilter.config.RequiredClaims))
	}
	if authFilter.config.RequiredClaims["role"] != "admin" {
		t.Error("expected role claim to be admin")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}
}

func TestFilter_ValidateToken_ExpiredToken(t *testing.T) {
	filter := New(&Config{})

	// Create a token with expired timestamp (in the past)
	// Header: {"alg":"RS256","typ":"JWT"}
	// Claims: {"exp": 1000} (expired in 1970)
	header := "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9"
	claims := "eyJleHAiOjEwMDB9" // {"exp":1000}
	signature := "testsignature"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for expired token")
	}
	if err.Error() != "token expired" {
		t.Errorf("expected 'token expired' error, got: %v", err)
	}
}

func TestFilter_ValidateToken_InvalidIssuer(t *testing.T) {
	filter := New(&Config{
		Issuer: "https://expected-issuer.com",
	})

	// Header: {"alg":"RS256"}
	// Claims: {"iss":"https://wrong-issuer.com","exp":9999999999}
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "eyJpc3MiOiJodHRwczovL3dyb25nLWlzc3Vlci5jb20iLCJleHAiOjk5OTk5OTk5OTl9"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for invalid issuer")
	}
	if err.Error() != "invalid issuer" {
		t.Errorf("expected 'invalid issuer' error, got: %v", err)
	}
}

func TestFilter_ValidateToken_InvalidAudience(t *testing.T) {
	filter := New(&Config{
		Audiences: []string{"expected-audience"},
	})

	// Header: {"alg":"RS256"}
	// Claims: {"aud":"wrong-audience","exp":9999999999}
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "eyJhdWQiOiJ3cm9uZy1hdWRpZW5jZSIsImV4cCI6OTk5OTk5OTk5OX0"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for invalid audience")
	}
	if err.Error() != "invalid audience" {
		t.Errorf("expected 'invalid audience' error, got: %v", err)
	}
}

func TestFilter_ValidateToken_MissingRequiredClaim(t *testing.T) {
	filter := New(&Config{
		RequiredClaims: map[string]string{
			"role": "admin",
		},
	})

	// Header: {"alg":"RS256"}
	// Claims: {"exp":9999999999} - missing role claim
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "eyJleHAiOjk5OTk5OTk5OTl9"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for missing required claim")
	}
}

func TestFilter_ValidateToken_WrongRequiredClaimValue(t *testing.T) {
	filter := New(&Config{
		RequiredClaims: map[string]string{
			"role": "admin",
		},
	})

	// Header: {"alg":"RS256"}
	// Claims: {"role":"user","exp":9999999999}
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "eyJyb2xlIjoidXNlciIsImV4cCI6OTk5OTk5OTk5OX0"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for wrong required claim value")
	}
}

func TestFilter_ValidateToken_InvalidClaimsBase64(t *testing.T) {
	filter := New(&Config{})

	// Valid header but invalid base64 in claims
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "!!invalid!!"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for invalid claims base64")
	}
}

func TestFilter_ValidateToken_InvalidClaimsJSON(t *testing.T) {
	filter := New(&Config{})

	// Valid header but invalid JSON in claims (base64 of "notjson")
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "bm90anNvbg" // base64("notjson")
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for invalid claims JSON")
	}
}

func TestFilter_ValidateToken_InvalidHeaderJSON(t *testing.T) {
	filter := New(&Config{})

	// Invalid JSON in header (base64 of "notjson")
	header := "bm90anNvbg" // base64("notjson")
	claims := "eyJleHAiOjk5OTk5OTk5OTl9"
	signature := "testsig"

	token := header + "." + claims + "." + signature

	_, err := filter.validateToken(token)
	if err == nil {
		t.Error("expected error for invalid header JSON")
	}
}

func TestFilter_VerifySignature_NoKey(t *testing.T) {
	filter := New(&Config{})

	parts := []string{"header", "claims", "signature"}
	err := filter.verifySignature(parts, "RS256", "kid1")

	if err == nil {
		t.Error("expected error when no signing key available")
	}
	if err.Error() != "no signing key available" {
		t.Errorf("expected 'no signing key available' error, got: %v", err)
	}
}

func TestFilter_VerifySignature_UnsupportedAlgorithm(t *testing.T) {
	// Create a filter with a static public key
	filter := New(&Config{
		PublicKey: &mockPublicKey{},
	})

	parts := []string{"header", "claims", "signature"}
	err := filter.verifySignature(parts, "HS256", "")

	if err == nil {
		t.Error("expected error for unsupported algorithm")
	}
}

func TestFilter_VerifySignature_InvalidSignatureBase64(t *testing.T) {
	filter := New(&Config{
		PublicKey: &mockPublicKey{},
	})

	parts := []string{"header", "claims", "!!invalid!!"}
	err := filter.verifySignature(parts, "RS256", "")

	if err == nil {
		t.Error("expected error for invalid signature base64")
	}
}

func TestVerifyRSA_NotRSAKey(t *testing.T) {
	err := verifyRSA(&mockPublicKey{}, crypto.SHA256, "input", []byte("sig"))
	if err == nil {
		t.Error("expected error for non-RSA key")
	}
	if err.Error() != "key is not RSA" {
		t.Errorf("expected 'key is not RSA' error, got: %v", err)
	}
}

func TestJWKS_GetKey_NotFound(t *testing.T) {
	// Create JWKS with no keys
	jwks := &JWKS{
		uri:       "https://example.com/jwks",
		keys:      make(map[string]crypto.PublicKey),
		lastFetch: time.Now(), // Recent fetch so no refresh
		ttl:       1 * time.Hour,
	}

	_, err := jwks.GetKey("nonexistent-kid")
	if err == nil {
		t.Error("expected error for non-existent key")
	}
}

func TestJWKS_GetKey_CachedKey(t *testing.T) {
	jwks := &JWKS{
		uri:       "https://example.com/jwks",
		keys:      make(map[string]crypto.PublicKey),
		lastFetch: time.Now(),
		ttl:       1 * time.Hour,
	}

	// Add a key manually
	testKey := &mockPublicKey{}
	jwks.keys["test-kid"] = testKey

	key, err := jwks.GetKey("test-kid")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if key != testKey {
		t.Error("expected cached key to be returned")
	}
}

func TestJWKS_Refresh_InvalidURL(t *testing.T) {
	jwks := &JWKS{
		uri:  "http://invalid.localhost.invalid:99999/jwks",
		keys: make(map[string]crypto.PublicKey),
		ttl:  1 * time.Hour,
	}

	err := jwks.refresh()
	if err == nil {
		t.Error("expected error for invalid URL")
	}
}

func TestJWKS_Refresh_HTTPServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwksResponse := `{
			"keys": [
				{
					"kid": "key1",
					"kty": "RSA",
					"n": "test",
					"e": "AQAB"
				},
				{
					"kid": "key2",
					"kty": "EC"
				}
			]
		}`
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(jwksResponse))
	}))
	defer server.Close()

	jwks := &JWKS{
		uri:  server.URL,
		keys: make(map[string]crypto.PublicKey),
		ttl:  1 * time.Hour,
	}

	err := jwks.refresh()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// The keys won't be parsed correctly without valid x5c, but refresh should succeed
	if jwks.lastFetch.IsZero() {
		t.Error("expected lastFetch to be set")
	}
}

func TestJWKS_Refresh_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	jwks := &JWKS{
		uri:  server.URL,
		keys: make(map[string]crypto.PublicKey),
		ttl:  1 * time.Hour,
	}

	err := jwks.refresh()
	if err == nil {
		t.Error("expected error for HTTP error response")
	}
}

func TestJWKS_Refresh_InvalidJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("invalid json"))
	}))
	defer server.Close()

	jwks := &JWKS{
		uri:  server.URL,
		keys: make(map[string]crypto.PublicKey),
		ttl:  1 * time.Hour,
	}

	err := jwks.refresh()
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestFilter_OnRequest_InvalidToken(t *testing.T) {
	filter := New(&Config{})

	req := httptest.NewRequest("GET", "/api/data", nil)
	req.Header.Set("Authorization", "Bearer invalid.token")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)

	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %d", status)
	}
	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}
	if reqCtx.Response.StatusCode != http.StatusForbidden {
		t.Errorf("expected 403, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_ExtractToken_HeaderPriority(t *testing.T) {
	filter := New(&Config{
		TokenHeader: "Authorization",
		TokenCookie: "auth_token",
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("Authorization", "Bearer headertoken")
	req.AddCookie(&http.Cookie{Name: "auth_token", Value: "cookietoken"})

	// Header should take priority over cookie
	token := filter.extractToken(req)
	if token != "headertoken" {
		t.Errorf("expected headertoken, got %s", token)
	}
}

func TestFilter_ExtractToken_NoCookie(t *testing.T) {
	// Filter without token cookie configured
	filter := New(&Config{
		TokenHeader: "Authorization",
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.AddCookie(&http.Cookie{Name: "auth_token", Value: "cookietoken"})

	token := filter.extractToken(req)
	if token != "" {
		t.Errorf("expected empty token, got %s", token)
	}
}

// mockPublicKey is a mock implementation for testing
type mockPublicKey struct{}

func (m *mockPublicKey) Equal(x crypto.PublicKey) bool {
	return false
}

func TestVerifyRS384(t *testing.T) {
	err := verifyRS384(&mockPublicKey{}, "input", []byte("sig"))
	if err == nil {
		t.Error("expected error for non-RSA key")
	}
}

func TestVerifyRS512(t *testing.T) {
	err := verifyRS512(&mockPublicKey{}, "input", []byte("sig"))
	if err == nil {
		t.Error("expected error for non-RSA key")
	}
}

func TestJWKS_GetKey_RefreshOnExpiry(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwksResponse := `{"keys": []}`
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(jwksResponse))
	}))
	defer server.Close()

	jwks := &JWKS{
		uri:       server.URL,
		keys:      make(map[string]crypto.PublicKey),
		lastFetch: time.Now().Add(-2 * time.Hour), // Expired
		ttl:       1 * time.Hour,
	}

	// Add a cached key
	testKey := &mockPublicKey{}
	jwks.keys["cached-kid"] = testKey

	// Should return cached key even after refresh (since refresh returns empty)
	key, err := jwks.GetKey("cached-kid")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if key != testKey {
		t.Error("expected cached key to be returned")
	}
}

func TestNewFromConfig_EmptyConfig(t *testing.T) {
	config := map[string]any{}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if filter == nil {
		t.Fatal("expected non-nil filter")
	}

	authFilter := filter.(*Filter)
	if authFilter.config.TokenHeader != "Authorization" {
		t.Error("expected default token header")
	}
}

func TestFilter_ValidateToken_ValidAudience(t *testing.T) {
	filter := New(&Config{
		Audiences: []string{"aud1", "valid-audience", "aud3"},
	})

	// Header: {"alg":"RS256"}
	// Claims: {"aud":"valid-audience","exp":9999999999}
	header := "eyJhbGciOiJSUzI1NiJ9"
	claims := "eyJhdWQiOiJ2YWxpZC1hdWRpZW5jZSIsImV4cCI6OTk5OTk5OTk5OX0"
	signature := "dGVzdHNpZw" // base64("testsig")

	token := header + "." + claims + "." + signature

	// Will fail on signature verification, but should pass audience check
	_, err := filter.validateToken(token)
	// Error should be about signature, not audience
	if err != nil && err.Error() == "invalid audience" {
		t.Error("audience validation should have passed")
	}
}
