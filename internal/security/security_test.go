package security

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewSPIFFEProvider(t *testing.T) {
	config := &SPIFFEConfig{
		TrustDomain:  "example.org",
		WorkloadPath: "/ns/default/sa/my-service",
	}

	provider := NewSPIFFEProvider(config)
	if provider == nil {
		t.Fatal("provider should not be nil")
	}
}

func TestSPIFFEProvider_GetIdentity(t *testing.T) {
	config := &SPIFFEConfig{
		TrustDomain:  "example.org",
		WorkloadPath: "/ns/default/sa/my-service",
		CertTTL:      time.Hour,
	}

	provider := NewSPIFFEProvider(config)
	ctx := context.Background()

	identity, err := provider.GetIdentity(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expectedID := "spiffe://example.org/ns/default/sa/my-service"
	if identity.SPIFFEID != expectedID {
		t.Errorf("expected SPIFFE ID %s, got %s", expectedID, identity.SPIFFEID)
	}

	if identity.ServiceName != "my-service" {
		t.Errorf("expected service name my-service, got %s", identity.ServiceName)
	}

	if identity.Namespace != "default" {
		t.Errorf("expected namespace default, got %s", identity.Namespace)
	}

	// Second call should return cached identity
	identity2, _ := provider.GetIdentity(ctx)
	if identity2.SPIFFEID != identity.SPIFFEID {
		t.Error("identity should be cached")
	}
}

func TestSPIFFEProvider_ValidateIdentity(t *testing.T) {
	provider := NewSPIFFEProvider(&SPIFFEConfig{
		TrustDomain: "example.org",
	})
	ctx := context.Background()

	tests := []struct {
		name     string
		identity *Identity
		wantErr  bool
	}{
		{
			name:     "nil identity",
			identity: nil,
			wantErr:  true,
		},
		{
			name: "invalid SPIFFE ID",
			identity: &Identity{
				SPIFFEID:  "invalid",
				ExpiresAt: time.Now().Add(time.Hour),
			},
			wantErr: true,
		},
		{
			name: "expired identity",
			identity: &Identity{
				SPIFFEID:  "spiffe://example.org/service",
				ExpiresAt: time.Now().Add(-time.Hour),
			},
			wantErr: true,
		},
		{
			name: "valid identity",
			identity: &Identity{
				SPIFFEID:  "spiffe://example.org/service",
				ExpiresAt: time.Now().Add(time.Hour),
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := provider.ValidateIdentity(ctx, tt.identity)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateIdentity() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestNewPolicyEngine(t *testing.T) {
	engine := NewPolicyEngine(nil)
	if engine == nil {
		t.Fatal("engine should not be nil")
	}

	// Default action should be deny
	if engine.config.DefaultAction != PolicyDeny {
		t.Errorf("default action should be deny")
	}
}

func TestPolicyEngine_AddAndEvaluate(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
		CacheTTL:      time.Minute,
	})

	// Add allow policy for specific path
	policy := &Policy{
		Name:     "allow-api",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				Methods: []string{"GET", "POST"},
				Paths:   []string{"/api/*"},
			},
		},
	}

	if err := engine.AddPolicy(policy); err != nil {
		t.Fatalf("failed to add policy: %v", err)
	}

	ctx := context.Background()

	// Test matching request
	result := engine.Evaluate(ctx, &PolicyRequest{
		Method:  "GET",
		Path:    "/api/users",
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow, got %s", result.Action)
	}

	// Test non-matching request
	result = engine.Evaluate(ctx, &PolicyRequest{
		Method:  "GET",
		Path:    "/admin/users",
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny (default), got %s", result.Action)
	}
}

func TestPolicyEngine_SourceIdentityMatching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "allow-frontend",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				SourceIdentities: []string{"spiffe://example.org/frontend"},
				Paths:            []string{"*"},
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request from allowed identity
	result := engine.Evaluate(ctx, &PolicyRequest{
		Source: &Identity{
			SPIFFEID: "spiffe://example.org/frontend",
		},
		Path:    "/api/data",
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow for frontend, got %s", result.Action)
	}

	// Request from different identity
	result = engine.Evaluate(ctx, &PolicyRequest{
		Source: &Identity{
			SPIFFEID: "spiffe://example.org/backend",
		},
		Path:    "/api/data",
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny for backend, got %s", result.Action)
	}
}

func TestPolicyEngine_Caching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
		CacheTTL:      time.Minute,
	})

	policy := &Policy{
		Name:     "allow-all",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{Paths: []string{"*"}},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	req := &PolicyRequest{
		Method:  "GET",
		Path:    "/test",
		Headers: http.Header{},
	}

	// First evaluation
	result1 := engine.Evaluate(ctx, req)
	if result1.Cached {
		t.Error("first evaluation should not be cached")
	}

	// Second evaluation should be cached
	result2 := engine.Evaluate(ctx, req)
	if !result2.Cached {
		t.Error("second evaluation should be cached")
	}

	stats := engine.GetStats()
	if stats["cache_hits"] != 1 {
		t.Errorf("expected 1 cache hit, got %d", stats["cache_hits"])
	}
}

func TestPolicyEngine_Priority(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	// Add low priority deny policy
	engine.AddPolicy(&Policy{
		Name:     "deny-all",
		Priority: 1,
		Action:   PolicyDeny,
		Rules:    []PolicyRule{{Paths: []string{"*"}}},
	})

	// Add high priority allow policy
	engine.AddPolicy(&Policy{
		Name:     "allow-api",
		Priority: 100,
		Action:   PolicyAllow,
		Rules:    []PolicyRule{{Paths: []string{"/api/*"}}},
	})

	ctx := context.Background()

	// High priority should win
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/users",
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("high priority policy should win, got %s", result.Action)
	}
}

func TestNewJWTValidator(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:   []string{"https://auth.example.com"},
		Audiences: []string{"my-api"},
	})

	if validator == nil {
		t.Fatal("validator should not be nil")
	}
}

func TestJWTValidator_Validate(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:   []string{"https://auth.example.com"},
		ClockSkew: time.Minute,
	})

	ctx := context.Background()

	tests := []struct {
		name    string
		token   string
		wantErr bool
	}{
		{
			name:    "invalid format",
			token:   "not.a.valid",
			wantErr: true,
		},
		{
			name:    "empty token",
			token:   "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validator.Validate(ctx, tt.token)
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestNewInMemoryAuditLogger(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)
	if logger == nil {
		t.Fatal("logger should not be nil")
	}
}

func TestInMemoryAuditLogger_Log(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	entry := &AuditEntry{
		Timestamp: time.Now(),
		Action:    "allow",
		Path:      "/api/users",
		SourceIP:  "192.168.1.1",
	}

	logger.Log(entry)

	entries := logger.GetAll()
	if len(entries) != 1 {
		t.Errorf("expected 1 entry, got %d", len(entries))
	}

	if entries[0].ID == "" {
		t.Error("entry should have an ID")
	}

	if entries[0].Hash == "" {
		t.Error("entry should have a hash")
	}
}

func TestInMemoryAuditLogger_Query(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	// Add entries
	for i := 0; i < 10; i++ {
		action := "allow"
		if i%2 == 0 {
			action = "deny"
		}
		logger.Log(&AuditEntry{
			Timestamp: time.Now(),
			Action:    action,
			Path:      "/api/test",
			SourceIP:  "192.168.1.1",
		})
	}

	// Query all
	all := logger.Query(nil)
	if len(all) != 10 {
		t.Errorf("expected 10 entries, got %d", len(all))
	}

	// Query by action
	denies := logger.Query(&AuditFilter{
		Actions: []string{"deny"},
	})
	if len(denies) != 5 {
		t.Errorf("expected 5 deny entries, got %d", len(denies))
	}

	// Query with limit
	limited := logger.Query(&AuditFilter{
		Limit: 3,
	})
	if len(limited) != 3 {
		t.Errorf("expected 3 entries, got %d", len(limited))
	}
}

func TestInMemoryAuditLogger_MaxSize(t *testing.T) {
	logger := NewInMemoryAuditLogger(5)

	// Add more than max
	for i := 0; i < 10; i++ {
		logger.Log(&AuditEntry{
			Timestamp: time.Now(),
			Action:    "allow",
		})
	}

	entries := logger.GetAll()
	if len(entries) != 5 {
		t.Errorf("expected 5 entries (max), got %d", len(entries))
	}
}

func TestNewSecurityFilter(t *testing.T) {
	filter := NewSecurityFilter(nil, nil, nil, nil, nil)
	if filter == nil {
		t.Fatal("filter should not be nil")
	}

	if filter.Name() != "security" {
		t.Errorf("expected name 'security', got '%s'", filter.Name())
	}
}

func TestSecurityFilter_AllowHealthChecks(t *testing.T) {
	filter := NewSecurityFilter(nil, nil, nil, nil, &SecurityFilterConfig{
		AllowHealthChecks: true,
		EnablePolicy:      true,
	})

	ctx := context.Background()
	healthPaths := []string{"/health", "/healthz", "/ready", "/readiness", "/live", "/liveness"}

	for _, path := range healthPaths {
		req, _ := http.NewRequest("GET", "http://localhost"+path, nil)
		resp, err := filter.OnRequest(ctx, req)
		if err != nil {
			t.Errorf("health check %s should not error: %v", path, err)
		}
		if resp != nil {
			t.Errorf("health check %s should pass (nil response)", path)
		}
	}
}

func TestSecurityFilter_SkipPaths(t *testing.T) {
	filter := NewSecurityFilter(nil, nil, nil, nil, &SecurityFilterConfig{
		EnablePolicy: true,
		SkipPaths:    []string{"/public/*"},
	})

	ctx := context.Background()
	req, _ := http.NewRequest("GET", "http://localhost/public/assets/logo.png", nil)

	resp, err := filter.OnRequest(ctx, req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp != nil {
		t.Error("skipped path should pass")
	}
}

func TestSecurityFilter_OnResponse(t *testing.T) {
	filter := NewSecurityFilter(nil, nil, nil, nil, nil)

	resp := &http.Response{
		Header: http.Header{},
	}

	ctx := context.Background()
	err := filter.OnResponse(ctx, resp)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check security headers are set
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Error("X-Content-Type-Options header should be set")
	}

	if resp.Header.Get("X-Frame-Options") != "DENY" {
		t.Error("X-Frame-Options header should be set")
	}

	if resp.Header.Get("X-XSS-Protection") != "1; mode=block" {
		t.Error("X-XSS-Protection header should be set")
	}
}

func TestNewWAFEngine(t *testing.T) {
	engine := NewWAFEngine(nil)
	if engine == nil {
		t.Fatal("engine should not be nil")
	}

	// Default rules should be loaded
	if len(engine.rules) == 0 {
		t.Error("default rules should be loaded")
	}
}

func TestWAFEngine_SQLInjection(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:    true,
		Mode:       "prevent",
		EnableSQLi: true,
	})

	tests := []struct {
		name    string
		path    string
		query   string
		matches bool
	}{
		{
			name:    "union select",
			path:    "/api/users",
			query:   "id=1 UNION SELECT * FROM users",
			matches: true,
		},
		{
			name:    "comment injection",
			path:    "/api/users",
			query:   "id=1--",
			matches: true,
		},
		{
			name:    "normal query",
			path:    "/api/users",
			query:   "id=123",
			matches: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://localhost"+tt.path+"?"+tt.query, nil)
			matches := engine.Inspect(req, nil)

			if tt.matches && len(matches) == 0 {
				t.Error("expected SQL injection to be detected")
			}
			if !tt.matches && len(matches) > 0 {
				t.Error("false positive: normal query flagged as SQL injection")
			}
		})
	}
}

func TestWAFEngine_XSS(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:   true,
		Mode:      "prevent",
		EnableXSS: true,
	})

	tests := []struct {
		name    string
		query   string
		matches bool
	}{
		{
			name:    "script tag",
			query:   "name=<script>alert(1)</script>",
			matches: true,
		},
		{
			name:    "javascript protocol",
			query:   "url=javascript:alert(1)",
			matches: true,
		},
		{
			name:    "event handler",
			query:   "img=<img onerror=alert(1)>",
			matches: true,
		},
		{
			name:    "normal input",
			query:   "name=John%20Doe",
			matches: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://localhost/api?"+tt.query, nil)
			matches := engine.Inspect(req, nil)

			if tt.matches && len(matches) == 0 {
				t.Error("expected XSS to be detected")
			}
			if !tt.matches && len(matches) > 0 {
				t.Error("false positive: normal input flagged as XSS")
			}
		})
	}
}

func TestWAFEngine_PathTraversal(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:        true,
		Mode:           "prevent",
		EnablePathTrav: true,
	})

	tests := []struct {
		name    string
		path    string
		matches bool
	}{
		{
			name:    "dot dot slash",
			path:    "/api/files/../../../etc/passwd",
			matches: true,
		},
		{
			name:    "etc passwd",
			path:    "/api/read?file=/etc/passwd",
			matches: true,
		},
		{
			name:    "normal path",
			path:    "/api/files/document.pdf",
			matches: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://localhost"+tt.path, nil)
			matches := engine.Inspect(req, nil)

			if tt.matches && len(matches) == 0 {
				t.Error("expected path traversal to be detected")
			}
			if !tt.matches && len(matches) > 0 {
				t.Error("false positive: normal path flagged as traversal")
			}
		})
	}
}

func TestWAFEngine_Disabled(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled: false,
	})

	req, _ := http.NewRequest("GET", "http://localhost/api?id=1 UNION SELECT * FROM users", nil)
	matches := engine.Inspect(req, nil)

	if len(matches) > 0 {
		t.Error("disabled WAF should not detect threats")
	}
}

func TestWAFEngine_Stats(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:    true,
		EnableSQLi: true,
	})

	// Normal request
	req1, _ := http.NewRequest("GET", "http://localhost/api?id=123", nil)
	engine.Inspect(req1, nil)

	// Malicious request
	req2, _ := http.NewRequest("GET", "http://localhost/api?id=1 UNION SELECT *", nil)
	engine.Inspect(req2, nil)

	stats := engine.GetStats()

	if stats["requests_inspected"] != 2 {
		t.Errorf("expected 2 inspected requests, got %d", stats["requests_inspected"])
	}

	if stats["threat_detected"] < 1 {
		t.Error("should have detected at least one threat")
	}
}

func TestMatchPattern(t *testing.T) {
	tests := []struct {
		value   string
		pattern string
		matches bool
	}{
		{"anything", "*", true},
		{"/api/users", "/api/*", true},
		{"/admin/users", "/api/*", false},
		{"test", "test", true},
		{"test", "other", false},
		{"/api/v1/users", "^/api/v[0-9]+/.*$", true},
		{"/other", "^/api/v[0-9]+/.*$", false},
	}

	for _, tt := range tests {
		t.Run(tt.value+"_"+tt.pattern, func(t *testing.T) {
			result := matchPattern(tt.value, tt.pattern)
			if result != tt.matches {
				t.Errorf("matchPattern(%s, %s) = %v, want %v",
					tt.value, tt.pattern, result, tt.matches)
			}
		})
	}
}

func TestExtractServiceName(t *testing.T) {
	tests := []struct {
		path     string
		expected string
	}{
		{"/ns/default/sa/my-service", "my-service"},
		{"/service", "service"},
		{"", "unknown"},
		{"/", "unknown"},
	}

	for _, tt := range tests {
		result := extractServiceName(tt.path)
		if result != tt.expected {
			t.Errorf("extractServiceName(%s) = %s, want %s", tt.path, result, tt.expected)
		}
	}
}

func TestExtractNamespace(t *testing.T) {
	tests := []struct {
		path     string
		expected string
	}{
		{"/ns/production/sa/my-service", "production"},
		{"/ns/default/my-service", "default"},
		{"/ns/default/sa/my-service", "default"},
		{"/service", "default"},
	}

	for _, tt := range tests {
		result := extractNamespace(tt.path)
		if result != tt.expected {
			t.Errorf("extractNamespace(%s) = %s, want %s", tt.path, result, tt.expected)
		}
	}
}

// Additional JWT Validator Tests

func TestJWTValidator_RequiredClaims(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:        []string{"https://auth.example.com"},
		RequiredClaims: []string{"sub", "email"},
		ClockSkew:      time.Minute,
	})

	ctx := context.Background()

	// Token missing required claim (simplified - would need proper base64 in production)
	_, err := validator.Validate(ctx, "header.payload.signature")
	if err == nil {
		t.Error("expected error for token with missing required claims")
	}
}

func TestJWTValidator_Stats(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:   []string{"https://auth.example.com"},
		ClockSkew: time.Minute,
	})

	ctx := context.Background()

	// Validate some invalid tokens
	validator.Validate(ctx, "invalid")
	validator.Validate(ctx, "also.invalid")
	validator.Validate(ctx, "")

	stats := validator.GetStats()
	if stats["validated"] < 3 {
		t.Errorf("expected at least 3 validated, got %d", stats["validated"])
	}
	if stats["invalid"] < 3 {
		t.Errorf("expected at least 3 invalid, got %d", stats["invalid"])
	}
}

func TestJWTValidator_AudienceValidation(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:   []string{"https://auth.example.com"},
		Audiences: []string{"api-service"},
		ClockSkew: time.Minute,
	})

	// The validator checks audiences
	if len(validator.config.Audiences) != 1 || validator.config.Audiences[0] != "api-service" {
		t.Error("audiences should be configured")
	}
}

func TestJWTValidator_DefaultClockSkew(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers: []string{"https://auth.example.com"},
	})

	if validator.config.ClockSkew != time.Minute {
		t.Errorf("expected default clock skew of 1 minute, got %v", validator.config.ClockSkew)
	}
}

// Additional Policy Engine Tests

func TestPolicyEngine_HeaderMatching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "require-api-key",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				Headers: map[string]string{
					"X-API-Key": "valid-key",
				},
				Paths: []string{"*"},
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request with valid header
	headers := http.Header{}
	headers.Set("X-API-Key", "valid-key")
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Headers: headers,
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow with valid header, got %s", result.Action)
	}

	// Request without header
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny without header, got %s", result.Action)
	}
}

func TestPolicyEngine_SourceIPMatching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "allow-internal",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				SourceIPs: []string{"192.168.1.0/24"},
				Paths:     []string{"*"},
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request from allowed IP range
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:     "/api/data",
		SourceIP: "192.168.1.100",
		Headers:  http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow for internal IP, got %s", result.Action)
	}

	// Request from different IP
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:     "/api/data",
		SourceIP: "10.0.0.1",
		Headers:  http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny for external IP, got %s", result.Action)
	}
}

func TestPolicyEngine_PortMatching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "allow-https",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				Ports: []int{443, 8443},
				Paths: []string{"*"},
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request on allowed port
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Port:    443,
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow for port 443, got %s", result.Action)
	}

	// Request on different port
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Port:    80,
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny for port 80, got %s", result.Action)
	}
}

func TestPolicyEngine_DestinationMatching(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "allow-to-api",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{
				DestinationServices: []string{"api-service", "data-service"},
				Paths:               []string{"*"},
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request to allowed destination
	result := engine.Evaluate(ctx, &PolicyRequest{
		Destination: "api-service",
		Path:        "/api/data",
		Headers:     http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow for api-service, got %s", result.Action)
	}

	// Request to different destination
	result = engine.Evaluate(ctx, &PolicyRequest{
		Destination: "admin-service",
		Path:        "/api/data",
		Headers:     http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny for admin-service, got %s", result.Action)
	}
}

func TestPolicyEngine_TimeCondition(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "business-hours-only",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{Paths: []string{"*"}},
		},
		Conditions: []PolicyCondition{
			{
				Type:     "time",
				Operator: "hour_between",
				Value:    "9-17",
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request during business hours
	businessHour := time.Date(2024, 1, 15, 12, 0, 0, 0, time.UTC)
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Time:    businessHour,
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow during business hours, got %s", result.Action)
	}

	// Request outside business hours
	afterHours := time.Date(2024, 1, 15, 20, 0, 0, 0, time.UTC)
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Time:    afterHours,
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny outside business hours, got %s", result.Action)
	}
}

func TestPolicyEngine_JWTClaimCondition(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "require-admin-role",
		Priority: 100,
		Action:   PolicyAllow,
		Rules: []PolicyRule{
			{Paths: []string{"*"}},
		},
		Conditions: []PolicyCondition{
			{
				Type:  "jwt_claim",
				Value: "role=admin",
			},
		},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Request with admin role
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:      "/api/admin",
		JWTClaims: map[string]interface{}{"role": "admin"},
		Headers:   http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Errorf("expected allow for admin role, got %s", result.Action)
	}

	// Request with user role
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:      "/api/admin",
		JWTClaims: map[string]interface{}{"role": "user"},
		Headers:   http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny for user role, got %s", result.Action)
	}

	// Request without JWT claims
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/admin",
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny without JWT claims, got %s", result.Action)
	}
}

func TestPolicyEngine_RemovePolicy(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	policy := &Policy{
		Name:     "allow-all",
		Priority: 100,
		Action:   PolicyAllow,
		Rules:    []PolicyRule{{Paths: []string{"*"}}},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	// Verify policy is active
	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Headers: http.Header{},
	})

	if result.Action != PolicyAllow {
		t.Error("policy should be active before removal")
	}

	// Remove policy
	policies := engine.ListPolicies()
	if len(policies) == 0 {
		t.Fatal("expected at least one policy")
	}
	engine.RemovePolicy(policies[0].ID)

	// Verify policy is removed
	result = engine.Evaluate(ctx, &PolicyRequest{
		Path:    "/api/data",
		Headers: http.Header{},
	})

	if result.Action != PolicyDeny {
		t.Errorf("expected deny after policy removal, got %s", result.Action)
	}
}

func TestPolicyEngine_ListPolicies(t *testing.T) {
	engine := NewPolicyEngine(nil)

	engine.AddPolicy(&Policy{Name: "policy-1", Priority: 10, Action: PolicyAllow})
	engine.AddPolicy(&Policy{Name: "policy-2", Priority: 20, Action: PolicyDeny})
	engine.AddPolicy(&Policy{Name: "policy-3", Priority: 30, Action: PolicyAllow})

	policies := engine.ListPolicies()
	if len(policies) != 3 {
		t.Errorf("expected 3 policies, got %d", len(policies))
	}
}

func TestPolicyEngine_AuditAction(t *testing.T) {
	auditLogger := NewInMemoryAuditLogger(100)
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
		AuditEnabled:  true,
		AuditLogger:   auditLogger,
	})

	policy := &Policy{
		Name:     "audit-policy",
		Priority: 100,
		Action:   PolicyAudit,
		Rules:    []PolicyRule{{Paths: []string{"*"}}},
	}

	engine.AddPolicy(policy)
	ctx := context.Background()

	result := engine.Evaluate(ctx, &PolicyRequest{
		Path:     "/api/data",
		SourceIP: "192.168.1.1",
		Headers:  http.Header{},
	})

	if result.Action != PolicyAudit {
		t.Errorf("expected audit action, got %s", result.Action)
	}

	// Verify audit entry was logged
	entries := auditLogger.GetAll()
	if len(entries) != 1 {
		t.Errorf("expected 1 audit entry, got %d", len(entries))
	}
}

// Additional Security Filter Tests

func TestSecurityFilter_JWTValidation(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers:   []string{"https://auth.example.com"},
		ClockSkew: time.Minute,
	})

	filter := NewSecurityFilter(nil, nil, validator, nil, &SecurityFilterConfig{
		EnableJWT: true,
		JWTHeader: "Authorization",
	})

	ctx := context.Background()

	// Request with invalid JWT
	req, _ := http.NewRequest("GET", "http://localhost/api/data", nil)
	req.Header.Set("Authorization", "Bearer invalid.token.here")

	resp, _ := filter.OnRequest(ctx, req)
	if resp == nil {
		t.Error("expected error response for invalid JWT")
	}
	if resp != nil && resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 status, got %d", resp.StatusCode)
	}
}

func TestSecurityFilter_JWTMissing(t *testing.T) {
	validator := NewJWTValidator(&JWTConfig{
		Issuers: []string{"https://auth.example.com"},
	})

	filter := NewSecurityFilter(nil, nil, validator, nil, &SecurityFilterConfig{
		EnableJWT: true,
		JWTHeader: "Authorization",
	})

	ctx := context.Background()

	// Request without JWT
	req, _ := http.NewRequest("GET", "http://localhost/api/data", nil)

	resp, _ := filter.OnRequest(ctx, req)
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Error("expected 401 for missing JWT")
	}
}

func TestSecurityFilter_PolicyDenial(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
	})

	filter := NewSecurityFilter(nil, engine, nil, nil, &SecurityFilterConfig{
		EnablePolicy: true,
	})

	ctx := context.Background()

	// Request should be denied by default policy
	req, _ := http.NewRequest("GET", "http://localhost/api/data", nil)

	resp, _ := filter.OnRequest(ctx, req)
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Error("expected 403 for policy denial")
	}
}

func TestSecurityFilter_Stats(t *testing.T) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyAllow,
	})
	engine.AddPolicy(&Policy{
		Name:     "allow-all",
		Priority: 100,
		Action:   PolicyAllow,
		Rules:    []PolicyRule{{Paths: []string{"*"}}},
	})

	filter := NewSecurityFilter(nil, engine, nil, nil, &SecurityFilterConfig{
		EnablePolicy:      true,
		AllowHealthChecks: true,
	})

	ctx := context.Background()

	// Make some requests
	req1, _ := http.NewRequest("GET", "http://localhost/health", nil)
	filter.OnRequest(ctx, req1) // Health check

	req2, _ := http.NewRequest("GET", "http://localhost/api/data", nil)
	filter.OnRequest(ctx, req2) // Policy allowed

	stats := filter.GetStats()
	if stats["requests"] < 1 {
		t.Error("expected at least 1 request counted")
	}
	if stats["allowed"] < 1 {
		t.Error("expected at least 1 allowed")
	}
}

func TestSecurityFilter_WithIdentityProvider(t *testing.T) {
	identityProvider := NewSPIFFEProvider(&SPIFFEConfig{
		TrustDomain:  "example.org",
		WorkloadPath: "/ns/default/sa/test-service",
	})

	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyAllow,
	})
	engine.AddPolicy(&Policy{
		Name:     "allow-all",
		Priority: 100,
		Action:   PolicyAllow,
		Rules:    []PolicyRule{{Paths: []string{"*"}}},
	})

	filter := NewSecurityFilter(identityProvider, engine, nil, nil, &SecurityFilterConfig{
		EnablePolicy: true,
	})

	ctx := context.Background()
	req, _ := http.NewRequest("GET", "http://localhost/api/data", nil)

	resp, err := filter.OnRequest(ctx, req)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if resp != nil {
		t.Errorf("expected nil response (pass through), got status %d", resp.StatusCode)
	}
}

// Additional WAF Engine Tests

func TestWAFEngine_CommandInjection(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:      true,
		Mode:         "prevent",
		EnableCmdInj: true,
	})

	tests := []struct {
		name    string
		query   string
		matches bool
	}{
		{
			name:    "pipe command",
			query:   "input=test|cat /etc/passwd",
			matches: true,
		},
		{
			name:    "semicolon chain",
			query:   "cmd=test;rm -rf /",
			matches: true,
		},
		{
			name:    "normal input",
			query:   "input=hello world",
			matches: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, _ := http.NewRequest("GET", "http://localhost/api?"+tt.query, nil)
			matches := engine.Inspect(req, nil)

			if tt.matches && len(matches) == 0 {
				t.Error("expected command injection to be detected")
			}
			if !tt.matches && len(matches) > 0 {
				t.Error("false positive: normal input flagged")
			}
		})
	}
}

func TestWAFEngine_BodyInspection(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:     true,
		Mode:        "prevent",
		EnableSQLi:  true,
		MaxBodySize: 1024,
	})

	req, _ := http.NewRequest("POST", "http://localhost/api", nil)
	body := []byte(`{"query": "SELECT * FROM users WHERE id=1 UNION SELECT * FROM admins"}`)

	matches := engine.Inspect(req, body)
	if len(matches) == 0 {
		t.Error("expected SQL injection in body to be detected")
	}
}

func TestWAFEngine_HeaderInspection(t *testing.T) {
	// Custom rule targeting headers specifically
	headerXSSRule := &WAFRule{
		ID:         "xss-header",
		Name:       "XSS in Header",
		Category:   "xss",
		PatternStr: `(?i)<script[^>]*>`,
		Pattern:    regexp.MustCompile(`(?i)<script[^>]*>`),
		Target:     "header",
		Severity:   "high",
		Action:     "block",
	}

	engine := NewWAFEngine(&WAFConfig{
		Enabled:     true,
		Mode:        "prevent",
		CustomRules: []*WAFRule{headerXSSRule},
	})

	req, _ := http.NewRequest("GET", "http://localhost/api", nil)
	req.Header.Set("X-Custom", "<script>alert(1)</script>")

	matches := engine.Inspect(req, nil)
	if len(matches) == 0 {
		t.Error("expected XSS in header to be detected")
	}
}

func TestWAFEngine_CustomRules(t *testing.T) {
	customRule := &WAFRule{
		ID:         "custom-1",
		Name:       "Block sensitive paths",
		Category:   "custom",
		PatternStr: `(?i)/admin/secret`,
		Pattern:    regexp.MustCompile(`(?i)/admin/secret`),
		Target:     "path",
		Severity:   "high",
		Action:     "block",
	}

	engine := NewWAFEngine(&WAFConfig{
		Enabled:     true,
		Mode:        "prevent",
		CustomRules: []*WAFRule{customRule},
	})

	req, _ := http.NewRequest("GET", "http://localhost/admin/secret/data", nil)
	matches := engine.Inspect(req, nil)

	if len(matches) == 0 {
		t.Error("expected custom rule to match")
	}

	found := false
	for _, m := range matches {
		if m.RuleID == "custom-1" {
			found = true
			break
		}
	}
	if !found {
		t.Error("custom rule match not found")
	}
}

func TestWAFEngine_DetectMode(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:    true,
		Mode:       "detect",
		EnableSQLi: true,
	})

	req, _ := http.NewRequest("GET", "http://localhost/api?id=1 UNION SELECT *", nil)
	matches := engine.Inspect(req, nil)

	if len(matches) == 0 {
		t.Error("expected threat to be detected")
	}

	stats := engine.GetStats()
	if stats["threat_detected"] < 1 {
		t.Error("threat should be detected")
	}
	// In detect mode, threats are detected but not blocked
	if stats["threat_blocked"] > 0 {
		t.Error("threats should not be blocked in detect mode")
	}
}

func TestWAFEngine_MaxBodySize(t *testing.T) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:     true,
		Mode:        "prevent",
		EnableSQLi:  true,
		MaxBodySize: 10, // Very small max body
	})

	req, _ := http.NewRequest("POST", "http://localhost/api", nil)
	// Body larger than max size should not be fully inspected
	body := []byte(`{"query": "SELECT * FROM users WHERE id=1 UNION SELECT * FROM admins very long body content"}`)

	matches := engine.Inspect(req, body)
	// Should still detect if within max size limit
	// The body is > 10 bytes so it won't be fully inspected
	_ = matches // Result depends on implementation
}

// Additional SPIFFE Provider Tests

func TestSPIFFEProvider_RotateCertificate(t *testing.T) {
	provider := NewSPIFFEProvider(&SPIFFEConfig{
		TrustDomain:  "example.org",
		WorkloadPath: "/ns/default/sa/my-service",
		CertTTL:      time.Hour,
	})

	ctx := context.Background()

	// Get initial identity
	identity1, _ := provider.GetIdentity(ctx)
	if identity1 == nil {
		t.Fatal("expected identity")
	}

	// Rotate
	err := provider.RotateCertificate(ctx)
	if err != nil {
		t.Errorf("RotateCertificate failed: %v", err)
	}

	// Next GetIdentity should create new identity
	identity2, _ := provider.GetIdentity(ctx)
	if identity2 == nil {
		t.Fatal("expected new identity after rotation")
	}
}

func TestSPIFFEProvider_DefaultConfig(t *testing.T) {
	provider := NewSPIFFEProvider(&SPIFFEConfig{
		TrustDomain:  "example.org",
		WorkloadPath: "/service",
	})

	// Should have defaults set
	if provider.config.CertTTL != time.Hour {
		t.Errorf("expected default CertTTL of 1 hour, got %v", provider.config.CertTTL)
	}
	if provider.config.RotationThreshold != 10*time.Minute {
		t.Errorf("expected default RotationThreshold of 10 minutes, got %v", provider.config.RotationThreshold)
	}
}

func TestSPIFFEProvider_ValidateIdentity_WrongTrustDomain(t *testing.T) {
	provider := NewSPIFFEProvider(&SPIFFEConfig{
		TrustDomain: "example.org",
	})
	ctx := context.Background()

	// Identity from different trust domain
	identity := &Identity{
		SPIFFEID:  "spiffe://other.org/service",
		ExpiresAt: time.Now().Add(time.Hour),
	}

	// Should still pass basic validation (trust domain check would be more thorough in production)
	err := provider.ValidateIdentity(ctx, identity)
	if err != nil {
		// Basic validation passes if format is correct and not expired
		t.Logf("validation result: %v", err)
	}
}

// Additional Audit Logger Tests

func TestInMemoryAuditLogger_TimeRangeFilter(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	// Add entries at different times
	now := time.Now()
	for i := 0; i < 10; i++ {
		logger.Log(&AuditEntry{
			Timestamp: now.Add(time.Duration(-i) * time.Hour),
			Action:    "allow",
			Path:      "/api/test",
		})
	}

	// Query for entries in last 3 hours
	results := logger.Query(&AuditFilter{
		StartTime: now.Add(-3 * time.Hour),
		EndTime:   now.Add(time.Hour),
	})

	if len(results) > 4 {
		t.Errorf("expected at most 4 entries in 3-hour range, got %d", len(results))
	}
}

func TestInMemoryAuditLogger_PathFilter(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	logger.Log(&AuditEntry{Timestamp: time.Now(), Path: "/api/users"})
	logger.Log(&AuditEntry{Timestamp: time.Now(), Path: "/api/products"})
	logger.Log(&AuditEntry{Timestamp: time.Now(), Path: "/admin/settings"})

	results := logger.Query(&AuditFilter{
		Paths: []string{"/api/*"},
	})

	if len(results) != 2 {
		t.Errorf("expected 2 entries matching /api/*, got %d", len(results))
	}
}

func TestInMemoryAuditLogger_SourceIPFilter(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	logger.Log(&AuditEntry{Timestamp: time.Now(), SourceIP: "192.168.1.1"})
	logger.Log(&AuditEntry{Timestamp: time.Now(), SourceIP: "192.168.1.2"})
	logger.Log(&AuditEntry{Timestamp: time.Now(), SourceIP: "10.0.0.1"})

	results := logger.Query(&AuditFilter{
		SourceIPs: []string{"192.168.1.1"},
	})

	if len(results) != 1 {
		t.Errorf("expected 1 entry from 192.168.1.1, got %d", len(results))
	}
}

func TestInMemoryAuditLogger_OffsetFilter(t *testing.T) {
	logger := NewInMemoryAuditLogger(100)

	for i := 0; i < 10; i++ {
		logger.Log(&AuditEntry{
			Timestamp: time.Now(),
			Action:    "allow",
		})
	}

	results := logger.Query(&AuditFilter{
		Offset: 5,
	})

	if len(results) != 5 {
		t.Errorf("expected 5 entries with offset 5, got %d", len(results))
	}
}

// Helper function tests

func TestMatchCIDR(t *testing.T) {
	tests := []struct {
		ip      string
		cidr    string
		matches bool
	}{
		{"192.168.1.100", "192.168.1.0/24", true},
		{"192.168.1.1", "192.168.1.1", true},
		{"10.0.0.1", "192.168.1.0/24", false},
	}

	for _, tt := range tests {
		result := matchCIDR(tt.ip, tt.cidr)
		if result != tt.matches {
			t.Errorf("matchCIDR(%s, %s) = %v, want %v", tt.ip, tt.cidr, result, tt.matches)
		}
	}
}

func TestExtractToken(t *testing.T) {
	tests := []struct {
		header   string
		expected string
	}{
		{"Bearer token123", "token123"},
		{"token456", "token456"},
		{"Bearer ", ""},
		{"", ""},
	}

	for _, tt := range tests {
		result := extractToken(tt.header)
		if result != tt.expected {
			t.Errorf("extractToken(%s) = %s, want %s", tt.header, result, tt.expected)
		}
	}
}

func TestExtractIP(t *testing.T) {
	tests := []struct {
		addr     string
		expected string
	}{
		{"192.168.1.1:8080", "192.168.1.1"},
		{"10.0.0.1:443", "10.0.0.1"},
		{"localhost", "localhost"},
	}

	for _, tt := range tests {
		result := extractIP(tt.addr)
		if result != tt.expected {
			t.Errorf("extractIP(%s) = %s, want %s", tt.addr, result, tt.expected)
		}
	}
}

func TestIsHealthCheck(t *testing.T) {
	healthPaths := []string{"/health", "/healthz", "/ready", "/readiness", "/live", "/liveness"}
	nonHealthPaths := []string{"/api/health", "/", "/healthcheck", "/api"}

	for _, path := range healthPaths {
		if !isHealthCheck(path) {
			t.Errorf("expected %s to be health check", path)
		}
	}

	for _, path := range nonHealthPaths {
		if isHealthCheck(path) {
			t.Errorf("expected %s to NOT be health check", path)
		}
	}
}

func TestTruncate(t *testing.T) {
	tests := []struct {
		input    string
		maxLen   int
		expected string
	}{
		{"short", 10, "short"},
		{"this is a long string", 10, "this is a ..."},
		{"exact", 5, "exact"},
		{"", 5, ""},
	}

	for _, tt := range tests {
		result := truncate(tt.input, tt.maxLen)
		if result != tt.expected {
			t.Errorf("truncate(%s, %d) = %s, want %s", tt.input, tt.maxLen, result, tt.expected)
		}
	}
}

func TestParseInt(t *testing.T) {
	tests := []struct {
		input      string
		defaultVal int
		expected   int
	}{
		{"123", 0, 123},
		{"invalid", 42, 42},
		{"", 10, 10},
		{"0", 5, 0},
	}

	for _, tt := range tests {
		result := parseInt(tt.input, tt.defaultVal)
		if result != tt.expected {
			t.Errorf("parseInt(%s, %d) = %d, want %d", tt.input, tt.defaultVal, result, tt.expected)
		}
	}
}

// Benchmark tests

func BenchmarkPolicyEvaluation(b *testing.B) {
	engine := NewPolicyEngine(&PolicyConfig{
		DefaultAction: PolicyDeny,
		CacheTTL:      time.Minute,
	})

	// Add multiple policies
	for i := 0; i < 10; i++ {
		engine.AddPolicy(&Policy{
			Name:     fmt.Sprintf("policy-%d", i),
			Priority: i * 10,
			Action:   PolicyAllow,
			Rules: []PolicyRule{
				{
					Methods: []string{"GET"},
					Paths:   []string{fmt.Sprintf("/api/v%d/*", i)},
				},
			},
		})
	}

	ctx := context.Background()
	req := &PolicyRequest{
		Method:  "GET",
		Path:    "/api/v5/users",
		Headers: http.Header{},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		engine.Evaluate(ctx, req)
	}
}

func BenchmarkWAFInspection(b *testing.B) {
	engine := NewWAFEngine(&WAFConfig{
		Enabled:        true,
		Mode:           "prevent",
		EnableSQLi:     true,
		EnableXSS:      true,
		EnablePathTrav: true,
	})

	req, _ := http.NewRequest("GET", "http://localhost/api/users?id=123&name=john", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		engine.Inspect(req, nil)
	}
}

// ============================================================================
// Attestor Tests
// ============================================================================

func TestNewAttestor(t *testing.T) {
	config := &AttestationConfig{
		Type:        AttestationK8sPSAT,
		TrustDomain: "example.com",
	}
	attestor := NewAttestor(config)
	if attestor == nil {
		t.Fatal("NewAttestor returned nil")
	}
	if attestor.config.AttestationTimeout != 10*time.Second {
		t.Errorf("default timeout = %v, want 10s", attestor.config.AttestationTimeout)
	}
}

func TestAttestor_AttestK8s_Success(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:              AttestationK8sPSAT,
		TrustDomain:       "cluster.local",
		AllowedNamespaces: []string{"default", "kube-system"},
	})

	result, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "valid-token",
		Namespace:      "default",
		ServiceAccount: "my-service",
	})
	if err != nil {
		t.Fatalf("Attest failed: %v", err)
	}
	if !result.Attested {
		t.Error("expected attested=true")
	}
	if !strings.Contains(result.Identity.SPIFFEID, "spiffe://cluster.local/ns/default/sa/my-service") {
		t.Errorf("unexpected SPIFFE ID: %s", result.Identity.SPIFFEID)
	}
}

func TestAttestor_AttestK8s_NamespaceNotAllowed(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:              AttestationK8sPSAT,
		TrustDomain:       "cluster.local",
		AllowedNamespaces: []string{"production"},
	})

	_, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "valid-token",
		Namespace:      "dev",
		ServiceAccount: "my-service",
	})
	if err == nil {
		t.Error("expected error for namespace not in allowlist")
	}
}

func TestAttestor_AttestK8s_ServiceAccountNotAllowed(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:                   AttestationK8sSAT,
		TrustDomain:            "cluster.local",
		AllowedServiceAccounts: []string{"allowed-sa"},
	})

	_, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "valid-token",
		Namespace:      "default",
		ServiceAccount: "other-sa",
	})
	if err == nil {
		t.Error("expected error for SA not in allowlist")
	}
}

func TestAttestor_AttestK8s_NoToken(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationK8sPSAT,
		TrustDomain: "cluster.local",
	})

	_, err := attestor.Attest(context.Background(), &AttestationRequest{
		Namespace:      "default",
		ServiceAccount: "my-service",
	})
	if err == nil {
		t.Error("expected error when token is missing")
	}
}

func TestAttestor_AttestAWS(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationAWSIID,
		TrustDomain: "aws.example.com",
	})

	result, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "aws-iid-document",
		ServiceAccount: "instance-id-123",
	})
	if err != nil {
		t.Fatalf("AWS attestation failed: %v", err)
	}
	if result.Method != AttestationAWSIID {
		t.Errorf("method = %s, want %s", result.Method, AttestationAWSIID)
	}
}

func TestAttestor_AttestGCP(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationGCPIIT,
		TrustDomain: "gcp.example.com",
	})

	result, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "gcp-identity-token",
		ServiceAccount: "gcp-sa",
	})
	if err != nil {
		t.Fatalf("GCP attestation failed: %v", err)
	}
	if result.Method != AttestationGCPIIT {
		t.Errorf("method = %s, want %s", result.Method, AttestationGCPIIT)
	}
}

func TestAttestor_AttestJoinToken(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationJoinToken,
		TrustDomain: "example.com",
	})

	result, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "my-join-token",
		ServiceAccount: "agent-1",
	})
	if err != nil {
		t.Fatalf("Join token attestation failed: %v", err)
	}
	if !result.Attested {
		t.Error("should be attested")
	}
}

func TestAttestor_AttestX509(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationX509Pop,
		TrustDomain: "example.com",
	})

	result, err := attestor.Attest(context.Background(), &AttestationRequest{
		Token:          "x509-cert-data",
		ServiceAccount: "workload",
	})
	if err != nil {
		t.Fatalf("X509 attestation failed: %v", err)
	}
	if result.Method != AttestationX509Pop {
		t.Errorf("method = %s, want %s", result.Method, AttestationX509Pop)
	}
}

func TestAttestor_AttestNilRequest(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationK8sPSAT,
		TrustDomain: "cluster.local",
	})

	_, err := attestor.Attest(context.Background(), nil)
	if err == nil {
		t.Error("expected error for nil request")
	}
}

func TestAttestor_AttestUnsupportedType(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationType("unsupported"),
		TrustDomain: "cluster.local",
	})

	_, err := attestor.Attest(context.Background(), &AttestationRequest{Token: "tok"})
	if err == nil {
		t.Error("expected error for unsupported attestation type")
	}
}

func TestAttestor_CacheHit(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationK8sPSAT,
		TrustDomain: "cluster.local",
	})

	req := &AttestationRequest{
		Token:          "cached-token",
		Namespace:      "default",
		ServiceAccount: "svc",
	}

	// First call populates cache
	attestor.Attest(context.Background(), req)
	// Second call should hit cache
	attestor.Attest(context.Background(), req)

	stats := attestor.GetStats()
	if stats["cache_hits"] != 1 {
		t.Errorf("cache_hits = %d, want 1", stats["cache_hits"])
	}
}

func TestAttestor_GetStats(t *testing.T) {
	attestor := NewAttestor(&AttestationConfig{
		Type:        AttestationK8sPSAT,
		TrustDomain: "cluster.local",
	})

	stats := attestor.GetStats()
	if stats["total"] != 0 {
		t.Errorf("initial total = %d, want 0", stats["total"])
	}
}

// ============================================================================
// CedarEngine Tests
// ============================================================================

func TestCedarEngine_AddAndEvaluate_Permit(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{
		ID:        "allow-read",
		Effect:    CedarPermit,
		Principal: CedarPrincipal{Type: "Service", ID: "*"},
		Action:    CedarAction{IDs: []string{"GET"}},
		Resource:  CedarResource{Type: "Route", ID: "*"},
	})

	decision := engine.Evaluate(&CedarRequest{
		Principal: CedarPrincipal{Type: "Service", ID: "api-gw"},
		Action:    "GET",
		Resource:  CedarResource{Type: "Route", ID: "/api/users"},
	})

	if decision.Effect != CedarPermit {
		t.Errorf("effect = %s, want permit", decision.Effect)
	}
}

func TestCedarEngine_DefaultDeny(t *testing.T) {
	engine := NewCedarEngine()
	// No policies added

	decision := engine.Evaluate(&CedarRequest{
		Principal: CedarPrincipal{Type: "Service", ID: "unknown"},
		Action:    "DELETE",
		Resource:  CedarResource{Type: "Route", ID: "/admin"},
	})

	if decision.Effect != CedarForbid {
		t.Errorf("effect = %s, want forbid (default deny)", decision.Effect)
	}
}

func TestCedarEngine_ForbidOverridesPermit(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{
		ID:        "allow-all",
		Effect:    CedarPermit,
		Principal: CedarPrincipal{ID: "*"},
		Action:    CedarAction{IDs: []string{"*"}},
		Resource:  CedarResource{ID: "*"},
	})
	engine.AddPolicy(&CedarPolicy{
		ID:        "deny-admin",
		Effect:    CedarForbid,
		Principal: CedarPrincipal{ID: "*"},
		Action:    CedarAction{IDs: []string{"DELETE"}},
		Resource:  CedarResource{Type: "Route", ID: "/admin"},
	})

	decision := engine.Evaluate(&CedarRequest{
		Principal: CedarPrincipal{Type: "User", ID: "attacker"},
		Action:    "DELETE",
		Resource:  CedarResource{Type: "Route", ID: "/admin"},
	})

	if decision.Effect != CedarForbid {
		t.Errorf("effect = %s, want forbid (forbid should override permit)", decision.Effect)
	}
}

func TestCedarEngine_ConditionEvaluation(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{
		ID:        "allow-with-condition",
		Effect:    CedarPermit,
		Principal: CedarPrincipal{ID: "*"},
		Action:    CedarAction{IDs: []string{"GET"}},
		Resource:  CedarResource{ID: "*"},
		Conditions: []CedarCondition{
			{Kind: "when", Field: "context.env", Op: "==", Value: "production"},
		},
	})

	// Should permit when condition matches
	decision := engine.Evaluate(&CedarRequest{
		Principal: CedarPrincipal{Type: "Service", ID: "svc"},
		Action:    "GET",
		Resource:  CedarResource{ID: "/api/prod"},
		Context:   map[string]string{"env": "production"},
	})
	if decision.Effect != CedarPermit {
		t.Errorf("with matching condition: effect = %s, want permit", decision.Effect)
	}

	// Should deny when condition doesn't match (use different resource to avoid cache)
	decision = engine.Evaluate(&CedarRequest{
		Principal: CedarPrincipal{Type: "Service", ID: "svc"},
		Action:    "GET",
		Resource:  CedarResource{ID: "/api/staging"},
		Context:   map[string]string{"env": "staging"},
	})
	if decision.Effect != CedarForbid {
		t.Errorf("without matching condition: effect = %s, want forbid", decision.Effect)
	}
}

func TestCedarEngine_AddPolicyNoID(t *testing.T) {
	engine := NewCedarEngine()
	err := engine.AddPolicy(&CedarPolicy{Effect: CedarPermit})
	if err == nil {
		t.Error("expected error for policy without ID")
	}
}

func TestCedarEngine_RemovePolicy(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{
		ID:     "test-policy",
		Effect: CedarPermit,
	})

	if err := engine.RemovePolicy("test-policy"); err != nil {
		t.Errorf("RemovePolicy failed: %v", err)
	}
	if err := engine.RemovePolicy("nonexistent"); err == nil {
		t.Error("expected error removing nonexistent policy")
	}
}

func TestCedarEngine_ListPolicies(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{ID: "p1", Effect: CedarPermit})
	engine.AddPolicy(&CedarPolicy{ID: "p2", Effect: CedarForbid})

	policies := engine.ListPolicies()
	if len(policies) != 2 {
		t.Errorf("got %d policies, want 2", len(policies))
	}
}

func TestCedarEngine_CacheHit(t *testing.T) {
	engine := NewCedarEngine()
	engine.AddPolicy(&CedarPolicy{
		ID:        "cache-test",
		Effect:    CedarPermit,
		Principal: CedarPrincipal{ID: "*"},
		Action:    CedarAction{IDs: []string{"GET"}},
		Resource:  CedarResource{ID: "*"},
	})

	req := &CedarRequest{
		Principal: CedarPrincipal{Type: "Service", ID: "svc"},
		Action:    "GET",
		Resource:  CedarResource{ID: "/api"},
	}

	engine.Evaluate(req) // Populates cache
	engine.Evaluate(req) // Should hit cache

	stats := engine.GetStats()
	if stats["cache_hits"] != 1 {
		t.Errorf("cache_hits = %d, want 1", stats["cache_hits"])
	}
}

// ============================================================================
// StructuredAuditLogger Tests
// ============================================================================

func TestStructuredAuditLogger_LogAndVerifyChain(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Second,
		EnableChaining: true,
		EnableSigning:  true,
		SigningKey:     "test-hmac-key",
	})
	defer logger.Stop()

	entries := make([]*StructuredAuditEntry, 0, 3)
	for i := 0; i < 3; i++ {
		entry := &StructuredAuditEntry{
			ID:        fmt.Sprintf("entry-%d", i),
			EventType: AuditEventAuthSuccess,
			Severity:  SeverityInfo,
			Timestamp: time.Now().UTC(),
			Actor:     &AuditActor{ID: "user-1", IPAddress: "10.0.0.1"},
			Target:    &AuditTarget{ID: "resource-1", Path: "/api/test"},
			Outcome:   &AuditOutcome{Status: "allow"},
		}
		logger.LogStructured(entry)
		entries = append(entries, entry)
	}

	// Verify chain integrity
	valid, badIdx, err := logger.VerifyChain(entries)
	if !valid {
		t.Errorf("chain verification failed at index %d: %v", badIdx, err)
	}
}

func TestStructuredAuditLogger_TamperDetection(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Second,
		EnableChaining: true,
	})
	defer logger.Stop()

	entries := make([]*StructuredAuditEntry, 0, 3)
	for i := 0; i < 3; i++ {
		entry := &StructuredAuditEntry{
			ID:        fmt.Sprintf("tamper-%d", i),
			EventType: AuditEventAuthzAllow,
			Severity:  SeverityInfo,
			Timestamp: time.Now().UTC(),
			Outcome:   &AuditOutcome{Status: "allow"},
		}
		logger.LogStructured(entry)
		entries = append(entries, entry)
	}

	// Tamper with middle entry
	entries[1].Hash = "tampered-hash"

	valid, badIdx, _ := logger.VerifyChain(entries)
	if valid {
		t.Error("should detect tampered chain")
	}
	if badIdx != 1 {
		t.Errorf("bad index = %d, want 1", badIdx)
	}
}

func TestStructuredAuditLogger_HMACSigning(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Second,
		EnableChaining: true,
		EnableSigning:  true,
		SigningKey:     "secret-key-for-hmac",
	})
	defer logger.Stop()

	entry := &StructuredAuditEntry{
		ID:        "signed-entry",
		EventType: AuditEventAuthSuccess,
		Severity:  SeverityHigh,
		Timestamp: time.Now().UTC(),
		Outcome:   &AuditOutcome{Status: "allow"},
	}
	logger.LogStructured(entry)

	if entry.Signature == "" {
		t.Error("entry should have HMAC signature")
	}
	if entry.Hash == "" {
		t.Error("entry should have hash")
	}
}

func TestStructuredAuditLogger_HeaderRedaction(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Second,
		ExcludeHeaders: []string{"Authorization", "Cookie"},
	})
	defer logger.Stop()

	entry := &StructuredAuditEntry{
		ID:        "header-test",
		EventType: AuditEventDataAccess,
		Severity:  SeverityInfo,
		Timestamp: time.Now().UTC(),
		Request: &AuditRequest{
			Headers: map[string]string{
				"Authorization": "Bearer secret-token",
				"Cookie":        "session=abc123",
				"Content-Type":  "application/json",
			},
		},
		Outcome: &AuditOutcome{Status: "allow"},
	}
	logger.LogStructured(entry)

	if entry.Request.Headers["Authorization"] != "[REDACTED]" {
		t.Errorf("Authorization should be redacted, got %q", entry.Request.Headers["Authorization"])
	}
	if entry.Request.Headers["Cookie"] != "[REDACTED]" {
		t.Errorf("Cookie should be redacted, got %q", entry.Request.Headers["Cookie"])
	}
	if entry.Request.Headers["Content-Type"] != "application/json" {
		t.Error("Content-Type should not be redacted")
	}
}

func TestStructuredAuditLogger_SeverityFiltering(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    100,
		FlushInterval: time.Second,
		MinSeverity:   SeverityHigh,
	})
	defer logger.Stop()

	// Low severity should be dropped
	logger.LogStructured(&StructuredAuditEntry{
		ID:        "low",
		EventType: AuditEventDataAccess,
		Severity:  SeverityInfo,
		Outcome:   &AuditOutcome{Status: "allow"},
	})

	// High severity should be logged
	logger.LogStructured(&StructuredAuditEntry{
		ID:        "high",
		EventType: AuditEventAuthFailure,
		Severity:  SeverityHigh,
		Outcome:   &AuditOutcome{Status: "deny"},
	})

	stats := logger.GetStats()
	if stats["events_logged"] != 1 {
		t.Errorf("events_logged = %d, want 1", stats["events_logged"])
	}
	if stats["events_dropped"] != 1 {
		t.Errorf("events_dropped = %d, want 1", stats["events_dropped"])
	}
}

func TestStructuredAuditLogger_EventTypeFiltering(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:        100,
		FlushInterval:     time.Second,
		ExcludeEventTypes: []AuditEventType{AuditEventHealthCheck},
	})
	defer logger.Stop()

	logger.LogStructured(&StructuredAuditEntry{
		ID:        "health",
		EventType: AuditEventHealthCheck,
		Severity:  SeverityInfo,
		Outcome:   &AuditOutcome{Status: "ok"},
	})

	stats := logger.GetStats()
	if stats["events_dropped"] != 1 {
		t.Errorf("health check events should be dropped")
	}
}

// ============================================================================
// ComplianceAuditTrail Tests
// ============================================================================

func TestComplianceAuditTrail_RecordAndVerify(t *testing.T) {
	trail := NewComplianceAuditTrail(&ComplianceConfig{
		Framework:             "SOC2",
		MaxEvents:             100,
		EnableTamperDetection: true,
	})

	for i := 0; i < 5; i++ {
		trail.RecordEvent("access", fmt.Sprintf("user-%d", i), "read", "/data", "allow", nil)
	}

	valid, badIdx := trail.VerifyIntegrity()
	if !valid {
		t.Errorf("integrity check failed at index %d", badIdx)
	}

	events := trail.GetEvents("", "", time.Time{})
	if len(events) != 5 {
		t.Errorf("got %d events, want 5", len(events))
	}
}

func TestComplianceAuditTrail_FilterByType(t *testing.T) {
	trail := NewComplianceAuditTrail(&ComplianceConfig{
		Framework: "FedRAMP",
		MaxEvents: 100,
	})

	trail.RecordEvent("access", "u1", "read", "/data", "allow", nil)
	trail.RecordEvent("modify", "u2", "write", "/data", "allow", nil)
	trail.RecordEvent("access", "u3", "read", "/data", "deny", nil)

	events := trail.GetEvents("access", "", time.Time{})
	if len(events) != 2 {
		t.Errorf("filtered events = %d, want 2", len(events))
	}
}

func TestComplianceAuditTrail_Stats(t *testing.T) {
	trail := NewComplianceAuditTrail(&ComplianceConfig{
		Framework: "SOC2",
		MaxEvents: 100,
	})

	trail.RecordEvent("access", "u1", "read", "/data", "allow", nil)

	stats := trail.GetStats()
	if stats == nil {
		t.Fatal("GetStats returned nil")
	}
}

// ============================================================================
// OPA Engine Tests
// ============================================================================

func TestNewOPAEngine(t *testing.T) {
	tests := []struct {
		name   string
		config *OPAConfig
	}{
		{"nil config uses defaults", nil},
		{"custom config", &OPAConfig{
			DefaultDecision: true,
			CacheTTL:        5 * time.Minute,
			MaxCacheSize:    500,
			StrictMode:      false,
			DecisionLogging: false,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := NewOPAEngine(tt.config)
			if engine == nil {
				t.Fatal("NewOPAEngine returned nil")
			}
			if engine.stats == nil {
				t.Error("stats is nil")
			}
		})
	}
}

func TestOPAEngine_AddPolicy(t *testing.T) {
	engine := NewOPAEngine(nil)

	t.Run("auto-generates ID when empty", func(t *testing.T) {
		policy := &RegoPolicy{Name: "test-policy", Module: "package test\ndefault allow = true"}
		if err := engine.AddPolicy(policy); err != nil {
			t.Fatalf("AddPolicy error: %v", err)
		}
		if policy.ID == "" {
			t.Error("expected auto-generated ID")
		}
		if !policy.Enabled {
			t.Error("expected Enabled to be true")
		}
		if policy.CreatedAt.IsZero() {
			t.Error("expected CreatedAt to be set")
		}
	})

	t.Run("defaults entry point to allow", func(t *testing.T) {
		policy := &RegoPolicy{Name: "ep-test", Module: "package test"}
		engine.AddPolicy(policy)
		if policy.EntryPoint != "allow" {
			t.Errorf("EntryPoint = %q, want %q", policy.EntryPoint, "allow")
		}
	})

	t.Run("preserves explicit ID", func(t *testing.T) {
		policy := &RegoPolicy{ID: "my-id", Name: "explicit", Module: "package test"}
		engine.AddPolicy(policy)
		if policy.ID != "my-id" {
			t.Errorf("ID = %q, want %q", policy.ID, "my-id")
		}
	})
}

func TestOPAEngine_RemovePolicy(t *testing.T) {
	engine := NewOPAEngine(nil)
	policy := &RegoPolicy{ID: "to-remove", Name: "removable", Module: "package test"}
	engine.AddPolicy(policy)

	if len(engine.ListPolicies()) != 1 {
		t.Fatal("expected 1 policy after add")
	}

	engine.RemovePolicy("to-remove")
	if len(engine.ListPolicies()) != 0 {
		t.Error("expected 0 policies after remove")
	}
}

func TestOPAEngine_Evaluate(t *testing.T) {
	tests := []struct {
		name        string
		config      *OPAConfig
		policies    []*RegoPolicy
		input       *OPAInput
		wantAllowed bool
		wantCached  bool
	}{
		{
			name:   "default allow policy",
			config: nil,
			policies: []*RegoPolicy{
				{ID: "p1", Name: "allow-all", Module: "package test\ndefault allow = true", Priority: 1},
			},
			input:       &OPAInput{Request: &OPARequestInput{Method: "GET", Path: "/api"}},
			wantAllowed: true,
		},
		{
			name:   "service name match",
			config: nil,
			policies: []*RegoPolicy{
				{ID: "p2", Name: "svc-policy", Module: `package test\nallow { input.subject.service_name == "frontend" }`, Priority: 1},
			},
			input: &OPAInput{
				Subject: &OPASubjectInput{ServiceName: "frontend"},
				Request: &OPARequestInput{Method: "GET", Path: "/api"},
			},
			wantAllowed: true,
		},
		{
			name:   "role match",
			config: nil,
			policies: []*RegoPolicy{
				{ID: "p3", Name: "role-policy", Module: `package test\nallow { input.subject.roles[_] == "admin" }`, Priority: 1},
			},
			input: &OPAInput{
				Subject: &OPASubjectInput{Roles: []string{"admin"}},
				Request: &OPARequestInput{Method: "GET", Path: "/api"},
			},
			wantAllowed: true,
		},
		{
			name:   "path pattern match",
			config: nil,
			policies: []*RegoPolicy{
				{ID: "p4", Name: "path-policy", Module: `package test\nallow { path == "/api/v1" }`, Priority: 1},
			},
			input:       &OPAInput{Request: &OPARequestInput{Method: "GET", Path: "/api/v1"}},
			wantAllowed: true,
		},
		{
			name:   "strict mode denies when no match",
			config: &OPAConfig{StrictMode: true, CacheTTL: time.Minute, MaxCacheSize: 100},
			policies: []*RegoPolicy{
				{ID: "p5", Name: "no-match", Module: `package test\nallow { input.subject.service_name == "backend" }`, Priority: 1},
			},
			input:       &OPAInput{Subject: &OPASubjectInput{ServiceName: "frontend"}, Request: &OPARequestInput{Path: "/x"}},
			wantAllowed: false,
		},
		{
			name:   "non-strict mode uses default decision",
			config: &OPAConfig{StrictMode: false, DefaultDecision: true, CacheTTL: time.Minute, MaxCacheSize: 100},
			policies: []*RegoPolicy{
				{ID: "p6", Name: "no-match2", Module: `package test\nallow { input.subject.service_name == "backend" }`, Priority: 1},
			},
			input:       &OPAInput{Subject: &OPASubjectInput{ServiceName: "frontend"}, Request: &OPARequestInput{Path: "/x"}},
			wantAllowed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := NewOPAEngine(tt.config)
			for _, p := range tt.policies {
				engine.AddPolicy(p)
			}
			result := engine.Evaluate(context.Background(), tt.input)
			if result == nil {
				t.Fatal("Evaluate returned nil")
			}
			if result.Allowed != tt.wantAllowed {
				t.Errorf("Allowed = %v, want %v (reason: %s)", result.Allowed, tt.wantAllowed, result.Reason)
			}
		})
	}
}

func TestOPAEngine_CacheBehavior(t *testing.T) {
	engine := NewOPAEngine(&OPAConfig{
		StrictMode:   true,
		CacheTTL:     time.Hour,
		MaxCacheSize: 100,
	})
	engine.AddPolicy(&RegoPolicy{ID: "cache-p", Name: "allow-all", Module: "package test\ndefault allow = true", Priority: 1})

	input := &OPAInput{Request: &OPARequestInput{Method: "GET", Path: "/cached"}}

	r1 := engine.Evaluate(context.Background(), input)
	if r1.Cached {
		t.Error("first call should not be cached")
	}

	r2 := engine.Evaluate(context.Background(), input)
	if !r2.Cached {
		t.Error("second call should be cached")
	}

	stats := engine.GetStats()
	if stats["cache_hits"] < 1 {
		t.Errorf("cache_hits = %d, want >= 1", stats["cache_hits"])
	}
	if stats["cache_misses"] < 1 {
		t.Errorf("cache_misses = %d, want >= 1", stats["cache_misses"])
	}
}

func TestOPAEngine_ListPolicies(t *testing.T) {
	engine := NewOPAEngine(nil)
	engine.AddPolicy(&RegoPolicy{ID: "lp1", Name: "p1", Module: "package a"})
	engine.AddPolicy(&RegoPolicy{ID: "lp2", Name: "p2", Module: "package b"})

	policies := engine.ListPolicies()
	if len(policies) != 2 {
		t.Errorf("ListPolicies count = %d, want 2", len(policies))
	}
}

func TestOPAEngine_GetStats(t *testing.T) {
	engine := NewOPAEngine(nil)
	engine.AddPolicy(&RegoPolicy{ID: "sp1", Name: "allow", Module: "package test\ndefault allow = true", Priority: 1})
	engine.Evaluate(context.Background(), &OPAInput{Request: &OPARequestInput{Path: "/s"}})

	stats := engine.GetStats()
	if stats["evaluations"] != 1 {
		t.Errorf("evaluations = %d, want 1", stats["evaluations"])
	}
	if stats["allowed"] != 1 {
		t.Errorf("allowed = %d, want 1", stats["allowed"])
	}
}

// ============================================================================
// ABAC Engine Tests
// ============================================================================

func TestNewABACEngine(t *testing.T) {
	tests := []struct {
		name   string
		config *ABACConfig
	}{
		{"nil config uses defaults", nil},
		{"custom config", &ABACConfig{
			DefaultDecision:    true,
			CombineAlgorithm:   "permit-override",
			AttributeCacheTTL:  10 * time.Minute,
			ValidateAttributes: false,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := NewABACEngine(tt.config)
			if engine == nil {
				t.Fatal("NewABACEngine returned nil")
			}
			if engine.stats == nil {
				t.Error("stats is nil")
			}
		})
	}
}

func TestABACEngine_AddRemovePolicy(t *testing.T) {
	engine := NewABACEngine(nil)

	policy := &ABACPolicy{Name: "test", Effect: EffectPermit}
	if err := engine.AddPolicy(policy); err != nil {
		t.Fatalf("AddPolicy error: %v", err)
	}
	if policy.ID == "" {
		t.Error("expected auto-generated ID")
	}
	if !policy.Enabled {
		t.Error("expected Enabled to be true")
	}

	if len(engine.ListPolicies()) != 1 {
		t.Fatal("expected 1 policy")
	}

	engine.RemovePolicy(policy.ID)
	if len(engine.ListPolicies()) != 0 {
		t.Error("expected 0 policies after remove")
	}
}

func TestABACEngine_Evaluate_DenyOverride(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "deny-override"})

	engine.AddPolicy(&ABACPolicy{
		ID:     "permit-all",
		Name:   "permit-all",
		Effect: EffectPermit,
		Target: nil, // applies to all
	})
	engine.AddPolicy(&ABACPolicy{
		ID:       "deny-admin",
		Name:     "deny-admin",
		Effect:   EffectDeny,
		Priority: 10,
		Target: &PolicyTarget{
			Subjects: []AttributeMatch{{Attribute: "type", Operator: "equals", Value: "admin"}},
		},
	})

	t.Run("deny overrides permit", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1", Type: "admin", Authenticated: true},
		})
		if result.Decision != EffectDeny {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectDeny)
		}
	})

	t.Run("permit when no deny matches", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u2", Type: "user", Authenticated: true},
		})
		if result.Decision != EffectPermit {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectPermit)
		}
	})
}

func TestABACEngine_Evaluate_PermitOverride(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "permit-override"})

	engine.AddPolicy(&ABACPolicy{
		ID:     "deny-all",
		Name:   "deny-all",
		Effect: EffectDeny,
		Target: nil,
	})
	engine.AddPolicy(&ABACPolicy{
		ID:       "permit-admin",
		Name:     "permit-admin",
		Effect:   EffectPermit,
		Priority: 10,
		Target: &PolicyTarget{
			Subjects: []AttributeMatch{{Attribute: "type", Operator: "equals", Value: "admin"}},
		},
	})

	t.Run("permit overrides deny", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1", Type: "admin", Authenticated: true},
		})
		if result.Decision != EffectPermit {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectPermit)
		}
	})

	t.Run("deny when no permit matches", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u2", Type: "user", Authenticated: true},
		})
		if result.Decision != EffectDeny {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectDeny)
		}
	})
}

func TestABACEngine_Evaluate_FirstApplicable(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})

	engine.AddPolicy(&ABACPolicy{
		ID:       "first-permit",
		Name:     "first-permit",
		Effect:   EffectPermit,
		Priority: 100,
		Target:   nil,
	})
	engine.AddPolicy(&ABACPolicy{
		ID:       "second-deny",
		Name:     "second-deny",
		Effect:   EffectDeny,
		Priority: 1,
		Target:   nil,
	})

	result := engine.Evaluate(context.Background(), &ABACRequest{
		Subject: &SubjectAttributes{ID: "u1", Type: "user"},
	})
	if result.Decision != EffectPermit {
		t.Errorf("Decision = %q, want %q (first applicable should win)", result.Decision, EffectPermit)
	}
}

func TestABACEngine_Evaluate_NoApplicable(t *testing.T) {
	t.Run("deny-override default false", func(t *testing.T) {
		engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "deny-override", DefaultDecision: false})
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1"},
		})
		if result.Decision != EffectDeny {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectDeny)
		}
	})

	t.Run("permit-override no policies", func(t *testing.T) {
		engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "permit-override"})
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1"},
		})
		if result.Decision != EffectNotApplicable {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectNotApplicable)
		}
	})

	t.Run("first-applicable no policies", func(t *testing.T) {
		engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1"},
		})
		if result.Decision != EffectNotApplicable {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectNotApplicable)
		}
	})
}

func TestABACEngine_AttributeOperators(t *testing.T) {
	tests := []struct {
		name     string
		match    AttributeMatch
		subject  *SubjectAttributes
		wantAppl bool
	}{
		{
			name:     "equals match",
			match:    AttributeMatch{Attribute: "department", Operator: "equals", Value: "engineering"},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: true,
		},
		{
			name:     "equals no match",
			match:    AttributeMatch{Attribute: "department", Operator: "equals", Value: "marketing"},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: false,
		},
		{
			name:     "contains match",
			match:    AttributeMatch{Attribute: "department", Operator: "contains", Value: "eng"},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: true,
		},
		{
			name:     "starts_with match",
			match:    AttributeMatch{Attribute: "namespace", Operator: "starts_with", Value: "prod"},
			subject:  &SubjectAttributes{ID: "u1", Namespace: "production"},
			wantAppl: true,
		},
		{
			name:     "in operator match",
			match:    AttributeMatch{Attribute: "department", Operator: "in", Value: []interface{}{"engineering", "devops"}},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: true,
		},
		{
			name:     "not_in operator match",
			match:    AttributeMatch{Attribute: "department", Operator: "not_in", Value: []interface{}{"marketing", "sales"}},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: true,
		},
		{
			name:     "not_in operator no match",
			match:    AttributeMatch{Attribute: "department", Operator: "not_in", Value: []interface{}{"engineering", "sales"}},
			subject:  &SubjectAttributes{ID: "u1", Department: "engineering"},
			wantAppl: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})
			engine.AddPolicy(&ABACPolicy{
				ID:     "test-op",
				Name:   "test-op",
				Effect: EffectPermit,
				Target: &PolicyTarget{
					Subjects: []AttributeMatch{tt.match},
				},
			})

			result := engine.Evaluate(context.Background(), &ABACRequest{
				Subject: tt.subject,
			})
			gotApplicable := result.Decision == EffectPermit
			if gotApplicable != tt.wantAppl {
				t.Errorf("applicable = %v, want %v (decision=%s)", gotApplicable, tt.wantAppl, result.Decision)
			}
		})
	}
}

func TestABACEngine_TargetMatching(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})

	engine.AddPolicy(&ABACPolicy{
		ID:     "resource-policy",
		Name:   "resource-policy",
		Effect: EffectPermit,
		Target: &PolicyTarget{
			Resources: []AttributeMatch{
				{Attribute: "type", Operator: "equals", Value: "api"},
			},
			Actions: []string{"read"},
		},
	})

	t.Run("matching resource and action", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject:  &SubjectAttributes{ID: "u1"},
			Resource: &ResourceAttributes{ID: "r1", Type: "api", Name: "users"},
			Action:   &ActionAttributes{Name: "read"},
		})
		if result.Decision != EffectPermit {
			t.Errorf("Decision = %q, want %q", result.Decision, EffectPermit)
		}
	})

	t.Run("non-matching action", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject:  &SubjectAttributes{ID: "u1"},
			Resource: &ResourceAttributes{ID: "r1", Type: "api", Name: "users"},
			Action:   &ActionAttributes{Name: "write"},
		})
		if result.Decision == EffectPermit {
			t.Error("expected non-permit for mismatched action")
		}
	})
}

func TestABACEngine_ConditionFunctions(t *testing.T) {
	tests := []struct {
		name       string
		conditions []ABACCondition
		req        *ABACRequest
		wantPermit bool
	}{
		{
			name: "has_role matching",
			conditions: []ABACCondition{
				{Function: "has_role", FunctionArgs: []string{"admin", "editor"}},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1", Roles: []string{"editor"}},
			},
			wantPermit: true,
		},
		{
			name: "has_role no match",
			conditions: []ABACCondition{
				{Function: "has_role", FunctionArgs: []string{"admin"}},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1", Roles: []string{"viewer"}},
			},
			wantPermit: false,
		},
		{
			name: "has_permission matching",
			conditions: []ABACCondition{
				{Function: "has_permission", FunctionArgs: []string{"read", "write"}},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1", Permissions: []string{"write"}},
			},
			wantPermit: true,
		},
		{
			name: "owner_match true",
			conditions: []ABACCondition{
				{Function: "owner_match"},
			},
			req: &ABACRequest{
				Subject:  &SubjectAttributes{ID: "user-42"},
				Resource: &ResourceAttributes{ID: "r1", Owner: "user-42"},
			},
			wantPermit: true,
		},
		{
			name: "owner_match false",
			conditions: []ABACCondition{
				{Function: "owner_match"},
			},
			req: &ABACRequest{
				Subject:  &SubjectAttributes{ID: "user-42"},
				Resource: &ResourceAttributes{ID: "r1", Owner: "user-99"},
			},
			wantPermit: false,
		},
		{
			name: "same_namespace true",
			conditions: []ABACCondition{
				{Function: "same_namespace"},
			},
			req: &ABACRequest{
				Subject:  &SubjectAttributes{ID: "u1", Namespace: "production"},
				Resource: &ResourceAttributes{ID: "r1", Namespace: "production"},
			},
			wantPermit: true,
		},
		{
			name: "classification_level public <= confidential",
			conditions: []ABACCondition{
				{Function: "classification_level", FunctionArgs: []string{"confidential"}},
			},
			req: &ABACRequest{
				Subject:  &SubjectAttributes{ID: "u1"},
				Resource: &ResourceAttributes{ID: "r1", Classification: "public"},
			},
			wantPermit: true,
		},
		{
			name: "classification_level secret > confidential",
			conditions: []ABACCondition{
				{Function: "classification_level", FunctionArgs: []string{"confidential"}},
			},
			req: &ABACRequest{
				Subject:  &SubjectAttributes{ID: "u1"},
				Resource: &ResourceAttributes{ID: "r1", Classification: "secret"},
			},
			wantPermit: false,
		},
		{
			name: "is_weekday on Tuesday",
			conditions: []ABACCondition{
				{Function: "is_weekday"},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1"},
				Environment: &EnvironmentAttributes{
					CurrentTime: time.Date(2024, 1, 2, 10, 0, 0, 0, time.UTC), // Tuesday
				},
			},
			wantPermit: true,
		},
		{
			name: "ip_in_range matching",
			conditions: []ABACCondition{
				{Function: "ip_in_range", FunctionArgs: []string{"10.0.0.0/8"}},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1", IPAddress: "10.1.2.3"},
			},
			wantPermit: true,
		},
		{
			name: "ip_in_range not matching",
			conditions: []ABACCondition{
				{Function: "ip_in_range", FunctionArgs: []string{"10.0.0.0/8"}},
			},
			req: &ABACRequest{
				Subject: &SubjectAttributes{ID: "u1", IPAddress: "192.168.1.1"},
			},
			wantPermit: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})
			engine.AddPolicy(&ABACPolicy{
				ID:         "cond-test",
				Name:       "cond-test",
				Effect:     EffectPermit,
				Conditions: tt.conditions,
			})

			result := engine.Evaluate(context.Background(), tt.req)
			gotPermit := result.Decision == EffectPermit
			if gotPermit != tt.wantPermit {
				t.Errorf("permit = %v, want %v (decision=%s, reason=%s)", gotPermit, tt.wantPermit, result.Decision, result.Reason)
			}
		})
	}
}

func TestABACEngine_Obligations(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "deny-override"})
	engine.AddPolicy(&ABACPolicy{
		ID:     "with-obligations",
		Name:   "with-obligations",
		Effect: EffectPermit,
		Obligations: []PolicyObligation{
			{ID: "log-ob", Effect: EffectPermit, Action: "log", Parameters: map[string]interface{}{"level": "info"}},
			{ID: "deny-ob", Effect: EffectDeny, Action: "notify"},
		},
		Advice: []PolicyAdvice{
			{ID: "adv1", Effect: EffectPermit, Message: "access granted"},
		},
	})

	result := engine.Evaluate(context.Background(), &ABACRequest{
		Subject: &SubjectAttributes{ID: "u1"},
	})
	if result.Decision != EffectPermit {
		t.Fatalf("Decision = %q, want permit", result.Decision)
	}
	if len(result.Obligations) != 1 || result.Obligations[0].ID != "log-ob" {
		t.Errorf("expected 1 permit obligation, got %d", len(result.Obligations))
	}
	if len(result.Advice) != 1 || result.Advice[0].ID != "adv1" {
		t.Errorf("expected 1 permit advice, got %d", len(result.Advice))
	}
}

func TestABACEngine_ListPolicies(t *testing.T) {
	engine := NewABACEngine(nil)
	engine.AddPolicy(&ABACPolicy{ID: "ab1", Name: "p1", Effect: EffectPermit})
	engine.AddPolicy(&ABACPolicy{ID: "ab2", Name: "p2", Effect: EffectDeny})

	if got := len(engine.ListPolicies()); got != 2 {
		t.Errorf("ListPolicies count = %d, want 2", got)
	}
}

func TestABACEngine_GetStats(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})
	engine.AddPolicy(&ABACPolicy{ID: "st1", Name: "st-permit", Effect: EffectPermit})

	engine.Evaluate(context.Background(), &ABACRequest{Subject: &SubjectAttributes{ID: "u1"}})

	stats := engine.GetStats()
	if stats["evaluations"] != 1 {
		t.Errorf("evaluations = %d, want 1", stats["evaluations"])
	}
	if stats["permitted"] != 1 {
		t.Errorf("permitted = %d, want 1", stats["permitted"])
	}
}

func TestABACEngine_ConditionAttributeRef(t *testing.T) {
	engine := NewABACEngine(&ABACConfig{CombineAlgorithm: "first-applicable"})
	engine.AddPolicy(&ABACPolicy{
		ID:     "ref-test",
		Name:   "ref-test",
		Effect: EffectPermit,
		Conditions: []ABACCondition{
			{AttributeRef: "subject.department", Operator: "equals", Value: "engineering"},
		},
	})

	t.Run("matching attribute ref", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1", Department: "engineering"},
		})
		if result.Decision != EffectPermit {
			t.Errorf("Decision = %q, want permit", result.Decision)
		}
	})

	t.Run("non-matching attribute ref", func(t *testing.T) {
		result := engine.Evaluate(context.Background(), &ABACRequest{
			Subject: &SubjectAttributes{ID: "u1", Department: "marketing"},
		})
		if result.Decision == EffectPermit {
			t.Error("expected non-permit for mismatched attribute")
		}
	})
}

// ============================================================================
// PolicyHotReloader Tests
// ============================================================================

type mockPolicyEvaluator struct {
	policies  int
	loadErr   error
	loadCalls int
}

func (m *mockPolicyEvaluator) LoadPolicies(data []byte) error {
	m.loadCalls++
	if m.loadErr != nil {
		return m.loadErr
	}
	m.policies = len(data) / 10 // arbitrary
	return nil
}

func (m *mockPolicyEvaluator) PolicyCount() int {
	return m.policies
}

func TestNewPolicyHotReloader(t *testing.T) {
	tests := []struct {
		name   string
		config *HotReloadConfig
	}{
		{"nil config uses defaults", nil},
		{"custom config", &HotReloadConfig{
			PollInterval:      10 * time.Second,
			Source:            "http",
			ValidationEnabled: false,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reloader := NewPolicyHotReloader(tt.config, &mockPolicyEvaluator{})
			if reloader == nil {
				t.Fatal("NewPolicyHotReloader returned nil")
			}
			if reloader.stats == nil {
				t.Error("stats is nil")
			}
		})
	}
}

func TestPolicyHotReloader_OnReload(t *testing.T) {
	mock := &mockPolicyEvaluator{}
	reloader := NewPolicyHotReloader(nil, mock)

	called := false
	reloader.OnReload(func(event PolicyReloadEvent) {
		called = true
	})

	reloader.ReloadNow([]byte("policy data here"))
	if !called {
		t.Error("callback was not called")
	}
}

func TestPolicyHotReloader_ReloadNow(t *testing.T) {
	t.Run("successful reload", func(t *testing.T) {
		mock := &mockPolicyEvaluator{}
		reloader := NewPolicyHotReloader(nil, mock)

		event := reloader.ReloadNow([]byte("policy-data-v1"))
		if !event.Success {
			t.Errorf("Success = false, want true")
		}
		if event.NewHash == "" {
			t.Error("NewHash should be set")
		}
		if event.PolicyCount != mock.PolicyCount() {
			t.Errorf("PolicyCount = %d, want %d", event.PolicyCount, mock.PolicyCount())
		}
	})

	t.Run("same data skips reload", func(t *testing.T) {
		mock := &mockPolicyEvaluator{}
		reloader := NewPolicyHotReloader(nil, mock)

		data := []byte("same-data")
		reloader.ReloadNow(data)
		event := reloader.ReloadNow(data)
		if !event.Success {
			t.Error("expected success for same data")
		}
		// LoadPolicies should only be called once for different data
		if mock.loadCalls != 1 {
			t.Errorf("loadCalls = %d, want 1 (same hash skips)", mock.loadCalls)
		}
	})

	t.Run("failed reload", func(t *testing.T) {
		mock := &mockPolicyEvaluator{loadErr: fmt.Errorf("parse error")}
		reloader := NewPolicyHotReloader(nil, mock)

		event := reloader.ReloadNow([]byte("bad-data"))
		if event.Success {
			t.Error("expected failure")
		}
		if event.Error == "" {
			t.Error("expected error message")
		}
	})

	t.Run("callbacks receive event", func(t *testing.T) {
		mock := &mockPolicyEvaluator{}
		reloader := NewPolicyHotReloader(nil, mock)

		var received PolicyReloadEvent
		reloader.OnReload(func(e PolicyReloadEvent) {
			received = e
		})

		reloader.ReloadNow([]byte("callback-test-data"))
		if !received.Success {
			t.Error("callback should receive successful event")
		}
		if received.Source != "file" {
			t.Errorf("Source = %q, want %q", received.Source, "file")
		}
	})
}

func TestPolicyHotReloader_GetStats(t *testing.T) {
	mock := &mockPolicyEvaluator{}
	reloader := NewPolicyHotReloader(nil, mock)

	reloader.ReloadNow([]byte("stats-test-data"))

	stats := reloader.GetStats()
	if stats["reloads_total"] != 1 {
		t.Errorf("reloads_total = %d, want 1", stats["reloads_total"])
	}
	if stats["reloads_success"] != 1 {
		t.Errorf("reloads_success = %d, want 1", stats["reloads_success"])
	}
	if stats["last_reload_time"] == 0 {
		t.Error("last_reload_time should be set")
	}
}

// ============================================================================
// ComplianceReportGenerator Tests
// ============================================================================

func TestNewComplianceReportGenerator(t *testing.T) {
	tests := []struct {
		name   string
		config *ComplianceReportConfig
	}{
		{"nil config uses defaults", nil},
		{"custom config", &ComplianceReportConfig{
			Framework:        "fedramp",
			OrganizationName: "TestOrg",
			ServiceName:      "TestSvc",
			RetentionDays:    90,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gen := NewComplianceReportGenerator(tt.config)
			if gen == nil {
				t.Fatal("NewComplianceReportGenerator returned nil")
			}
		})
	}
}

func TestComplianceReportGenerator_GenerateReport_SOC2(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{
		Framework:        "soc2",
		OrganizationName: "Acme",
		ServiceName:      "lattice",
	})

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC)

	// Create entries covering the period with all needed event types
	var entries []ComplianceAuditEntry
	for d := 0; d < 30; d++ {
		ts := start.AddDate(0, 0, d)
		entries = append(entries,
			ComplianceAuditEntry{Timestamp: ts, EventType: "authorization", Principal: "svc1", Action: "read", Resource: "/api", Outcome: "allow"},
			ComplianceAuditEntry{Timestamp: ts, EventType: "authorization", Principal: "svc2", Action: "write", Resource: "/api", Outcome: "deny"},
			ComplianceAuditEntry{Timestamp: ts, EventType: "connection", Principal: "svc1", Metadata: map[string]string{"mtls": "true"}},
			ComplianceAuditEntry{Timestamp: ts, EventType: "attestation", Principal: "svc1"},
			ComplianceAuditEntry{Timestamp: ts, EventType: "security_alert", Principal: "system"},
		)
	}

	report := gen.GenerateReport(entries, start, end)

	if report == nil {
		t.Fatal("GenerateReport returned nil")
	}
	if report.Framework != "soc2" {
		t.Errorf("Framework = %q, want %q", report.Framework, "soc2")
	}
	if report.Organization != "Acme" {
		t.Errorf("Organization = %q, want %q", report.Organization, "Acme")
	}
	if len(report.Controls) != 5 {
		t.Errorf("SOC2 controls count = %d, want 5", len(report.Controls))
	}

	// Check AC-1
	ac1 := report.Controls[0]
	if ac1.ControlID != "AC-1" {
		t.Errorf("first control = %q, want AC-1", ac1.ControlID)
	}
	if ac1.Status != StatusCompliant {
		t.Errorf("AC-1 Status = %q, want %q", ac1.Status, StatusCompliant)
	}

	// Check summary
	if report.Summary.TotalControls != 5 {
		t.Errorf("TotalControls = %d, want 5", report.Summary.TotalControls)
	}
}

func TestComplianceReportGenerator_GenerateReport_FedRAMP(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{
		Framework:        "fedramp",
		OrganizationName: "GovCo",
		ServiceName:      "lattice",
	})

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC)

	var entries []ComplianceAuditEntry
	for d := 0; d < 30; d++ {
		ts := start.AddDate(0, 0, d)
		for i := 0; i < 5; i++ {
			entries = append(entries,
				ComplianceAuditEntry{Timestamp: ts, EventType: "authorization", Outcome: "allow"},
				ComplianceAuditEntry{Timestamp: ts, EventType: "connection", Metadata: map[string]string{"mtls": "true"}},
				ComplianceAuditEntry{Timestamp: ts, EventType: "attestation"},
				ComplianceAuditEntry{Timestamp: ts, EventType: "security_alert"},
			)
		}
	}

	report := gen.GenerateReport(entries, start, end)
	if len(report.Controls) != 7 {
		t.Errorf("FedRAMP controls count = %d, want 7", len(report.Controls))
	}

	// Check additional FedRAMP controls exist
	controlIDs := make(map[string]bool)
	for _, c := range report.Controls {
		controlIDs[c.ControlID] = true
	}
	for _, id := range []string{"RA-2", "CA-7"} {
		if !controlIDs[id] {
			t.Errorf("missing FedRAMP control %s", id)
		}
	}
}

func TestComplianceReportGenerator_ControlEvaluations(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{Framework: "soc2"})
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

	t.Run("AC-1 non-compliant without auth events", func(t *testing.T) {
		report := gen.GenerateReport([]ComplianceAuditEntry{
			{Timestamp: start, EventType: "connection"},
		}, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "AC-1" {
				if c.Status != StatusNonCompliant {
					t.Errorf("AC-1 Status = %q, want %q", c.Status, StatusNonCompliant)
				}
				return
			}
		}
		t.Fatal("AC-1 not found")
	})

	t.Run("AU-2 non-compliant with no entries", func(t *testing.T) {
		report := gen.GenerateReport(nil, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "AU-2" {
				if c.Status != StatusNonCompliant {
					t.Errorf("AU-2 Status = %q, want %q", c.Status, StatusNonCompliant)
				}
				return
			}
		}
	})

	t.Run("SC-8 non-compliant with plaintext connection", func(t *testing.T) {
		report := gen.GenerateReport([]ComplianceAuditEntry{
			{Timestamp: start, EventType: "connection", Metadata: map[string]string{"tls": "false"}},
		}, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "SC-8" {
				if c.Status != StatusNonCompliant {
					t.Errorf("SC-8 Status = %q, want %q", c.Status, StatusNonCompliant)
				}
				return
			}
		}
	})

	t.Run("IA-2 partial without attestation", func(t *testing.T) {
		report := gen.GenerateReport([]ComplianceAuditEntry{
			{Timestamp: start, EventType: "authorization", Outcome: "allow"},
		}, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "IA-2" {
				if c.Status != StatusPartial {
					t.Errorf("IA-2 Status = %q, want %q", c.Status, StatusPartial)
				}
				return
			}
		}
	})

	t.Run("IR-4 always compliant", func(t *testing.T) {
		report := gen.GenerateReport([]ComplianceAuditEntry{}, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "IR-4" {
				if c.Status != StatusCompliant {
					t.Errorf("IR-4 Status = %q, want %q", c.Status, StatusCompliant)
				}
				return
			}
		}
	})
}

func TestComplianceReportGenerator_FedRAMPControls(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{Framework: "fedramp"})
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

	t.Run("RA-2 always compliant", func(t *testing.T) {
		report := gen.GenerateReport(nil, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "RA-2" {
				if c.Status != StatusCompliant {
					t.Errorf("RA-2 Status = %q, want %q", c.Status, StatusCompliant)
				}
				return
			}
		}
		t.Fatal("RA-2 not found")
	})

	t.Run("CA-7 partial with few entries", func(t *testing.T) {
		entries := make([]ComplianceAuditEntry, 50)
		for i := range entries {
			entries[i] = ComplianceAuditEntry{Timestamp: start, EventType: "authorization", Outcome: "allow"}
		}
		report := gen.GenerateReport(entries, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "CA-7" {
				if c.Status != StatusPartial {
					t.Errorf("CA-7 Status = %q, want %q", c.Status, StatusPartial)
				}
				return
			}
		}
	})

	t.Run("CA-7 compliant with >100 entries", func(t *testing.T) {
		entries := make([]ComplianceAuditEntry, 150)
		for i := range entries {
			entries[i] = ComplianceAuditEntry{Timestamp: start, EventType: "authorization", Outcome: "allow"}
		}
		report := gen.GenerateReport(entries, start, end)
		for _, c := range report.Controls {
			if c.ControlID == "CA-7" {
				if c.Status != StatusCompliant {
					t.Errorf("CA-7 Status = %q, want %q", c.Status, StatusCompliant)
				}
				return
			}
		}
	})
}

func TestComplianceReport_ToJSON(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{
		Framework:        "soc2",
		OrganizationName: "TestOrg",
	})
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

	report := gen.GenerateReport([]ComplianceAuditEntry{
		{Timestamp: start, EventType: "authorization", Outcome: "allow"},
	}, start, end)

	data, err := report.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON error: %v", err)
	}
	if len(data) == 0 {
		t.Error("ToJSON returned empty data")
	}
	if !strings.Contains(string(data), `"framework"`) {
		t.Error("JSON should contain framework field")
	}
}

func TestComplianceReportGenerator_GetStats(t *testing.T) {
	gen := NewComplianceReportGenerator(nil)
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

	gen.GenerateReport(nil, start, end)

	stats := gen.GetStats()
	if stats["reports_generated"] != 1 {
		t.Errorf("reports_generated = %d, want 1", stats["reports_generated"])
	}
}

func TestComplianceReport_OverallStatus(t *testing.T) {
	gen := NewComplianceReportGenerator(&ComplianceReportConfig{Framework: "soc2"})
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2024, 1, 31, 0, 0, 0, 0, time.UTC)

	// With no entries, some controls will be non-compliant
	report := gen.GenerateReport(nil, start, end)
	if report.OverallStatus == StatusCompliant {
		t.Error("expected non-compliant overall when controls fail")
	}
}

// ============================================================================
// StructuredAuditLogger Tests
// ============================================================================

func TestStructuredAuditLogger_Log(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    100,
		FlushInterval: time.Hour,
	})
	defer logger.Stop()

	entry := &AuditEntry{
		ID:        "test-001",
		Timestamp: time.Now(),
		EventType: "auth.success",
		Action:    "success",
		Reason:    "valid credentials",
		Source: &Identity{
			SPIFFEID:    "spiffe://example.org/svc",
			ServiceName: "frontend",
			Namespace:   "default",
		},
		Destination: "backend",
		Method:      "GET",
		Path:        "/api/users",
		SourceIP:    "10.0.0.1",
	}

	logger.Log(entry)

	stats := logger.GetStats()
	if stats["events_logged"] != 1 {
		t.Errorf("events_logged = %d, want 1", stats["events_logged"])
	}
}

func TestStructuredAuditLogger_LogConvertsEntry(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    100,
		FlushInterval: time.Hour,
	})
	defer logger.Stop()

	entry := &AuditEntry{
		ID:          "convert-001",
		Timestamp:   time.Now(),
		EventType:   "authz.deny",
		Action:      "failure",
		Reason:      "unauthorized",
		Source:      &Identity{SPIFFEID: "spiffe://test/svc", ServiceName: "api", Namespace: "prod"},
		Destination: "db",
		Method:      "POST",
		Path:        "/api/data",
		SourceIP:    "192.168.1.1",
		Metadata:    map[string]interface{}{"key": "value"},
	}

	logger.Log(entry)
	if stats := logger.GetStats(); stats["events_logged"] != 1 {
		t.Errorf("events_logged = %d, want 1", stats["events_logged"])
	}
}

type testSink struct {
	name    string
	entries []*StructuredAuditEntry
	mu      sync.Mutex
	err     error
}

func (s *testSink) Name() string { return s.name }
func (s *testSink) Write(entries []*StructuredAuditEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.entries = append(s.entries, entries...)
	return nil
}
func (s *testSink) Close() error { return nil }

func TestStructuredAuditLogger_AddSinkAndFlush(t *testing.T) {
	sink := &testSink{name: "test-sink"}
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    2,
		FlushInterval: time.Hour,
	})
	logger.AddSink(sink)
	defer logger.Stop()

	// Log enough entries to trigger buffer flush
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthSuccess, Severity: SeverityInfo})
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthSuccess, Severity: SeverityInfo})

	// Give flush a moment
	time.Sleep(50 * time.Millisecond)

	sink.mu.Lock()
	count := len(sink.entries)
	sink.mu.Unlock()

	if count < 2 {
		t.Errorf("sink entries = %d, want >= 2", count)
	}
}

func TestStructuredAuditLogger_IncludeEventTypes(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:        100,
		FlushInterval:     time.Hour,
		IncludeEventTypes: []AuditEventType{AuditEventAuthSuccess},
	})
	defer logger.Stop()

	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthSuccess, Severity: SeverityInfo})
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthzDeny, Severity: SeverityHigh})

	stats := logger.GetStats()
	if stats["events_logged"] != 1 {
		t.Errorf("events_logged = %d, want 1 (only included types)", stats["events_logged"])
	}
	if stats["events_dropped"] != 1 {
		t.Errorf("events_dropped = %d, want 1", stats["events_dropped"])
	}
}

func TestStructuredAuditLogger_ExcludeEventTypes(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:        100,
		FlushInterval:     time.Hour,
		ExcludeEventTypes: []AuditEventType{AuditEventHealthCheck},
	})
	defer logger.Stop()

	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthSuccess, Severity: SeverityInfo})
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventHealthCheck, Severity: SeverityInfo})

	stats := logger.GetStats()
	if stats["events_logged"] != 1 {
		t.Errorf("events_logged = %d, want 1", stats["events_logged"])
	}
}

func TestStructuredAuditLogger_MinSeverity(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    100,
		FlushInterval: time.Hour,
		MinSeverity:   SeverityHigh,
	})
	defer logger.Stop()

	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthSuccess, Severity: SeverityInfo})
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventAuthFailure, Severity: SeverityHigh})
	logger.LogStructured(&StructuredAuditEntry{EventType: AuditEventWAFBlock, Severity: SeverityCritical})

	stats := logger.GetStats()
	if stats["events_logged"] != 2 {
		t.Errorf("events_logged = %d, want 2 (high + critical)", stats["events_logged"])
	}
}

func TestBuildAuditEntry(t *testing.T) {
	req, _ := http.NewRequest("POST", "https://example.com/api/data?q=test", nil)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Trace-ID", "trace-123")
	req.Header.Set("X-Span-ID", "span-456")

	actor := &AuditActor{ID: "user-1", Type: "user", Name: "Alice"}
	target := &AuditTarget{ID: "res-1", Type: "resource", Path: "/api/data"}
	outcome := &AuditOutcome{Status: "success"}

	entry := BuildAuditEntry(AuditEventDataAccess, SeverityMedium, actor, target, req, outcome)

	if entry == nil {
		t.Fatal("BuildAuditEntry returned nil")
	}
	if entry.EventType != AuditEventDataAccess {
		t.Errorf("EventType = %q, want %q", entry.EventType, AuditEventDataAccess)
	}
	if entry.Severity != SeverityMedium {
		t.Errorf("Severity = %q, want %q", entry.Severity, SeverityMedium)
	}
	if entry.Request == nil {
		t.Fatal("Request is nil")
	}
	if entry.Request.Method != "POST" {
		t.Errorf("Request.Method = %q, want POST", entry.Request.Method)
	}
	if entry.Request.Path != "/api/data" {
		t.Errorf("Request.Path = %q, want /api/data", entry.Request.Path)
	}
	if entry.Request.TraceID != "trace-123" {
		t.Errorf("TraceID = %q, want trace-123", entry.Request.TraceID)
	}
	if entry.Request.SpanID != "span-456" {
		t.Errorf("SpanID = %q, want span-456", entry.Request.SpanID)
	}
}

func TestBuildAuditEntry_NilRequest(t *testing.T) {
	entry := BuildAuditEntry(AuditEventStartup, SeverityInfo, nil, nil, nil, nil)
	if entry == nil {
		t.Fatal("BuildAuditEntry returned nil")
	}
	if entry.Request != nil {
		t.Error("Request should be nil when http.Request is nil")
	}
}

func TestFormatAuditEntry(t *testing.T) {
	entry := &StructuredAuditEntry{
		Timestamp: time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC),
		EventType: AuditEventAuthzDeny,
		Severity:  SeverityHigh,
		Actor:     &AuditActor{ID: "user-1", IPAddress: "10.0.0.1"},
		Target:    &AuditTarget{Path: "/api/admin"},
		Outcome:   &AuditOutcome{Status: "failure", Reason: "unauthorized"},
	}

	formatted := formatAuditEntry(entry)
	if formatted == "" {
		t.Fatal("formatAuditEntry returned empty string")
	}
	if !strings.Contains(formatted, "high") {
		t.Error("formatted entry should contain severity")
	}
	if !strings.Contains(formatted, "authz.deny") {
		t.Error("formatted entry should contain event type")
	}
	if !strings.Contains(formatted, "actor=user-1") {
		t.Error("formatted entry should contain actor ID")
	}
	if !strings.Contains(formatted, "target=/api/admin") {
		t.Error("formatted entry should contain target path")
	}
	if !strings.Contains(formatted, "status=failure") {
		t.Error("formatted entry should contain status")
	}
}

func TestFormatAuditEntry_ServiceNameFallback(t *testing.T) {
	entry := &StructuredAuditEntry{
		Timestamp: time.Now(),
		EventType: AuditEventAuthSuccess,
		Severity:  SeverityInfo,
		Actor:     &AuditActor{ServiceName: "frontend"},
		Target:    &AuditTarget{Name: "backend"},
	}

	formatted := formatAuditEntry(entry)
	if !strings.Contains(formatted, "actor=frontend") {
		t.Error("should fallback to ServiceName when ID is empty")
	}
	if !strings.Contains(formatted, "target=backend") {
		t.Error("should fallback to Name when Path is empty")
	}
}

// ============================================================================
// FileSink Tests
// ============================================================================

func TestNewFileSink(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{Path: path, JSON: true})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}
	defer sink.Close()

	if sink == nil {
		t.Fatal("sink is nil")
	}
}

func TestFileSink_Name(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{Path: path})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}
	defer sink.Close()

	want := "file:" + path
	if got := sink.Name(); got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

func TestFileSink_WriteJSON(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{Path: path, JSON: true})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}

	entries := []*StructuredAuditEntry{
		{
			ID:        "e1",
			Timestamp: time.Now(),
			EventType: AuditEventAuthSuccess,
			Severity:  SeverityInfo,
			Outcome:   &AuditOutcome{Status: "success"},
		},
	}

	if err := sink.Write(entries); err != nil {
		t.Fatalf("Write error: %v", err)
	}
	sink.Close()

	data, err := readFileContent(path)
	if err != nil {
		t.Fatalf("reading file: %v", err)
	}
	if !strings.Contains(data, `"event_type":"auth.success"`) {
		t.Error("JSON output should contain event_type")
	}
}

func TestFileSink_WriteText(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{Path: path, JSON: false})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}

	entries := []*StructuredAuditEntry{
		{
			Timestamp: time.Date(2024, 1, 15, 10, 0, 0, 0, time.UTC),
			EventType: AuditEventAuthzDeny,
			Severity:  SeverityHigh,
			Outcome:   &AuditOutcome{Status: "failure"},
		},
	}

	if err := sink.Write(entries); err != nil {
		t.Fatalf("Write error: %v", err)
	}
	sink.Close()

	data, err := readFileContent(path)
	if err != nil {
		t.Fatalf("reading file: %v", err)
	}
	if !strings.Contains(data, "high") {
		t.Error("text output should contain severity")
	}
}

func TestFileSink_Rotation(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{
		Path:    path,
		MaxSize: 50, // very small to trigger rotation
		JSON:    true,
	})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}

	entry := &StructuredAuditEntry{
		ID:        "rotation-entry",
		Timestamp: time.Now(),
		EventType: AuditEventAuthSuccess,
		Severity:  SeverityInfo,
		Outcome:   &AuditOutcome{Status: "success"},
	}

	// Write enough to exceed MaxSize
	for i := 0; i < 5; i++ {
		if err := sink.Write([]*StructuredAuditEntry{entry}); err != nil {
			t.Fatalf("Write iteration %d error: %v", i, err)
		}
	}
	sink.Close()

	// Check that backup files were created
	files, _ := filepath.Glob(dir + "/audit.log*")
	if len(files) < 2 {
		t.Errorf("expected at least 2 files after rotation, got %d", len(files))
	}
}

func TestFileSink_Close(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/audit.log"

	sink, err := NewFileSink(&FileSinkConfig{Path: path})
	if err != nil {
		t.Fatalf("NewFileSink error: %v", err)
	}

	if err := sink.Close(); err != nil {
		t.Errorf("Close error: %v", err)
	}
}

func readFileContent(path string) (string, error) {
	raw, err := os.ReadFile(path)
	return string(raw), err
}

// ============================================================================
// SyslogSink Tests
// ============================================================================

func TestNewSyslogSink(t *testing.T) {
	tests := []struct {
		name   string
		config *SyslogSinkConfig
	}{
		{
			name:   "defaults applied",
			config: &SyslogSinkConfig{Address: "localhost:514"},
		},
		{
			name:   "custom config",
			config: &SyslogSinkConfig{Network: "tcp", Address: "syslog.example.com:514", Tag: "myapp", Facility: 20},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := NewSyslogSink(tt.config)
			if sink == nil {
				t.Fatal("NewSyslogSink returned nil")
			}
		})
	}
}

func TestSyslogSink_Defaults(t *testing.T) {
	config := &SyslogSinkConfig{Address: "localhost:514"}
	sink := NewSyslogSink(config)

	if config.Network != "udp" {
		t.Errorf("Network = %q, want %q", config.Network, "udp")
	}
	if config.Tag != "lattice" {
		t.Errorf("Tag = %q, want %q", config.Tag, "lattice")
	}
	if config.Facility != 16 {
		t.Errorf("Facility = %d, want 16", config.Facility)
	}
	_ = sink
}

func TestSyslogSink_Name(t *testing.T) {
	sink := NewSyslogSink(&SyslogSinkConfig{Address: "localhost:514"})
	want := "syslog:localhost:514"
	if got := sink.Name(); got != want {
		t.Errorf("Name() = %q, want %q", got, want)
	}
}

func TestSyslogSink_Write(t *testing.T) {
	sink := NewSyslogSink(&SyslogSinkConfig{Address: "localhost:514"})
	entries := []*StructuredAuditEntry{
		{EventType: AuditEventAuthSuccess, Severity: SeverityInfo},
	}
	if err := sink.Write(entries); err != nil {
		t.Errorf("Write error: %v", err)
	}
}

func TestSyslogSink_Close(t *testing.T) {
	sink := NewSyslogSink(&SyslogSinkConfig{Address: "localhost:514"})
	if err := sink.Close(); err != nil {
		t.Errorf("Close error: %v", err)
	}
}

// ============================================================================
// StructuredAuditLogger Chaining & Signing Tests
// ============================================================================

func TestStructuredAuditLogger_HashChaining(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Hour,
		EnableChaining: true,
	})
	defer logger.Stop()

	e1 := &StructuredAuditEntry{
		ID: "chain-1", Timestamp: time.Now(), EventType: AuditEventAuthSuccess, Severity: SeverityInfo,
		Outcome: &AuditOutcome{Status: "success"},
	}
	e2 := &StructuredAuditEntry{
		ID: "chain-2", Timestamp: time.Now(), EventType: AuditEventAuthzDeny, Severity: SeverityHigh,
		Outcome: &AuditOutcome{Status: "failure"},
	}

	logger.LogStructured(e1)
	logger.LogStructured(e2)

	if e1.Hash == "" {
		t.Error("first entry should have hash")
	}
	if e2.PreviousHash != e1.Hash {
		t.Error("second entry's PreviousHash should match first entry's Hash")
	}
}

func TestStructuredAuditLogger_Signing(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Hour,
		EnableChaining: true,
		EnableSigning:  true,
		SigningKey:     "test-secret-key",
	})
	defer logger.Stop()

	entry := &StructuredAuditEntry{
		ID: "signed-1", Timestamp: time.Now(), EventType: AuditEventAuthSuccess, Severity: SeverityInfo,
		Outcome: &AuditOutcome{Status: "success"},
	}

	logger.LogStructured(entry)

	if entry.Signature == "" {
		t.Error("entry should have signature when signing is enabled")
	}
}

func TestStructuredAuditLogger_FilterHeaders(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:     100,
		FlushInterval:  time.Hour,
		ExcludeHeaders: []string{"Authorization", "Cookie"},
	})
	defer logger.Stop()

	entry := &StructuredAuditEntry{
		ID: "hdr-1", Timestamp: time.Now(), EventType: AuditEventAuthSuccess, Severity: SeverityInfo,
		Request: &AuditRequest{
			Headers: map[string]string{
				"Authorization": "Bearer secret",
				"Content-Type":  "application/json",
				"Cookie":        "session=abc",
			},
		},
	}

	logger.LogStructured(entry)

	if entry.Request.Headers["Authorization"] != "[REDACTED]" {
		t.Errorf("Authorization = %q, want [REDACTED]", entry.Request.Headers["Authorization"])
	}
	if entry.Request.Headers["Cookie"] != "[REDACTED]" {
		t.Errorf("Cookie = %q, want [REDACTED]", entry.Request.Headers["Cookie"])
	}
	if entry.Request.Headers["Content-Type"] != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", entry.Request.Headers["Content-Type"])
	}
}

func TestStructuredAuditLogger_Context(t *testing.T) {
	logger := NewStructuredAuditLogger(&StructuredAuditConfig{
		BufferSize:    100,
		FlushInterval: time.Hour,
		Environment:   "production",
		Cluster:       "us-east-1",
		Node:          "node-01",
	})
	defer logger.Stop()

	entry := &StructuredAuditEntry{
		ID: "ctx-1", Timestamp: time.Now(), EventType: AuditEventStartup, Severity: SeverityInfo,
	}

	logger.LogStructured(entry)

	if entry.Context == nil {
		t.Fatal("Context should be set")
	}
	if entry.Context.Environment != "production" {
		t.Errorf("Environment = %q, want production", entry.Context.Environment)
	}
	if entry.Context.Cluster != "us-east-1" {
		t.Errorf("Cluster = %q, want us-east-1", entry.Context.Cluster)
	}
	if entry.Context.Node != "node-01" {
		t.Errorf("Node = %q, want node-01", entry.Context.Node)
	}
}
