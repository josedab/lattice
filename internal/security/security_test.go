package security

import (
	"context"
	"net/http"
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
