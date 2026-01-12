package config

import (
	"testing"
	"time"
)

func TestDefaultNextGenConfig(t *testing.T) {
	cfg := DefaultNextGenConfig()
	if cfg == nil {
		t.Fatal("DefaultNextGenConfig returned nil")
	}

	// Edge config defaults
	if cfg.Edge.Enabled {
		t.Error("Edge should be disabled by default")
	}
	if cfg.Edge.Cache.DefaultTTL != 5*time.Minute {
		t.Errorf("Edge cache default TTL: got %v, want 5m", cfg.Edge.Cache.DefaultTTL)
	}
	if cfg.Edge.Cache.MaxSize != 100*1024*1024 {
		t.Errorf("Edge cache max size: got %d, want 100MB", cfg.Edge.Cache.MaxSize)
	}

	// gRPC-Web config defaults
	if cfg.GRPCWeb.Enabled {
		t.Error("gRPC-Web should be disabled by default")
	}
	if cfg.GRPCWeb.MaxMessageSize != 4*1024*1024 {
		t.Errorf("gRPC-Web max message size: got %d, want 4MB", cfg.GRPCWeb.MaxMessageSize)
	}

	// Protocol config defaults
	if cfg.Protocol.Enabled {
		t.Error("Protocol detection should be disabled by default")
	}
	if cfg.Protocol.DefaultProtocol != "http/1.1" {
		t.Errorf("Protocol default: got %s, want http/1.1", cfg.Protocol.DefaultProtocol)
	}

	// GitOps config defaults
	if cfg.GitOps.Enabled {
		t.Error("GitOps should be disabled by default")
	}
	if cfg.GitOps.Syncer.SyncInterval != 30*time.Second {
		t.Errorf("GitOps sync interval: got %v, want 30s", cfg.GitOps.Syncer.SyncInterval)
	}

	// GraphQL config defaults
	if cfg.GraphQL.Enabled {
		t.Error("GraphQL should be disabled by default")
	}
	if cfg.GraphQL.MaxQueryDepth != 10 {
		t.Errorf("GraphQL max query depth: got %d, want 10", cfg.GraphQL.MaxQueryDepth)
	}
}

func TestEdgeConfig(t *testing.T) {
	cfg := EdgeConfig{
		Enabled: true,
		Cache: EdgeCacheConfig{
			Enabled:    true,
			DefaultTTL: 10 * time.Minute,
			MaxSize:    200 * 1024 * 1024,
			MaxEntries: 20000,
		},
		GeoRouting: GeoRoutingConfig{
			Enabled:       true,
			Provider:      "maxmind",
			DatabasePath:  "/path/to/db",
			DefaultRegion: "us-east",
		},
		Functions: EdgeFunctionsConfig{
			Enabled:        true,
			MaxConcurrency: 50,
			DefaultTimeout: 15 * time.Second,
		},
	}

	if !cfg.Enabled {
		t.Error("Edge should be enabled")
	}
	if !cfg.Cache.Enabled {
		t.Error("Cache should be enabled")
	}
	if !cfg.GeoRouting.Enabled {
		t.Error("GeoRouting should be enabled")
	}
	if !cfg.Functions.Enabled {
		t.Error("Functions should be enabled")
	}
}

func TestGRPCWebConfig(t *testing.T) {
	cfg := GRPCWebConfig{
		Enabled:           true,
		BackendAddr:       "localhost:9090",
		AllowedOrigins:    []string{"http://localhost:3000"},
		MaxMessageSize:    8 * 1024 * 1024,
		RequestTimeout:    60 * time.Second,
		EnableWebsocket:   true,
		EnableStreaming:   true,
		EnableCompression: true,
	}

	if !cfg.Enabled {
		t.Error("gRPC-Web should be enabled")
	}
	if cfg.BackendAddr != "localhost:9090" {
		t.Errorf("Backend addr: got %s, want localhost:9090", cfg.BackendAddr)
	}
	if len(cfg.AllowedOrigins) != 1 {
		t.Errorf("AllowedOrigins count: got %d, want 1", len(cfg.AllowedOrigins))
	}
}

func TestProtocolConfig(t *testing.T) {
	cfg := ProtocolConfig{
		Enabled:            true,
		ReadTimeout:        10 * time.Second,
		MaxPeekBytes:       2048,
		EnableTLSDetection: true,
		EnableH2CDetection: true,
		DefaultProtocol:    "http/2",
		CustomRules: []ProtocolRuleConfig{
			{
				Name:     "custom-grpc",
				Protocol: "grpc",
				Priority: 100,
			},
		},
	}

	if !cfg.Enabled {
		t.Error("Protocol should be enabled")
	}
	if cfg.MaxPeekBytes != 2048 {
		t.Errorf("MaxPeekBytes: got %d, want 2048", cfg.MaxPeekBytes)
	}
	if len(cfg.CustomRules) != 1 {
		t.Errorf("CustomRules count: got %d, want 1", len(cfg.CustomRules))
	}
}

func TestGitOpsConfig(t *testing.T) {
	cfg := GitOpsConfigSchema{
		Enabled: true,
		Syncer: SyncerConfigSchema{
			SourcePath:        "/path/to/config",
			TargetConfig:      "/path/to/target.yaml",
			SyncInterval:      60 * time.Second,
			ValidationEnabled: true,
			MergeStrategy:     "deep",
		},
		DriftDetection: DriftDetectionConfig{
			Enabled:        true,
			CheckInterval:  30 * time.Second,
			AlertThreshold: 0.05,
			AutoRemediate:  false,
		},
	}

	if !cfg.Enabled {
		t.Error("GitOps should be enabled")
	}
	if cfg.Syncer.SourcePath != "/path/to/config" {
		t.Errorf("SourcePath: got %s, want /path/to/config", cfg.Syncer.SourcePath)
	}
	if !cfg.DriftDetection.Enabled {
		t.Error("DriftDetection should be enabled")
	}
}

func TestGraphQLConfig(t *testing.T) {
	cfg := GraphQLConfig{
		Enabled: true,
		Upstreams: []GraphQLUpstreamConfig{
			{
				Name:    "users",
				URL:     "http://users/graphql",
				Timeout: 30 * time.Second,
			},
			{
				Name:    "posts",
				URL:     "http://posts/graphql",
				Timeout: 30 * time.Second,
			},
		},
		MaxQueryDepth:       15,
		MaxQueryComplexity:  200,
		EnableIntrospection: false,
		EnableCaching:       true,
		CacheTTL:            120 * time.Second,
	}

	if !cfg.Enabled {
		t.Error("GraphQL should be enabled")
	}
	if len(cfg.Upstreams) != 2 {
		t.Errorf("Upstreams count: got %d, want 2", len(cfg.Upstreams))
	}
	if cfg.MaxQueryDepth != 15 {
		t.Errorf("MaxQueryDepth: got %d, want 15", cfg.MaxQueryDepth)
	}
	if cfg.EnableIntrospection {
		t.Error("Introspection should be disabled")
	}
}

func TestCacheRuleConfig(t *testing.T) {
	rule := CacheRuleConfig{
		PathPrefix:        "/api/v1",
		Methods:           []string{"GET", "HEAD"},
		TTL:               5 * time.Minute,
		CacheableStatuses: []int{200, 304},
		VaryHeaders:       []string{"Accept", "Accept-Encoding"},
	}

	if rule.PathPrefix != "/api/v1" {
		t.Errorf("PathPrefix: got %s, want /api/v1", rule.PathPrefix)
	}
	if len(rule.Methods) != 2 {
		t.Errorf("Methods count: got %d, want 2", len(rule.Methods))
	}
	if len(rule.CacheableStatuses) != 2 {
		t.Errorf("CacheableStatuses count: got %d, want 2", len(rule.CacheableStatuses))
	}
}

func TestGeoRegionConfig(t *testing.T) {
	region := GeoRegionConfig{
		Name:      "europe",
		Countries: []string{"DE", "FR", "GB", "IT", "ES"},
		Endpoints: []string{"eu-west-1:8080", "eu-central-1:8080"},
		Priority:  10,
	}

	if region.Name != "europe" {
		t.Errorf("Name: got %s, want europe", region.Name)
	}
	if len(region.Countries) != 5 {
		t.Errorf("Countries count: got %d, want 5", len(region.Countries))
	}
}

func TestEdgeFunctionConfig(t *testing.T) {
	fn := EdgeFunctionConfig{
		ID:         "auth-check",
		Name:       "Authentication Check",
		Runtime:    "js",
		SourcePath: "/functions/auth.js",
		Handler:    "handleRequest",
		Triggers: []EdgeTriggerConfig{
			{
				Type:       "request",
				PathPrefix: "/api/",
				Methods:    []string{"GET", "POST", "PUT", "DELETE"},
			},
		},
		Timeout:  5 * time.Second,
		MemoryMB: 64,
	}

	if fn.ID != "auth-check" {
		t.Errorf("ID: got %s, want auth-check", fn.ID)
	}
	if fn.Runtime != "js" {
		t.Errorf("Runtime: got %s, want js", fn.Runtime)
	}
	if len(fn.Triggers) != 1 {
		t.Errorf("Triggers count: got %d, want 1", len(fn.Triggers))
	}
}
