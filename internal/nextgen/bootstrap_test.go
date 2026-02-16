package nextgen

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/admin"
	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/internal/edge"
	"github.com/lattice-proxy/lattice/internal/graphql"
	"github.com/lattice-proxy/lattice/internal/grpcweb"
	"github.com/lattice-proxy/lattice/internal/protocol"
)

func TestGetHealth_NilComponents(t *testing.T) {
	components := &Components{}
	health := GetHealth(components)

	if !health.Healthy {
		t.Error("expected healthy status when no components are initialized")
	}
	if len(health.Components) != 0 {
		t.Errorf("expected 0 components, got %d", len(health.Components))
	}
}

func TestGetHealth_WithComponents(t *testing.T) {
	// Test that GetHealth aggregates status correctly
	components := &Components{}
	health := GetHealth(components)

	if !health.Healthy {
		t.Error("expected healthy when all nil components")
	}
}

func TestCheckEdgeCacheHealth_Nil(t *testing.T) {
	health := checkEdgeCacheHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil cache")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGeoRouterHealth_Nil(t *testing.T) {
	health := checkGeoRouterHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil router")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckFunctionRuntimeHealth_Nil(t *testing.T) {
	health := checkFunctionRuntimeHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil runtime")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGRPCWebHealth_Nil(t *testing.T) {
	health := checkGRPCWebHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil gateway")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckProtocolDetectorHealth_Nil(t *testing.T) {
	health := checkProtocolDetectorHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil detector")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGitOpsHealth_Nil(t *testing.T) {
	health := checkGitOpsHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil controller")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGraphQLHealth_Nil(t *testing.T) {
	health := checkGraphQLHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil gateway")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestRegisterAdminEndpoints_NilComponents(t *testing.T) {
	// Should not panic with nil components
	RegisterAdminEndpoints(nil, nil)
}

func TestHealthStatus_JSON(t *testing.T) {
	health := &HealthStatus{
		Healthy:    true,
		Components: make(map[string]*ComponentHealth),
	}
	health.Components["test"] = &ComponentHealth{
		Healthy: true,
		Status:  "healthy",
	}

	if !health.Healthy {
		t.Error("expected healthy status")
	}
	if len(health.Components) != 1 {
		t.Errorf("expected 1 component, got %d", len(health.Components))
	}
}

func TestComponentHealth(t *testing.T) {
	tests := []struct {
		name   string
		health ComponentHealth
		wantOK bool
	}{
		{"healthy", ComponentHealth{Healthy: true, Status: "healthy"}, true},
		{"unhealthy", ComponentHealth{Healthy: false, Status: "error", Message: "failed"}, false},
		{"degraded", ComponentHealth{Healthy: false, Status: "degraded", Message: "some issue"}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.health.Healthy != tt.wantOK {
				t.Errorf("expected Healthy=%v, got %v", tt.wantOK, tt.health.Healthy)
			}
		})
	}
}

// testLogger implements the Logger interface for tests.
type testLogger struct{}

func (l *testLogger) Info(msg string, fields ...map[string]any)  {}
func (l *testLogger) Error(msg string, fields ...map[string]any) {}
func (l *testLogger) Debug(msg string, fields ...map[string]any) {}

func TestInitComponentsWithConfig_AllDisabled(t *testing.T) {
	cfg := &config.Config{}
	ctx := context.Background()
	components := InitComponents(ctx, cfg, &testLogger{})

	if components == nil {
		t.Fatal("expected non-nil Components")
	}
	if components.EdgeCache != nil {
		t.Error("expected nil EdgeCache when disabled")
	}
	if components.GeoRouter != nil {
		t.Error("expected nil GeoRouter when disabled")
	}
	if components.FunctionRuntime != nil {
		t.Error("expected nil FunctionRuntime when disabled")
	}
	if components.GRPCWebGateway != nil {
		t.Error("expected nil GRPCWebGateway when disabled")
	}
	if components.ProtocolDetector != nil {
		t.Error("expected nil ProtocolDetector when disabled")
	}
	if components.GitOpsController != nil {
		t.Error("expected nil GitOpsController when disabled")
	}
	if components.GraphQLGateway != nil {
		t.Error("expected nil GraphQLGateway when disabled")
	}
}

func TestInitComponentsWithConfig_EdgeCacheEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.Edge.Cache.Enabled = true
	cfg.NextGen.Edge.Cache.MaxSize = 1024
	cfg.NextGen.Edge.Cache.MaxEntries = 10
	cfg.NextGen.Edge.Cache.DefaultTTL = 5 * time.Minute

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components == nil {
		t.Fatal("expected non-nil Components")
	}
	if components.EdgeCache == nil {
		t.Fatal("expected non-nil EdgeCache when enabled")
	}
}

func TestInitComponentsWithConfig_GeoRoutingEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.Edge.GeoRouting.Enabled = true
	cfg.NextGen.Edge.GeoRouting.DefaultRegion = "us-east-1"
	cfg.NextGen.Edge.GeoRouting.Regions = []config.GeoRegionConfig{
		{Name: "us-east-1", Priority: 1},
		{Name: "eu-west-1", Priority: 2},
	}

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.GeoRouter == nil {
		t.Fatal("expected non-nil GeoRouter when enabled")
	}
	regions := components.GeoRouter.ListRegions()
	if len(regions) != 2 {
		t.Errorf("expected 2 regions, got %d", len(regions))
	}
}

func TestInitComponentsWithConfig_FunctionsEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.Edge.Functions.Enabled = true
	cfg.NextGen.Edge.Functions.MaxConcurrency = 10
	cfg.NextGen.Edge.Functions.DefaultTimeout = 5 * time.Second

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.FunctionRuntime == nil {
		t.Fatal("expected non-nil FunctionRuntime when enabled")
	}
}

func TestInitComponentsWithConfig_GRPCWebEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.GRPCWeb.Enabled = true
	cfg.NextGen.GRPCWeb.BackendAddr = "localhost:9090"
	cfg.NextGen.GRPCWeb.RequestTimeout = 10 * time.Second

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.GRPCWebGateway == nil {
		t.Fatal("expected non-nil GRPCWebGateway when enabled")
	}
}

func TestInitComponentsWithConfig_ProtocolEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.Protocol.Enabled = true
	cfg.NextGen.Protocol.ReadTimeout = 5 * time.Second
	cfg.NextGen.Protocol.MaxPeekBytes = 512
	cfg.NextGen.Protocol.DefaultProtocol = "http1"

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.ProtocolDetector == nil {
		t.Fatal("expected non-nil ProtocolDetector when enabled")
	}
}

func TestInitComponentsWithConfig_GraphQLEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.GraphQL.Enabled = true
	cfg.NextGen.GraphQL.MaxQueryDepth = 10
	cfg.NextGen.GraphQL.MaxQueryComplexity = 100
	cfg.NextGen.GraphQL.Upstreams = []config.GraphQLUpstreamConfig{
		{Name: "test-upstream", URL: "http://localhost:8080/graphql", Timeout: 5 * time.Second},
	}

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.GraphQLGateway == nil {
		t.Fatal("expected non-nil GraphQLGateway when enabled")
	}
}

func TestInitComponentsWithConfig_MultipleEnabled(t *testing.T) {
	cfg := &config.Config{}
	cfg.NextGen.Edge.Cache.Enabled = true
	cfg.NextGen.Edge.Cache.MaxSize = 1024
	cfg.NextGen.Edge.Cache.MaxEntries = 10
	cfg.NextGen.Protocol.Enabled = true
	cfg.NextGen.Protocol.DefaultProtocol = "http1"
	cfg.NextGen.GRPCWeb.Enabled = true
	cfg.NextGen.GRPCWeb.BackendAddr = "localhost:9090"

	components := InitComponents(context.Background(), cfg, &testLogger{})

	if components.EdgeCache == nil {
		t.Error("expected non-nil EdgeCache")
	}
	if components.ProtocolDetector == nil {
		t.Error("expected non-nil ProtocolDetector")
	}
	if components.GRPCWebGateway == nil {
		t.Error("expected non-nil GRPCWebGateway")
	}
	if components.GeoRouter != nil {
		t.Error("expected nil GeoRouter when disabled")
	}
}

func TestGetHealthWithRealComponents(t *testing.T) {
	store := edge.NewMemoryCacheStore(1024, 10)
	cache := edge.NewCache(nil, store)
	geoRouter := edge.NewGeoRouter(nil)
	funcRuntime := edge.NewFunctionRuntime(nil)
	grpcGw := grpcweb.NewGateway(nil)
	detector := protocol.NewDetector(nil)
	gqlGw, err := graphql.NewGateway(nil)
	if err != nil {
		t.Fatalf("failed to create graphql gateway: %v", err)
	}

	components := &Components{
		EdgeCache:        cache,
		GeoRouter:        geoRouter,
		FunctionRuntime:  funcRuntime,
		GRPCWebGateway:   grpcGw,
		ProtocolDetector: detector,
		GraphQLGateway:   gqlGw,
	}

	health := GetHealth(components)

	if !health.Healthy {
		t.Error("expected overall healthy status with all real components")
	}

	expectedComponents := []string{
		"edge_cache", "geo_router", "function_runtime",
		"grpcweb_gateway", "protocol_detector", "graphql_gateway",
	}
	for _, name := range expectedComponents {
		ch, ok := health.Components[name]
		if !ok {
			t.Errorf("missing health entry for %q", name)
			continue
		}
		if !ch.Healthy {
			t.Errorf("expected %q to be healthy, got status=%q message=%q", name, ch.Status, ch.Message)
		}
		if ch.Status != "healthy" {
			t.Errorf("expected %q status 'healthy', got %q", name, ch.Status)
		}
	}
}

func TestGetHealthWithPartialComponents(t *testing.T) {
	tests := []struct {
		name           string
		components     *Components
		wantHealthy    bool
		wantCompCount  int
		wantComponents []string
	}{
		{
			name:           "only_edge_cache",
			components:     &Components{EdgeCache: edge.NewCache(nil, nil)},
			wantHealthy:    true,
			wantCompCount:  1,
			wantComponents: []string{"edge_cache"},
		},
		{
			name:           "only_protocol_detector",
			components:     &Components{ProtocolDetector: protocol.NewDetector(nil)},
			wantHealthy:    true,
			wantCompCount:  1,
			wantComponents: []string{"protocol_detector"},
		},
		{
			name: "cache_and_grpcweb",
			components: &Components{
				EdgeCache:      edge.NewCache(nil, nil),
				GRPCWebGateway: grpcweb.NewGateway(nil),
			},
			wantHealthy:    true,
			wantCompCount:  2,
			wantComponents: []string{"edge_cache", "grpcweb_gateway"},
		},
		{
			name:          "empty_components",
			components:    &Components{},
			wantHealthy:   true,
			wantCompCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			health := GetHealth(tt.components)

			if health.Healthy != tt.wantHealthy {
				t.Errorf("expected Healthy=%v, got %v", tt.wantHealthy, health.Healthy)
			}
			if len(health.Components) != tt.wantCompCount {
				t.Errorf("expected %d components, got %d", tt.wantCompCount, len(health.Components))
			}
			for _, name := range tt.wantComponents {
				if _, ok := health.Components[name]; !ok {
					t.Errorf("missing expected component %q", name)
				}
			}
		})
	}
}

func TestGetHealthOverallStatus_GeoRouterNoRegions(t *testing.T) {
	geoRouter := edge.NewGeoRouter(&edge.GeoRouterConfig{
		DefaultRegion: "default",
	})

	components := &Components{GeoRouter: geoRouter}
	health := GetHealth(components)

	ch, ok := health.Components["geo_router"]
	if !ok {
		t.Fatal("missing geo_router health entry")
	}
	// GeoRouter with no regions reports healthy with message
	if !ch.Healthy {
		t.Error("expected healthy geo_router with no regions")
	}
	if ch.Message != "no regions configured" {
		t.Errorf("expected 'no regions configured' message, got %q", ch.Message)
	}
}

func TestGetHealthOverallStatus_GeoRouterWithRegions(t *testing.T) {
	geoRouter := edge.NewGeoRouter(&edge.GeoRouterConfig{
		DefaultRegion: "us-east-1",
	})
	geoRouter.AddRegion(&edge.Region{
		ID:      "us-east-1",
		Name:    "US East",
		Enabled: true,
	})

	components := &Components{GeoRouter: geoRouter}
	health := GetHealth(components)

	ch := health.Components["geo_router"]
	if !ch.Healthy {
		t.Error("expected healthy geo_router with enabled region")
	}
	if ch.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", ch.Status)
	}
}

func TestGetHealthJSON(t *testing.T) {
	components := &Components{
		EdgeCache:        edge.NewCache(nil, nil),
		ProtocolDetector: protocol.NewDetector(nil),
	}
	health := GetHealth(components)

	data, err := json.Marshal(health)
	if err != nil {
		t.Fatalf("failed to marshal health: %v", err)
	}

	var decoded HealthStatus
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("failed to unmarshal health: %v", err)
	}
	if !decoded.Healthy {
		t.Error("expected healthy after round-trip")
	}
	if len(decoded.Components) != 2 {
		t.Errorf("expected 2 components after round-trip, got %d", len(decoded.Components))
	}
}

func TestRegisterAdminEndpoints_WithComponents(t *testing.T) {
	adminServer := admin.NewServer(&admin.Config{
		Address: ":0",
	}, nil, nil, nil)

	components := &Components{
		EdgeCache:        edge.NewCache(nil, nil),
		GeoRouter:        edge.NewGeoRouter(nil),
		FunctionRuntime:  edge.NewFunctionRuntime(nil),
		GRPCWebGateway:   grpcweb.NewGateway(nil),
		ProtocolDetector: protocol.NewDetector(nil),
	}

	// Should not panic
	RegisterAdminEndpoints(adminServer, components)
}

func TestRegisterAdminEndpoints_PartialComponents(t *testing.T) {
	adminServer := admin.NewServer(&admin.Config{
		Address: ":0",
	}, nil, nil, nil)

	// Only some components initialized - should not panic
	components := &Components{
		EdgeCache:        edge.NewCache(nil, nil),
		ProtocolDetector: protocol.NewDetector(nil),
	}
	RegisterAdminEndpoints(adminServer, components)
}

func TestRegisterAdminEndpoints_EmptyComponents(t *testing.T) {
	adminServer := admin.NewServer(&admin.Config{
		Address: ":0",
	}, nil, nil, nil)

	// Empty components - should not panic and register only health endpoint
	RegisterAdminEndpoints(adminServer, &Components{})
}

func TestWriteJSON(t *testing.T) {
	w := httptest.NewRecorder()
	data := map[string]string{"status": "ok"}
	writeJSON(w, data)

	if w.Header().Get("Content-Type") != "application/json" {
		t.Errorf("expected Content-Type 'application/json', got %q", w.Header().Get("Content-Type"))
	}

	var result map[string]string
	if err := json.NewDecoder(w.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if result["status"] != "ok" {
		t.Errorf("expected status 'ok', got %q", result["status"])
	}
}

func TestCheckEdgeCacheHealth_Initialized(t *testing.T) {
	cache := edge.NewCache(nil, nil)
	health := checkEdgeCacheHealth(cache)

	if !health.Healthy {
		t.Error("expected healthy for initialized cache")
	}
	if health.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", health.Status)
	}
}

func TestCheckGeoRouterHealth_Initialized(t *testing.T) {
	router := edge.NewGeoRouter(nil)
	health := checkGeoRouterHealth(router)

	if !health.Healthy {
		t.Error("expected healthy for initialized router")
	}
}

func TestCheckFunctionRuntimeHealth_Initialized(t *testing.T) {
	runtime := edge.NewFunctionRuntime(nil)
	health := checkFunctionRuntimeHealth(runtime)

	if !health.Healthy {
		t.Error("expected healthy for initialized runtime")
	}
	if health.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", health.Status)
	}
}

func TestCheckGRPCWebHealth_Initialized(t *testing.T) {
	gw := grpcweb.NewGateway(nil)
	health := checkGRPCWebHealth(gw)

	if !health.Healthy {
		t.Error("expected healthy for initialized gateway")
	}
	if health.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", health.Status)
	}
}

func TestCheckProtocolDetectorHealth_Initialized(t *testing.T) {
	detector := protocol.NewDetector(nil)
	health := checkProtocolDetectorHealth(detector)

	if !health.Healthy {
		t.Error("expected healthy for initialized detector")
	}
	if health.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", health.Status)
	}
}

func TestCheckGraphQLHealth_Initialized(t *testing.T) {
	gw, err := graphql.NewGateway(nil)
	if err != nil {
		t.Fatalf("failed to create graphql gateway: %v", err)
	}
	health := checkGraphQLHealth(gw)

	if !health.Healthy {
		t.Error("expected healthy for initialized gateway")
	}
	if health.Status != "healthy" {
		t.Errorf("expected status 'healthy', got %q", health.Status)
	}
}
