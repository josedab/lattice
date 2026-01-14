// Package integration provides end-to-end tests for the Lattice proxy components.
package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/edge"
	"github.com/lattice-proxy/lattice/internal/gitops"
	"github.com/lattice-proxy/lattice/internal/graphql"
	"github.com/lattice-proxy/lattice/internal/grpcweb"
	"github.com/lattice-proxy/lattice/internal/protocol"
)

// TestIntegration_EdgeCache tests edge caching functionality.
func TestIntegration_EdgeCache(t *testing.T) {
	cache := edge.NewCache(&edge.CacheConfig{
		DefaultTTL: 5 * time.Minute,
		MaxSize:    100 * 1024 * 1024,
		MaxEntries: 1000,
	}, nil)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/users", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	resp.Header.Set("Content-Type", "application/json")

	// First request should be a miss
	_, status := cache.Get(ctx, req)
	if status == edge.CacheStatusHit {
		t.Error("Expected cache miss on first request")
	}

	// Store in cache
	body := []byte(`{"users": []}`)
	cache.Set(ctx, req, resp, body)

	// Second request should be a hit
	_, status = cache.Get(ctx, req)
	if status != edge.CacheStatusHit {
		t.Error("Expected cache hit on second request")
	}
}

// TestIntegration_EdgeGeoRouter tests geo-routing functionality.
func TestIntegration_EdgeGeoRouter(t *testing.T) {
	router := edge.NewGeoRouter(&edge.GeoRouterConfig{
		DefaultRegion:     "us-east",
		FailoverThreshold: 3, // Required for endpoint selection
	})

	// Add regions
	router.AddRegion(&edge.Region{
		ID: "us-east",
		Endpoints: []*edge.RegionEndpoint{
			{ID: "us-east-1", Address: "us-east-1.example.com:8080", Weight: 1, Healthy: true},
			{ID: "us-east-2", Address: "us-east-2.example.com:8080", Weight: 1, Healthy: true},
		},
	})
	router.AddRegion(&edge.Region{
		ID: "eu-west",
		Endpoints: []*edge.RegionEndpoint{
			{ID: "eu-west-1", Address: "eu-west-1.example.com:8080", Weight: 1, Healthy: true},
		},
	})

	// Test routing (without GeoIP, should use default)
	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/v1/data", nil)
	_, endpoint, err := router.Route(ctx, req)
	if err != nil {
		t.Fatalf("Route failed: %v", err)
	}
	if endpoint == nil {
		t.Error("Expected endpoint to be selected")
	}
}

// TestIntegration_EdgeFunctionRuntime tests edge function execution.
func TestIntegration_EdgeFunctionRuntime(t *testing.T) {
	runtime := edge.NewFunctionRuntime(&edge.RuntimeConfig{
		MaxConcurrency:    10,
		DefaultTimeout:    5 * time.Second,
		ColdStartPoolSize: 0, // Disable prewarming for tests
	})

	ctx := context.Background()

	// Register a simple function
	fn := &edge.EdgeFunction{
		ID:      "test-fn",
		Name:    "Test Function",
		Runtime: edge.RuntimeJavaScript,
		Handler: "handleRequest",
		Code:    "function handleRequest(req) { return { status: 200 }; }",
		Triggers: []edge.FunctionTrigger{
			{
				Type:   edge.TriggerHTTP,
				Path:   "/test",
				Method: "GET",
			},
		},
	}
	err := runtime.Deploy(ctx, fn)
	if err != nil {
		t.Fatalf("Deploy function failed: %v", err)
	}

	// Verify function is registered
	retrieved, exists := runtime.Get("test-fn")
	if !exists || retrieved == nil {
		t.Error("Expected function to be deployed")
	}
}

// TestIntegration_GRPCWebGateway tests gRPC-Web gateway functionality.
func TestIntegration_GRPCWebGateway(t *testing.T) {
	gateway := grpcweb.NewGateway(&grpcweb.GatewayConfig{
		BackendAddr:       "localhost:9090",
		AllowedOrigins:    []string{"http://localhost:3000"},
		MaxMessageSize:    4 * 1024 * 1024,
		RequestTimeout:    30 * time.Second,
		EnableWebsocket:   true,
		EnableStreaming:   true,
		EnableCompression: true,
	})

	if gateway == nil {
		t.Fatal("Expected gateway to be created")
	}
}

// TestIntegration_ProtocolDetector tests protocol detection.
func TestIntegration_ProtocolDetector(t *testing.T) {
	detector := protocol.NewDetector(&protocol.DetectorConfig{
		ReadTimeout:        5 * time.Second,
		MaxPeekBytes:       4096,
		EnableTLSDetection: true,
		EnableH2CDetection: true,
	})

	// Verify detector is created
	if detector == nil {
		t.Fatal("Expected detector to be created")
	}

	// Test GetStats returns valid data
	stats := detector.GetStats()
	if stats == nil {
		t.Error("Expected stats to be available")
	}
}

// TestIntegration_GitOpsConfigSyncer tests GitOps configuration synchronization.
func TestIntegration_GitOpsConfigSyncer(t *testing.T) {
	// Create a temporary directory for testing
	tmpDir := t.TempDir()

	syncer, err := gitops.NewConfigSyncer(&gitops.SyncerConfig{
		SourcePath:        tmpDir,
		SyncInterval:      10 * time.Second,
		ValidationEnabled: true,
		MaxRetries:        3,
		RetryBackoff:      1 * time.Second,
		WatchPatterns:     []string{"*.yaml", "*.yml"},
		IgnorePatterns:    []string{".*"},
		MergeStrategy:     gitops.MergeStrategyDeep,
		EnableRollback:    true,
	})
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	if syncer == nil {
		t.Fatal("Expected syncer to be created")
	}

	// Get initial state
	state := syncer.GetState()
	if state == nil {
		t.Fatal("Expected state to be available")
	}
}

// TestIntegration_GitOpsDriftDetector tests drift detection.
func TestIntegration_GitOpsDriftDetector(t *testing.T) {
	detector := gitops.NewDriftDetector(&gitops.DriftDetectorConfig{
		CheckInterval:  30 * time.Second,
		AlertThreshold: 0.05,
		AutoRemediate:  false,
		CompareMode:    gitops.CompareModeStrict,
	})

	// Set desired state
	desired := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
	}
	detector.SetDesiredState(desired, "test")

	// Set actual state (same as desired)
	detector.SetActualState(desired, "actual")

	// Check for drift - should have no drift
	ctx := context.Background()
	report, err := detector.CheckDrift(ctx)
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}

	if report.HasDrift {
		t.Error("Expected no drift when states are identical")
	}

	// Set different actual state
	actual := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "modified-node",
			"cluster": "test-cluster",
		},
	}
	detector.SetActualState(actual, "actual")

	// Check for drift - should have drift
	report, err = detector.CheckDrift(ctx)
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}

	if !report.HasDrift {
		t.Error("Expected drift when states differ")
	}
}

// TestIntegration_GraphQLGateway tests GraphQL gateway functionality.
func TestIntegration_GraphQLGateway(t *testing.T) {
	gateway, err := graphql.NewGateway(&graphql.GatewayConfig{
		EnableCaching:          true,
		CacheTTL:               5 * time.Minute,
		EnableBatching:         true,
		BatchWindow:            10 * time.Millisecond,
		MaxBatchSize:           10,
		EnablePersistedQueries: true,
		EnableIntrospection:    true,
		MaxQueryDepth:          10,
		MaxQueryComplexity:     1000,
		Timeout:                30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewGateway failed: %v", err)
	}

	if gateway == nil {
		t.Fatal("Expected gateway to be created")
	}
}

// TestIntegration_GraphQLFederatedGateway tests GraphQL federation.
func TestIntegration_GraphQLFederatedGateway(t *testing.T) {
	gateway := graphql.NewFederatedGateway(&graphql.FederationConfig{
		EnableIntrospection: true,
		MaxQueryComplexity:  1000,
		MaxQueryDepth:       15,
		RequestTimeout:      30 * time.Second,
		EnableQueryCache:    true,
		QueryCacheTTL:       5 * time.Minute,
		EnableBatching:      true,
		MaxBatchSize:        10,
	})

	if gateway == nil {
		t.Fatal("Expected federated gateway to be created")
	}

	// Add subgraph
	err := gateway.AddSubgraph(&graphql.Subgraph{
		Name:       "users",
		URL:        "http://users-service:4000/graphql",
		Timeout:    10 * time.Second,
		RetryCount: 2,
	})
	if err != nil {
		t.Fatalf("AddSubgraph failed: %v", err)
	}

	// Verify subgraph was added
	subgraph := gateway.GetSubgraph("users")
	if subgraph == nil {
		t.Error("Expected subgraph to be added")
	}

	// List subgraphs
	subgraphs := gateway.ListSubgraphs()
	if len(subgraphs) != 1 {
		t.Errorf("Expected 1 subgraph, got %d", len(subgraphs))
	}

	// Remove subgraph
	gateway.RemoveSubgraph("users")
	subgraph = gateway.GetSubgraph("users")
	if subgraph != nil {
		t.Error("Expected subgraph to be removed")
	}
}

// TestIntegration_EdgeFunctionWithTriggers tests edge functions with triggers.
func TestIntegration_EdgeFunctionWithTriggers(t *testing.T) {
	runtime := edge.NewFunctionRuntime(&edge.RuntimeConfig{
		MaxConcurrency:    10,
		DefaultTimeout:    5 * time.Second,
		ColdStartPoolSize: 0, // Disable prewarming for tests
	})

	ctx := context.Background()

	// Register function with trigger
	fn := &edge.EdgeFunction{
		ID:      "auth-fn",
		Name:    "Auth Function",
		Runtime: edge.RuntimeJavaScript,
		Handler: "handleRequest",
		Code:    "function handleRequest(req) { return { status: 200 }; }",
		Triggers: []edge.FunctionTrigger{
			{
				Type:   edge.TriggerHTTP,
				Path:   "/api/",
				Method: "GET",
			},
		},
	}
	err := runtime.Deploy(ctx, fn)
	if err != nil {
		t.Fatalf("Deploy function failed: %v", err)
	}

	// Verify function is deployed
	retrieved, exists := runtime.Get("auth-fn")
	if !exists || retrieved == nil {
		t.Error("Expected function to be deployed")
	}

	// Verify function has correct triggers
	if len(retrieved.Triggers) != 1 {
		t.Errorf("Expected 1 trigger, got %d", len(retrieved.Triggers))
	}
	if retrieved.Triggers[0].Type != edge.TriggerHTTP {
		t.Errorf("Expected HTTP trigger, got %s", retrieved.Triggers[0].Type)
	}
}

// TestIntegration_ProtocolDetectorContentType tests content-type based detection.
func TestIntegration_ProtocolDetectorContentType(t *testing.T) {
	detector := protocol.NewContentTypeDetector()

	tests := []struct {
		name        string
		contentType string
		expected    protocol.Protocol
	}{
		{
			name:        "gRPC-Web",
			contentType: "application/grpc-web",
			expected:    protocol.ProtocolGRPCWeb,
		},
		{
			name:        "gRPC",
			contentType: "application/grpc",
			expected:    protocol.ProtocolGRPC,
		},
		{
			name:        "GraphQL",
			contentType: "application/graphql",
			expected:    protocol.ProtocolGraphQL,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			detected := detector.Detect(tt.contentType)
			if detected != tt.expected {
				t.Errorf("Expected %s, got %s", tt.expected, detected)
			}
		})
	}
}

// TestIntegration_GitOpsValidation tests GitOps config validation.
func TestIntegration_GitOpsValidation(t *testing.T) {
	validator := gitops.NewConfigValidator()

	// Valid config
	validConfig := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
		"static_resources": map[string]interface{}{
			"listeners": []interface{}{
				map[string]interface{}{
					"name":    "http",
					"address": "0.0.0.0:8080",
				},
			},
		},
	}

	err := validator.Validate(validConfig)
	if err != nil {
		t.Errorf("Expected valid config to pass validation: %v", err)
	}

	// Invalid config - missing node.id
	invalidConfig := map[string]interface{}{
		"node": map[string]interface{}{
			"cluster": "test-cluster",
		},
	}

	err = validator.Validate(invalidConfig)
	if err == nil {
		t.Error("Expected invalid config to fail validation")
	}
}
