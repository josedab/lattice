package observability

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNewNextGenMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	if m == nil {
		t.Fatal("NewNextGenMetrics returned nil")
	}

	// Verify all metrics are initialized
	if m.EdgeCacheHits == nil {
		t.Error("EdgeCacheHits not initialized")
	}
	if m.EdgeFunctionExecutions == nil {
		t.Error("EdgeFunctionExecutions not initialized")
	}
	if m.GRPCWebRequestsTotal == nil {
		t.Error("GRPCWebRequestsTotal not initialized")
	}
	if m.ProtocolDetections == nil {
		t.Error("ProtocolDetections not initialized")
	}
	if m.GitOpsSyncsTotal == nil {
		t.Error("GitOpsSyncsTotal not initialized")
	}
	if m.GraphQLRequestsTotal == nil {
		t.Error("GraphQLRequestsTotal not initialized")
	}
}

func TestNextGenMetricsDefaultNamespace(t *testing.T) {
	m := NewNextGenMetrics("", nil)

	if m == nil {
		t.Fatal("NewNextGenMetrics returned nil with empty namespace")
	}
}

func TestEdgeCacheMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test cache hit
	m.RecordEdgeCacheHit("default", "/api")

	// Test cache miss
	m.RecordEdgeCacheMiss("default", "/api")

	// Test cache size
	m.SetEdgeCacheSize("default", 1024*1024)

	// Test cache eviction
	m.RecordEdgeCacheEviction("default", "ttl_expired")
}

func TestEdgeFunctionMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test function execution
	m.RecordEdgeFunctionExecution("auth-check", "js", "success", 50*time.Millisecond)
	m.RecordEdgeFunctionExecution("auth-check", "js", "error", 10*time.Millisecond)

	// Test function error
	m.RecordEdgeFunctionError("auth-check", "js", "timeout")

	// Test function memory
	m.SetEdgeFunctionMemory("auth-check", "js", 64*1024*1024)
}

func TestEdgeGeoRoutingMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test geo-routing decision
	m.RecordEdgeGeoRouting("us-east", "us-west", "route", 1*time.Millisecond)
	m.RecordEdgeGeoRouting("eu-west", "eu-central", "redirect", 2*time.Millisecond)
}

func TestGRPCWebMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test request
	m.RecordGRPCWebRequest("/api.Service/Method", "application/grpc-web", "success", 100*time.Millisecond)

	// Test stream
	m.RecordGRPCWebStream("/api.Service/StreamMethod", "server", 5*time.Second)

	// Test active streams
	m.SetGRPCWebStreamsActive("server", 10)

	// Test bytes
	m.RecordGRPCWebBytes("/api.Service/Method", 1024, 2048)

	// Test WebSocket connections
	m.SetGRPCWebWebsocketConns(5)

	// Test error
	m.RecordGRPCWebError("/api.Service/Method", "INTERNAL")
}

func TestProtocolDetectionMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test detection
	m.RecordProtocolDetection("http/2", "main", 1*time.Millisecond)
	m.RecordProtocolDetection("grpc", "main", 500*time.Microsecond)

	// Test error
	m.RecordProtocolDetectionError("main", "timeout")
}

func TestGitOpsMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test sync
	m.RecordGitOpsSync("/path/to/config", "success", 5*time.Second)
	m.RecordGitOpsSync("/path/to/config", "failed", 1*time.Second)

	// Test sync error
	m.RecordGitOpsSyncError("/path/to/config", "validation_failed")

	// Test drift detection
	m.RecordGitOpsDrift("high", 0.5, "/path/to/config")

	// Test remediation
	m.RecordGitOpsRemediation("/path/to/config", "success")

	// Test config change
	m.RecordGitOpsConfigChange("/path/to/config", "add")
	m.RecordGitOpsConfigChange("/path/to/config", "update")
	m.RecordGitOpsConfigChange("/path/to/config", "delete")
}

func TestGraphQLMetrics(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewNextGenMetrics("test", registry)

	// Test request
	m.RecordGraphQLRequest("query", "GetUser", "success", 50*time.Millisecond)
	m.RecordGraphQLRequest("mutation", "UpdateUser", "error", 100*time.Millisecond)

	// Test query metrics
	m.RecordGraphQLQueryMetrics("query", 5, 50)

	// Test cache
	m.RecordGraphQLCacheHit("query")
	m.RecordGraphQLCacheMiss("query")

	// Test upstream
	m.RecordGraphQLUpstreamRequest("users-service", "success", 30*time.Millisecond)

	// Test batch
	m.RecordGraphQLBatch(5)

	// Test error
	m.RecordGraphQLError("query", "validation")
}

func TestNextGenMetricsNilRegistry(t *testing.T) {
	// Should not panic with nil registry
	m := NewNextGenMetrics("test", nil)

	if m == nil {
		t.Fatal("NewNextGenMetrics returned nil with nil registry")
	}

	// Operations should not panic
	m.RecordEdgeCacheHit("test", "/api")
	m.RecordGRPCWebRequest("/method", "grpc-web", "success", time.Millisecond)
	m.RecordProtocolDetection("http", "main", time.Millisecond)
	m.RecordGitOpsSync("source", "success", time.Second)
	m.RecordGraphQLRequest("query", "Test", "success", time.Millisecond)
}
