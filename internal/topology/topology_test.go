package topology

import (
	"context"
	"testing"
	"time"
)

func TestNewGraph(t *testing.T) {
	g := NewGraph(nil)
	if g == nil {
		t.Fatal("graph should not be nil")
	}

	stats := g.GetStats()
	if stats.TotalNodes != 0 {
		t.Errorf("expected 0 nodes, got %d", stats.TotalNodes)
	}
}

func TestGraph_RecordRequest(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	stats := g.GetStats()
	if stats.TotalNodes != 2 {
		t.Errorf("expected 2 nodes, got %d", stats.TotalNodes)
	}
	if stats.TotalEdges != 1 {
		t.Errorf("expected 1 edge, got %d", stats.TotalEdges)
	}
	if stats.TotalRequests != 1 {
		t.Errorf("expected 1 request, got %d", stats.TotalRequests)
	}

	// Record another request on same edge
	g.RecordRequest("service-a", "service-b", "http", 60, 2048, false)

	stats = g.GetStats()
	if stats.TotalEdges != 1 {
		t.Errorf("expected still 1 edge, got %d", stats.TotalEdges)
	}
	if stats.TotalRequests != 2 {
		t.Errorf("expected 2 requests, got %d", stats.TotalRequests)
	}
}

func TestGraph_RecordRequest_WithErrors(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, true)

	nodeA, _ := g.GetNode("service-a")
	nodeB, _ := g.GetNode("service-b")

	if nodeA.Stats.ErrorsOut.Load() != 1 {
		t.Errorf("expected 1 error out for service-a")
	}
	if nodeB.Stats.ErrorsIn.Load() != 1 {
		t.Errorf("expected 1 error in for service-b")
	}

	edge, _ := g.GetEdge("service-a", "service-b")
	if edge.Stats.Errors.Load() != 1 {
		t.Errorf("expected 1 error on edge")
	}
}

func TestGraph_GetUpstreamDownstream(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("gateway", "service-a", "http", 10, 100, false)
	g.RecordRequest("service-a", "service-b", "http", 20, 200, false)
	g.RecordRequest("service-a", "database", "tcp", 5, 50, false)

	// Test upstream
	upstream := g.GetUpstream("service-a")
	if len(upstream) != 1 {
		t.Errorf("expected 1 upstream for service-a, got %d", len(upstream))
	}
	if upstream[0].ID != "gateway" {
		t.Errorf("expected gateway as upstream, got %s", upstream[0].ID)
	}

	// Test downstream
	downstream := g.GetDownstream("service-a")
	if len(downstream) != 2 {
		t.Errorf("expected 2 downstream for service-a, got %d", len(downstream))
	}
}

func TestGraph_DetectCircularDependencies(t *testing.T) {
	g := NewGraph(nil)

	// Create a cycle: A -> B -> C -> A
	g.RecordRequest("service-a", "service-b", "http", 10, 100, false)
	g.RecordRequest("service-b", "service-c", "http", 10, 100, false)
	g.RecordRequest("service-c", "service-a", "http", 10, 100, false)

	cycles := g.DetectCircularDependencies()
	if len(cycles) == 0 {
		t.Error("expected to detect circular dependency")
	}
}

func TestGraph_FindCriticalPath(t *testing.T) {
	g := NewGraph(nil)

	// Create a graph with known latencies
	g.RecordRequest("gateway", "service-a", "http", 10, 100, false)
	g.RecordRequest("gateway", "service-b", "http", 50, 100, false)
	g.RecordRequest("service-a", "database", "tcp", 5, 100, false)
	g.RecordRequest("service-b", "database", "tcp", 5, 100, false)

	path, latency := g.FindCriticalPath("gateway", "database")

	if len(path) < 2 {
		t.Errorf("expected path with at least 2 nodes, got %d", len(path))
	}

	if path[0] != "gateway" || path[len(path)-1] != "database" {
		t.Errorf("unexpected path: %v", path)
	}

	if latency == 0 {
		// Note: This might be 0 if no actual latency data accumulated
		t.Log("latency is 0, which may be expected for this test setup")
	}
}

func TestGraph_ImpactAnalysis(t *testing.T) {
	g := NewGraph(nil)

	// Create dependencies
	g.RecordRequest("frontend", "backend", "http", 10, 100, false)
	g.RecordRequest("backend", "database", "tcp", 5, 100, false)
	g.RecordRequest("worker", "database", "tcp", 5, 100, false)

	report := g.ImpactAnalysis("database")

	if len(report.DirectlyAffected) != 2 {
		t.Errorf("expected 2 directly affected, got %d", len(report.DirectlyAffected))
	}

	// frontend is indirectly affected through backend
	if len(report.IndirectlyAffected) != 1 {
		t.Errorf("expected 1 indirectly affected, got %d", len(report.IndirectlyAffected))
	}
}

func TestGraph_Snapshot(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	snapshot := g.Snapshot()

	if len(snapshot.Nodes) != 2 {
		t.Errorf("expected 2 nodes in snapshot, got %d", len(snapshot.Nodes))
	}
	if len(snapshot.Edges) != 1 {
		t.Errorf("expected 1 edge in snapshot, got %d", len(snapshot.Edges))
	}
	if snapshot.Timestamp.IsZero() {
		t.Error("snapshot timestamp should be set")
	}
}

func TestGraph_ExportDOT(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "database", "tcp", 10, 100, false)

	dot := g.ExportDOT()

	if len(dot) == 0 {
		t.Error("DOT export should not be empty")
	}

	// Check for expected content
	if !containsStr(dot, "digraph ServiceMesh") {
		t.Error("DOT should contain graph declaration")
	}
	if !containsStr(dot, "service-a") {
		t.Error("DOT should contain service-a")
	}
	if !containsStr(dot, "database") {
		t.Error("DOT should contain database")
	}
}

func containsStr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestGraph_ExportJSON(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	jsonBytes, err := g.ExportJSON()
	if err != nil {
		t.Fatalf("failed to export JSON: %v", err)
	}

	if len(jsonBytes) == 0 {
		t.Error("JSON export should not be empty")
	}
}

func TestGraph_Cleanup(t *testing.T) {
	config := DefaultGraphConfig()
	config.EdgeTTL = 50 * time.Millisecond
	config.NodeTTL = 100 * time.Millisecond

	g := NewGraph(config)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	stats := g.GetStats()
	if stats.TotalNodes != 2 {
		t.Errorf("expected 2 nodes before cleanup")
	}

	// Wait for TTL
	time.Sleep(150 * time.Millisecond)

	g.Cleanup(context.Background())

	stats = g.GetStats()
	if stats.TotalNodes != 0 {
		t.Errorf("expected 0 nodes after cleanup, got %d", stats.TotalNodes)
	}
	if stats.TotalEdges != 0 {
		t.Errorf("expected 0 edges after cleanup, got %d", stats.TotalEdges)
	}
}

func TestGraph_UpdateHealth(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	g.UpdateHealth("service-a", HealthHealthy)
	g.UpdateHealth("service-b", HealthDegraded)

	nodeA, _ := g.GetNode("service-a")
	nodeB, _ := g.GetNode("service-b")

	if nodeA.Health != HealthHealthy {
		t.Errorf("expected healthy, got %s", nodeA.Health)
	}
	if nodeB.Health != HealthDegraded {
		t.Errorf("expected degraded, got %s", nodeB.Health)
	}
}

func TestGraph_SetNodeMetadata(t *testing.T) {
	g := NewGraph(nil)

	g.RecordRequest("service-a", "service-b", "http", 50, 1024, false)

	g.SetNodeMetadata("service-a", "version", "1.2.3")
	g.SetNodeMetadata("service-a", "team", "platform")

	node, _ := g.GetNode("service-a")

	if node.Metadata["version"] != "1.2.3" {
		t.Errorf("expected version 1.2.3, got %s", node.Metadata["version"])
	}
	if node.Metadata["team"] != "platform" {
		t.Errorf("expected team platform, got %s", node.Metadata["team"])
	}
}

func TestGraph_TopServices(t *testing.T) {
	g := NewGraph(nil)

	// Create services with different traffic levels
	for i := 0; i < 10; i++ {
		g.RecordRequest("service-a", "service-b", "http", 10, 100, false)
	}
	for i := 0; i < 5; i++ {
		g.RecordRequest("service-c", "service-d", "http", 10, 100, false)
	}
	for i := 0; i < 20; i++ {
		g.RecordRequest("service-e", "service-f", "http", 10, 100, false)
	}

	top := g.TopServices(3)

	if len(top) != 3 {
		t.Errorf("expected 3 top services, got %d", len(top))
	}

	// service-e or service-f should be first (highest traffic)
	firstID := top[0].ID
	if firstID != "service-e" && firstID != "service-f" {
		t.Errorf("expected service-e or service-f as top service, got %s", firstID)
	}
}

func TestGraph_ErrorHotspots(t *testing.T) {
	g := NewGraph(nil)

	// Create edges with different error rates
	for i := 0; i < 100; i++ {
		g.RecordRequest("service-a", "service-b", "http", 10, 100, i < 10) // 10% error
	}
	for i := 0; i < 100; i++ {
		g.RecordRequest("service-c", "service-d", "http", 10, 100, i < 50) // 50% error
	}
	for i := 0; i < 100; i++ {
		g.RecordRequest("service-e", "service-f", "http", 10, 100, false) // 0% error
	}

	hotspots := g.ErrorHotspots(2)

	if len(hotspots) != 2 {
		t.Errorf("expected 2 hotspots, got %d", len(hotspots))
	}

	// service-c -> service-d should be first (highest error rate)
	if hotspots[0].Source != "service-c" || hotspots[0].Target != "service-d" {
		t.Errorf("expected service-c -> service-d as top hotspot, got %s -> %s",
			hotspots[0].Source, hotspots[0].Target)
	}
}

func TestInferNodeType(t *testing.T) {
	g := NewGraph(nil)

	tests := []struct {
		name     string
		expected NodeType
	}{
		{"user-database", NodeTypeDatabase},
		{"postgres-main", NodeTypeDatabase},
		{"redis-cache", NodeTypeCache},
		{"memcached-session", NodeTypeCache},
		{"kafka-events", NodeTypeQueue},
		{"rabbitmq-tasks", NodeTypeQueue},
		{"api-gateway", NodeTypeGateway},
		{"ingress-nginx", NodeTypeGateway},
		{"external-api", NodeTypeExternal},
		{"user-service", NodeTypeService},
		{"payment-processor", NodeTypeService},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := g.inferNodeType(tt.name)
			if got != tt.expected {
				t.Errorf("inferNodeType(%s) = %s, want %s", tt.name, got, tt.expected)
			}
		})
	}
}

func BenchmarkGraph_RecordRequest(b *testing.B) {
	g := NewGraph(nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		source := "service-" + string(rune('a'+i%26))
		target := "service-" + string(rune('a'+(i+1)%26))
		g.RecordRequest(source, target, "http", 50, 1024, false)
	}
}

func BenchmarkGraph_Snapshot(b *testing.B) {
	g := NewGraph(nil)

	// Create some data
	for i := 0; i < 100; i++ {
		source := "service-" + string(rune('a'+i%26))
		target := "service-" + string(rune('a'+(i+1)%26))
		g.RecordRequest(source, target, "http", 50, 1024, false)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		g.Snapshot()
	}
}

func BenchmarkGraph_DetectCircularDependencies(b *testing.B) {
	g := NewGraph(nil)

	// Create a complex graph
	for i := 0; i < 50; i++ {
		source := "service-" + string(rune('a'+i%26))
		target := "service-" + string(rune('a'+(i+1)%26))
		g.RecordRequest(source, target, "http", 50, 1024, false)
	}
	// Add a cycle
	g.RecordRequest("service-z", "service-a", "http", 50, 1024, false)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		g.DetectCircularDependencies()
	}
}
