// Package topology provides service dependency graph discovery and visualization.
// It automatically discovers service relationships from traffic patterns.
package topology

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Graph represents the service dependency graph.
type Graph struct {
	nodes    map[string]*Node
	edges    map[string]*Edge
	mu       sync.RWMutex
	config   *GraphConfig
	stats    *GraphStats
}

// GraphConfig configures the topology graph.
type GraphConfig struct {
	// NodeTTL is how long to keep nodes without traffic
	NodeTTL time.Duration

	// EdgeTTL is how long to keep edges without traffic
	EdgeTTL time.Duration

	// SnapshotInterval is how often to create snapshots
	SnapshotInterval time.Duration

	// MaxNodes limits the number of tracked nodes
	MaxNodes int

	// MaxEdges limits the number of tracked edges
	MaxEdges int

	// EnableMetrics tracks detailed metrics per edge
	EnableMetrics bool
}

// DefaultGraphConfig returns default configuration.
func DefaultGraphConfig() *GraphConfig {
	return &GraphConfig{
		NodeTTL:          24 * time.Hour,
		EdgeTTL:          1 * time.Hour,
		SnapshotInterval: 5 * time.Minute,
		MaxNodes:         10000,
		MaxEdges:         100000,
		EnableMetrics:    true,
	}
}

// Node represents a service in the topology.
type Node struct {
	// ID is the unique identifier (e.g., service name)
	ID string `json:"id"`

	// Name is a human-readable name
	Name string `json:"name"`

	// Type is the node type (service, database, external, etc.)
	Type NodeType `json:"type"`

	// Namespace for kubernetes deployments
	Namespace string `json:"namespace,omitempty"`

	// Version of the service
	Version string `json:"version,omitempty"`

	// Endpoints are the service endpoints
	Endpoints []string `json:"endpoints,omitempty"`

	// Metadata contains additional information
	Metadata map[string]string `json:"metadata,omitempty"`

	// Stats contains traffic statistics
	Stats NodeStats `json:"stats"`

	// Health status
	Health HealthStatus `json:"health"`

	// FirstSeen is when this node was first observed
	FirstSeen time.Time `json:"first_seen"`

	// LastSeen is when this node was last observed
	LastSeen time.Time `json:"last_seen"`
}

// NodeType represents the type of a node.
type NodeType string

const (
	NodeTypeService   NodeType = "service"
	NodeTypeDatabase  NodeType = "database"
	NodeTypeCache     NodeType = "cache"
	NodeTypeQueue     NodeType = "queue"
	NodeTypeExternal  NodeType = "external"
	NodeTypeGateway   NodeType = "gateway"
	NodeTypeUnknown   NodeType = "unknown"
)

// NodeStats contains traffic statistics for a node.
type NodeStats struct {
	RequestsIn    atomic.Int64 `json:"requests_in"`
	RequestsOut   atomic.Int64 `json:"requests_out"`
	BytesIn       atomic.Int64 `json:"bytes_in"`
	BytesOut      atomic.Int64 `json:"bytes_out"`
	ErrorsIn      atomic.Int64 `json:"errors_in"`
	ErrorsOut     atomic.Int64 `json:"errors_out"`
	LatencySum    atomic.Int64 `json:"latency_sum_ms"`
	LatencyCount  atomic.Int64 `json:"latency_count"`
}

// HealthStatus represents health of a node.
type HealthStatus string

const (
	HealthHealthy   HealthStatus = "healthy"
	HealthDegraded  HealthStatus = "degraded"
	HealthUnhealthy HealthStatus = "unhealthy"
	HealthUnknown   HealthStatus = "unknown"
)

// Edge represents a connection between services.
type Edge struct {
	// ID is the unique identifier (source:target)
	ID string `json:"id"`

	// Source is the calling service
	Source string `json:"source"`

	// Target is the called service
	Target string `json:"target"`

	// Protocol used (http, grpc, tcp, etc.)
	Protocol string `json:"protocol"`

	// Stats contains traffic statistics
	Stats EdgeStats `json:"stats"`

	// Latency percentiles
	Latency LatencyStats `json:"latency"`

	// FirstSeen is when this edge was first observed
	FirstSeen time.Time `json:"first_seen"`

	// LastSeen is when this edge was last observed
	LastSeen time.Time `json:"last_seen"`
}

// EdgeStats contains traffic statistics for an edge.
type EdgeStats struct {
	Requests     atomic.Int64 `json:"requests"`
	Errors       atomic.Int64 `json:"errors"`
	Bytes        atomic.Int64 `json:"bytes"`
	Timeouts     atomic.Int64 `json:"timeouts"`
	Retries      atomic.Int64 `json:"retries"`
	CircuitBreaks atomic.Int64 `json:"circuit_breaks"`
}

// LatencyStats contains latency statistics.
type LatencyStats struct {
	samples []int64
	mu      sync.Mutex
}

// GraphStats contains overall graph statistics.
type GraphStats struct {
	TotalNodes       atomic.Int64
	TotalEdges       atomic.Int64
	TotalRequests    atomic.Int64
	CircularDeps     atomic.Int64
	SnapshotsCreated atomic.Int64
}

// NewGraph creates a new topology graph.
func NewGraph(config *GraphConfig) *Graph {
	if config == nil {
		config = DefaultGraphConfig()
	}

	g := &Graph{
		nodes:  make(map[string]*Node),
		edges:  make(map[string]*Edge),
		config: config,
		stats:  &GraphStats{},
	}

	return g
}

// RecordRequest records a request between services.
func (g *Graph) RecordRequest(source, target string, protocol string, latencyMs int64, bytes int64, isError bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()

	// Ensure source node exists
	if _, ok := g.nodes[source]; !ok {
		g.nodes[source] = &Node{
			ID:        source,
			Name:      source,
			Type:      NodeTypeService,
			Health:    HealthUnknown,
			FirstSeen: now,
			LastSeen:  now,
			Metadata:  make(map[string]string),
		}
		g.stats.TotalNodes.Add(1)
	}
	g.nodes[source].LastSeen = now
	g.nodes[source].Stats.RequestsOut.Add(1)
	g.nodes[source].Stats.BytesOut.Add(bytes)
	if isError {
		g.nodes[source].Stats.ErrorsOut.Add(1)
	}

	// Ensure target node exists
	if _, ok := g.nodes[target]; !ok {
		g.nodes[target] = &Node{
			ID:        target,
			Name:      target,
			Type:      g.inferNodeType(target),
			Health:    HealthUnknown,
			FirstSeen: now,
			LastSeen:  now,
			Metadata:  make(map[string]string),
		}
		g.stats.TotalNodes.Add(1)
	}
	g.nodes[target].LastSeen = now
	g.nodes[target].Stats.RequestsIn.Add(1)
	g.nodes[target].Stats.BytesIn.Add(bytes)
	g.nodes[target].Stats.LatencySum.Add(latencyMs)
	g.nodes[target].Stats.LatencyCount.Add(1)
	if isError {
		g.nodes[target].Stats.ErrorsIn.Add(1)
	}

	// Ensure edge exists
	edgeID := fmt.Sprintf("%s:%s", source, target)
	if _, ok := g.edges[edgeID]; !ok {
		g.edges[edgeID] = &Edge{
			ID:        edgeID,
			Source:    source,
			Target:    target,
			Protocol:  protocol,
			FirstSeen: now,
			LastSeen:  now,
			Latency:   LatencyStats{samples: make([]int64, 0, 1000)},
		}
		g.stats.TotalEdges.Add(1)
	}
	edge := g.edges[edgeID]
	edge.LastSeen = now
	edge.Stats.Requests.Add(1)
	edge.Stats.Bytes.Add(bytes)
	if isError {
		edge.Stats.Errors.Add(1)
	}

	// Record latency sample
	if g.config.EnableMetrics {
		edge.Latency.mu.Lock()
		if len(edge.Latency.samples) < 1000 {
			edge.Latency.samples = append(edge.Latency.samples, latencyMs)
		} else {
			// Reservoir sampling
			edge.Latency.samples[int(edge.Stats.Requests.Load())%1000] = latencyMs
		}
		edge.Latency.mu.Unlock()
	}

	g.stats.TotalRequests.Add(1)
}

// inferNodeType infers the node type from its name.
func (g *Graph) inferNodeType(name string) NodeType {
	// Simple heuristics
	switch {
	case contains(name, "db", "database", "mysql", "postgres", "mongo", "redis-db"):
		return NodeTypeDatabase
	case contains(name, "cache", "redis", "memcached"):
		return NodeTypeCache
	case contains(name, "queue", "kafka", "rabbitmq", "sqs", "nats"):
		return NodeTypeQueue
	case contains(name, "gateway", "ingress", "lb", "loadbalancer"):
		return NodeTypeGateway
	case contains(name, "external", "third-party", "api."):
		return NodeTypeExternal
	default:
		return NodeTypeService
	}
}

// contains checks if name contains any of the patterns.
func contains(name string, patterns ...string) bool {
	for _, p := range patterns {
		if len(name) >= len(p) {
			for i := 0; i <= len(name)-len(p); i++ {
				if name[i:i+len(p)] == p {
					return true
				}
			}
		}
	}
	return false
}

// GetNode returns a node by ID.
func (g *Graph) GetNode(id string) (*Node, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	node, ok := g.nodes[id]
	return node, ok
}

// GetEdge returns an edge by source and target.
func (g *Graph) GetEdge(source, target string) (*Edge, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	edgeID := fmt.Sprintf("%s:%s", source, target)
	edge, ok := g.edges[edgeID]
	return edge, ok
}

// GetNodes returns all nodes.
func (g *Graph) GetNodes() []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	nodes := make([]*Node, 0, len(g.nodes))
	for _, n := range g.nodes {
		nodes = append(nodes, n)
	}
	return nodes
}

// GetEdges returns all edges.
func (g *Graph) GetEdges() []*Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()

	edges := make([]*Edge, 0, len(g.edges))
	for _, e := range g.edges {
		edges = append(edges, e)
	}
	return edges
}

// GetUpstream returns services that call the given service.
func (g *Graph) GetUpstream(serviceID string) []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	upstream := make([]*Node, 0)
	for _, edge := range g.edges {
		if edge.Target == serviceID {
			if node, ok := g.nodes[edge.Source]; ok {
				upstream = append(upstream, node)
			}
		}
	}
	return upstream
}

// GetDownstream returns services that the given service calls.
func (g *Graph) GetDownstream(serviceID string) []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	downstream := make([]*Node, 0)
	for _, edge := range g.edges {
		if edge.Source == serviceID {
			if node, ok := g.nodes[edge.Target]; ok {
				downstream = append(downstream, node)
			}
		}
	}
	return downstream
}

// DetectCircularDependencies finds circular dependencies in the graph.
func (g *Graph) DetectCircularDependencies() [][]string {
	g.mu.RLock()
	defer g.mu.RUnlock()

	cycles := make([][]string, 0)
	visited := make(map[string]bool)
	recStack := make(map[string]bool)
	path := make([]string, 0)

	var dfs func(node string) bool
	dfs = func(node string) bool {
		visited[node] = true
		recStack[node] = true
		path = append(path, node)

		for _, edge := range g.edges {
			if edge.Source != node {
				continue
			}

			target := edge.Target
			if !visited[target] {
				if dfs(target) {
					return true
				}
			} else if recStack[target] {
				// Found cycle
				cycleStart := 0
				for i, n := range path {
					if n == target {
						cycleStart = i
						break
					}
				}
				cycle := make([]string, len(path)-cycleStart)
				copy(cycle, path[cycleStart:])
				cycle = append(cycle, target) // Complete the cycle
				cycles = append(cycles, cycle)
			}
		}

		path = path[:len(path)-1]
		recStack[node] = false
		return false
	}

	for nodeID := range g.nodes {
		if !visited[nodeID] {
			dfs(nodeID)
		}
	}

	g.stats.CircularDeps.Store(int64(len(cycles)))
	return cycles
}

// FindCriticalPath finds the critical path in the service mesh.
func (g *Graph) FindCriticalPath(source, target string) ([]string, int64) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Dijkstra's algorithm with latency as weight
	dist := make(map[string]int64)
	prev := make(map[string]string)
	visited := make(map[string]bool)

	for id := range g.nodes {
		dist[id] = int64(^uint64(0) >> 1) // Max int64
	}
	dist[source] = 0

	for len(visited) < len(g.nodes) {
		// Find unvisited node with minimum distance
		minDist := int64(^uint64(0) >> 1)
		var minNode string
		for id, d := range dist {
			if !visited[id] && d < minDist {
				minDist = d
				minNode = id
			}
		}

		if minNode == "" || minNode == target {
			break
		}

		visited[minNode] = true

		// Update distances
		for _, edge := range g.edges {
			if edge.Source != minNode {
				continue
			}
			if visited[edge.Target] {
				continue
			}

			// Get average latency for this edge
			avgLatency := g.getEdgeLatency(edge)
			newDist := dist[minNode] + avgLatency

			if newDist < dist[edge.Target] {
				dist[edge.Target] = newDist
				prev[edge.Target] = minNode
			}
		}
	}

	// Reconstruct path
	path := make([]string, 0)
	current := target
	for current != "" {
		path = append([]string{current}, path...)
		current = prev[current]
	}

	if len(path) == 0 || path[0] != source {
		return nil, 0
	}

	return path, dist[target]
}

// getEdgeLatency returns average latency for an edge.
func (g *Graph) getEdgeLatency(edge *Edge) int64 {
	count := edge.Stats.Requests.Load()
	if count == 0 {
		return 0
	}

	node, ok := g.nodes[edge.Target]
	if !ok {
		return 0
	}

	latencyCount := node.Stats.LatencyCount.Load()
	if latencyCount == 0 {
		return 0
	}

	return node.Stats.LatencySum.Load() / latencyCount
}

// ImpactAnalysis analyzes the impact of a service failure.
func (g *Graph) ImpactAnalysis(serviceID string) *ImpactReport {
	g.mu.RLock()
	defer g.mu.RUnlock()

	report := &ImpactReport{
		Service:         serviceID,
		DirectlyAffected: make([]string, 0),
		IndirectlyAffected: make([]string, 0),
		TotalRequestsAffected: 0,
	}

	// Find directly affected (services that call this one)
	directlyAffected := make(map[string]bool)
	for _, edge := range g.edges {
		if edge.Target == serviceID {
			directlyAffected[edge.Source] = true
			report.DirectlyAffected = append(report.DirectlyAffected, edge.Source)
			report.TotalRequestsAffected += edge.Stats.Requests.Load()
		}
	}

	// Find indirectly affected (transitive)
	indirectlyAffected := make(map[string]bool)
	queue := make([]string, 0)
	for s := range directlyAffected {
		queue = append(queue, s)
	}

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		for _, edge := range g.edges {
			if edge.Target == current && !directlyAffected[edge.Source] && !indirectlyAffected[edge.Source] {
				indirectlyAffected[edge.Source] = true
				queue = append(queue, edge.Source)
			}
		}
	}

	for s := range indirectlyAffected {
		report.IndirectlyAffected = append(report.IndirectlyAffected, s)
	}

	return report
}

// ImpactReport contains impact analysis results.
type ImpactReport struct {
	Service              string   `json:"service"`
	DirectlyAffected     []string `json:"directly_affected"`
	IndirectlyAffected   []string `json:"indirectly_affected"`
	TotalRequestsAffected int64   `json:"total_requests_affected"`
}

// Snapshot creates a point-in-time snapshot of the graph.
func (g *Graph) Snapshot() *GraphSnapshot {
	g.mu.RLock()
	defer g.mu.RUnlock()

	snapshot := &GraphSnapshot{
		Timestamp: time.Now(),
		Nodes:     make([]NodeSnapshot, 0, len(g.nodes)),
		Edges:     make([]EdgeSnapshot, 0, len(g.edges)),
	}

	for _, node := range g.nodes {
		snapshot.Nodes = append(snapshot.Nodes, NodeSnapshot{
			ID:         node.ID,
			Name:       node.Name,
			Type:       string(node.Type),
			Health:     string(node.Health),
			RequestsIn: node.Stats.RequestsIn.Load(),
			RequestsOut: node.Stats.RequestsOut.Load(),
			ErrorsIn:   node.Stats.ErrorsIn.Load(),
			ErrorsOut:  node.Stats.ErrorsOut.Load(),
		})
	}

	for _, edge := range g.edges {
		avgLatency := int64(0)
		edge.Latency.mu.Lock()
		if len(edge.Latency.samples) > 0 {
			sum := int64(0)
			for _, s := range edge.Latency.samples {
				sum += s
			}
			avgLatency = sum / int64(len(edge.Latency.samples))
		}
		edge.Latency.mu.Unlock()

		snapshot.Edges = append(snapshot.Edges, EdgeSnapshot{
			Source:     edge.Source,
			Target:     edge.Target,
			Protocol:   edge.Protocol,
			Requests:   edge.Stats.Requests.Load(),
			Errors:     edge.Stats.Errors.Load(),
			AvgLatency: avgLatency,
		})
	}

	g.stats.SnapshotsCreated.Add(1)
	return snapshot
}

// GraphSnapshot is a point-in-time snapshot.
type GraphSnapshot struct {
	Timestamp time.Time      `json:"timestamp"`
	Nodes     []NodeSnapshot `json:"nodes"`
	Edges     []EdgeSnapshot `json:"edges"`
}

// NodeSnapshot is a snapshot of a node.
type NodeSnapshot struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Health      string `json:"health"`
	RequestsIn  int64  `json:"requests_in"`
	RequestsOut int64  `json:"requests_out"`
	ErrorsIn    int64  `json:"errors_in"`
	ErrorsOut   int64  `json:"errors_out"`
}

// EdgeSnapshot is a snapshot of an edge.
type EdgeSnapshot struct {
	Source     string `json:"source"`
	Target     string `json:"target"`
	Protocol   string `json:"protocol"`
	Requests   int64  `json:"requests"`
	Errors     int64  `json:"errors"`
	AvgLatency int64  `json:"avg_latency_ms"`
}

// ExportDOT exports the graph in DOT format for Graphviz.
func (g *Graph) ExportDOT() string {
	g.mu.RLock()
	defer g.mu.RUnlock()

	var sb strings.Builder
	sb.WriteString("digraph ServiceMesh {\n")
	sb.WriteString("  rankdir=LR;\n")
	sb.WriteString("  node [shape=box];\n\n")

	// Add nodes with colors based on type
	for _, node := range g.nodes {
		color := "white"
		switch node.Type {
		case NodeTypeDatabase:
			color = "lightblue"
		case NodeTypeCache:
			color = "lightyellow"
		case NodeTypeQueue:
			color = "lightgreen"
		case NodeTypeGateway:
			color = "lightgray"
		case NodeTypeExternal:
			color = "pink"
		}

		healthColor := "green"
		if node.Health == HealthDegraded {
			healthColor = "orange"
		} else if node.Health == HealthUnhealthy {
			healthColor = "red"
		}

		sb.WriteString(fmt.Sprintf("  \"%s\" [style=filled, fillcolor=%s, color=%s];\n",
			node.ID, color, healthColor))
	}

	sb.WriteString("\n")

	// Add edges with labels
	for _, edge := range g.edges {
		errorRate := float64(0)
		if edge.Stats.Requests.Load() > 0 {
			errorRate = float64(edge.Stats.Errors.Load()) / float64(edge.Stats.Requests.Load()) * 100
		}

		edgeColor := "black"
		if errorRate > 10 {
			edgeColor = "red"
		} else if errorRate > 1 {
			edgeColor = "orange"
		}

		sb.WriteString(fmt.Sprintf("  \"%s\" -> \"%s\" [label=\"%s\\n%.1f%% errors\", color=%s];\n",
			edge.Source, edge.Target, edge.Protocol, errorRate, edgeColor))
	}

	sb.WriteString("}\n")
	return sb.String()
}

// ExportJSON exports the graph as JSON.
func (g *Graph) ExportJSON() ([]byte, error) {
	snapshot := g.Snapshot()
	return json.MarshalIndent(snapshot, "", "  ")
}


// Cleanup removes stale nodes and edges.
func (g *Graph) Cleanup(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()

	// Remove stale edges
	for id, edge := range g.edges {
		if now.Sub(edge.LastSeen) > g.config.EdgeTTL {
			delete(g.edges, id)
			g.stats.TotalEdges.Add(-1)
		}
	}

	// Remove stale nodes
	for id, node := range g.nodes {
		if now.Sub(node.LastSeen) > g.config.NodeTTL {
			delete(g.nodes, id)
			g.stats.TotalNodes.Add(-1)
		}
	}
}

// GetStats returns graph statistics.
func (g *Graph) GetStats() GraphStatsSnapshot {
	return GraphStatsSnapshot{
		TotalNodes:       g.stats.TotalNodes.Load(),
		TotalEdges:       g.stats.TotalEdges.Load(),
		TotalRequests:    g.stats.TotalRequests.Load(),
		CircularDeps:     g.stats.CircularDeps.Load(),
		SnapshotsCreated: g.stats.SnapshotsCreated.Load(),
	}
}

// GraphStatsSnapshot is a point-in-time snapshot.
type GraphStatsSnapshot struct {
	TotalNodes       int64
	TotalEdges       int64
	TotalRequests    int64
	CircularDeps     int64
	SnapshotsCreated int64
}

// UpdateHealth updates the health status of a node.
func (g *Graph) UpdateHealth(nodeID string, health HealthStatus) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if node, ok := g.nodes[nodeID]; ok {
		node.Health = health
	}
}

// SetNodeMetadata sets metadata on a node.
func (g *Graph) SetNodeMetadata(nodeID, key, value string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if node, ok := g.nodes[nodeID]; ok {
		if node.Metadata == nil {
			node.Metadata = make(map[string]string)
		}
		node.Metadata[key] = value
	}
}

// TopServices returns the top N services by request count.
func (g *Graph) TopServices(n int) []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()

	nodes := make([]*Node, 0, len(g.nodes))
	for _, node := range g.nodes {
		nodes = append(nodes, node)
	}

	sort.Slice(nodes, func(i, j int) bool {
		iTotal := nodes[i].Stats.RequestsIn.Load() + nodes[i].Stats.RequestsOut.Load()
		jTotal := nodes[j].Stats.RequestsIn.Load() + nodes[j].Stats.RequestsOut.Load()
		return iTotal > jTotal
	})

	if n > len(nodes) {
		n = len(nodes)
	}
	return nodes[:n]
}

// ErrorHotspots returns edges with highest error rates.
func (g *Graph) ErrorHotspots(n int) []*Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()

	edges := make([]*Edge, 0, len(g.edges))
	for _, edge := range g.edges {
		edges = append(edges, edge)
	}

	sort.Slice(edges, func(i, j int) bool {
		iRate := float64(0)
		jRate := float64(0)
		if edges[i].Stats.Requests.Load() > 0 {
			iRate = float64(edges[i].Stats.Errors.Load()) / float64(edges[i].Stats.Requests.Load())
		}
		if edges[j].Stats.Requests.Load() > 0 {
			jRate = float64(edges[j].Stats.Errors.Load()) / float64(edges[j].Stats.Requests.Load())
		}
		return iRate > jRate
	})

	if n > len(edges) {
		n = len(edges)
	}
	return edges[:n]
}
