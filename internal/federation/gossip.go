package federation

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"
)

// GossipConfig configures the gossip-based discovery protocol.
type GossipConfig struct {
	// BindPort is the port for gossip communication.
	BindPort int
	// FanoutSize is the number of peers to gossip to each round.
	FanoutSize int
	// GossipInterval is the interval between gossip rounds.
	GossipInterval time.Duration
	// SuspectTimeout is how long before suspecting a peer is down.
	SuspectTimeout time.Duration
	// DeadTimeout is how long before marking a peer as dead.
	DeadTimeout time.Duration
	// EncryptionEnabled enables gossip message encryption.
	EncryptionEnabled bool
	// SecretKey for encrypting gossip messages.
	SecretKey []byte
}

// DefaultGossipConfig returns default gossip config.
func DefaultGossipConfig() *GossipConfig {
	return &GossipConfig{
		BindPort:          7946,
		FanoutSize:        3,
		GossipInterval:    1 * time.Second,
		SuspectTimeout:    5 * time.Second,
		DeadTimeout:       15 * time.Second,
		EncryptionEnabled: true,
	}
}

// GossipDiscovery implements gossip-based cross-cluster service discovery.
type GossipDiscovery struct {
	config    *GossipConfig
	localNode *GossipNode
	peers     sync.Map // nodeID -> *GossipNode
	services  sync.Map // serviceKey -> *GossipServiceEntry
	callbacks []func(GossipEvent)
	stats     *GossipStats
	mu        sync.RWMutex
}

// GossipNode represents a node in the gossip network.
type GossipNode struct {
	ID          string            `json:"id"`
	ClusterName string            `json:"cluster_name"`
	Address     string            `json:"address"`
	Port        int               `json:"port"`
	Region      string            `json:"region"`
	Zone        string            `json:"zone"`
	State       GossipNodeState   `json:"state"`
	Incarnation uint64            `json:"incarnation"`
	LastSeen    time.Time         `json:"last_seen"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// GossipNodeState represents the state of a gossip node.
type GossipNodeState int

const (
	NodeAlive GossipNodeState = iota
	NodeSuspect
	NodeDead
	NodeLeft
)

func (s GossipNodeState) String() string {
	switch s {
	case NodeAlive:
		return "alive"
	case NodeSuspect:
		return "suspect"
	case NodeDead:
		return "dead"
	case NodeLeft:
		return "left"
	default:
		return "unknown"
	}
}

// GossipServiceEntry represents a service announced via gossip.
type GossipServiceEntry struct {
	Name        string           `json:"name"`
	Namespace   string           `json:"namespace"`
	ClusterName string           `json:"cluster_name"`
	Endpoints   []GossipEndpoint `json:"endpoints"`
	Version     uint64           `json:"version"`
	UpdatedAt   time.Time        `json:"updated_at"`
}

// GossipEndpoint is a service endpoint in gossip.
type GossipEndpoint struct {
	Address string `json:"address"`
	Port    int32  `json:"port"`
	Weight  int    `json:"weight"`
	Healthy bool   `json:"healthy"`
}

// GossipEvent represents a gossip protocol event.
type GossipEvent struct {
	Type      GossipEventType `json:"type"`
	NodeID    string          `json:"node_id"`
	Service   string          `json:"service,omitempty"`
	Timestamp time.Time       `json:"timestamp"`
}

// GossipEventType defines gossip event types.
type GossipEventType string

const (
	GossipNodeJoined GossipEventType = "node_joined"
	GossipNodeLeft   GossipEventType = "node_left"
	GossipNodeDead   GossipEventType = "node_dead"
	GossipServiceAdd GossipEventType = "service_add"
	GossipServiceDel GossipEventType = "service_del"
)

// GossipStats tracks gossip statistics.
type GossipStats struct {
	MessagesSent     atomic.Int64
	MessagesReceived atomic.Int64
	PeerCount        atomic.Int64
	ServiceCount     atomic.Int64
	SuspectEvents    atomic.Int64
	DeadEvents       atomic.Int64
}

// NewGossipDiscovery creates a new gossip-based discovery service.
func NewGossipDiscovery(config *GossipConfig, localNodeID, clusterName, address string) *GossipDiscovery {
	if config == nil {
		config = DefaultGossipConfig()
	}
	return &GossipDiscovery{
		config: config,
		localNode: &GossipNode{
			ID:          localNodeID,
			ClusterName: clusterName,
			Address:     address,
			Port:        config.BindPort,
			State:       NodeAlive,
			Incarnation: 1,
			LastSeen:    time.Now(),
		},
		stats: &GossipStats{},
	}
}

// Start begins the gossip protocol.
func (gd *GossipDiscovery) Start(ctx context.Context) error {
	go gd.gossipLoop(ctx)
	go gd.failureDetectorLoop(ctx)
	return nil
}

// Join joins the gossip network by contacting seed peers.
func (gd *GossipDiscovery) Join(seedAddresses []string) error {
	for _, addr := range seedAddresses {
		nBig, _ := rand.Int(rand.Reader, big.NewInt(1<<32))
		nodeID := fmt.Sprintf("node-%d", nBig.Int64())
		node := &GossipNode{
			ID:       nodeID,
			Address:  addr,
			State:    NodeAlive,
			LastSeen: time.Now(),
		}
		gd.peers.Store(nodeID, node)
		gd.stats.PeerCount.Add(1)

		gd.emitEvent(GossipEvent{
			Type:      GossipNodeJoined,
			NodeID:    nodeID,
			Timestamp: time.Now(),
		})
	}
	return nil
}

// AnnounceService announces a service to the gossip network.
func (gd *GossipDiscovery) AnnounceService(name, namespace string, endpoints []GossipEndpoint) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	entry := &GossipServiceEntry{
		Name:        name,
		Namespace:   namespace,
		ClusterName: gd.localNode.ClusterName,
		Endpoints:   endpoints,
		Version:     uint64(time.Now().UnixNano()),
		UpdatedAt:   time.Now(),
	}
	gd.services.Store(key, entry)
	gd.stats.ServiceCount.Add(1)

	gd.emitEvent(GossipEvent{
		Type:      GossipServiceAdd,
		NodeID:    gd.localNode.ID,
		Service:   key,
		Timestamp: time.Now(),
	})
}

// WithdrawService removes a service from gossip.
func (gd *GossipDiscovery) WithdrawService(name, namespace string) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	if _, loaded := gd.services.LoadAndDelete(key); loaded {
		gd.stats.ServiceCount.Add(-1)
		gd.emitEvent(GossipEvent{
			Type:      GossipServiceDel,
			NodeID:    gd.localNode.ID,
			Service:   key,
			Timestamp: time.Now(),
		})
	}
}

// GetServices returns all known services.
func (gd *GossipDiscovery) GetServices() []*GossipServiceEntry {
	var services []*GossipServiceEntry
	gd.services.Range(func(_, value any) bool {
		services = append(services, value.(*GossipServiceEntry))
		return true
	})
	return services
}

// GetPeers returns all known peers.
func (gd *GossipDiscovery) GetPeers() []*GossipNode {
	var peers []*GossipNode
	gd.peers.Range(func(_, value any) bool {
		peers = append(peers, value.(*GossipNode))
		return true
	})
	return peers
}

// OnEvent registers a callback for gossip events.
func (gd *GossipDiscovery) OnEvent(cb func(GossipEvent)) {
	gd.mu.Lock()
	defer gd.mu.Unlock()
	gd.callbacks = append(gd.callbacks, cb)
}

// GetStats returns gossip statistics.
func (gd *GossipDiscovery) GetStats() map[string]int64 {
	return map[string]int64{
		"messages_sent":     gd.stats.MessagesSent.Load(),
		"messages_received": gd.stats.MessagesReceived.Load(),
		"peer_count":        gd.stats.PeerCount.Load(),
		"service_count":     gd.stats.ServiceCount.Load(),
		"suspect_events":    gd.stats.SuspectEvents.Load(),
		"dead_events":       gd.stats.DeadEvents.Load(),
	}
}

func (gd *GossipDiscovery) gossipLoop(ctx context.Context) {
	ticker := time.NewTicker(gd.config.GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			gd.doGossipRound()
		}
	}
}

func (gd *GossipDiscovery) doGossipRound() {
	// Select random peers and exchange state
	gd.stats.MessagesSent.Add(int64(gd.config.FanoutSize))
}

func (gd *GossipDiscovery) failureDetectorLoop(ctx context.Context) {
	ticker := time.NewTicker(gd.config.GossipInterval * 2)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			gd.detectFailures()
		}
	}
}

func (gd *GossipDiscovery) detectFailures() {
	now := time.Now()
	gd.peers.Range(func(key, value any) bool {
		node := value.(*GossipNode)
		age := now.Sub(node.LastSeen)

		switch {
		case age > gd.config.DeadTimeout && node.State != NodeDead:
			node.State = NodeDead
			gd.stats.DeadEvents.Add(1)
			gd.emitEvent(GossipEvent{
				Type:      GossipNodeDead,
				NodeID:    node.ID,
				Timestamp: now,
			})
		case age > gd.config.SuspectTimeout && node.State == NodeAlive:
			node.State = NodeSuspect
			gd.stats.SuspectEvents.Add(1)
		}
		return true
	})
}

func (gd *GossipDiscovery) emitEvent(event GossipEvent) {
	gd.mu.RLock()
	cbs := make([]func(GossipEvent), len(gd.callbacks))
	copy(cbs, gd.callbacks)
	gd.mu.RUnlock()

	for _, cb := range cbs {
		cb(event)
	}
}

// EncryptedTunnel provides encrypted cross-cluster communication with key rotation.
type EncryptedTunnel struct {
	config      *EncryptedTunnelConfig
	activeKeys  sync.Map     // keyID -> *TunnelKey
	currentKey  atomic.Value // *TunnelKey
	connections sync.Map     // tunnelID -> *TunnelConnection
	stats       *EncryptedTunnelStats
}

// TunnelConfig configures encrypted tunnels.
type EncryptedTunnelConfig struct {
	// Protocol is the tunnel protocol ("wireguard", "mtls").
	Protocol string
	// KeyRotationInterval controls how often keys are rotated.
	KeyRotationInterval time.Duration
	// MaxIdleTimeout for idle tunnel connections.
	MaxIdleTimeout time.Duration
	// MTU is the tunnel maximum transmission unit.
	MTU int
}

// DefaultEncryptedTunnelConfig returns default tunnel config.
func DefaultEncryptedTunnelConfig() *EncryptedTunnelConfig {
	return &EncryptedTunnelConfig{
		Protocol:            "mtls",
		KeyRotationInterval: 24 * time.Hour,
		MaxIdleTimeout:      5 * time.Minute,
		MTU:                 1400,
	}
}

// TunnelKey represents an encryption key for tunnel communication.
type TunnelKey struct {
	ID        string    `json:"id"`
	KeyData   []byte    `json:"-"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
	Active    bool      `json:"active"`
}

// TunnelConnection represents an active tunnel connection.
type TunnelConnection struct {
	ID            string    `json:"id"`
	LocalAddr     string    `json:"local_addr"`
	RemoteAddr    string    `json:"remote_addr"`
	RemoteCluster string    `json:"remote_cluster"`
	KeyID         string    `json:"key_id"`
	Established   time.Time `json:"established"`
	LastActive    time.Time `json:"last_active"`
	BytesSent     atomic.Int64
	BytesRecv     atomic.Int64
}

// TunnelStats tracks tunnel statistics.
type EncryptedTunnelStats struct {
	ActiveTunnels atomic.Int64
	TotalTunnels  atomic.Int64
	KeyRotations  atomic.Int64
	BytesSent     atomic.Int64
	BytesReceived atomic.Int64
}

// NewEncryptedTunnel creates a new encrypted tunnel manager.
func NewEncryptedTunnel(config *EncryptedTunnelConfig) *EncryptedTunnel {
	if config == nil {
		config = DefaultEncryptedTunnelConfig()
	}
	return &EncryptedTunnel{
		config: config,
		stats:  &EncryptedTunnelStats{},
	}
}

// RotateKey generates and activates a new encryption key.
func (et *EncryptedTunnel) RotateKey() (*TunnelKey, error) {
	keyData := make([]byte, 32)
	if _, err := rand.Read(keyData); err != nil {
		return nil, fmt.Errorf("generating key: %w", err)
	}

	h := sha256.Sum256(keyData)
	keyID := hex.EncodeToString(h[:8])

	key := &TunnelKey{
		ID:        keyID,
		KeyData:   keyData,
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(et.config.KeyRotationInterval * 2),
		Active:    true,
	}

	et.activeKeys.Store(keyID, key)
	et.currentKey.Store(key)
	et.stats.KeyRotations.Add(1)

	return key, nil
}

// EstablishTunnel creates a new tunnel connection to a remote cluster.
func (et *EncryptedTunnel) EstablishTunnel(localAddr, remoteAddr, remoteCluster string) (*TunnelConnection, error) {
	currentKeyVal := et.currentKey.Load()
	if currentKeyVal == nil {
		return nil, fmt.Errorf("no active encryption key")
	}
	currentKey := currentKeyVal.(*TunnelKey)

	conn := &TunnelConnection{
		ID:            fmt.Sprintf("tunnel-%s-%s", localAddr, remoteAddr),
		LocalAddr:     localAddr,
		RemoteAddr:    remoteAddr,
		RemoteCluster: remoteCluster,
		KeyID:         currentKey.ID,
		Established:   time.Now(),
		LastActive:    time.Now(),
	}

	et.connections.Store(conn.ID, conn)
	et.stats.ActiveTunnels.Add(1)
	et.stats.TotalTunnels.Add(1)

	return conn, nil
}

// CloseTunnel closes a tunnel connection.
func (et *EncryptedTunnel) CloseTunnel(tunnelID string) {
	if _, loaded := et.connections.LoadAndDelete(tunnelID); loaded {
		et.stats.ActiveTunnels.Add(-1)
	}
}

// GetStats returns tunnel statistics.
func (et *EncryptedTunnel) GetStats() map[string]int64 {
	return map[string]int64{
		"active_tunnels": et.stats.ActiveTunnels.Load(),
		"total_tunnels":  et.stats.TotalTunnels.Load(),
		"key_rotations":  et.stats.KeyRotations.Load(),
		"bytes_sent":     et.stats.BytesSent.Load(),
		"bytes_received": et.stats.BytesReceived.Load(),
	}
}

// CrossClusterObserver provides unified observability across clusters.
type CrossClusterObserver struct {
	traces   sync.Map // traceID -> *DistributedTrace
	topology sync.Map // clusterPair -> *TopologyEdge
	stats    *ObserverStats
}

// CrossClusterTrace represents a trace spanning multiple clusters.
type DistributedTrace struct {
	TraceID   string            `json:"trace_id"`
	Spans     []DistributedSpan `json:"spans"`
	Clusters  []string          `json:"clusters"`
	StartTime time.Time         `json:"start_time"`
	Duration  time.Duration     `json:"duration"`
	mu        sync.Mutex
}

// DistributedSpan represents a span in a cross-cluster trace.
type DistributedSpan struct {
	SpanID      string        `json:"span_id"`
	ParentID    string        `json:"parent_id,omitempty"`
	ClusterName string        `json:"cluster_name"`
	ServiceName string        `json:"service_name"`
	Operation   string        `json:"operation"`
	StartTime   time.Time     `json:"start_time"`
	Duration    time.Duration `json:"duration"`
	IsError     bool          `json:"is_error"`
}

// TopologyEdge represents a communication link between clusters.
type TopologyEdge struct {
	SourceCluster string `json:"source_cluster"`
	DestCluster   string `json:"dest_cluster"`
	RequestCount  atomic.Int64
	ErrorCount    atomic.Int64
	AvgLatencyNs  atomic.Int64
	LastSeen      time.Time `json:"last_seen"`
}

// ObserverStats tracks observer statistics.
type ObserverStats struct {
	TracesRecorded     atomic.Int64
	SpansRecorded      atomic.Int64
	TopologyEdgesFound atomic.Int64
}

// NewCrossClusterObserver creates a new cross-cluster observer.
func NewCrossClusterObserver() *CrossClusterObserver {
	return &CrossClusterObserver{
		stats: &ObserverStats{},
	}
}

// RecordSpan records a span from a cross-cluster trace.
func (cco *CrossClusterObserver) RecordSpan(traceID string, span DistributedSpan) {
	cco.stats.SpansRecorded.Add(1)

	v, _ := cco.traces.LoadOrStore(traceID, &DistributedTrace{
		TraceID:   traceID,
		Spans:     make([]DistributedSpan, 0),
		Clusters:  make([]string, 0),
		StartTime: span.StartTime,
	})
	trace := v.(*DistributedTrace)

	trace.mu.Lock()
	trace.Spans = append(trace.Spans, span)

	// Track unique clusters
	found := false
	for _, c := range trace.Clusters {
		if c == span.ClusterName {
			found = true
			break
		}
	}
	if !found {
		trace.Clusters = append(trace.Clusters, span.ClusterName)
	}
	trace.mu.Unlock()
}

// RecordCrossClusterCall records a call between clusters for topology.
func (cco *CrossClusterObserver) RecordCrossClusterCall(srcCluster, dstCluster string, latencyNs int64, isError bool) {
	key := srcCluster + "->" + dstCluster
	v, _ := cco.topology.LoadOrStore(key, &TopologyEdge{
		SourceCluster: srcCluster,
		DestCluster:   dstCluster,
		LastSeen:      time.Now(),
	})
	edge := v.(*TopologyEdge)
	edge.RequestCount.Add(1)
	edge.AvgLatencyNs.Store(latencyNs) // Simplified; real impl would compute running avg
	if isError {
		edge.ErrorCount.Add(1)
	}
	edge.LastSeen = time.Now()
	cco.stats.TopologyEdgesFound.Store(int64(cco.topologyEdgeCount()))
}

// GetTrace returns a cross-cluster trace by ID.
func (cco *CrossClusterObserver) GetTrace(traceID string) (*DistributedTrace, bool) {
	v, ok := cco.traces.Load(traceID)
	if !ok {
		return nil, false
	}
	return v.(*DistributedTrace), true
}

// GetTopology returns the full cluster topology.
func (cco *CrossClusterObserver) GetTopology() []*TopologyEdge {
	var edges []*TopologyEdge
	cco.topology.Range(func(_, value any) bool {
		edges = append(edges, value.(*TopologyEdge))
		return true
	})
	return edges
}

// GetTopologyJSON returns topology as JSON for visualization.
func (cco *CrossClusterObserver) GetTopologyJSON() ([]byte, error) {
	type nodeJSON struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	type edgeJSON struct {
		Source    string  `json:"source"`
		Target    string  `json:"target"`
		Requests  int64   `json:"requests"`
		Errors    int64   `json:"errors"`
		LatencyMs float64 `json:"latency_ms"`
	}

	nodes := make(map[string]bool)
	var edgesOut []edgeJSON

	cco.topology.Range(func(_, value any) bool {
		edge := value.(*TopologyEdge)
		nodes[edge.SourceCluster] = true
		nodes[edge.DestCluster] = true
		edgesOut = append(edgesOut, edgeJSON{
			Source:    edge.SourceCluster,
			Target:    edge.DestCluster,
			Requests:  edge.RequestCount.Load(),
			Errors:    edge.ErrorCount.Load(),
			LatencyMs: float64(edge.AvgLatencyNs.Load()) / 1e6,
		})
		return true
	})

	var nodesOut []nodeJSON
	for name := range nodes {
		nodesOut = append(nodesOut, nodeJSON{ID: name, Name: name})
	}

	result := struct {
		Nodes []nodeJSON `json:"nodes"`
		Edges []edgeJSON `json:"edges"`
	}{
		Nodes: nodesOut,
		Edges: edgesOut,
	}

	return json.Marshal(result)
}

// GetStats returns observer statistics.
func (cco *CrossClusterObserver) GetStats() map[string]int64 {
	return map[string]int64{
		"traces_recorded": cco.stats.TracesRecorded.Load(),
		"spans_recorded":  cco.stats.SpansRecorded.Load(),
		"topology_edges":  cco.stats.TopologyEdgesFound.Load(),
	}
}

func (cco *CrossClusterObserver) topologyEdgeCount() int {
	count := 0
	cco.topology.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}
