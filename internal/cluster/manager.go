// Package cluster implements upstream cluster management.
package cluster

import (
	"context"
	"crypto/tls"
	"fmt"
	"hash/fnv"
	"math/rand"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Manager manages upstream clusters.
type Manager struct {
	clusters map[string]*Cluster
	mu       sync.RWMutex
}

// NewManager creates a new cluster manager.
func NewManager() *Manager {
	return &Manager{
		clusters: make(map[string]*Cluster),
	}
}

// AddCluster adds a new cluster.
func (m *Manager) AddCluster(cfg types.ClusterConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.clusters[cfg.Name]; exists {
		return fmt.Errorf("cluster already exists: %s", cfg.Name)
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		return err
	}

	m.clusters[cfg.Name] = cluster
	return nil
}

// UpdateCluster updates an existing cluster.
func (m *Manager) UpdateCluster(cfg types.ClusterConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	old, exists := m.clusters[cfg.Name]
	if exists {
		old.Close()
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		return err
	}

	m.clusters[cfg.Name] = cluster
	return nil
}

// RemoveCluster removes a cluster.
func (m *Manager) RemoveCluster(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cluster, exists := m.clusters[name]
	if !exists {
		return fmt.Errorf("cluster not found: %s", name)
	}

	cluster.Close()
	delete(m.clusters, name)
	return nil
}

// GetCluster returns a cluster by name.
func (m *Manager) GetCluster(name string) *Cluster {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.clusters[name]
}

// ListClusters returns a list of all cluster names.
func (m *Manager) ListClusters() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.clusters))
	for name := range m.clusters {
		names = append(names, name)
	}
	return names
}

// GetEndpoint selects an endpoint from a cluster.
func (m *Manager) GetEndpoint(clusterName string) (*Endpoint, error) {
	cluster := m.GetCluster(clusterName)
	if cluster == nil {
		return nil, fmt.Errorf("cluster not found: %s", clusterName)
	}

	return cluster.SelectEndpoint()
}

// Close closes all clusters.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, cluster := range m.clusters {
		cluster.Close()
	}

	m.clusters = make(map[string]*Cluster)
	return nil
}

// Cluster represents an upstream service cluster.
type Cluster struct {
	config       types.ClusterConfig
	endpoints    []*Endpoint
	loadBalancer LoadBalancer
	connPool     *ConnectionPool
	mu           sync.RWMutex
}

// NewCluster creates a new cluster.
func NewCluster(cfg types.ClusterConfig) (*Cluster, error) {
	c := &Cluster{
		config:   cfg,
		connPool: NewConnectionPool(cfg.MaxConnections, cfg.IdleTimeout),
	}

	// Create load balancer
	switch cfg.LoadBalancer {
	case types.LoadBalancerRoundRobin:
		c.loadBalancer = NewRoundRobinLB()
	case types.LoadBalancerLeastRequest:
		c.loadBalancer = NewLeastRequestLB()
	case types.LoadBalancerRandom:
		c.loadBalancer = NewRandomLB()
	case types.LoadBalancerRingHash:
		c.loadBalancer = NewRingHashLB(100) // 100 virtual nodes per endpoint
	default:
		c.loadBalancer = NewRoundRobinLB()
	}

	// Initialize endpoints
	c.endpoints = make([]*Endpoint, 0, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		endpoint := &Endpoint{
			Address:   ep.Address,
			Port:      ep.Port,
			Weight:    ep.Weight,
			Metadata:  ep.Metadata,
			healthy:   1, // Start as healthy
			addrCache: fmt.Sprintf("%s:%d", ep.Address, ep.Port),
		}
		c.endpoints = append(c.endpoints, endpoint)
	}

	return c, nil
}

// SelectEndpoint selects a healthy endpoint using the load balancer.
func (c *Cluster) SelectEndpoint() (*Endpoint, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	healthy := c.getHealthyEndpoints()
	if len(healthy) == 0 {
		return nil, fmt.Errorf("no healthy endpoints")
	}

	return c.loadBalancer.Select(healthy), nil
}

// getHealthyEndpoints returns all healthy endpoints.
func (c *Cluster) getHealthyEndpoints() []*Endpoint {
	healthy := make([]*Endpoint, 0, len(c.endpoints))
	for _, ep := range c.endpoints {
		if ep.IsHealthy() {
			healthy = append(healthy, ep)
		}
	}
	return healthy
}

// UpdateEndpoints updates the endpoint list.
func (c *Cluster) UpdateEndpoints(endpoints []types.EndpointConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Build map of existing endpoints
	existing := make(map[string]*Endpoint)
	for _, ep := range c.endpoints {
		key := fmt.Sprintf("%s:%d", ep.Address, ep.Port)
		existing[key] = ep
	}

	// Create new endpoint list
	newEndpoints := make([]*Endpoint, 0, len(endpoints))
	for _, cfg := range endpoints {
		key := fmt.Sprintf("%s:%d", cfg.Address, cfg.Port)

		if ep, ok := existing[key]; ok {
			// Preserve health status
			ep.Weight = cfg.Weight
			ep.Metadata = cfg.Metadata
			newEndpoints = append(newEndpoints, ep)
		} else {
			// New endpoint
			newEndpoints = append(newEndpoints, &Endpoint{
				Address:   cfg.Address,
				Port:      cfg.Port,
				Weight:    cfg.Weight,
				Metadata:  cfg.Metadata,
				healthy:   1,
				addrCache: key, // Reuse already-formatted key
			})
		}
	}

	c.endpoints = newEndpoints
}

// GetConnection gets a connection to an endpoint.
func (c *Cluster) GetConnection(ctx context.Context, ep *Endpoint) (net.Conn, error) {
	return c.connPool.Get(ctx, ep.Address, ep.Port)
}

// ReturnConnection returns a connection to the pool.
func (c *Cluster) ReturnConnection(conn net.Conn, ep *Endpoint) {
	c.connPool.Put(conn, ep.Address, ep.Port)
}

// Close closes the cluster.
func (c *Cluster) Close() {
	c.connPool.Close()
}

// Config returns the cluster configuration.
func (c *Cluster) Config() types.ClusterConfig {
	return c.config
}

// GetEndpoints returns all endpoints in the cluster.
func (c *Cluster) GetEndpoints() []*Endpoint {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make([]*Endpoint, len(c.endpoints))
	copy(result, c.endpoints)
	return result
}

// Endpoint represents a single upstream endpoint.
type Endpoint struct {
	Address        string
	Port           uint16
	Weight         uint32
	Metadata       map[string]string
	healthy        int32  // atomic: 1=healthy, 0=unhealthy
	activeRequests int64  // atomic: current active requests
	totalRequests  uint64
	totalFailures  uint64
	addrCache      string // cached address string to avoid fmt.Sprintf on hot path
}

// IsHealthy returns whether the endpoint is healthy.
func (e *Endpoint) IsHealthy() bool {
	return atomic.LoadInt32(&e.healthy) == 1
}

// SetHealthy sets the endpoint health status.
func (e *Endpoint) SetHealthy(healthy bool) {
	if healthy {
		atomic.StoreInt32(&e.healthy, 1)
	} else {
		atomic.StoreInt32(&e.healthy, 0)
	}
}

// ActiveRequests returns the number of active requests.
func (e *Endpoint) ActiveRequests() int64 {
	return atomic.LoadInt64(&e.activeRequests)
}

// IncrementActive increments the active request count.
func (e *Endpoint) IncrementActive() {
	atomic.AddInt64(&e.activeRequests, 1)
	atomic.AddUint64(&e.totalRequests, 1)
}

// DecrementActive decrements the active request count.
func (e *Endpoint) DecrementActive() {
	atomic.AddInt64(&e.activeRequests, -1)
}

// RecordFailure records a failure.
func (e *Endpoint) RecordFailure() {
	atomic.AddUint64(&e.totalFailures, 1)
}

// Addr returns the endpoint address.
// Uses cached value to avoid allocation on hot path.
func (e *Endpoint) Addr() string {
	if e.addrCache != "" {
		return e.addrCache
	}
	return fmt.Sprintf("%s:%d", e.Address, e.Port)
}

// LoadBalancer selects an endpoint from a list.
type LoadBalancer interface {
	Select(endpoints []*Endpoint) *Endpoint
}

// RoundRobinLB implements round-robin load balancing.
type RoundRobinLB struct {
	counter uint64
}

// NewRoundRobinLB creates a new round-robin load balancer.
func NewRoundRobinLB() *RoundRobinLB {
	return &RoundRobinLB{}
}

// Select selects the next endpoint.
func (lb *RoundRobinLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	n := atomic.AddUint64(&lb.counter, 1)
	return endpoints[n%uint64(len(endpoints))]
}

// LeastRequestLB implements least-request load balancing.
type LeastRequestLB struct{}

// NewLeastRequestLB creates a new least-request load balancer.
func NewLeastRequestLB() *LeastRequestLB {
	return &LeastRequestLB{}
}

// Select selects the endpoint with fewest active requests.
func (lb *LeastRequestLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	var selected *Endpoint
	minRequests := int64(1<<63 - 1)

	for _, ep := range endpoints {
		active := ep.ActiveRequests()
		if active < minRequests {
			minRequests = active
			selected = ep
		}
	}

	return selected
}

// RandomLB implements random load balancing.
// Uses the global rand.Intn which is safe for concurrent use since Go 1.20.
type RandomLB struct{}

// NewRandomLB creates a new random load balancer.
func NewRandomLB() *RandomLB {
	return &RandomLB{}
}

// Select selects a random endpoint.
// Lock-free implementation using Go 1.20+ concurrent-safe global rand.
func (lb *RandomLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}
	return endpoints[rand.Intn(len(endpoints))]
}

// WeightedRoundRobinLB implements weighted round-robin.
type WeightedRoundRobinLB struct {
	mu      sync.Mutex
	weights []uint32
	cw      int32 // current weight
	index   int
	gcd     uint32
	max     uint32
}

// NewWeightedRoundRobinLB creates a new weighted round-robin load balancer.
func NewWeightedRoundRobinLB() *WeightedRoundRobinLB {
	return &WeightedRoundRobinLB{}
}

// Select selects an endpoint based on weights.
func (lb *WeightedRoundRobinLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	lb.mu.Lock()
	defer lb.mu.Unlock()

	// Recalculate if endpoints changed
	if len(lb.weights) != len(endpoints) {
		lb.recalculate(endpoints)
	}

	for {
		lb.index = (lb.index + 1) % len(endpoints)
		if lb.index == 0 {
			lb.cw = lb.cw - int32(lb.gcd)
			if lb.cw <= 0 {
				lb.cw = int32(lb.max)
			}
		}

		if endpoints[lb.index].Weight >= uint32(lb.cw) {
			return endpoints[lb.index]
		}
	}
}

func (lb *WeightedRoundRobinLB) recalculate(endpoints []*Endpoint) {
	lb.weights = make([]uint32, len(endpoints))
	lb.gcd = endpoints[0].Weight
	lb.max = endpoints[0].Weight

	for i, ep := range endpoints {
		lb.weights[i] = ep.Weight
		lb.gcd = gcd(lb.gcd, ep.Weight)
		if ep.Weight > lb.max {
			lb.max = ep.Weight
		}
	}
}

func gcd(a, b uint32) uint32 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// RingHashLB implements consistent hashing load balancing.
// Provides session affinity and minimal disruption when endpoints change.
type RingHashLB struct {
	mu           sync.RWMutex
	ring         []ringEntry
	virtualNodes int
	counter      uint64 // Atomic counter for key generation
	endpointCnt  int    // Track endpoint count to detect changes
}

type ringEntry struct {
	hash     uint64
	endpoint *Endpoint
}

// NewRingHashLB creates a new ring hash load balancer.
func NewRingHashLB(virtualNodes int) *RingHashLB {
	if virtualNodes <= 0 {
		virtualNodes = 100 // Default virtual nodes per endpoint
	}
	return &RingHashLB{
		virtualNodes: virtualNodes,
	}
}

// Select selects an endpoint using consistent hashing.
// The hash key is extracted from the endpoint list for now.
// TODO: Add request-based key extraction for session affinity.
func (lb *RingHashLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	// First try read lock to check if rebuild is needed
	lb.mu.RLock()
	needsRebuild := lb.endpointCnt != len(endpoints)
	lb.mu.RUnlock()

	if needsRebuild {
		lb.mu.Lock()
		// Double-check after acquiring write lock
		if lb.endpointCnt != len(endpoints) {
			lb.buildRing(endpoints)
			lb.endpointCnt = len(endpoints)
		}
		lb.mu.Unlock()
	}

	// Use atomic counter combined with a spreading technique for better distribution
	// In a real implementation, this would use request attributes (e.g., client IP, session ID)
	counter := atomic.AddUint64(&lb.counter, 1)

	// Generate key hash by combining counter with a spread factor
	// This ensures sequential counters spread across the hash space
	key := lb.hashCounter(counter)

	// Read lock for search
	lb.mu.RLock()
	if len(lb.ring) == 0 {
		lb.mu.RUnlock()
		return endpoints[0]
	}

	// Binary search for the first entry with hash >= key
	idx := lb.search(key)
	result := lb.ring[idx].endpoint
	lb.mu.RUnlock()

	return result
}

// buildRing builds the hash ring with virtual nodes.
// Uses Ketama-style hashing with multiple hash points per virtual node for better distribution.
func (lb *RingHashLB) buildRing(endpoints []*Endpoint) {
	// Use 4 hash points per virtual node for better distribution
	pointsPerVirtualNode := 4
	lb.ring = make([]ringEntry, 0, len(endpoints)*lb.virtualNodes*pointsPerVirtualNode)

	// Pre-allocate strings.Builder with estimated capacity
	var sb strings.Builder
	sb.Grow(64) // Typical address + separators + numbers

	for _, ep := range endpoints {
		addr := ep.Addr() // Use cached address
		for i := 0; i < lb.virtualNodes; i++ {
			// Generate multiple hash points per virtual node using different seeds
			for j := 0; j < pointsPerVirtualNode; j++ {
				// Use strings.Builder instead of fmt.Sprintf for efficiency
				sb.Reset()
				sb.WriteString(addr)
				sb.WriteByte('#')
				sb.WriteString(strconv.Itoa(i))
				sb.WriteByte('#')
				sb.WriteString(strconv.Itoa(j))

				hash := lb.hash(sb.String())
				lb.ring = append(lb.ring, ringEntry{
					hash:     hash,
					endpoint: ep,
				})
			}
		}
	}

	// Sort by hash using standard library
	sort.Slice(lb.ring, func(i, j int) bool {
		return lb.ring[i].hash < lb.ring[j].hash
	})
}

// search finds the first entry with hash >= key using binary search.
func (lb *RingHashLB) search(key uint64) int {
	n := len(lb.ring)
	// Use sort.Search for standard lower_bound behavior
	idx := sort.Search(n, func(i int) bool {
		return lb.ring[i].hash >= key
	})

	// Wrap around to first entry if key is larger than all hashes
	if idx >= n {
		return 0
	}
	return idx
}

// hash computes a 64-bit hash using the standard library FNV-1a.
func (lb *RingHashLB) hash(key string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return h.Sum64()
}

// hashCounter generates a well-distributed hash from a counter value.
// Uses bit mixing to spread sequential values across the hash space.
func (lb *RingHashLB) hashCounter(counter uint64) uint64 {
	// Use a technique similar to splitmix64 for good distribution
	x := counter
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x = x ^ (x >> 31)
	return x
}

// hashBytes computes a 64-bit hash from raw bytes.
func (lb *RingHashLB) hashBytes(data []byte) uint64 {
	h := fnv.New64a()
	h.Write(data)
	return h.Sum64()
}

// ConnectionPool manages connections to upstreams.
type ConnectionPool struct {
	maxConns    uint32
	idleTimeout time.Duration
	pools       sync.Map // addr -> *connList
}

type connList struct {
	mu    sync.Mutex
	conns []poolConn
}

type poolConn struct {
	conn     net.Conn
	lastUsed time.Time
}

// NewConnectionPool creates a new connection pool.
func NewConnectionPool(maxConns uint32, idleTimeout time.Duration) *ConnectionPool {
	if maxConns == 0 {
		maxConns = 100
	}
	if idleTimeout == 0 {
		idleTimeout = 90 * time.Second
	}

	return &ConnectionPool{
		maxConns:    maxConns,
		idleTimeout: idleTimeout,
	}
}

// Get gets a connection from the pool or creates a new one.
func (p *ConnectionPool) Get(ctx context.Context, addr string, port uint16) (net.Conn, error) {
	key := fmt.Sprintf("%s:%d", addr, port)

	// Try to get from pool
	if v, ok := p.pools.Load(key); ok {
		cl := v.(*connList)
		cl.mu.Lock()
		for len(cl.conns) > 0 {
			pc := cl.conns[len(cl.conns)-1]
			cl.conns = cl.conns[:len(cl.conns)-1]

			// Check if connection is still valid
			if time.Since(pc.lastUsed) < p.idleTimeout {
				cl.mu.Unlock()
				return pc.conn, nil
			}

			// Connection expired, close it
			pc.conn.Close()
		}
		cl.mu.Unlock()
	}

	// Create new connection
	d := &net.Dialer{Timeout: 5 * time.Second}
	return d.DialContext(ctx, "tcp", key)
}

// Put returns a connection to the pool.
func (p *ConnectionPool) Put(conn net.Conn, addr string, port uint16) {
	key := fmt.Sprintf("%s:%d", addr, port)

	v, _ := p.pools.LoadOrStore(key, &connList{})
	cl := v.(*connList)

	cl.mu.Lock()
	defer cl.mu.Unlock()

	if uint32(len(cl.conns)) >= p.maxConns {
		conn.Close()
		return
	}

	cl.conns = append(cl.conns, poolConn{conn: conn, lastUsed: time.Now()})
}

// Close closes all pooled connections.
func (p *ConnectionPool) Close() {
	p.pools.Range(func(key, value any) bool {
		cl := value.(*connList)
		cl.mu.Lock()
		for _, pc := range cl.conns {
			pc.conn.Close()
		}
		cl.conns = nil
		cl.mu.Unlock()
		return true
	})
}

// HTTPClientPool manages HTTP clients for upstream connections.
type HTTPClientPool struct {
	clients sync.Map // clusterName -> *http.Client
}

// NewHTTPClientPool creates a new HTTP client pool.
func NewHTTPClientPool() *HTTPClientPool {
	return &HTTPClientPool{}
}

// GetClient gets or creates an HTTP client for a cluster.
func (p *HTTPClientPool) GetClient(cluster *Cluster) *http.Client {
	if v, ok := p.clients.Load(cluster.config.Name); ok {
		return v.(*http.Client)
	}

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   cluster.config.ConnectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        int(cluster.config.MaxConnections),
		MaxIdleConnsPerHost: int(cluster.config.MaxConnections),
		IdleConnTimeout:     cluster.config.IdleTimeout,
		TLSClientConfig:     &tls.Config{},
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}

	actual, _ := p.clients.LoadOrStore(cluster.config.Name, client)
	return actual.(*http.Client)
}
