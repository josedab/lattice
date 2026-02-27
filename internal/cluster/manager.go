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
	if cfg.Name == "" {
		return fmt.Errorf("cluster name must not be empty")
	}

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
	if cfg.Name == "" {
		return fmt.Errorf("cluster name must not be empty")
	}

	// Create new cluster before acquiring the lock to minimize lock duration
	// and ensure the old cluster isn't closed if creation fails.
	newCluster, err := NewCluster(cfg)
	if err != nil {
		return err
	}

	m.mu.Lock()
	old, exists := m.clusters[cfg.Name]
	m.clusters[cfg.Name] = newCluster
	m.mu.Unlock()

	if exists {
		old.Close()
	}

	return nil
}

// RemoveCluster removes a cluster, draining active connections first.
func (m *Manager) RemoveCluster(name string) error {
	m.mu.Lock()
	cl, exists := m.clusters[name]
	if !exists {
		m.mu.Unlock()
		return fmt.Errorf("cluster not found: %s", name)
	}
	delete(m.clusters, name)
	m.mu.Unlock()

	// Drain outside the lock to avoid blocking other operations
	cl.DrainAndClose(5 * time.Second)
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
	retryBudget  *RetryBudget
	mu           sync.RWMutex
}

// NewCluster creates a new cluster.
func NewCluster(cfg types.ClusterConfig) (*Cluster, error) {
	c := &Cluster{
		config:      cfg,
		connPool:    NewConnectionPool(cfg.MaxConnections, cfg.IdleTimeout),
		retryBudget: NewRetryBudget(nil),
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
	case types.LoadBalancerMaglev:
		c.loadBalancer = NewMaglevLB()
	case types.LoadBalancerWeightedRoundRobin:
		c.loadBalancer = NewWeightedRoundRobinLB()
	default:
		c.loadBalancer = NewRoundRobinLB()
	}

	// Wrap with zone-aware routing if local zone is configured
	if cfg.LocalZone != "" {
		c.loadBalancer = NewZoneAwareLB(c.loadBalancer, cfg.LocalZone)
	}

	// Initialize endpoints
	c.endpoints = make([]*Endpoint, 0, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		endpoint := &Endpoint{
			Address:   ep.Address,
			Port:      ep.Port,
			Weight:    ep.Weight,
			Zone:      ep.Zone,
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

// SelectEndpointWithKey selects a healthy endpoint using a hash key for session affinity.
// If the load balancer supports keyed selection (e.g., RingHashLB), the key will be used
// to consistently route requests to the same endpoint. Otherwise, falls back to Select.
func (c *Cluster) SelectEndpointWithKey(key string) (*Endpoint, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	healthy := c.getHealthyEndpoints()
	if len(healthy) == 0 {
		return nil, fmt.Errorf("no healthy endpoints")
	}

	// Use keyed selection if available
	if keyedLB, ok := c.loadBalancer.(KeyedLoadBalancer); ok && key != "" {
		return keyedLB.SelectWithKey(healthy, key), nil
	}

	return c.loadBalancer.Select(healthy), nil
}

// SupportsSessionAffinity returns true if the load balancer supports session affinity.
func (c *Cluster) SupportsSessionAffinity() bool {
	_, ok := c.loadBalancer.(KeyedLoadBalancer)
	return ok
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
			ep.Zone = cfg.Zone
			ep.Metadata = cfg.Metadata
			newEndpoints = append(newEndpoints, ep)
		} else {
			// New endpoint
			newEndpoints = append(newEndpoints, &Endpoint{
				Address:   cfg.Address,
				Port:      cfg.Port,
				Weight:    cfg.Weight,
				Zone:      cfg.Zone,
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

// Close closes the cluster immediately without draining.
func (c *Cluster) Close() {
	c.connPool.Close()
}

// DrainAndClose waits for active requests on all endpoints to reach zero
// (up to the given timeout), then closes the cluster. Returns the number
// of requests that were still active when the timeout expired.
func (c *Cluster) DrainAndClose(timeout time.Duration) int64 {
	deadline := time.After(timeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		var total int64
		c.mu.RLock()
		for _, ep := range c.endpoints {
			total += ep.ActiveRequests()
		}
		c.mu.RUnlock()

		if total == 0 {
			c.connPool.Close()
			return 0
		}

		select {
		case <-deadline:
			c.connPool.Close()
			return total
		case <-ticker.C:
			// check again
		}
	}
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

// RetryBudget returns the cluster's retry budget tracker.
func (c *Cluster) RetryBudget() *RetryBudget {
	return c.retryBudget
}

// Endpoint represents a single upstream endpoint.
type Endpoint struct {
	Address        string
	Port           uint16
	Weight         uint32
	Zone           string // locality zone for zone-aware routing
	Metadata       map[string]string
	healthy        int32 // atomic: 1=healthy, 0=unhealthy
	activeRequests int64 // atomic: current active requests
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

// KeyedLoadBalancer extends LoadBalancer with key-based selection for session affinity.
type KeyedLoadBalancer interface {
	LoadBalancer
	// SelectWithKey selects an endpoint using a hash key for consistent routing.
	// The same key will always route to the same endpoint (as long as it's healthy).
	SelectWithKey(endpoints []*Endpoint, key string) *Endpoint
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
// Without a key, uses an atomic counter for round-robin-like distribution.
// For session affinity, use SelectWithKey instead.
func (lb *RingHashLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	lb.ensureRingBuilt(endpoints)

	// Use atomic counter combined with a spreading technique for better distribution
	// For proper session affinity, use SelectWithKey with a request-derived key
	counter := atomic.AddUint64(&lb.counter, 1)

	// Generate key hash by combining counter with a spread factor
	// This ensures sequential counters spread across the hash space
	keyHash := lb.hashCounter(counter)

	return lb.selectByHash(endpoints, keyHash)
}

// SelectWithKey selects an endpoint using a hash key for session affinity.
// The same key will consistently route to the same endpoint.
func (lb *RingHashLB) SelectWithKey(endpoints []*Endpoint, key string) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	lb.ensureRingBuilt(endpoints)

	// Hash the key for consistent endpoint selection
	keyHash := lb.hash(key)

	return lb.selectByHash(endpoints, keyHash)
}

// ensureRingBuilt rebuilds the hash ring if the endpoint list has changed.
func (lb *RingHashLB) ensureRingBuilt(endpoints []*Endpoint) {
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
}

// selectByHash selects an endpoint from the ring using a pre-computed hash.
func (lb *RingHashLB) selectByHash(endpoints []*Endpoint, keyHash uint64) *Endpoint {
	// Read lock for search
	lb.mu.RLock()
	if len(lb.ring) == 0 {
		lb.mu.RUnlock()
		return endpoints[0]
	}

	// Binary search for the first entry with hash >= key
	idx := lb.search(keyHash)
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

// MaglevLB implements Maglev consistent hashing for minimal disruption on endpoint changes.
// Uses a permutation-based lookup table for O(1) selection with even distribution.
// Implements both LoadBalancer and KeyedLoadBalancer interfaces.
type MaglevLB struct {
	mu          sync.RWMutex
	table       []int  // lookup table: hash -> endpoint index
	tableSize   uint64 // prime number for table size
	endpointCnt int    // track endpoint count to detect changes
	counter     uint64 // atomic counter for keyless selection
}

const defaultMaglevTableSize = 65537 // prime number for good distribution

// NewMaglevLB creates a new Maglev load balancer.
func NewMaglevLB() *MaglevLB {
	return &MaglevLB{
		tableSize: defaultMaglevTableSize,
	}
}

// Select selects an endpoint using the Maglev lookup table.
func (lb *MaglevLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	lb.ensureTableBuilt(endpoints)

	counter := atomic.AddUint64(&lb.counter, 1)
	idx := counter % lb.tableSize

	lb.mu.RLock()
	if len(lb.table) == 0 {
		lb.mu.RUnlock()
		return endpoints[0]
	}
	epIdx := lb.table[idx]
	lb.mu.RUnlock()

	if epIdx >= 0 && epIdx < len(endpoints) {
		return endpoints[epIdx]
	}
	return endpoints[0]
}

// SelectWithKey selects an endpoint using a hash key for consistent routing.
func (lb *MaglevLB) SelectWithKey(endpoints []*Endpoint, key string) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	lb.ensureTableBuilt(endpoints)

	h := fnv.New64a()
	h.Write([]byte(key))
	idx := h.Sum64() % lb.tableSize

	lb.mu.RLock()
	if len(lb.table) == 0 {
		lb.mu.RUnlock()
		return endpoints[0]
	}
	epIdx := lb.table[idx]
	lb.mu.RUnlock()

	if epIdx >= 0 && epIdx < len(endpoints) {
		return endpoints[epIdx]
	}
	return endpoints[0]
}

// ensureTableBuilt rebuilds the lookup table if the endpoint list has changed.
func (lb *MaglevLB) ensureTableBuilt(endpoints []*Endpoint) {
	lb.mu.RLock()
	needsRebuild := lb.endpointCnt != len(endpoints)
	lb.mu.RUnlock()

	if needsRebuild {
		lb.mu.Lock()
		if lb.endpointCnt != len(endpoints) {
			lb.buildTable(endpoints)
			lb.endpointCnt = len(endpoints)
		}
		lb.mu.Unlock()
	}
}

// buildTable constructs the Maglev lookup table using the permutation algorithm.
// Reference: "Maglev: A Fast and Reliable Software Network Load Balancer" (Google, 2016)
func (lb *MaglevLB) buildTable(endpoints []*Endpoint) {
	n := len(endpoints)
	tableSize := lb.tableSize

	// Generate offset and skip for each endpoint
	type perm struct {
		offset uint64
		skip   uint64
	}
	perms := make([]perm, n)

	for i, ep := range endpoints {
		addr := ep.Addr()

		// Use two different hashes for offset and skip
		h1 := fnv.New64a()
		h1.Write([]byte(addr))
		h1.Write([]byte{0})
		offset := h1.Sum64() % tableSize

		h2 := fnv.New64()
		h2.Write([]byte(addr))
		h2.Write([]byte{1})
		skip := (h2.Sum64() % (tableSize - 1)) + 1

		perms[i] = perm{offset: offset, skip: skip}
	}

	// Build the lookup table using Maglev's permutation algorithm
	lb.table = make([]int, tableSize)
	for i := range lb.table {
		lb.table[i] = -1 // unassigned
	}

	next := make([]uint64, n) // next permutation index per endpoint
	filled := uint64(0)

	for filled < tableSize {
		for i := 0; i < n; i++ {
			// Find the next empty slot for this endpoint
			c := (perms[i].offset + next[i]*perms[i].skip) % tableSize
			for lb.table[c] != -1 {
				next[i]++
				c = (perms[i].offset + next[i]*perms[i].skip) % tableSize
			}
			lb.table[c] = i
			next[i]++
			filled++
			if filled >= tableSize {
				break
			}
		}
	}
}

// ZoneAwareLB wraps another load balancer with zone-aware routing.
// It prefers endpoints in the local zone, falling back to other zones when needed.
type ZoneAwareLB struct {
	inner     LoadBalancer
	localZone string
	// MinLocalEndpoints is the minimum number of healthy local endpoints
	// required to restrict traffic to the local zone. If fewer are available,
	// falls back to all endpoints.
	MinLocalEndpoints int
}

// NewZoneAwareLB creates a zone-aware load balancer wrapping another LB.
func NewZoneAwareLB(inner LoadBalancer, localZone string) *ZoneAwareLB {
	return &ZoneAwareLB{
		inner:             inner,
		localZone:         localZone,
		MinLocalEndpoints: 1,
	}
}

// Select selects an endpoint, preferring the local zone.
func (lb *ZoneAwareLB) Select(endpoints []*Endpoint) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	if lb.localZone == "" {
		return lb.inner.Select(endpoints)
	}

	local := lb.filterByZone(endpoints, lb.localZone)
	if len(local) >= lb.MinLocalEndpoints {
		return lb.inner.Select(local)
	}

	return lb.inner.Select(endpoints)
}

// SelectWithKey delegates to the inner LB if it supports keyed selection, with zone preference.
func (lb *ZoneAwareLB) SelectWithKey(endpoints []*Endpoint, key string) *Endpoint {
	if len(endpoints) == 0 {
		return nil
	}

	keyedInner, isKeyed := lb.inner.(KeyedLoadBalancer)
	if !isKeyed || lb.localZone == "" {
		if isKeyed {
			return keyedInner.SelectWithKey(endpoints, key)
		}
		return lb.inner.Select(endpoints)
	}

	local := lb.filterByZone(endpoints, lb.localZone)
	if len(local) >= lb.MinLocalEndpoints {
		return keyedInner.SelectWithKey(local, key)
	}

	return keyedInner.SelectWithKey(endpoints, key)
}

func (lb *ZoneAwareLB) filterByZone(endpoints []*Endpoint, zone string) []*Endpoint {
	filtered := make([]*Endpoint, 0, len(endpoints))
	for _, ep := range endpoints {
		if ep.Zone == zone {
			filtered = append(filtered, ep)
		}
	}
	return filtered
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

	var tlsConfig *tls.Config
	if cluster.config.TLS != nil {
		tlsConfig = &tls.Config{
			MinVersion: cluster.config.TLS.MinVersion,
			MaxVersion: cluster.config.TLS.MaxVersion,
		}
		// Load client certificate if provided
		if cluster.config.TLS.CertFile != "" && cluster.config.TLS.KeyFile != "" {
			cert, err := cluster.config.TLS.LoadCertificate()
			if err == nil {
				tlsConfig.Certificates = []tls.Certificate{*cert}
			}
		}
		// Load CA certificate for server verification if provided
		if cluster.config.TLS.CAFile != "" {
			// CA verification handled by server certificate validation
			tlsConfig.InsecureSkipVerify = false
		}
	}

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   cluster.config.ConnectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxConnsPerHost:     int(cluster.config.MaxConnections),
		MaxIdleConns:        int(cluster.config.MaxConnections),
		MaxIdleConnsPerHost: int(cluster.config.MaxConnections),
		IdleConnTimeout:     cluster.config.IdleTimeout,
		TLSClientConfig:     tlsConfig,
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}

	actual, _ := p.clients.LoadOrStore(cluster.config.Name, client)
	return actual.(*http.Client)
}

// RemoveClient removes and closes the HTTP client for a cluster.
func (p *HTTPClientPool) RemoveClient(clusterName string) {
	if v, ok := p.clients.LoadAndDelete(clusterName); ok {
		client := v.(*http.Client)
		if transport, ok := client.Transport.(*http.Transport); ok {
			transport.CloseIdleConnections()
		}
	}
}

// Close closes all HTTP clients and their idle connections.
func (p *HTTPClientPool) Close() {
	p.clients.Range(func(key, value any) bool {
		client := value.(*http.Client)
		if transport, ok := client.Transport.(*http.Transport); ok {
			transport.CloseIdleConnections()
		}
		p.clients.Delete(key)
		return true
	})
}

// UseTLS returns true if the cluster is configured with TLS for upstream connections.
func (c *Cluster) UseTLS() bool {
	return c.config.TLS != nil
}

// ExtractHashKey extracts a hash key from an HTTP request based on the cluster's hash policy.
// Returns an empty string if no hash policy is configured or key extraction fails.
func ExtractHashKey(req *http.Request, policy *types.HashPolicyConfig) string {
	if policy == nil {
		return ""
	}

	switch policy.Type {
	case types.HashPolicySourceIP:
		return extractClientIP(req)
	case types.HashPolicyHeader:
		if policy.HeaderName != "" {
			return req.Header.Get(policy.HeaderName)
		}
	case types.HashPolicyCookie:
		if policy.CookieName != "" {
			if cookie, err := req.Cookie(policy.CookieName); err == nil {
				return cookie.Value
			}
		}
	case types.HashPolicyQueryParam:
		if policy.QueryParamName != "" {
			return req.URL.Query().Get(policy.QueryParamName)
		}
	}

	return ""
}

// extractClientIP extracts the client IP from the request.
// Checks X-Forwarded-For and X-Real-IP headers before falling back to RemoteAddr.
func extractClientIP(req *http.Request) string {
	// Check X-Forwarded-For header (first IP in the chain is the original client)
	if xff := req.Header.Get("X-Forwarded-For"); xff != "" {
		// X-Forwarded-For can contain multiple IPs: client, proxy1, proxy2
		if idx := strings.Index(xff, ","); idx != -1 {
			return strings.TrimSpace(xff[:idx])
		}
		return strings.TrimSpace(xff)
	}

	// Check X-Real-IP header
	if xri := req.Header.Get("X-Real-IP"); xri != "" {
		return strings.TrimSpace(xri)
	}

	// Fall back to RemoteAddr
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		return req.RemoteAddr
	}
	return host
}
