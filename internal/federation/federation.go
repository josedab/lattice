// Package federation provides multi-cluster service mesh federation.
// It enables service discovery, routing, and policy enforcement across
// multiple Kubernetes clusters.
package federation

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Common errors
var (
	ErrClusterNotFound     = errors.New("cluster not found")
	ErrClusterUnreachable  = errors.New("cluster unreachable")
	ErrServiceNotExported  = errors.New("service not exported")
	ErrConnectionFailed    = errors.New("federation connection failed")
	ErrInvalidCredentials  = errors.New("invalid federation credentials")
)

// ClusterConfig defines a federated cluster
type ClusterConfig struct {
	// Name is the unique cluster identifier
	Name string

	// Region is the geographic region
	Region string

	// Zone is the availability zone
	Zone string

	// FederationEndpoint is the federation gateway address
	FederationEndpoint string

	// TLSConfig for secure communication
	TLSConfig *tls.Config

	// Credentials for authentication
	Credentials *ClusterCredentials

	// Priority for failover (lower = higher priority)
	Priority int

	// Weight for load balancing
	Weight int

	// Labels for filtering and selection
	Labels map[string]string
}

// ClusterCredentials holds authentication credentials
type ClusterCredentials struct {
	// Type of credentials (token, certificate, etc.)
	Type string

	// Token for bearer token auth
	Token string

	// CertificateData for mTLS
	CertificateData []byte
	KeyData         []byte
}

// Cluster represents a federated cluster
type Cluster struct {
	config      *ClusterConfig
	status      atomic.Int32
	lastSeen    atomic.Int64
	latency     atomic.Int64
	services    sync.Map // map[string]*ExportedService
	endpoints   sync.Map // map[string][]*Endpoint
	connection  *FederationConnection
	mu          sync.RWMutex
}

// ClusterStatus represents cluster health
type ClusterStatus int32

const (
	ClusterStatusUnknown ClusterStatus = iota
	ClusterStatusHealthy
	ClusterStatusDegraded
	ClusterStatusUnhealthy
	ClusterStatusDisconnected
)

func (s ClusterStatus) String() string {
	switch s {
	case ClusterStatusHealthy:
		return "healthy"
	case ClusterStatusDegraded:
		return "degraded"
	case ClusterStatusUnhealthy:
		return "unhealthy"
	case ClusterStatusDisconnected:
		return "disconnected"
	default:
		return "unknown"
	}
}

// ExportedService represents a service exported for federation
type ExportedService struct {
	// Name is the service name
	Name string

	// Namespace is the service namespace
	Namespace string

	// ClusterName is the source cluster
	ClusterName string

	// Ports exposed by the service
	Ports []ServicePort

	// Endpoints are the service endpoints
	Endpoints []*Endpoint

	// ExportPolicy defines export settings
	ExportPolicy *ExportPolicy

	// LastUpdated is when the service was last updated
	LastUpdated time.Time
}

// ServicePort defines a service port
type ServicePort struct {
	Name     string
	Port     int32
	Protocol string
}

// Endpoint represents a service endpoint
type Endpoint struct {
	Address     string
	Port        int32
	Zone        string
	Region      string
	Weight      int
	Healthy     bool
	Metadata    map[string]string
}

// ExportPolicy defines how a service is exported
type ExportPolicy struct {
	// Namespaces allowed to access the service
	AllowedNamespaces []string

	// Clusters allowed to access the service
	AllowedClusters []string

	// Labels required for access
	RequiredLabels map[string]string

	// MaxRequestsPerSecond rate limit
	MaxRequestsPerSecond int

	// Retries allowed
	MaxRetries int

	// Timeout for requests
	Timeout time.Duration
}

// ImportPolicy defines how services are imported
type ImportPolicy struct {
	// ClusterSelector selects which clusters to import from
	ClusterSelector map[string]string

	// ServiceSelector selects which services to import
	ServiceSelector map[string]string

	// LocalName overrides the service name locally
	LocalName string

	// Priority for imported service routing
	Priority int
}

// FederationManager manages cluster federation
type FederationManager struct {
	localCluster   string
	clusters       sync.Map // map[string]*Cluster
	services       sync.Map // map[string]*ExportedService (local exports)
	imports        sync.Map // map[string]*ImportedService
	eventChan      chan FederationEvent
	stopChan       chan struct{}
	config         *FederationConfig
	stats          *FederationStats
	mu             sync.RWMutex
}

// FederationConfig configures the federation manager
type FederationConfig struct {
	// LocalClusterName is this cluster's name
	LocalClusterName string

	// LocalRegion is this cluster's region
	LocalRegion string

	// LocalZone is this cluster's zone
	LocalZone string

	// HeartbeatInterval for cluster health checks
	HeartbeatInterval time.Duration

	// SyncInterval for service discovery sync
	SyncInterval time.Duration

	// ConnectionTimeout for federation connections
	ConnectionTimeout time.Duration

	// MaxRetries for connection attempts
	MaxRetries int

	// EnableLocalityAware enables locality-aware routing
	EnableLocalityAware bool

	// PreferLocalCluster prefers local cluster for routing
	PreferLocalCluster bool
}

// DefaultFederationConfig returns sensible defaults
func DefaultFederationConfig() *FederationConfig {
	return &FederationConfig{
		LocalClusterName:    "local",
		LocalRegion:         "default",
		LocalZone:           "default",
		HeartbeatInterval:   10 * time.Second,
		SyncInterval:        30 * time.Second,
		ConnectionTimeout:   5 * time.Second,
		MaxRetries:          3,
		EnableLocalityAware: true,
		PreferLocalCluster:  true,
	}
}

// FederationStats tracks federation statistics
type FederationStats struct {
	ClustersConnected   atomic.Int64
	ClustersDisconnected atomic.Int64
	ServicesExported    atomic.Int64
	ServicesImported    atomic.Int64
	CrossClusterRequests atomic.Int64
	CrossClusterErrors  atomic.Int64
	AvgCrossClusterLatency atomic.Int64
}

// FederationEvent represents a federation event
type FederationEvent struct {
	Type      FederationEventType
	Cluster   string
	Service   string
	Timestamp time.Time
	Data      interface{}
}

// FederationEventType defines event types
type FederationEventType string

const (
	EventClusterJoined      FederationEventType = "CLUSTER_JOINED"
	EventClusterLeft        FederationEventType = "CLUSTER_LEFT"
	EventClusterHealthChanged FederationEventType = "CLUSTER_HEALTH_CHANGED"
	EventServiceExported    FederationEventType = "SERVICE_EXPORTED"
	EventServiceUnexported  FederationEventType = "SERVICE_UNEXPORTED"
	EventServiceUpdated     FederationEventType = "SERVICE_UPDATED"
	EventEndpointAdded      FederationEventType = "ENDPOINT_ADDED"
	EventEndpointRemoved    FederationEventType = "ENDPOINT_REMOVED"
)

// NewFederationManager creates a new federation manager
func NewFederationManager(config *FederationConfig) *FederationManager {
	if config == nil {
		config = DefaultFederationConfig()
	}

	return &FederationManager{
		localCluster: config.LocalClusterName,
		eventChan:    make(chan FederationEvent, 1000),
		stopChan:     make(chan struct{}),
		config:       config,
		stats:        &FederationStats{},
	}
}

// Start starts the federation manager
func (m *FederationManager) Start(ctx context.Context) error {
	go m.runHeartbeat(ctx)
	go m.runSync(ctx)
	return nil
}

// Stop stops the federation manager
func (m *FederationManager) Stop() {
	close(m.stopChan)

	// Disconnect from all clusters
	m.clusters.Range(func(key, value interface{}) bool {
		cluster := value.(*Cluster)
		m.disconnectCluster(cluster)
		return true
	})
}

func (m *FederationManager) runHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(m.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.checkClusterHealth()
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		}
	}
}

func (m *FederationManager) runSync(ctx context.Context) {
	ticker := time.NewTicker(m.config.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.syncServices()
		case <-ctx.Done():
			return
		case <-m.stopChan:
			return
		}
	}
}

func (m *FederationManager) checkClusterHealth() {
	m.clusters.Range(func(key, value interface{}) bool {
		cluster := value.(*Cluster)
		go m.pingCluster(cluster)
		return true
	})
}

func (m *FederationManager) pingCluster(cluster *Cluster) {
	start := time.Now()

	// Attempt to ping the cluster
	conn, err := net.DialTimeout("tcp", cluster.config.FederationEndpoint, m.config.ConnectionTimeout)
	if err != nil {
		oldStatus := ClusterStatus(cluster.status.Load())
		cluster.status.Store(int32(ClusterStatusDisconnected))
		if oldStatus != ClusterStatusDisconnected {
			m.emitEvent(FederationEvent{
				Type:      EventClusterHealthChanged,
				Cluster:   cluster.config.Name,
				Timestamp: time.Now(),
				Data:      ClusterStatusDisconnected,
			})
			m.stats.ClustersDisconnected.Add(1)
		}
		return
	}
	conn.Close()

	latency := time.Since(start)
	cluster.latency.Store(int64(latency))
	cluster.lastSeen.Store(time.Now().UnixNano())

	oldStatus := ClusterStatus(cluster.status.Load())
	cluster.status.Store(int32(ClusterStatusHealthy))

	if oldStatus == ClusterStatusDisconnected {
		m.emitEvent(FederationEvent{
			Type:      EventClusterHealthChanged,
			Cluster:   cluster.config.Name,
			Timestamp: time.Now(),
			Data:      ClusterStatusHealthy,
		})
		m.stats.ClustersConnected.Add(1)
	}
}

func (m *FederationManager) syncServices() {
	m.clusters.Range(func(key, value interface{}) bool {
		cluster := value.(*Cluster)
		if ClusterStatus(cluster.status.Load()) == ClusterStatusHealthy {
			go m.syncClusterServices(cluster)
		}
		return true
	})
}

func (m *FederationManager) syncClusterServices(cluster *Cluster) {
	// In a real implementation, this would fetch services from the remote cluster
	// For now, we just update the last sync time
}

func (m *FederationManager) emitEvent(event FederationEvent) {
	select {
	case m.eventChan <- event:
	default:
		// Drop event if channel is full
	}
}

// AddCluster adds a new cluster to the federation
func (m *FederationManager) AddCluster(config *ClusterConfig) error {
	if config.Name == "" {
		return errors.New("cluster name is required")
	}

	if _, exists := m.clusters.Load(config.Name); exists {
		return fmt.Errorf("cluster %s already exists", config.Name)
	}

	cluster := &Cluster{
		config: config,
	}
	cluster.status.Store(int32(ClusterStatusUnknown))

	m.clusters.Store(config.Name, cluster)

	// Start initial connection
	go m.pingCluster(cluster)

	m.emitEvent(FederationEvent{
		Type:      EventClusterJoined,
		Cluster:   config.Name,
		Timestamp: time.Now(),
	})

	return nil
}

// RemoveCluster removes a cluster from the federation
func (m *FederationManager) RemoveCluster(name string) error {
	value, exists := m.clusters.LoadAndDelete(name)
	if !exists {
		return ErrClusterNotFound
	}

	cluster := value.(*Cluster)
	m.disconnectCluster(cluster)

	m.emitEvent(FederationEvent{
		Type:      EventClusterLeft,
		Cluster:   name,
		Timestamp: time.Now(),
	})

	return nil
}

func (m *FederationManager) disconnectCluster(cluster *Cluster) {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()

	if cluster.connection != nil {
		cluster.connection.Close()
	}
	cluster.status.Store(int32(ClusterStatusDisconnected))
}

// GetCluster returns a cluster by name
func (m *FederationManager) GetCluster(name string) (*Cluster, error) {
	value, exists := m.clusters.Load(name)
	if !exists {
		return nil, ErrClusterNotFound
	}
	return value.(*Cluster), nil
}

// ListClusters returns all federated clusters
func (m *FederationManager) ListClusters() []*Cluster {
	var clusters []*Cluster
	m.clusters.Range(func(key, value interface{}) bool {
		clusters = append(clusters, value.(*Cluster))
		return true
	})
	return clusters
}

// GetHealthyClusters returns healthy clusters
func (m *FederationManager) GetHealthyClusters() []*Cluster {
	var healthy []*Cluster
	m.clusters.Range(func(key, value interface{}) bool {
		cluster := value.(*Cluster)
		if ClusterStatus(cluster.status.Load()) == ClusterStatusHealthy {
			healthy = append(healthy, cluster)
		}
		return true
	})
	return healthy
}

// ExportService exports a service for federation
func (m *FederationManager) ExportService(service *ExportedService) error {
	if service.Name == "" || service.Namespace == "" {
		return errors.New("service name and namespace are required")
	}

	key := fmt.Sprintf("%s/%s", service.Namespace, service.Name)
	service.ClusterName = m.localCluster
	service.LastUpdated = time.Now()

	m.services.Store(key, service)
	m.stats.ServicesExported.Add(1)

	m.emitEvent(FederationEvent{
		Type:      EventServiceExported,
		Cluster:   m.localCluster,
		Service:   key,
		Timestamp: time.Now(),
	})

	// Propagate to connected clusters
	m.propagateServiceExport(service)

	return nil
}

// UnexportService removes a service from federation
func (m *FederationManager) UnexportService(namespace, name string) error {
	key := fmt.Sprintf("%s/%s", namespace, name)

	_, existed := m.services.LoadAndDelete(key)
	if !existed {
		return ErrServiceNotExported
	}

	m.stats.ServicesExported.Add(-1)

	m.emitEvent(FederationEvent{
		Type:      EventServiceUnexported,
		Cluster:   m.localCluster,
		Service:   key,
		Timestamp: time.Now(),
	})

	return nil
}

func (m *FederationManager) propagateServiceExport(service *ExportedService) {
	m.clusters.Range(func(key, value interface{}) bool {
		cluster := value.(*Cluster)
		if ClusterStatus(cluster.status.Load()) == ClusterStatusHealthy {
			go m.sendServiceUpdate(cluster, service)
		}
		return true
	})
}

func (m *FederationManager) sendServiceUpdate(cluster *Cluster, service *ExportedService) {
	// In a real implementation, this would send the service update to the remote cluster
}

// GetExportedServices returns all exported services
func (m *FederationManager) GetExportedServices() []*ExportedService {
	var services []*ExportedService
	m.services.Range(func(key, value interface{}) bool {
		services = append(services, value.(*ExportedService))
		return true
	})
	return services
}

// ImportedService represents a service imported from another cluster
type ImportedService struct {
	*ExportedService
	ImportPolicy *ImportPolicy
	LocalName    string
}

// ImportService imports a service from a remote cluster
func (m *FederationManager) ImportService(clusterName, namespace, serviceName string, policy *ImportPolicy) error {
	cluster, err := m.GetCluster(clusterName)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("%s/%s", namespace, serviceName)
	value, exists := cluster.services.Load(key)
	if !exists {
		return ErrServiceNotExported
	}

	exported := value.(*ExportedService)
	imported := &ImportedService{
		ExportedService: exported,
		ImportPolicy:    policy,
		LocalName:       policy.LocalName,
	}

	if imported.LocalName == "" {
		imported.LocalName = serviceName
	}

	importKey := fmt.Sprintf("%s/%s/%s", clusterName, namespace, serviceName)
	m.imports.Store(importKey, imported)
	m.stats.ServicesImported.Add(1)

	return nil
}

// GetImportedServices returns all imported services
func (m *FederationManager) GetImportedServices() []*ImportedService {
	var services []*ImportedService
	m.imports.Range(func(key, value interface{}) bool {
		services = append(services, value.(*ImportedService))
		return true
	})
	return services
}

// ResolveService resolves a service across the federation
func (m *FederationManager) ResolveService(namespace, name string) ([]*Endpoint, error) {
	var allEndpoints []*Endpoint

	// Check local exports first
	localKey := fmt.Sprintf("%s/%s", namespace, name)
	if value, exists := m.services.Load(localKey); exists {
		service := value.(*ExportedService)
		allEndpoints = append(allEndpoints, service.Endpoints...)
	}

	// Check imported services
	m.imports.Range(func(key, value interface{}) bool {
		imported := value.(*ImportedService)
		if imported.Namespace == namespace && imported.LocalName == name {
			allEndpoints = append(allEndpoints, imported.Endpoints...)
		}
		return true
	})

	// Check remote clusters for services matching locality preferences
	if m.config.EnableLocalityAware {
		allEndpoints = m.sortByLocality(allEndpoints)
	}

	if len(allEndpoints) == 0 {
		return nil, ErrServiceNotExported
	}

	return allEndpoints, nil
}

func (m *FederationManager) sortByLocality(endpoints []*Endpoint) []*Endpoint {
	// Sort endpoints by locality preference
	// Same zone > Same region > Different region
	localZone := m.config.LocalZone
	localRegion := m.config.LocalRegion

	type scoredEndpoint struct {
		endpoint *Endpoint
		score    int
	}

	scored := make([]scoredEndpoint, len(endpoints))
	for i, ep := range endpoints {
		score := 0
		if ep.Zone == localZone {
			score = 100
		} else if ep.Region == localRegion {
			score = 50
		}
		scored[i] = scoredEndpoint{endpoint: ep, score: score}
	}

	// Sort by score descending
	for i := 0; i < len(scored)-1; i++ {
		for j := i + 1; j < len(scored); j++ {
			if scored[j].score > scored[i].score {
				scored[i], scored[j] = scored[j], scored[i]
			}
		}
	}

	result := make([]*Endpoint, len(endpoints))
	for i, se := range scored {
		result[i] = se.endpoint
	}

	return result
}

// SelectEndpoint selects the best endpoint for a request
func (m *FederationManager) SelectEndpoint(namespace, name string) (*Endpoint, error) {
	endpoints, err := m.ResolveService(namespace, name)
	if err != nil {
		return nil, err
	}

	// Filter healthy endpoints
	var healthy []*Endpoint
	for _, ep := range endpoints {
		if ep.Healthy {
			healthy = append(healthy, ep)
		}
	}

	if len(healthy) == 0 {
		return nil, errors.New("no healthy endpoints available")
	}

	// If prefer local cluster, try to find local endpoint first
	if m.config.PreferLocalCluster {
		for _, ep := range healthy {
			if ep.Zone == m.config.LocalZone && ep.Region == m.config.LocalRegion {
				return ep, nil
			}
		}
	}

	// Return first healthy endpoint
	return healthy[0], nil
}

// Events returns the event channel
func (m *FederationManager) Events() <-chan FederationEvent {
	return m.eventChan
}

// GetStats returns federation statistics
func (m *FederationManager) GetStats() map[string]int64 {
	return map[string]int64{
		"clusters_connected":      m.stats.ClustersConnected.Load(),
		"clusters_disconnected":   m.stats.ClustersDisconnected.Load(),
		"services_exported":       m.stats.ServicesExported.Load(),
		"services_imported":       m.stats.ServicesImported.Load(),
		"cross_cluster_requests":  m.stats.CrossClusterRequests.Load(),
		"cross_cluster_errors":    m.stats.CrossClusterErrors.Load(),
		"avg_cross_cluster_latency_ns": m.stats.AvgCrossClusterLatency.Load(),
	}
}

// FederationConnection represents a connection to a federated cluster
type FederationConnection struct {
	cluster   *Cluster
	conn      net.Conn
	mu        sync.RWMutex
	closed    atomic.Bool
}

// Close closes the federation connection
func (c *FederationConnection) Close() error {
	if c.closed.Swap(true) {
		return nil // Already closed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// ServiceMesh represents the federated service mesh
type ServiceMesh struct {
	manager *FederationManager
	router  *FederationRouter
}

// FederationRouter routes requests across the federation
type FederationRouter struct {
	manager *FederationManager
	stats   *RouterStats
}

// RouterStats tracks router statistics
type RouterStats struct {
	LocalRequests  atomic.Int64
	RemoteRequests atomic.Int64
	Failures       atomic.Int64
}

// NewFederationRouter creates a new federation router
func NewFederationRouter(manager *FederationManager) *FederationRouter {
	return &FederationRouter{
		manager: manager,
		stats:   &RouterStats{},
	}
}

// Route routes a request to the appropriate endpoint
func (r *FederationRouter) Route(namespace, service string) (*Endpoint, error) {
	endpoint, err := r.manager.SelectEndpoint(namespace, service)
	if err != nil {
		r.stats.Failures.Add(1)
		return nil, err
	}

	// Track whether this is local or remote
	if endpoint.Zone == r.manager.config.LocalZone &&
	   endpoint.Region == r.manager.config.LocalRegion {
		r.stats.LocalRequests.Add(1)
	} else {
		r.stats.RemoteRequests.Add(1)
	}

	return endpoint, nil
}

// GetStats returns router statistics
func (r *FederationRouter) GetStats() map[string]int64 {
	return map[string]int64{
		"local_requests":  r.stats.LocalRequests.Load(),
		"remote_requests": r.stats.RemoteRequests.Load(),
		"failures":        r.stats.Failures.Load(),
	}
}

// ClusterInfo returns cluster information
func (c *Cluster) Info() map[string]interface{} {
	return map[string]interface{}{
		"name":     c.config.Name,
		"region":   c.config.Region,
		"zone":     c.config.Zone,
		"status":   ClusterStatus(c.status.Load()).String(),
		"latency":  time.Duration(c.latency.Load()).String(),
		"last_seen": time.Unix(0, c.lastSeen.Load()).Format(time.RFC3339),
		"priority": c.config.Priority,
		"weight":   c.config.Weight,
		"labels":   c.config.Labels,
	}
}

// ServiceCount returns the count of exported services
func (c *Cluster) ServiceCount() int {
	count := 0
	c.services.Range(func(key, value interface{}) bool {
		count++
		return true
	})
	return count
}

// ToJSON serializes an exported service to JSON
func (s *ExportedService) ToJSON() ([]byte, error) {
	return json.Marshal(s)
}

// FromJSON deserializes an exported service from JSON
func (s *ExportedService) FromJSON(data []byte) error {
	return json.Unmarshal(data, s)
}
