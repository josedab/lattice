package federation

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// TunnelState represents the state of an mTLS tunnel.
type TunnelState int32

const (
	TunnelStateDisconnected TunnelState = iota
	TunnelStateConnecting
	TunnelStateConnected
	TunnelStateDraining
)

func (s TunnelState) String() string {
	switch s {
	case TunnelStateDisconnected:
		return "disconnected"
	case TunnelStateConnecting:
		return "connecting"
	case TunnelStateConnected:
		return "connected"
	case TunnelStateDraining:
		return "draining"
	default:
		return "unknown"
	}
}

// TunnelConfig configures an mTLS tunnel between clusters.
type TunnelConfig struct {
	// LocalAddress is the local listen address for incoming tunnel connections.
	LocalAddress string
	// RemoteAddress is the remote cluster's tunnel endpoint.
	RemoteAddress string
	// TLS configuration for mTLS authentication.
	TLSConfig *tls.Config
	// RootCAs for verifying remote cluster certificates.
	RootCAs *x509.CertPool
	// KeepAliveInterval for tunnel health checks.
	KeepAliveInterval time.Duration
	// ReconnectInterval for automatic reconnection.
	ReconnectInterval time.Duration
	// MaxReconnectAttempts limits reconnection attempts (0 = unlimited).
	MaxReconnectAttempts int
	// MaxConcurrentStreams limits concurrent streams per tunnel.
	MaxConcurrentStreams int
}

// DefaultTunnelConfig returns default tunnel configuration.
func DefaultTunnelConfig() *TunnelConfig {
	return &TunnelConfig{
		KeepAliveInterval:   15 * time.Second,
		ReconnectInterval:   5 * time.Second,
		MaxReconnectAttempts: 0,
		MaxConcurrentStreams: 100,
	}
}

// Tunnel represents an mTLS tunnel to a remote cluster.
type Tunnel struct {
	config      *TunnelConfig
	clusterName string
	state       atomic.Int32
	conn        net.Conn
	streams     sync.Map
	streamCount atomic.Int64
	stats       *TunnelStats
	mu          sync.Mutex
	stopCh      chan struct{}
}

// TunnelStats tracks tunnel performance.
type TunnelStats struct {
	BytesSent       atomic.Int64 `json:"bytes_sent"`
	BytesReceived   atomic.Int64 `json:"bytes_received"`
	StreamsOpened   atomic.Int64 `json:"streams_opened"`
	StreamsClosed   atomic.Int64 `json:"streams_closed"`
	ReconnectCount  atomic.Int64 `json:"reconnect_count"`
	ErrorCount      atomic.Int64 `json:"error_count"`
	LastConnectedAt atomic.Int64 `json:"-"`
	AvgLatency      atomic.Int64 `json:"avg_latency_ns"`
}

// NewTunnel creates a new mTLS tunnel.
func NewTunnel(clusterName string, config *TunnelConfig) *Tunnel {
	if config == nil {
		config = DefaultTunnelConfig()
	}
	return &Tunnel{
		config:      config,
		clusterName: clusterName,
		stats:       &TunnelStats{},
		stopCh:      make(chan struct{}),
	}
}

// Connect establishes the mTLS tunnel connection.
func (t *Tunnel) Connect(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if TunnelState(t.state.Load()) == TunnelStateConnected {
		return nil
	}

	t.state.Store(int32(TunnelStateConnecting))

	dialer := &tls.Dialer{
		Config: t.config.TLSConfig,
		NetDialer: &net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: t.config.KeepAliveInterval,
		},
	}

	conn, err := dialer.DialContext(ctx, "tcp", t.config.RemoteAddress)
	if err != nil {
		t.state.Store(int32(TunnelStateDisconnected))
		t.stats.ErrorCount.Add(1)
		return fmt.Errorf("tunnel connect to %s failed: %w", t.clusterName, err)
	}

	t.conn = conn
	t.state.Store(int32(TunnelStateConnected))
	t.stats.LastConnectedAt.Store(time.Now().UnixNano())

	go t.keepAlive(ctx)

	return nil
}

// Disconnect closes the tunnel.
func (t *Tunnel) Disconnect() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.state.Store(int32(TunnelStateDraining))
	close(t.stopCh)

	if t.conn != nil {
		err := t.conn.Close()
		t.conn = nil
		t.state.Store(int32(TunnelStateDisconnected))
		return err
	}

	t.state.Store(int32(TunnelStateDisconnected))
	return nil
}

// State returns the current tunnel state.
func (t *Tunnel) State() TunnelState {
	return TunnelState(t.state.Load())
}

// GetStats returns tunnel statistics.
func (t *Tunnel) GetStats() map[string]int64 {
	return map[string]int64{
		"bytes_sent":      t.stats.BytesSent.Load(),
		"bytes_received":  t.stats.BytesReceived.Load(),
		"streams_opened":  t.stats.StreamsOpened.Load(),
		"streams_closed":  t.stats.StreamsClosed.Load(),
		"reconnect_count": t.stats.ReconnectCount.Load(),
		"error_count":     t.stats.ErrorCount.Load(),
		"avg_latency_ns":  t.stats.AvgLatency.Load(),
	}
}

func (t *Tunnel) keepAlive(ctx context.Context) {
	ticker := time.NewTicker(t.config.KeepAliveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.stopCh:
			return
		case <-ticker.C:
			if TunnelState(t.state.Load()) != TunnelStateConnected {
				return
			}
			// Ping the connection
			if t.conn != nil {
				t.conn.SetDeadline(time.Now().Add(5 * time.Second))
			}
		}
	}
}

// TunnelManager manages mTLS tunnels to all federated clusters.
type TunnelManager struct {
	tunnels  sync.Map // clusterName -> *Tunnel
	config   *TunnelManagerConfig
	stats    *TunnelManagerStats
	mu       sync.RWMutex
}

// TunnelManagerConfig configures the tunnel manager.
type TunnelManagerConfig struct {
	// DefaultTLSConfig is the default TLS configuration for tunnels.
	DefaultTLSConfig *tls.Config
	// AutoReconnect enables automatic reconnection.
	AutoReconnect bool
	// HealthCheckInterval for tunnel health monitoring.
	HealthCheckInterval time.Duration
}

// TunnelManagerStats tracks aggregate tunnel statistics.
type TunnelManagerStats struct {
	ActiveTunnels   atomic.Int64
	TotalBytesSent  atomic.Int64
	TotalBytesRecv  atomic.Int64
}

// NewTunnelManager creates a new tunnel manager.
func NewTunnelManager(config *TunnelManagerConfig) *TunnelManager {
	if config == nil {
		config = &TunnelManagerConfig{
			AutoReconnect:       true,
			HealthCheckInterval: 15 * time.Second,
		}
	}
	return &TunnelManager{
		config: config,
		stats:  &TunnelManagerStats{},
	}
}

// CreateTunnel creates and connects a tunnel to a remote cluster.
func (tm *TunnelManager) CreateTunnel(ctx context.Context, clusterName string, config *TunnelConfig) error {
	if _, exists := tm.tunnels.Load(clusterName); exists {
		return fmt.Errorf("tunnel to %s already exists", clusterName)
	}

	if config.TLSConfig == nil && tm.config.DefaultTLSConfig != nil {
		config.TLSConfig = tm.config.DefaultTLSConfig
	}

	tunnel := NewTunnel(clusterName, config)
	if err := tunnel.Connect(ctx); err != nil {
		return err
	}

	tm.tunnels.Store(clusterName, tunnel)
	tm.stats.ActiveTunnels.Add(1)
	return nil
}

// RemoveTunnel disconnects and removes a tunnel.
func (tm *TunnelManager) RemoveTunnel(clusterName string) error {
	v, exists := tm.tunnels.LoadAndDelete(clusterName)
	if !exists {
		return fmt.Errorf("tunnel to %s not found", clusterName)
	}

	tunnel := v.(*Tunnel)
	tm.stats.ActiveTunnels.Add(-1)
	return tunnel.Disconnect()
}

// GetTunnel returns a tunnel by cluster name.
func (tm *TunnelManager) GetTunnel(clusterName string) (*Tunnel, error) {
	v, exists := tm.tunnels.Load(clusterName)
	if !exists {
		return nil, fmt.Errorf("tunnel to %s not found", clusterName)
	}
	return v.(*Tunnel), nil
}

// ListTunnels returns all tunnel states.
func (tm *TunnelManager) ListTunnels() map[string]TunnelState {
	result := make(map[string]TunnelState)
	tm.tunnels.Range(func(key, value any) bool {
		tunnel := value.(*Tunnel)
		result[key.(string)] = tunnel.State()
		return true
	})
	return result
}

// CloseAll disconnects all tunnels.
func (tm *TunnelManager) CloseAll() {
	tm.tunnels.Range(func(key, value any) bool {
		tunnel := value.(*Tunnel)
		tunnel.Disconnect()
		tm.tunnels.Delete(key)
		return true
	})
	tm.stats.ActiveTunnels.Store(0)
}

// UnifiedObserver collects observability data across all federated clusters.
type UnifiedObserver struct {
	clusters    sync.Map // clusterName -> *ClusterObservability
	aggregator  *MetricsAggregator
	config      *ObserverConfig
	mu          sync.RWMutex
}

// ObserverConfig configures the unified observer.
type ObserverConfig struct {
	// AggregationInterval for metrics aggregation.
	AggregationInterval time.Duration
	// RetentionPeriod for historical metrics.
	RetentionPeriod time.Duration
	// EnableTraceCorrelation enables cross-cluster trace correlation.
	EnableTraceCorrelation bool
}

// ClusterObservability holds per-cluster observability data.
type ClusterObservability struct {
	ClusterName    string                 `json:"cluster_name"`
	Region         string                 `json:"region"`
	Zone           string                 `json:"zone"`
	Metrics        *ClusterHealthMetrics  `json:"metrics"`
	LastUpdated    time.Time              `json:"last_updated"`
}

// ClusterHealthMetrics holds aggregated health metrics for a cluster.
type ClusterHealthMetrics struct {
	RequestsPerSecond    float64 `json:"requests_per_second"`
	ErrorRate            float64 `json:"error_rate"`
	AvgLatencyMs         float64 `json:"avg_latency_ms"`
	P50LatencyMs         float64 `json:"p50_latency_ms"`
	P99LatencyMs         float64 `json:"p99_latency_ms"`
	ActiveConnections    int64   `json:"active_connections"`
	HealthyEndpoints     int     `json:"healthy_endpoints"`
	TotalEndpoints       int     `json:"total_endpoints"`
	CPUUsagePercent      float64 `json:"cpu_usage_percent"`
	MemoryUsagePercent   float64 `json:"memory_usage_percent"`
}

// CrossClusterTrace represents a trace that spans multiple clusters.
type CrossClusterTrace struct {
	TraceID     string              `json:"trace_id"`
	Clusters    []string            `json:"clusters"`
	Spans       []CrossClusterSpan  `json:"spans"`
	StartTime   time.Time           `json:"start_time"`
	Duration    time.Duration       `json:"duration"`
}

// CrossClusterSpan represents a span within a cross-cluster trace.
type CrossClusterSpan struct {
	SpanID       string        `json:"span_id"`
	ParentSpanID string        `json:"parent_span_id"`
	ClusterName  string        `json:"cluster_name"`
	ServiceName  string        `json:"service_name"`
	OperationName string       `json:"operation_name"`
	StartTime    time.Time     `json:"start_time"`
	Duration     time.Duration `json:"duration"`
	StatusCode   int           `json:"status_code"`
	Error        bool          `json:"error"`
}

// MetricsAggregator aggregates metrics across clusters.
type MetricsAggregator struct {
	windows sync.Map // metricName -> *AggregationWindow
}

// AggregationWindow holds a time-windowed aggregation of a metric.
type AggregationWindow struct {
	mu       sync.Mutex
	values   []TimestampedValue
	windowSize time.Duration
}

// TimestampedValue holds a metric value with its timestamp.
type TimestampedValue struct {
	Timestamp time.Time
	Value     float64
	Cluster   string
}

// NewUnifiedObserver creates a new unified observer.
func NewUnifiedObserver(config *ObserverConfig) *UnifiedObserver {
	if config == nil {
		config = &ObserverConfig{
			AggregationInterval:    30 * time.Second,
			RetentionPeriod:        24 * time.Hour,
			EnableTraceCorrelation: true,
		}
	}
	return &UnifiedObserver{
		aggregator: &MetricsAggregator{},
		config:     config,
	}
}

// ReportMetrics reports metrics from a cluster.
func (o *UnifiedObserver) ReportMetrics(clusterName string, metrics *ClusterHealthMetrics) {
	obs := &ClusterObservability{
		ClusterName: clusterName,
		Metrics:     metrics,
		LastUpdated: time.Now(),
	}
	o.clusters.Store(clusterName, obs)
}

// GetClusterMetrics returns metrics for a specific cluster.
func (o *UnifiedObserver) GetClusterMetrics(clusterName string) (*ClusterObservability, error) {
	v, ok := o.clusters.Load(clusterName)
	if !ok {
		return nil, fmt.Errorf("no metrics for cluster %s", clusterName)
	}
	return v.(*ClusterObservability), nil
}

// GetFederationOverview returns an aggregate view across all clusters.
func (o *UnifiedObserver) GetFederationOverview() *FederationOverview {
	overview := &FederationOverview{
		Clusters: make([]ClusterSummary, 0),
	}

	o.clusters.Range(func(key, value any) bool {
		obs := value.(*ClusterObservability)
		summary := ClusterSummary{
			Name:              obs.ClusterName,
			Region:            obs.Region,
			Zone:              obs.Zone,
			RequestsPerSecond: obs.Metrics.RequestsPerSecond,
			ErrorRate:         obs.Metrics.ErrorRate,
			AvgLatencyMs:      obs.Metrics.AvgLatencyMs,
			HealthyEndpoints:  obs.Metrics.HealthyEndpoints,
			TotalEndpoints:    obs.Metrics.TotalEndpoints,
			LastUpdated:       obs.LastUpdated,
		}
		overview.Clusters = append(overview.Clusters, summary)
		overview.TotalRPS += obs.Metrics.RequestsPerSecond
		overview.TotalEndpoints += obs.Metrics.TotalEndpoints
		overview.TotalHealthyEndpoints += obs.Metrics.HealthyEndpoints
		return true
	})

	overview.ClusterCount = len(overview.Clusters)
	return overview
}

// FederationOverview is an aggregate view of the entire federation.
type FederationOverview struct {
	ClusterCount          int              `json:"cluster_count"`
	TotalRPS              float64          `json:"total_rps"`
	TotalEndpoints        int              `json:"total_endpoints"`
	TotalHealthyEndpoints int              `json:"total_healthy_endpoints"`
	Clusters              []ClusterSummary `json:"clusters"`
}

// ClusterSummary is a compact summary of a cluster's health.
type ClusterSummary struct {
	Name              string    `json:"name"`
	Region            string    `json:"region"`
	Zone              string    `json:"zone"`
	RequestsPerSecond float64   `json:"requests_per_second"`
	ErrorRate         float64   `json:"error_rate"`
	AvgLatencyMs      float64   `json:"avg_latency_ms"`
	HealthyEndpoints  int       `json:"healthy_endpoints"`
	TotalEndpoints    int       `json:"total_endpoints"`
	LastUpdated       time.Time `json:"last_updated"`
}

// ToJSON serializes the overview to JSON.
func (o *FederationOverview) ToJSON() ([]byte, error) {
	return json.Marshal(o)
}

// ServiceDiscovery provides cross-cluster service discovery.
type ServiceDiscovery struct {
	manager   *FederationManager
	cache     sync.Map // serviceKey -> *DiscoveryResult
	cacheTTL  time.Duration
}

// DiscoveryResult represents a service discovery result.
type DiscoveryResult struct {
	ServiceName string      `json:"service_name"`
	Namespace   string      `json:"namespace"`
	Endpoints   []*Endpoint `json:"endpoints"`
	Clusters    []string    `json:"clusters"`
	CachedAt    time.Time   `json:"cached_at"`
}

// NewServiceDiscovery creates a new cross-cluster service discovery.
func NewServiceDiscovery(manager *FederationManager, cacheTTL time.Duration) *ServiceDiscovery {
	if cacheTTL == 0 {
		cacheTTL = 30 * time.Second
	}
	return &ServiceDiscovery{
		manager:  manager,
		cacheTTL: cacheTTL,
	}
}

// Discover discovers a service across all federated clusters.
func (sd *ServiceDiscovery) Discover(ctx context.Context, namespace, name string) (*DiscoveryResult, error) {
	key := fmt.Sprintf("%s/%s", namespace, name)

	// Check cache
	if v, ok := sd.cache.Load(key); ok {
		result := v.(*DiscoveryResult)
		if time.Since(result.CachedAt) < sd.cacheTTL {
			return result, nil
		}
	}

	endpoints, err := sd.manager.ResolveService(namespace, name)
	if err != nil {
		return nil, err
	}

	// Collect unique cluster names
	clusterSet := make(map[string]bool)
	for _, ep := range endpoints {
		if ep.Region != "" {
			clusterSet[ep.Region] = true
		}
	}
	clusters := make([]string, 0, len(clusterSet))
	for c := range clusterSet {
		clusters = append(clusters, c)
	}

	result := &DiscoveryResult{
		ServiceName: name,
		Namespace:   namespace,
		Endpoints:   endpoints,
		Clusters:    clusters,
		CachedAt:    time.Now(),
	}

	sd.cache.Store(key, result)
	return result, nil
}

// InvalidateCache invalidates the discovery cache for a service.
func (sd *ServiceDiscovery) InvalidateCache(namespace, name string) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	sd.cache.Delete(key)
}

// InvalidateAll invalidates the entire discovery cache.
func (sd *ServiceDiscovery) InvalidateAll() {
	sd.cache.Range(func(key, _ any) bool {
		sd.cache.Delete(key)
		return true
	})
}

// Compile-time interface checks
var _ io.Closer = (*Tunnel)(nil)

// Close implements io.Closer for Tunnel.
func (t *Tunnel) Close() error {
	return t.Disconnect()
}

// Ensure errors are typed
var (
	ErrTunnelNotFound    = errors.New("tunnel not found")
	ErrTunnelConnecting  = errors.New("tunnel is connecting")
	ErrTunnelDisconnected = errors.New("tunnel disconnected")
)
