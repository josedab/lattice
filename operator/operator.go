// Package operator provides a Kubernetes operator for managing Lattice service mesh.
// It includes custom resource definitions (CRDs) and controllers for:
// - LatticeProxy: Manages proxy deployments
// - LatticeRoute: Defines routing rules
// - LatticeCluster: Manages upstream clusters
// - LatticePolicy: Defines traffic policies (rate limiting, circuit breaker, etc.)
package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Logger defines the structured logging interface for the operator.
type Logger interface {
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopOperatorLogger struct{}

func (noopOperatorLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopOperatorLogger) Error(_ string, _ ...map[string]any) {}

// pkgLogger is the package-level logger, used by standalone helpers like deepCopyViaJSON.
var pkgLogger Logger = noopOperatorLogger{}

// SetLogger sets the package-level logger for the operator.
func SetLogger(l Logger) {
	if l != nil {
		pkgLogger = l
	}
}

// API Group and versions
const (
	APIGroup   = "lattice.io"
	APIVersion = "v1alpha1"
)

// Resource types
const (
	ResourceProxy   = "latticeproxies"
	ResourceRoute   = "latticeroutes"
	ResourceCluster = "latticeclusters"
	ResourcePolicy  = "latticepolicies"
)

// LatticeProxy defines a Lattice proxy deployment
type LatticeProxy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LatticeProxySpec   `json:"spec"`
	Status            LatticeProxyStatus `json:"status,omitempty"`
}

// LatticeProxySpec defines the desired state of LatticeProxy
type LatticeProxySpec struct {
	// Replicas is the number of proxy instances
	Replicas int32 `json:"replicas"`

	// Image is the container image to use
	Image string `json:"image,omitempty"`

	// Port is the listening port
	Port int32 `json:"port,omitempty"`

	// AdminPort is the admin API port
	AdminPort int32 `json:"adminPort,omitempty"`

	// Resources defines resource requirements
	Resources ResourceRequirements `json:"resources,omitempty"`

	// Listeners defines listener configurations
	Listeners []ListenerConfig `json:"listeners,omitempty"`

	// EnableTLS enables TLS termination
	EnableTLS bool `json:"enableTLS,omitempty"`

	// TLSSecretRef references a TLS secret
	TLSSecretRef string `json:"tlsSecretRef,omitempty"`

	// LogLevel sets the log level
	LogLevel string `json:"logLevel,omitempty"`

	// Tracing configures distributed tracing
	Tracing *TracingConfig `json:"tracing,omitempty"`

	// Metrics configures metrics export
	Metrics *MetricsConfig `json:"metrics,omitempty"`
}

// LatticeProxyStatus defines the observed state
type LatticeProxyStatus struct {
	// ReadyReplicas is the number of ready replicas
	ReadyReplicas int32 `json:"readyReplicas"`

	// Phase indicates the current phase
	Phase ProxyPhase `json:"phase"`

	// Conditions represent the latest observations
	Conditions []Condition `json:"conditions,omitempty"`

	// LastConfigUpdate is the last config update time
	LastConfigUpdate metav1.Time `json:"lastConfigUpdate,omitempty"`

	// Version is the running proxy version
	Version string `json:"version,omitempty"`
}

// ProxyPhase represents the proxy lifecycle phase
type ProxyPhase string

const (
	ProxyPhasePending     ProxyPhase = "Pending"
	ProxyPhaseRunning     ProxyPhase = "Running"
	ProxyPhaseDegraded    ProxyPhase = "Degraded"
	ProxyPhaseFailed      ProxyPhase = "Failed"
	ProxyPhaseTerminating ProxyPhase = "Terminating"
)

// ResourceRequirements defines compute resources
type ResourceRequirements struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
}

// ListenerConfig defines a listener
type ListenerConfig struct {
	Name     string `json:"name"`
	Port     int32  `json:"port"`
	Protocol string `json:"protocol,omitempty"` // HTTP, HTTPS, gRPC, TCP
}

// TracingConfig defines tracing configuration
type TracingConfig struct {
	Enabled      bool    `json:"enabled"`
	Provider     string  `json:"provider,omitempty"` // jaeger, zipkin, otlp
	Endpoint     string  `json:"endpoint,omitempty"`
	SamplingRate float64 `json:"samplingRate,omitempty"`
}

// MetricsConfig defines metrics configuration
type MetricsConfig struct {
	Enabled  bool   `json:"enabled"`
	Port     int32  `json:"port,omitempty"`
	Path     string `json:"path,omitempty"`
	Provider string `json:"provider,omitempty"` // prometheus, statsd
}

// LatticeRoute defines routing rules
type LatticeRoute struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LatticeRouteSpec   `json:"spec"`
	Status            LatticeRouteStatus `json:"status,omitempty"`
}

// LatticeRouteSpec defines the desired routing configuration
type LatticeRouteSpec struct {
	// ProxyRef references the target proxy
	ProxyRef string `json:"proxyRef"`

	// Hosts are the virtual hosts
	Hosts []string `json:"hosts,omitempty"`

	// Routes are the routing rules
	Routes []RouteRule `json:"routes"`

	// Priority sets the route priority (higher = more priority)
	Priority int32 `json:"priority,omitempty"`
}

// RouteRule defines a single routing rule
type RouteRule struct {
	// Name is the rule name
	Name string `json:"name"`

	// Match defines the matching criteria
	Match RouteMatch `json:"match"`

	// Action defines what to do when matched
	Action RouteAction `json:"action"`

	// Retry defines retry policy
	Retry *RetryPolicy `json:"retry,omitempty"`

	// Timeout defines the request timeout
	Timeout string `json:"timeout,omitempty"`

	// RateLimitRef references a rate limit policy
	RateLimitRef string `json:"rateLimitRef,omitempty"`
}

// RouteMatch defines matching criteria
type RouteMatch struct {
	// Path matches the request path
	Path *PathMatch `json:"path,omitempty"`

	// Headers matches request headers
	Headers []HeaderMatch `json:"headers,omitempty"`

	// Methods matches HTTP methods
	Methods []string `json:"methods,omitempty"`

	// QueryParams matches query parameters
	QueryParams []QueryParamMatch `json:"queryParams,omitempty"`
}

// PathMatch defines path matching
type PathMatch struct {
	Type  PathMatchType `json:"type"`
	Value string        `json:"value"`
}

// PathMatchType defines how to match the path
type PathMatchType string

const (
	PathMatchExact  PathMatchType = "Exact"
	PathMatchPrefix PathMatchType = "Prefix"
	PathMatchRegex  PathMatchType = "Regex"
)

// HeaderMatch defines header matching
type HeaderMatch struct {
	Name  string          `json:"name"`
	Type  HeaderMatchType `json:"type,omitempty"`
	Value string          `json:"value"`
}

// HeaderMatchType defines how to match headers
type HeaderMatchType string

const (
	HeaderMatchExact    HeaderMatchType = "Exact"
	HeaderMatchPrefix   HeaderMatchType = "Prefix"
	HeaderMatchRegex    HeaderMatchType = "Regex"
	HeaderMatchPresent  HeaderMatchType = "Present"
	HeaderMatchNotExist HeaderMatchType = "NotExist"
)

// QueryParamMatch defines query parameter matching
type QueryParamMatch struct {
	Name  string `json:"name"`
	Type  string `json:"type,omitempty"` // Exact, Regex
	Value string `json:"value"`
}

// RouteAction defines the action for matched requests
type RouteAction struct {
	// ClusterRef references a cluster for forwarding
	ClusterRef string `json:"clusterRef,omitempty"`

	// WeightedClusters for weighted load balancing
	WeightedClusters []WeightedCluster `json:"weightedClusters,omitempty"`

	// Redirect defines a redirect response
	Redirect *RedirectAction `json:"redirect,omitempty"`

	// DirectResponse returns a static response
	DirectResponse *DirectResponseAction `json:"directResponse,omitempty"`

	// HeaderModification modifies headers
	HeaderModification *HeaderModification `json:"headerModification,omitempty"`
}

// WeightedCluster defines a cluster with weight
type WeightedCluster struct {
	ClusterRef string `json:"clusterRef"`
	Weight     int32  `json:"weight"`
}

// RedirectAction defines a redirect
type RedirectAction struct {
	Scheme     string `json:"scheme,omitempty"`
	Host       string `json:"host,omitempty"`
	Path       string `json:"path,omitempty"`
	StatusCode int32  `json:"statusCode,omitempty"`
}

// DirectResponseAction defines a static response
type DirectResponseAction struct {
	StatusCode int32  `json:"statusCode"`
	Body       string `json:"body,omitempty"`
}

// HeaderModification defines header changes
type HeaderModification struct {
	Add    map[string]string `json:"add,omitempty"`
	Set    map[string]string `json:"set,omitempty"`
	Remove []string          `json:"remove,omitempty"`
}

// RetryPolicy defines retry behavior
type RetryPolicy struct {
	NumRetries      int32  `json:"numRetries"`
	PerTryTimeout   string `json:"perTryTimeout,omitempty"`
	RetryOn         string `json:"retryOn,omitempty"` // 5xx, gateway-error, reset, etc.
	RetryableStatus []int  `json:"retryableStatus,omitempty"`
}

// LatticeRouteStatus defines the observed state
type LatticeRouteStatus struct {
	// Attached indicates if route is attached to proxy
	Attached bool `json:"attached"`

	// Conditions represent the latest observations
	Conditions []Condition `json:"conditions,omitempty"`

	// Endpoints is the count of resolved endpoints
	Endpoints int32 `json:"endpoints,omitempty"`
}

// LatticeCluster defines an upstream cluster
type LatticeCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LatticeClusterSpec   `json:"spec"`
	Status            LatticeClusterStatus `json:"status,omitempty"`
}

// LatticeClusterSpec defines the desired cluster configuration
type LatticeClusterSpec struct {
	// DiscoveryType is how endpoints are discovered
	DiscoveryType DiscoveryType `json:"discoveryType"`

	// Endpoints are static endpoints (for STATIC discovery)
	Endpoints []EndpointSpec `json:"endpoints,omitempty"`

	// ServiceRef references a Kubernetes service (for EDS)
	ServiceRef *ServiceRef `json:"serviceRef,omitempty"`

	// LoadBalancer defines the load balancing policy
	LoadBalancer LoadBalancerPolicy `json:"loadBalancer,omitempty"`

	// HealthCheck defines health checking
	HealthCheck *HealthCheckConfig `json:"healthCheck,omitempty"`

	// CircuitBreaker defines circuit breaker settings
	CircuitBreaker *CircuitBreakerConfig `json:"circuitBreaker,omitempty"`

	// ConnectionPool defines connection pooling
	ConnectionPool *ConnectionPoolConfig `json:"connectionPool,omitempty"`

	// TLS configures upstream TLS
	TLS *UpstreamTLSConfig `json:"tls,omitempty"`
}

// DiscoveryType defines endpoint discovery method
type DiscoveryType string

const (
	DiscoveryStatic     DiscoveryType = "STATIC"
	DiscoveryEDS        DiscoveryType = "EDS"
	DiscoveryDNS        DiscoveryType = "DNS"
	DiscoveryKubernetes DiscoveryType = "KUBERNETES"
)

// EndpointSpec defines a static endpoint
type EndpointSpec struct {
	Address  string            `json:"address"`
	Port     int32             `json:"port"`
	Weight   int32             `json:"weight,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ServiceRef references a Kubernetes service
type ServiceRef struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
	Port      int32  `json:"port,omitempty"`
	PortName  string `json:"portName,omitempty"`
}

// LoadBalancerPolicy defines load balancing
type LoadBalancerPolicy struct {
	Type LoadBalancerType `json:"type"`

	// HashPolicy for consistent hash
	HashPolicy *HashPolicy `json:"hashPolicy,omitempty"`

	// RingHash settings
	RingHash *RingHashConfig `json:"ringHash,omitempty"`
}

// LoadBalancerType defines the load balancer type
type LoadBalancerType string

const (
	LoadBalancerRoundRobin     LoadBalancerType = "ROUND_ROBIN"
	LoadBalancerLeastRequest   LoadBalancerType = "LEAST_REQUEST"
	LoadBalancerRandom         LoadBalancerType = "RANDOM"
	LoadBalancerRingHash       LoadBalancerType = "RING_HASH"
	LoadBalancerMaglev         LoadBalancerType = "MAGLEV"
	LoadBalancerP2C            LoadBalancerType = "P2C"
	LoadBalancerWeightedRandom LoadBalancerType = "WEIGHTED_RANDOM"
)

// HashPolicy defines how to compute the hash
type HashPolicy struct {
	Header     string `json:"header,omitempty"`
	Cookie     string `json:"cookie,omitempty"`
	QueryParam string `json:"queryParam,omitempty"`
	SourceIP   bool   `json:"sourceIP,omitempty"`
}

// RingHashConfig configures ring hash
type RingHashConfig struct {
	MinRingSize uint64 `json:"minRingSize,omitempty"`
	MaxRingSize uint64 `json:"maxRingSize,omitempty"`
}

// HealthCheckConfig defines health checking
type HealthCheckConfig struct {
	Protocol           string        `json:"protocol"` // HTTP, gRPC, TCP
	Path               string        `json:"path,omitempty"`
	Port               int32         `json:"port,omitempty"`
	Interval           time.Duration `json:"interval,omitempty"`
	Timeout            time.Duration `json:"timeout,omitempty"`
	HealthyThreshold   int32         `json:"healthyThreshold,omitempty"`
	UnhealthyThreshold int32         `json:"unhealthyThreshold,omitempty"`
	ExpectedStatuses   []int         `json:"expectedStatuses,omitempty"`
}

// CircuitBreakerConfig defines circuit breaker settings
type CircuitBreakerConfig struct {
	MaxConnections     int32         `json:"maxConnections,omitempty"`
	MaxPendingRequests int32         `json:"maxPendingRequests,omitempty"`
	MaxRequests        int32         `json:"maxRequests,omitempty"`
	MaxRetries         int32         `json:"maxRetries,omitempty"`
	ConsecutiveErrors  int32         `json:"consecutiveErrors,omitempty"`
	Interval           time.Duration `json:"interval,omitempty"`
	BaseEjectionTime   time.Duration `json:"baseEjectionTime,omitempty"`
	MaxEjectionPercent int32         `json:"maxEjectionPercent,omitempty"`
}

// ConnectionPoolConfig defines connection pooling
type ConnectionPoolConfig struct {
	MaxConnections     int32         `json:"maxConnections,omitempty"`
	MaxRequestsPerConn int32         `json:"maxRequestsPerConn,omitempty"`
	ConnectTimeout     time.Duration `json:"connectTimeout,omitempty"`
	IdleTimeout        time.Duration `json:"idleTimeout,omitempty"`
	HTTP2              *HTTP2Config  `json:"http2,omitempty"`
}

// HTTP2Config defines HTTP/2 settings
type HTTP2Config struct {
	MaxStreams    int32 `json:"maxStreams,omitempty"`
	InitialWindow int32 `json:"initialWindow,omitempty"`
}

// UpstreamTLSConfig defines upstream TLS
type UpstreamTLSConfig struct {
	Enabled      bool   `json:"enabled"`
	SNI          string `json:"sni,omitempty"`
	VerifyServer bool   `json:"verifyServer,omitempty"`
	CACertRef    string `json:"caCertRef,omitempty"`
	ClientCert   string `json:"clientCert,omitempty"`
	ALPN         string `json:"alpn,omitempty"` // h2, http/1.1
}

// LatticeClusterStatus defines the observed state
type LatticeClusterStatus struct {
	// HealthyEndpoints is the count of healthy endpoints
	HealthyEndpoints int32 `json:"healthyEndpoints"`

	// TotalEndpoints is the total endpoint count
	TotalEndpoints int32 `json:"totalEndpoints"`

	// Phase indicates the cluster phase
	Phase ClusterPhase `json:"phase"`

	// Conditions represent the latest observations
	Conditions []Condition `json:"conditions,omitempty"`

	// LastEndpointUpdate is the last endpoint update time
	LastEndpointUpdate metav1.Time `json:"lastEndpointUpdate,omitempty"`
}

// ClusterPhase represents the cluster lifecycle phase
type ClusterPhase string

const (
	ClusterPhaseReady     ClusterPhase = "Ready"
	ClusterPhaseDegraded  ClusterPhase = "Degraded"
	ClusterPhaseUnhealthy ClusterPhase = "Unhealthy"
)

// LatticePolicy defines traffic policies
type LatticePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LatticePolicySpec   `json:"spec"`
	Status            LatticePolicyStatus `json:"status,omitempty"`
}

// LatticePolicySpec defines the policy configuration
type LatticePolicySpec struct {
	// TargetRef specifies what the policy applies to
	TargetRef PolicyTargetRef `json:"targetRef"`

	// RateLimit defines rate limiting
	RateLimit *RateLimitConfig `json:"rateLimit,omitempty"`

	// Auth defines authentication
	Auth *AuthConfig `json:"auth,omitempty"`

	// CORS defines CORS policy
	CORS *CORSConfig `json:"cors,omitempty"`

	// Fault injection for testing
	Fault *FaultConfig `json:"fault,omitempty"`

	// Timeout defines timeout policy
	Timeout *TimeoutConfig `json:"timeout,omitempty"`
}

// PolicyTargetRef specifies what the policy applies to
type PolicyTargetRef struct {
	Kind      string `json:"kind"` // LatticeProxy, LatticeRoute, LatticeCluster
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
}

// RateLimitConfig defines rate limiting
type RateLimitConfig struct {
	Requests int32         `json:"requests"`
	Window   time.Duration `json:"window"`
	Burst    int32         `json:"burst,omitempty"`
	KeyFunc  string        `json:"keyFunc,omitempty"` // source_ip, header:X-User-ID, path
}

// AuthConfig defines authentication
type AuthConfig struct {
	Type         AuthType          `json:"type"`
	JWTConfig    *JWTAuthConfig    `json:"jwt,omitempty"`
	APIKeyConfig *APIKeyAuthConfig `json:"apiKey,omitempty"`
	OAuthConfig  *OAuthConfig      `json:"oauth,omitempty"`
}

// AuthType defines the authentication type
type AuthType string

const (
	AuthTypeJWT    AuthType = "JWT"
	AuthTypeAPIKey AuthType = "API_KEY"
	AuthTypeOAuth  AuthType = "OAUTH"
	AuthTypeMutual AuthType = "MTLS"
)

// JWTAuthConfig defines JWT authentication
type JWTAuthConfig struct {
	Issuer          string            `json:"issuer"`
	Audience        []string          `json:"audience,omitempty"`
	JWKSUri         string            `json:"jwksUri,omitempty"`
	ClaimsToHeaders map[string]string `json:"claimsToHeaders,omitempty"`
}

// APIKeyAuthConfig defines API key authentication
type APIKeyAuthConfig struct {
	HeaderName string `json:"headerName,omitempty"`
	QueryParam string `json:"queryParam,omitempty"`
	SecretRef  string `json:"secretRef"`
}

// OAuthConfig defines OAuth configuration
type OAuthConfig struct {
	AuthorizationEndpoint string   `json:"authorizationEndpoint"`
	TokenEndpoint         string   `json:"tokenEndpoint"`
	ClientID              string   `json:"clientId"`
	ClientSecretRef       string   `json:"clientSecretRef"`
	Scopes                []string `json:"scopes,omitempty"`
}

// CORSConfig defines CORS policy
type CORSConfig struct {
	AllowOrigins     []string `json:"allowOrigins,omitempty"`
	AllowMethods     []string `json:"allowMethods,omitempty"`
	AllowHeaders     []string `json:"allowHeaders,omitempty"`
	ExposeHeaders    []string `json:"exposeHeaders,omitempty"`
	MaxAge           int32    `json:"maxAge,omitempty"`
	AllowCredentials bool     `json:"allowCredentials,omitempty"`
}

// FaultConfig defines fault injection
type FaultConfig struct {
	Delay *DelayFault `json:"delay,omitempty"`
	Abort *AbortFault `json:"abort,omitempty"`
}

// DelayFault injects latency
type DelayFault struct {
	Duration   time.Duration `json:"duration"`
	Percentage int32         `json:"percentage"`
}

// AbortFault returns errors
type AbortFault struct {
	StatusCode int32 `json:"statusCode"`
	Percentage int32 `json:"percentage"`
}

// TimeoutConfig defines timeout policy
type TimeoutConfig struct {
	Request time.Duration `json:"request,omitempty"`
	Idle    time.Duration `json:"idle,omitempty"`
	Stream  time.Duration `json:"stream,omitempty"`
}

// LatticePolicyStatus defines the observed state
type LatticePolicyStatus struct {
	// Applied indicates if policy is applied
	Applied bool `json:"applied"`

	// Conditions represent the latest observations
	Conditions []Condition `json:"conditions,omitempty"`
}

// Condition represents an observation
type Condition struct {
	Type               string      `json:"type"`
	Status             string      `json:"status"` // True, False, Unknown
	Reason             string      `json:"reason,omitempty"`
	Message            string      `json:"message,omitempty"`
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`
}

// Controller manages Lattice resources
type Controller struct {
	mu           sync.RWMutex
	proxies      map[string]*LatticeProxy
	routes       map[string]*LatticeRoute
	clusters     map[string]*LatticeCluster
	policies     map[string]*LatticePolicy
	watchers     []chan<- Event
	reconcilers  []Reconciler
	eventChan    chan Event
	stopChan     chan struct{}
	syncInterval time.Duration
	logger       *observability.Logger
}

// Event represents a resource change event
type Event struct {
	Type      EventType
	Object    runtime.Object
	OldObject runtime.Object
	Key       string
}

// EventType represents the type of event
type EventType string

const (
	EventAdded    EventType = "ADDED"
	EventModified EventType = "MODIFIED"
	EventDeleted  EventType = "DELETED"
)

// Reconciler handles reconciliation for a resource type
type Reconciler interface {
	Reconcile(ctx context.Context, key string) error
	Name() string
}

// ControllerConfig configures the controller
type ControllerConfig struct {
	SyncInterval           time.Duration
	WorkerCount            int
	RetryBackoff           time.Duration
	MaxRetries             int
	EventChannelBufferSize int // Buffer size for the event channel (default: 1000)
}

// DefaultControllerConfig returns sensible defaults
func DefaultControllerConfig() *ControllerConfig {
	return &ControllerConfig{
		SyncInterval:           30 * time.Second,
		WorkerCount:            4,
		RetryBackoff:           5 * time.Second,
		MaxRetries:             5,
		EventChannelBufferSize: 1000,
	}
}

// NewController creates a new controller
func NewController(config *ControllerConfig) *Controller {
	if config == nil {
		config = DefaultControllerConfig()
	}

	// Ensure valid buffer size
	bufferSize := config.EventChannelBufferSize
	if bufferSize <= 0 {
		bufferSize = 1000
	}

	return &Controller{
		proxies:      make(map[string]*LatticeProxy),
		routes:       make(map[string]*LatticeRoute),
		clusters:     make(map[string]*LatticeCluster),
		policies:     make(map[string]*LatticePolicy),
		watchers:     make([]chan<- Event, 0),
		reconcilers:  make([]Reconciler, 0),
		eventChan:    make(chan Event, bufferSize),
		stopChan:     make(chan struct{}),
		syncInterval: config.SyncInterval,
		logger:       observability.NewLogger(observability.LevelInfo),
	}
}

// Start starts the controller
func (c *Controller) Start(ctx context.Context) error {
	go c.runEventLoop(ctx)
	go c.runPeriodicSync(ctx)
	return nil
}

// Stop stops the controller
func (c *Controller) Stop() {
	close(c.stopChan)
}

func (c *Controller) runEventLoop(ctx context.Context) {
	for {
		select {
		case event := <-c.eventChan:
			c.handleEvent(ctx, event)
		case <-ctx.Done():
			return
		case <-c.stopChan:
			return
		}
	}
}

func (c *Controller) runPeriodicSync(ctx context.Context) {
	ticker := time.NewTicker(c.syncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.syncAll(ctx)
		case <-ctx.Done():
			return
		case <-c.stopChan:
			return
		}
	}
}

func (c *Controller) handleEvent(ctx context.Context, event Event) {
	// Notify watchers
	c.mu.RLock()
	watchers := make([]chan<- Event, len(c.watchers))
	copy(watchers, c.watchers)
	c.mu.RUnlock()

	for _, w := range watchers {
		select {
		case w <- event:
		default:
			// Drop if watcher is not ready
		}
	}

	// Run reconcilers
	for _, r := range c.reconcilers {
		if err := r.Reconcile(ctx, event.Key); err != nil {
			c.logger.Error("reconciler error", map[string]any{
				"reconciler": r.Name(),
				"key":        event.Key,
				"error":      err.Error(),
			})
		}
	}
}

func (c *Controller) syncAll(ctx context.Context) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for key := range c.proxies {
		for _, r := range c.reconcilers {
			if err := r.Reconcile(ctx, key); err != nil {
				c.logger.Error("sync reconciler error", map[string]any{
					"reconciler": r.Name(),
					"key":        key,
					"error":      err.Error(),
				})
			}
		}
	}
}

// AddReconciler adds a reconciler
func (c *Controller) AddReconciler(r Reconciler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reconcilers = append(c.reconcilers, r)
}

// Watch returns a channel for watching events
func (c *Controller) Watch() <-chan Event {
	ch := make(chan Event, 100)
	c.mu.Lock()
	c.watchers = append(c.watchers, ch)
	c.mu.Unlock()
	return ch
}

// Proxy CRUD operations

// CreateProxy creates a new proxy
func (c *Controller) CreateProxy(proxy *LatticeProxy) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(proxy.Namespace, proxy.Name)
	if _, exists := c.proxies[key]; exists {
		return fmt.Errorf("proxy %s already exists", key)
	}

	proxy.Status.Phase = ProxyPhasePending
	c.proxies[key] = proxy

	c.eventChan <- Event{
		Type:   EventAdded,
		Object: proxy,
		Key:    key,
	}

	return nil
}

// GetProxy gets a proxy
func (c *Controller) GetProxy(namespace, name string) (*LatticeProxy, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := resourceKey(namespace, name)
	proxy, exists := c.proxies[key]
	if !exists {
		return nil, fmt.Errorf("proxy %s not found", key)
	}

	return proxy, nil
}

// UpdateProxy updates a proxy
func (c *Controller) UpdateProxy(proxy *LatticeProxy) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(proxy.Namespace, proxy.Name)
	old, exists := c.proxies[key]
	if !exists {
		return fmt.Errorf("proxy %s not found", key)
	}

	c.proxies[key] = proxy

	c.eventChan <- Event{
		Type:      EventModified,
		Object:    proxy,
		OldObject: old,
		Key:       key,
	}

	return nil
}

// DeleteProxy deletes a proxy
func (c *Controller) DeleteProxy(namespace, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(namespace, name)
	proxy, exists := c.proxies[key]
	if !exists {
		return fmt.Errorf("proxy %s not found", key)
	}

	delete(c.proxies, key)

	c.eventChan <- Event{
		Type:   EventDeleted,
		Object: proxy,
		Key:    key,
	}

	return nil
}

// ListProxies lists all proxies
func (c *Controller) ListProxies(namespace string) []*LatticeProxy {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticeProxy
	for _, proxy := range c.proxies {
		if namespace == "" || proxy.Namespace == namespace {
			result = append(result, proxy)
		}
	}

	return result
}

// Route CRUD operations

// CreateRoute creates a new route
func (c *Controller) CreateRoute(route *LatticeRoute) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(route.Namespace, route.Name)
	if _, exists := c.routes[key]; exists {
		return fmt.Errorf("route %s already exists", key)
	}

	c.routes[key] = route

	c.eventChan <- Event{
		Type:   EventAdded,
		Object: route,
		Key:    key,
	}

	return nil
}

// GetRoute gets a route
func (c *Controller) GetRoute(namespace, name string) (*LatticeRoute, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := resourceKey(namespace, name)
	route, exists := c.routes[key]
	if !exists {
		return nil, fmt.Errorf("route %s not found", key)
	}

	return route, nil
}

// UpdateRoute updates a route
func (c *Controller) UpdateRoute(route *LatticeRoute) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(route.Namespace, route.Name)
	old, exists := c.routes[key]
	if !exists {
		return fmt.Errorf("route %s not found", key)
	}

	c.routes[key] = route

	c.eventChan <- Event{
		Type:      EventModified,
		Object:    route,
		OldObject: old,
		Key:       key,
	}

	return nil
}

// DeleteRoute deletes a route
func (c *Controller) DeleteRoute(namespace, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(namespace, name)
	route, exists := c.routes[key]
	if !exists {
		return fmt.Errorf("route %s not found", key)
	}

	delete(c.routes, key)

	c.eventChan <- Event{
		Type:   EventDeleted,
		Object: route,
		Key:    key,
	}

	return nil
}

// ListRoutes lists all routes
func (c *Controller) ListRoutes(namespace string) []*LatticeRoute {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticeRoute
	for _, route := range c.routes {
		if namespace == "" || route.Namespace == namespace {
			result = append(result, route)
		}
	}

	return result
}

// Cluster CRUD operations

// CreateCluster creates a new cluster
func (c *Controller) CreateCluster(cluster *LatticeCluster) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(cluster.Namespace, cluster.Name)
	if _, exists := c.clusters[key]; exists {
		return fmt.Errorf("cluster %s already exists", key)
	}

	cluster.Status.Phase = ClusterPhaseReady
	c.clusters[key] = cluster

	c.eventChan <- Event{
		Type:   EventAdded,
		Object: cluster,
		Key:    key,
	}

	return nil
}

// GetCluster gets a cluster
func (c *Controller) GetCluster(namespace, name string) (*LatticeCluster, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := resourceKey(namespace, name)
	cluster, exists := c.clusters[key]
	if !exists {
		return nil, fmt.Errorf("cluster %s not found", key)
	}

	return cluster, nil
}

// UpdateCluster updates a cluster
func (c *Controller) UpdateCluster(cluster *LatticeCluster) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(cluster.Namespace, cluster.Name)
	old, exists := c.clusters[key]
	if !exists {
		return fmt.Errorf("cluster %s not found", key)
	}

	c.clusters[key] = cluster

	c.eventChan <- Event{
		Type:      EventModified,
		Object:    cluster,
		OldObject: old,
		Key:       key,
	}

	return nil
}

// DeleteCluster deletes a cluster
func (c *Controller) DeleteCluster(namespace, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(namespace, name)
	cluster, exists := c.clusters[key]
	if !exists {
		return fmt.Errorf("cluster %s not found", key)
	}

	delete(c.clusters, key)

	c.eventChan <- Event{
		Type:   EventDeleted,
		Object: cluster,
		Key:    key,
	}

	return nil
}

// ListClusters lists all clusters
func (c *Controller) ListClusters(namespace string) []*LatticeCluster {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticeCluster
	for _, cluster := range c.clusters {
		if namespace == "" || cluster.Namespace == namespace {
			result = append(result, cluster)
		}
	}

	return result
}

// Policy CRUD operations

// CreatePolicy creates a new policy
func (c *Controller) CreatePolicy(policy *LatticePolicy) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(policy.Namespace, policy.Name)
	if _, exists := c.policies[key]; exists {
		return fmt.Errorf("policy %s already exists", key)
	}

	c.policies[key] = policy

	c.eventChan <- Event{
		Type:   EventAdded,
		Object: policy,
		Key:    key,
	}

	return nil
}

// GetPolicy gets a policy
func (c *Controller) GetPolicy(namespace, name string) (*LatticePolicy, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := resourceKey(namespace, name)
	policy, exists := c.policies[key]
	if !exists {
		return nil, fmt.Errorf("policy %s not found", key)
	}

	return policy, nil
}

// UpdatePolicy updates a policy
func (c *Controller) UpdatePolicy(policy *LatticePolicy) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(policy.Namespace, policy.Name)
	old, exists := c.policies[key]
	if !exists {
		return fmt.Errorf("policy %s not found", key)
	}

	c.policies[key] = policy

	c.eventChan <- Event{
		Type:      EventModified,
		Object:    policy,
		OldObject: old,
		Key:       key,
	}

	return nil
}

// DeletePolicy deletes a policy
func (c *Controller) DeletePolicy(namespace, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := resourceKey(namespace, name)
	policy, exists := c.policies[key]
	if !exists {
		return fmt.Errorf("policy %s not found", key)
	}

	delete(c.policies, key)

	c.eventChan <- Event{
		Type:   EventDeleted,
		Object: policy,
		Key:    key,
	}

	return nil
}

// ListPolicies lists all policies
func (c *Controller) ListPolicies(namespace string) []*LatticePolicy {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticePolicy
	for _, policy := range c.policies {
		if namespace == "" || policy.Namespace == namespace {
			result = append(result, policy)
		}
	}

	return result
}

// GetRoutesForProxy returns all routes targeting a specific proxy
func (c *Controller) GetRoutesForProxy(proxyRef string) []*LatticeRoute {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticeRoute
	for _, route := range c.routes {
		if route.Spec.ProxyRef == proxyRef {
			result = append(result, route)
		}
	}

	return result
}

// GetPoliciesForTarget returns all policies for a target
func (c *Controller) GetPoliciesForTarget(kind, name string) []*LatticePolicy {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var result []*LatticePolicy
	for _, policy := range c.policies {
		if policy.Spec.TargetRef.Kind == kind && policy.Spec.TargetRef.Name == name {
			result = append(result, policy)
		}
	}

	return result
}

// Helper functions

func resourceKey(namespace, name string) string {
	if namespace == "" {
		namespace = "default"
	}
	return namespace + "/" + name
}

// ProxyReconciler reconciles LatticeProxy resources
type ProxyReconciler struct {
	controller *Controller
}

// NewProxyReconciler creates a new proxy reconciler
func NewProxyReconciler(controller *Controller) *ProxyReconciler {
	return &ProxyReconciler{controller: controller}
}

// Name returns the reconciler name
func (r *ProxyReconciler) Name() string {
	return "ProxyReconciler"
}

// Reconcile reconciles a proxy
func (r *ProxyReconciler) Reconcile(ctx context.Context, key string) error {
	// Get the proxy
	parts := splitKey(key)
	if len(parts) != 2 {
		return fmt.Errorf("invalid key: %s", key)
	}

	proxy, err := r.controller.GetProxy(parts[0], parts[1])
	if err != nil {
		// Proxy was deleted
		return nil
	}

	// Update status based on current state
	routes := r.controller.GetRoutesForProxy(proxy.Name)
	policies := r.controller.GetPoliciesForTarget("LatticeProxy", proxy.Name)

	// Determine phase based on configuration
	if proxy.Spec.Replicas > 0 && len(routes) > 0 {
		proxy.Status.Phase = ProxyPhaseRunning
		proxy.Status.ReadyReplicas = proxy.Spec.Replicas
	} else if proxy.Spec.Replicas == 0 {
		proxy.Status.Phase = ProxyPhasePending
	}

	// Update conditions
	proxy.Status.Conditions = []Condition{
		{
			Type:               "Ready",
			Status:             "True",
			Reason:             "ProxyReady",
			Message:            fmt.Sprintf("Proxy has %d routes and %d policies", len(routes), len(policies)),
			LastTransitionTime: metav1.Now(),
		},
	}

	return r.controller.UpdateProxy(proxy)
}

func splitKey(key string) []string {
	for i := 0; i < len(key); i++ {
		if key[i] == '/' {
			return []string{key[:i], key[i+1:]}
		}
	}
	return []string{"default", key}
}

// RouteReconciler reconciles LatticeRoute resources
type RouteReconciler struct {
	controller *Controller
}

// NewRouteReconciler creates a new route reconciler
func NewRouteReconciler(controller *Controller) *RouteReconciler {
	return &RouteReconciler{controller: controller}
}

// Name returns the reconciler name
func (r *RouteReconciler) Name() string {
	return "RouteReconciler"
}

// Reconcile reconciles a route
func (r *RouteReconciler) Reconcile(ctx context.Context, key string) error {
	parts := splitKey(key)
	if len(parts) != 2 {
		return fmt.Errorf("invalid key: %s", key)
	}

	route, err := r.controller.GetRoute(parts[0], parts[1])
	if err != nil {
		return nil
	}

	// Check if target proxy exists
	_, err = r.controller.GetProxy(route.Namespace, route.Spec.ProxyRef)
	route.Status.Attached = err == nil

	// Count endpoints from clusters
	var endpointCount int32
	for _, rr := range route.Spec.Routes {
		if rr.Action.ClusterRef != "" {
			cluster, err := r.controller.GetCluster(route.Namespace, rr.Action.ClusterRef)
			if err == nil {
				endpointCount += cluster.Status.TotalEndpoints
			}
		}
		for _, wc := range rr.Action.WeightedClusters {
			cluster, err := r.controller.GetCluster(route.Namespace, wc.ClusterRef)
			if err == nil {
				endpointCount += cluster.Status.TotalEndpoints
			}
		}
	}
	route.Status.Endpoints = endpointCount

	// Update conditions
	status := "True"
	reason := "RouteAttached"
	message := "Route is attached to proxy"
	if !route.Status.Attached {
		status = "False"
		reason = "ProxyNotFound"
		message = "Target proxy not found"
	}

	route.Status.Conditions = []Condition{
		{
			Type:               "Attached",
			Status:             status,
			Reason:             reason,
			Message:            message,
			LastTransitionTime: metav1.Now(),
		},
	}

	return r.controller.UpdateRoute(route)
}

// ClusterReconciler reconciles LatticeCluster resources
type ClusterReconciler struct {
	controller *Controller
}

// NewClusterReconciler creates a new cluster reconciler
func NewClusterReconciler(controller *Controller) *ClusterReconciler {
	return &ClusterReconciler{controller: controller}
}

// Name returns the reconciler name
func (r *ClusterReconciler) Name() string {
	return "ClusterReconciler"
}

// Reconcile reconciles a cluster
func (r *ClusterReconciler) Reconcile(ctx context.Context, key string) error {
	parts := splitKey(key)
	if len(parts) != 2 {
		return fmt.Errorf("invalid key: %s", key)
	}

	cluster, err := r.controller.GetCluster(parts[0], parts[1])
	if err != nil {
		return nil
	}

	// Calculate endpoint counts
	switch cluster.Spec.DiscoveryType {
	case DiscoveryStatic:
		cluster.Status.TotalEndpoints = int32(len(cluster.Spec.Endpoints))
		cluster.Status.HealthyEndpoints = cluster.Status.TotalEndpoints // Assume all healthy for static
	case DiscoveryKubernetes, DiscoveryEDS:
		// Would query Kubernetes API for endpoint counts
		// For now, just set to 0
		cluster.Status.TotalEndpoints = 0
		cluster.Status.HealthyEndpoints = 0
	}

	// Update phase
	if cluster.Status.HealthyEndpoints == 0 {
		cluster.Status.Phase = ClusterPhaseUnhealthy
	} else if cluster.Status.HealthyEndpoints < cluster.Status.TotalEndpoints {
		cluster.Status.Phase = ClusterPhaseDegraded
	} else {
		cluster.Status.Phase = ClusterPhaseReady
	}

	cluster.Status.LastEndpointUpdate = metav1.Now()

	// Update conditions
	status := "True"
	if cluster.Status.Phase != ClusterPhaseReady {
		status = "False"
	}

	cluster.Status.Conditions = []Condition{
		{
			Type:               "Ready",
			Status:             status,
			Reason:             string(cluster.Status.Phase),
			Message:            fmt.Sprintf("%d/%d endpoints healthy", cluster.Status.HealthyEndpoints, cluster.Status.TotalEndpoints),
			LastTransitionTime: metav1.Now(),
		},
	}

	return r.controller.UpdateCluster(cluster)
}

// Webhook provides admission webhooks for validation
type Webhook struct {
	controller *Controller
}

// NewWebhook creates a new webhook handler
func NewWebhook(controller *Controller) *Webhook {
	return &Webhook{controller: controller}
}

// ValidateProxy validates a proxy resource
func (w *Webhook) ValidateProxy(proxy *LatticeProxy) error {
	if proxy.Spec.Replicas < 0 {
		return fmt.Errorf("replicas must be non-negative")
	}

	if proxy.Spec.Port != 0 && (proxy.Spec.Port < 1 || proxy.Spec.Port > 65535) {
		return fmt.Errorf("port must be between 1 and 65535")
	}

	return nil
}

// ValidateRoute validates a route resource
func (w *Webhook) ValidateRoute(route *LatticeRoute) error {
	if route.Spec.ProxyRef == "" {
		return fmt.Errorf("proxyRef is required")
	}

	if len(route.Spec.Routes) == 0 {
		return fmt.Errorf("at least one route rule is required")
	}

	for i, r := range route.Spec.Routes {
		if r.Name == "" {
			return fmt.Errorf("route[%d].name is required", i)
		}

		// Validate action has at least one target
		if r.Action.ClusterRef == "" && len(r.Action.WeightedClusters) == 0 &&
			r.Action.Redirect == nil && r.Action.DirectResponse == nil {
			return fmt.Errorf("route[%d].action must have a target", i)
		}
	}

	return nil
}

// ValidateCluster validates a cluster resource
func (w *Webhook) ValidateCluster(cluster *LatticeCluster) error {
	switch cluster.Spec.DiscoveryType {
	case DiscoveryStatic:
		if len(cluster.Spec.Endpoints) == 0 {
			return fmt.Errorf("static discovery requires at least one endpoint")
		}
	case DiscoveryKubernetes, DiscoveryEDS:
		if cluster.Spec.ServiceRef == nil {
			return fmt.Errorf("kubernetes/EDS discovery requires serviceRef")
		}
	case DiscoveryDNS:
		if len(cluster.Spec.Endpoints) == 0 {
			return fmt.Errorf("DNS discovery requires at least one endpoint with DNS name")
		}
	default:
		return fmt.Errorf("unknown discovery type: %s", cluster.Spec.DiscoveryType)
	}

	return nil
}

// ValidatePolicy validates a policy resource
func (w *Webhook) ValidatePolicy(policy *LatticePolicy) error {
	if policy.Spec.TargetRef.Kind == "" || policy.Spec.TargetRef.Name == "" {
		return fmt.Errorf("targetRef.kind and targetRef.name are required")
	}

	// Validate target kind
	switch policy.Spec.TargetRef.Kind {
	case "LatticeProxy", "LatticeRoute", "LatticeCluster":
		// Valid
	default:
		return fmt.Errorf("invalid targetRef.kind: %s", policy.Spec.TargetRef.Kind)
	}

	return nil
}

// Watcher implements resource watching
type Watcher struct {
	eventChan chan Event
	stopChan  chan struct{}
}

// NewWatcher creates a new watcher
func NewWatcher(source <-chan Event) *Watcher {
	w := &Watcher{
		eventChan: make(chan Event, 100),
		stopChan:  make(chan struct{}),
	}

	go func() {
		for {
			select {
			case e, ok := <-source:
				if !ok {
					return
				}
				select {
				case w.eventChan <- e:
				case <-w.stopChan:
					return
				}
			case <-w.stopChan:
				return
			}
		}
	}()

	return w
}

// ResultChan returns the event channel
func (w *Watcher) ResultChan() <-chan Event {
	return w.eventChan
}

// Stop stops the watcher
func (w *Watcher) Stop() {
	close(w.stopChan)
}

// deepCopyViaJSON performs a deep copy by JSON round-tripping.
// Returns a zero-value copy on failure instead of panicking, so that
// Kubernetes controller reconciliation loops are not crashed by
// serialization errors.
func deepCopyViaJSON[T any](src *T, typeName string) *T {
	data, err := json.Marshal(src)
	if err != nil {
		pkgLogger.Error("deep copy marshal failed", map[string]any{"type": typeName, "error": err.Error()})
		var zero T
		return &zero
	}
	var cp T
	if err := json.Unmarshal(data, &cp); err != nil {
		pkgLogger.Error("deep copy unmarshal failed", map[string]any{"type": typeName, "error": err.Error()})
		var zero T
		return &zero
	}
	return &cp
}

// Implement runtime.Object for our CRD types
func (p *LatticeProxy) GetObjectKind() schema.ObjectKind   { return &p.TypeMeta }
func (p *LatticeProxy) DeepCopyObject() runtime.Object     { return deepCopyViaJSON(p, "LatticeProxy") }
func (r *LatticeRoute) GetObjectKind() schema.ObjectKind   { return &r.TypeMeta }
func (r *LatticeRoute) DeepCopyObject() runtime.Object     { return deepCopyViaJSON(r, "LatticeRoute") }
func (c *LatticeCluster) GetObjectKind() schema.ObjectKind { return &c.TypeMeta }
func (c *LatticeCluster) DeepCopyObject() runtime.Object   { return deepCopyViaJSON(c, "LatticeCluster") }
func (p *LatticePolicy) GetObjectKind() schema.ObjectKind  { return &p.TypeMeta }
func (p *LatticePolicy) DeepCopyObject() runtime.Object    { return deepCopyViaJSON(p, "LatticePolicy") }
