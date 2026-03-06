// Package types defines core types used throughout Lattice.
package types

import (
	"context"
	"crypto/tls"
	"net/http"
	"time"
)

// Protocol represents the network protocol type.
type Protocol int

const (
	// ProtocolHTTP1 represents HTTP/1.1 protocol.
	ProtocolHTTP1 Protocol = iota
	// ProtocolHTTP2 represents HTTP/2 protocol.
	ProtocolHTTP2
	// ProtocolGRPC represents gRPC protocol (over HTTP/2).
	ProtocolGRPC
	// ProtocolTCP represents raw TCP protocol.
	ProtocolTCP
	// ProtocolHTTP3 represents HTTP/3 (QUIC) protocol.
	ProtocolHTTP3
	// ProtocolWebSocket represents WebSocket protocol.
	ProtocolWebSocket
)

// String returns the human-readable name of the protocol.
func (p Protocol) String() string {
	switch p {
	case ProtocolHTTP1:
		return "HTTP/1.1"
	case ProtocolHTTP2:
		return "HTTP/2"
	case ProtocolGRPC:
		return "gRPC"
	case ProtocolTCP:
		return "TCP"
	case ProtocolHTTP3:
		return "HTTP/3"
	case ProtocolWebSocket:
		return "WebSocket"
	default:
		return "Unknown"
	}
}

// ListenerConfig defines configuration for a listener.
type ListenerConfig struct {
	Name         string
	Address      string
	Port         uint16
	Protocol     Protocol
	TLS          *TLSConfig
	FilterChains []string
}

// TLSConfig holds TLS/mTLS configuration.
type TLSConfig struct {
	CertFile          string
	KeyFile           string
	CAFile            string
	RequireClientCert bool
	ALPNProtocols     []string
	MinVersion        uint16
	MaxVersion        uint16
	RotationInterval  time.Duration
}

// LoadCertificate loads the TLS certificate from files.
func (c *TLSConfig) LoadCertificate() (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// RouteConfig defines a routing rule.
type RouteConfig struct {
	Name           string
	Match          *RouteMatch
	Action         *RouteAction
	Filters        []string
	FilterChain    string // named filter chain to apply; empty means "default"
	RequestTimeout time.Duration
	IdleTimeout    time.Duration
	RetryPolicy    *RetryPolicy
}

// RouteMatch specifies matching criteria.
type RouteMatch struct {
	PathPrefix      string
	PathExact       string
	PathRegex       string
	Headers         map[string]string
	HeaderRegex     map[string]string
	Methods         []string
	QueryParams     map[string]string
	QueryParamRegex map[string]string
}

// RouteAction defines what happens when a route matches.
type RouteAction struct {
	Cluster          string
	WeightedClusters []WeightedCluster
	HostRewrite      string
	PrefixRewrite    string
	Timeout          time.Duration
}

// WeightedCluster for traffic splitting.
type WeightedCluster struct {
	Name   string
	Weight uint32
}

// RetryPolicy configures request retry behavior.
type RetryPolicy struct {
	NumRetries           uint32
	RetryOn              []string // 5xx, gateway-error, connect-failure, reset, retriable-status-codes
	PerTryTimeout        time.Duration
	RetryBackoff         *BackoffConfig
	RetriableStatusCodes []int // status codes for "retriable-status-codes" condition
}

// BackoffConfig for retry backoff.
type BackoffConfig struct {
	BaseInterval time.Duration
	MaxInterval  time.Duration
}

// ClusterConfig defines an upstream cluster.
type ClusterConfig struct {
	Name               string
	Type               ClusterType
	LoadBalancer       LoadBalancerType
	LocalZone          string            // Local zone for zone-aware load balancing
	HashPolicy         *HashPolicyConfig // Hash policy for ring hash load balancing
	ConnectTimeout     time.Duration
	IdleTimeout        time.Duration
	MaxConnections     uint32
	MaxPendingRequests uint32
	MaxRequests        uint32
	MaxRetries         uint32
	CircuitBreaker     *CircuitBreakerConfig
	HealthCheck        *HealthCheckConfig
	Endpoints          []EndpointConfig
	TLS                *TLSConfig // TLS configuration for upstream connections
}

// HashPolicyConfig defines how to extract a key for consistent hashing.
type HashPolicyConfig struct {
	// Type specifies the hash policy type (header, cookie, source_ip, query_param)
	Type HashPolicyType
	// HeaderName is the header name when Type is HashPolicyHeader
	HeaderName string
	// CookieName is the cookie name when Type is HashPolicyCookie
	CookieName string
	// QueryParamName is the query parameter name when Type is HashPolicyQueryParam
	QueryParamName string
	// Terminal if true, stops hash key search on first match (default: true)
	Terminal bool
}

// HashPolicyType defines the type of hash key extraction.
type HashPolicyType int

const (
	// HashPolicySourceIP uses the client IP address as the hash key
	HashPolicySourceIP HashPolicyType = iota
	// HashPolicyHeader uses a request header value as the hash key
	HashPolicyHeader
	// HashPolicyCookie uses a cookie value as the hash key
	HashPolicyCookie
	// HashPolicyQueryParam uses a query parameter value as the hash key
	HashPolicyQueryParam
)

// String returns the string representation of the hash policy type.
func (t HashPolicyType) String() string {
	switch t {
	case HashPolicySourceIP:
		return "source_ip"
	case HashPolicyHeader:
		return "header"
	case HashPolicyCookie:
		return "cookie"
	case HashPolicyQueryParam:
		return "query_param"
	default:
		return "unknown"
	}
}

// ClusterType defines how endpoints are discovered.
type ClusterType int

const (
	// ClusterTypeStatic uses a fixed list of endpoints configured at startup.
	ClusterTypeStatic ClusterType = iota
	// ClusterTypeStrictDNS resolves endpoints via DNS and monitors for changes.
	ClusterTypeStrictDNS
	// ClusterTypeLogicalDNS uses DNS but only resolves on connection failure.
	ClusterTypeLogicalDNS
	// ClusterTypeEDS discovers endpoints via the Endpoint Discovery Service (xDS).
	ClusterTypeEDS
)

// String returns the string representation of the cluster type.
func (t ClusterType) String() string {
	switch t {
	case ClusterTypeStatic:
		return "STATIC"
	case ClusterTypeStrictDNS:
		return "STRICT_DNS"
	case ClusterTypeLogicalDNS:
		return "LOGICAL_DNS"
	case ClusterTypeEDS:
		return "EDS"
	default:
		return "UNKNOWN"
	}
}

// LoadBalancerType defines the load balancing algorithm.
type LoadBalancerType int

const (
	// LoadBalancerRoundRobin distributes requests evenly across endpoints in order.
	LoadBalancerRoundRobin LoadBalancerType = iota
	// LoadBalancerLeastRequest routes to the endpoint with the fewest active requests.
	LoadBalancerLeastRequest
	// LoadBalancerRandom selects a random endpoint for each request.
	LoadBalancerRandom
	// LoadBalancerRingHash uses consistent hashing for session affinity.
	LoadBalancerRingHash
	// LoadBalancerMaglev uses Maglev consistent hashing for minimal disruption on changes.
	LoadBalancerMaglev
	// LoadBalancerWeightedRoundRobin distributes requests proportionally to endpoint weights.
	LoadBalancerWeightedRoundRobin
)

// String returns the string representation of the load balancer type.
func (t LoadBalancerType) String() string {
	switch t {
	case LoadBalancerRoundRobin:
		return "round_robin"
	case LoadBalancerLeastRequest:
		return "least_request"
	case LoadBalancerRandom:
		return "random"
	case LoadBalancerRingHash:
		return "ring_hash"
	case LoadBalancerMaglev:
		return "maglev"
	case LoadBalancerWeightedRoundRobin:
		return "weighted_round_robin"
	default:
		return "unknown"
	}
}

// CircuitBreakerConfig for circuit breaker settings.
type CircuitBreakerConfig struct {
	MaxConnections     uint32
	MaxPendingRequests uint32
	MaxRequests        uint32
	MaxRetries         uint32
}

// HealthCheckConfig for active health checking.
type HealthCheckConfig struct {
	Timeout            time.Duration
	Interval           time.Duration
	UnhealthyThreshold uint32
	HealthyThreshold   uint32
	HTTP               *HTTPHealthCheck
	GRPC               *GRPCHealthCheck
	TCP                *TCPHealthCheck
}

// HTTPHealthCheck for HTTP health checks.
type HTTPHealthCheck struct {
	Path               string
	Host               string
	ExpectedStatus     []int
	Scheme             string // "http" or "https"; defaults to "http" if empty
	InsecureSkipVerify bool   // Skip TLS certificate verification for HTTPS checks
}

// GRPCHealthCheck for gRPC health checks.
type GRPCHealthCheck struct {
	ServiceName string
}

// TCPHealthCheck for TCP health checks.
type TCPHealthCheck struct {
	Send    []byte
	Receive []byte
}

// EndpointConfig defines a single upstream endpoint.
type EndpointConfig struct {
	Address  string
	Port     uint16
	Weight   uint32
	Zone     string // locality zone for zone-aware routing
	Metadata map[string]string
}

// RequestContext carries request-scoped data through the filter chain.
// It is created at the start of request processing and passed to each filter.
type RequestContext struct {
	Context   context.Context // stdlib context for cancellation and deadlines
	Request   *http.Request   // the original client request
	Response  *http.Response  // the upstream response (nil until forwarding completes)
	Upstream  *Upstream       // the selected upstream endpoint
	Route     *RouteConfig    // the matched route configuration
	Cluster   *ClusterConfig  // the target cluster configuration
	StartTime time.Time       // when request processing began
	Metadata  map[string]any  // arbitrary per-request metadata for filter communication
	Span      any             // OpenTelemetry span (trace.Span), typed as any to avoid import
}

// Upstream represents an upstream connection.
type Upstream struct {
	Address   string
	Port      uint16
	Protocol  Protocol
	TLSConfig *tls.Config
	Weight    uint32
	Healthy   bool
	Metadata  map[string]string
}

// FilterStatus controls filter chain execution.
type FilterStatus int

const (
	// FilterContinue indicates the filter chain should continue to the next filter.
	FilterContinue FilterStatus = iota
	// FilterStop indicates the filter chain should stop; the current filter's response is final.
	FilterStop
	// FilterStopAndBuffer indicates the filter chain should stop and buffer the response.
	FilterStopAndBuffer
)

// Filter defines the interface for request/response processing in the filter chain.
// Filters are executed in order on requests and in reverse order on responses.
// If a filter returns FilterStop, no subsequent filters are invoked.
// Implementations must be safe for concurrent use.
type Filter interface {
	Name() string
	OnRequest(ctx context.Context, reqCtx *RequestContext) FilterStatus
	OnResponse(ctx context.Context, reqCtx *RequestContext) FilterStatus
}

// VirtualHost groups routes by domain.
type VirtualHost struct {
	Name    string
	Domains []string
	Routes  []*RouteConfig
}
