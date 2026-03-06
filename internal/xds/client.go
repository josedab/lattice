package xds

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// xDS resource type URLs.
const (
	ListenerType = "type.googleapis.com/envoy.config.listener.v3.Listener"
	RouteType    = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"
	ClusterType  = "type.googleapis.com/envoy.config.cluster.v3.Cluster"
	EndpointType = "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment"
	SecretType   = "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret"
)

// Client manages xDS communication with the control plane.
type Client struct {
	config    *Config
	conn      *grpc.ClientConn
	stream    grpc.ClientStream
	resources *ResourceCache
	callbacks Callbacks
	mu        sync.RWMutex
	stop      chan struct{}
	wg        sync.WaitGroup

	// Incremental xDS support
	subscriptions *SubscriptionManager
	deltaEnabled  bool
}

// Config configures the xDS client.
type Config struct {
	// Control plane address
	ControlPlaneAddr string

	// Node identification
	NodeID      string
	NodeCluster string
	NodeZone    string

	// TLS configuration
	TLSConfig *tls.Config

	// Reconnection settings
	ReconnectBackoff    time.Duration
	MaxReconnectBackoff time.Duration

	// Initial resource names to subscribe to
	InitialListeners []string
	InitialRoutes    []string
	InitialClusters  []string
	InitialEndpoints []string
	InitialSecrets   []string

	// Delta/Incremental xDS settings
	DeltaEnabled bool // Enable incremental xDS (Delta Discovery Service)
}

// Callbacks defines callbacks for xDS updates.
type Callbacks interface {
	OnListenerUpdate(listeners []*ListenerResource)
	OnRouteUpdate(routes []*RouteResource)
	OnClusterUpdate(clusters []*ClusterResource)
	OnEndpointUpdate(endpoints []*EndpointResource)
	OnSecretUpdate(secrets []*SecretResource)
	OnError(err error)
}

// Resource types for parsed xDS resources.

// ListenerResource represents a parsed LDS resource.
type ListenerResource struct {
	Name         string
	Address      string
	Port         uint32
	FilterChains []FilterChainResource
}

// FilterChainResource represents a filter chain.
type FilterChainResource struct {
	Name    string
	Filters []string
	TLS     *TLSResource
}

// TLSResource represents TLS configuration.
type TLSResource struct {
	RequireClientCert bool
	CommonTLSContext  *CommonTLSContext
}

// CommonTLSContext represents common TLS settings.
type CommonTLSContext struct {
	TLSCertificates   []TLSCertificate
	ValidationContext *CertificateValidationContext
}

// TLSCertificate represents a TLS certificate.
type TLSCertificate struct {
	CertificateChain string
	PrivateKey       string
}

// CertificateValidationContext for CA validation.
type CertificateValidationContext struct {
	TrustedCA string
}

// RouteResource represents a parsed RDS resource.
type RouteResource struct {
	Name         string
	VirtualHosts []VirtualHostResource
}

// VirtualHostResource represents a virtual host.
type VirtualHostResource struct {
	Name    string
	Domains []string
	Routes  []RouteConfigResource
}

// RouteConfigResource represents a route.
type RouteConfigResource struct {
	Match  RouteMatchResource
	Action RouteActionResource
}

// RouteMatchResource represents route matching criteria.
type RouteMatchResource struct {
	PathPrefix string
	PathExact  string
	Headers    map[string]string
}

// RouteActionResource represents a route action.
type RouteActionResource struct {
	Cluster          string
	WeightedClusters []WeightedClusterResource
	Timeout          time.Duration
}

// WeightedClusterResource represents a weighted cluster.
type WeightedClusterResource struct {
	Name   string
	Weight uint32
}

// ClusterResource represents a parsed CDS resource.
type ClusterResource struct {
	Name            string
	Type            string // STATIC, STRICT_DNS, LOGICAL_DNS, EDS
	LBPolicy        string
	ConnectTimeout  time.Duration
	CircuitBreakers *CircuitBreakersResource
	HealthChecks    []HealthCheckResource
	LoadAssignment  *LoadAssignmentResource
}

// CircuitBreakersResource represents circuit breaker config.
type CircuitBreakersResource struct {
	MaxConnections     uint32
	MaxPendingRequests uint32
	MaxRequests        uint32
	MaxRetries         uint32
}

// HealthCheckResource represents health check config.
type HealthCheckResource struct {
	Timeout            time.Duration
	Interval           time.Duration
	UnhealthyThreshold uint32
	HealthyThreshold   uint32
	HTTPPath           string
	GRPCServiceName    string
}

// LoadAssignmentResource represents endpoint assignment.
type LoadAssignmentResource struct {
	ClusterName string
	Endpoints   []LocalityEndpointsResource
}

// LocalityEndpointsResource represents endpoints in a locality.
type LocalityEndpointsResource struct {
	Locality  LocalityResource
	Endpoints []EndpointResource
}

// LocalityResource represents a locality.
type LocalityResource struct {
	Region  string
	Zone    string
	SubZone string
}

// EndpointResource represents a single endpoint.
type EndpointResource struct {
	Address             string
	Port                uint32
	HealthStatus        string
	LoadBalancingWeight uint32
}

// SecretResource represents a parsed SDS (Secret Discovery Service) resource.
type SecretResource struct {
	Name             string
	CertificateChain string // PEM-encoded certificate chain
	PrivateKey       string // PEM-encoded private key
	TrustedCA        string // PEM-encoded trusted CA (for validation context)
}

// ResourceCache stores xDS resources.
type ResourceCache struct {
	listeners map[string]*ListenerResource
	routes    map[string]*RouteResource
	clusters  map[string]*ClusterResource
	endpoints map[string]*LoadAssignmentResource
	secrets   map[string]*SecretResource
	versions  map[string]string // typeURL -> version
	nonces    map[string]string // typeURL -> nonce (for incremental xDS)
	mu        sync.RWMutex
}

// SubscriptionManager tracks resource subscriptions for incremental xDS.
type SubscriptionManager struct {
	mu            sync.RWMutex
	subscriptions map[string]map[string]struct{} // typeURL -> set of resource names
	versions      map[string]map[string]string   // typeURL -> (resource name -> version)
}

// NewSubscriptionManager creates a new subscription manager.
func NewSubscriptionManager() *SubscriptionManager {
	return &SubscriptionManager{
		subscriptions: make(map[string]map[string]struct{}),
		versions:      make(map[string]map[string]string),
	}
}

// Subscribe adds a resource subscription.
func (m *SubscriptionManager) Subscribe(typeURL, resourceName string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.subscriptions[typeURL] == nil {
		m.subscriptions[typeURL] = make(map[string]struct{})
	}
	m.subscriptions[typeURL][resourceName] = struct{}{}
}

// Unsubscribe removes a resource subscription.
func (m *SubscriptionManager) Unsubscribe(typeURL, resourceName string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.subscriptions[typeURL] != nil {
		delete(m.subscriptions[typeURL], resourceName)
		if len(m.subscriptions[typeURL]) == 0 {
			delete(m.subscriptions, typeURL)
		}
	}
	// Also remove version tracking
	if m.versions[typeURL] != nil {
		delete(m.versions[typeURL], resourceName)
	}
}

// GetSubscriptions returns all subscribed resource names for a type.
func (m *SubscriptionManager) GetSubscriptions(typeURL string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	subs := m.subscriptions[typeURL]
	if subs == nil {
		return nil
	}

	result := make([]string, 0, len(subs))
	for name := range subs {
		result = append(result, name)
	}
	return result
}

// IsSubscribed checks if a resource is subscribed.
func (m *SubscriptionManager) IsSubscribed(typeURL, resourceName string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.subscriptions[typeURL] == nil {
		return false
	}
	_, ok := m.subscriptions[typeURL][resourceName]
	return ok
}

// SetResourceVersion records the version of a resource.
func (m *SubscriptionManager) SetResourceVersion(typeURL, resourceName, version string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.versions[typeURL] == nil {
		m.versions[typeURL] = make(map[string]string)
	}
	m.versions[typeURL][resourceName] = version
}

// GetResourceVersion returns the version of a resource.
func (m *SubscriptionManager) GetResourceVersion(typeURL, resourceName string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.versions[typeURL] == nil {
		return ""
	}
	return m.versions[typeURL][resourceName]
}

// GetResourceVersions returns all known versions for a type.
func (m *SubscriptionManager) GetResourceVersions(typeURL string) map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.versions[typeURL] == nil {
		return nil
	}

	result := make(map[string]string, len(m.versions[typeURL]))
	for name, version := range m.versions[typeURL] {
		result[name] = version
	}
	return result
}

// DeltaSubscription represents a delta subscription request.
type DeltaSubscription struct {
	TypeURL                 string
	SubscribedResources     []string
	UnsubscribedResources   []string
	InitialResourceVersions map[string]string
}

// DeltaResponse represents a delta discovery response.
type DeltaResponse struct {
	TypeURL          string
	Resources        []DeltaResource
	RemovedResources []string
	Nonce            string
	SystemVersion    string
}

// DeltaResource represents a resource in a delta response.
type DeltaResource struct {
	Name     string
	Version  string
	Resource interface{} // The actual resource
}

// NewResourceCache creates a new resource cache.
func NewResourceCache() *ResourceCache {
	return &ResourceCache{
		listeners: make(map[string]*ListenerResource),
		routes:    make(map[string]*RouteResource),
		clusters:  make(map[string]*ClusterResource),
		endpoints: make(map[string]*LoadAssignmentResource),
		secrets:   make(map[string]*SecretResource),
		versions:  make(map[string]string),
		nonces:    make(map[string]string),
	}
}

// NewClient creates a new xDS client.
func NewClient(cfg *Config, callbacks Callbacks) (*Client, error) {
	c := &Client{
		config:        cfg,
		resources:     NewResourceCache(),
		callbacks:     callbacks,
		stop:          make(chan struct{}),
		subscriptions: NewSubscriptionManager(),
		deltaEnabled:  cfg.DeltaEnabled,
	}

	return c, nil
}

// Connect establishes connection to the control plane.
func (c *Client) Connect(ctx context.Context) error {
	opts := []grpc.DialOption{
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}

	if c.config.TLSConfig != nil {
		opts = append(opts, grpc.WithTransportCredentials(
			credentials.NewTLS(c.config.TLSConfig),
		))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.DialContext(ctx, c.config.ControlPlaneAddr, opts...)
	if err != nil {
		return fmt.Errorf("connecting to control plane: %w", err)
	}

	c.conn = conn
	return nil
}

// Start starts the xDS client.
func (c *Client) Start(ctx context.Context) error {
	if err := c.Connect(ctx); err != nil {
		return err
	}

	// Start ADS stream
	c.wg.Add(1)
	go c.runADS(ctx)

	return nil
}

// Stop stops the xDS client.
func (c *Client) Stop() error {
	close(c.stop)
	c.wg.Wait()

	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// runADS runs the Aggregated Discovery Service stream.
func (c *Client) runADS(ctx context.Context) {
	defer c.wg.Done()

	backoff := c.config.ReconnectBackoff
	if backoff == 0 {
		backoff = time.Second
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stop:
			return
		default:
		}

		if err := c.streamADS(ctx); err != nil {
			if c.callbacks != nil {
				c.callbacks.OnError(err)
			}

			// Exponential backoff
			select {
			case <-ctx.Done():
				return
			case <-c.stop:
				return
			case <-time.After(backoff):
			}

			backoff *= 2
			if c.config.MaxReconnectBackoff > 0 && backoff > c.config.MaxReconnectBackoff {
				backoff = c.config.MaxReconnectBackoff
			}
		} else {
			backoff = c.config.ReconnectBackoff
		}
	}
}

// streamADS handles a single ADS stream.
func (c *Client) streamADS(ctx context.Context) error {
	// Create a stream using the generic gRPC interface.
	// This uses the Envoy ADS service definition without importing generated protos.
	stream, err := c.conn.NewStream(ctx, &grpc.StreamDesc{
		StreamName:    "StreamAggregatedResources",
		ServerStreams: true,
		ClientStreams: true,
	}, "/envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources")
	if err != nil {
		return fmt.Errorf("creating ADS stream: %w", err)
	}

	c.mu.Lock()
	c.stream = stream
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.stream = nil
		c.mu.Unlock()
	}()

	// Send initial subscriptions
	for _, typeURL := range []string{ListenerType, RouteType, ClusterType, EndpointType, SecretType} {
		var names []string
		switch typeURL {
		case ListenerType:
			names = c.config.InitialListeners
		case RouteType:
			names = c.config.InitialRoutes
		case ClusterType:
			names = c.config.InitialClusters
		case EndpointType:
			names = c.config.InitialEndpoints
		case SecretType:
			names = c.config.InitialSecrets
		}
		if len(names) > 0 {
			if err := c.sendDiscoveryRequest(stream, typeURL, names, "", "", nil); err != nil {
				return fmt.Errorf("sending initial subscription for %s: %w", typeURL, err)
			}
			for _, name := range names {
				c.subscriptions.Subscribe(typeURL, name)
			}
		}
	}

	// Receive loop: process DiscoveryResponses from control plane
	errCh := make(chan error, 1)
	go func() {
		for {
			resp := new(discoveryResponse)
			if err := stream.RecvMsg(resp); err != nil {
				errCh <- fmt.Errorf("receiving ADS response: %w", err)
				return
			}

			if processErr := c.handleDiscoveryResponse(stream, resp); processErr != nil {
				// Send NACK
				nackErr := c.sendDiscoveryRequest(stream, resp.TypeURL, nil, resp.VersionInfo, resp.Nonce, processErr)
				if nackErr != nil {
					errCh <- fmt.Errorf("sending NACK: %w", nackErr)
					return
				}
				continue
			}

			// Send ACK
			if ackErr := c.sendDiscoveryRequest(stream, resp.TypeURL, nil, resp.VersionInfo, resp.Nonce, nil); ackErr != nil {
				errCh <- fmt.Errorf("sending ACK: %w", ackErr)
				return
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.stop:
		return nil
	case err := <-errCh:
		return err
	}
}

// discoveryRequest represents an xDS DiscoveryRequest (simplified protobuf structure).
type discoveryRequest struct {
	VersionInfo   string   `protobuf:"bytes,1,opt,name=version_info,json=versionInfo" json:"version_info,omitempty"`
	Node          *node    `protobuf:"bytes,2,opt,name=node" json:"node,omitempty"`
	ResourceNames []string `protobuf:"bytes,3,rep,name=resource_names,json=resourceNames" json:"resource_names,omitempty"`
	TypeURL       string   `protobuf:"bytes,4,opt,name=type_url,json=typeUrl" json:"type_url,omitempty"`
	ResponseNonce string   `protobuf:"bytes,5,opt,name=response_nonce,json=responseNonce" json:"response_nonce,omitempty"`
	ErrorDetail   *status  `protobuf:"bytes,6,opt,name=error_detail,json=errorDetail" json:"error_detail,omitempty"`
}

type node struct {
	ID       string    `protobuf:"bytes,1,opt,name=id" json:"id,omitempty"`
	Cluster  string    `protobuf:"bytes,2,opt,name=cluster" json:"cluster,omitempty"`
	Locality *locality `protobuf:"bytes,4,opt,name=locality" json:"locality,omitempty"`
}

type locality struct {
	Zone string `protobuf:"bytes,2,opt,name=zone" json:"zone,omitempty"`
}

type status struct {
	Code    int32  `protobuf:"varint,1,opt,name=code" json:"code,omitempty"`
	Message string `protobuf:"bytes,2,opt,name=message" json:"message,omitempty"`
}

func (m *discoveryRequest) Reset()         {}
func (m *discoveryRequest) String() string { return fmt.Sprintf("%+v", *m) }
func (m *discoveryRequest) ProtoMessage()  {}

// discoveryResponse represents an xDS DiscoveryResponse (simplified protobuf structure).
type discoveryResponse struct {
	VersionInfo string `protobuf:"bytes,1,opt,name=version_info,json=versionInfo" json:"version_info,omitempty"`
	TypeURL     string `protobuf:"bytes,4,opt,name=type_url,json=typeUrl" json:"type_url,omitempty"`
	Nonce       string `protobuf:"bytes,5,opt,name=nonce" json:"nonce,omitempty"`
	Resources   []any  `protobuf:"bytes,2,rep,name=resources" json:"resources,omitempty"`
}

func (m *discoveryResponse) Reset()         {}
func (m *discoveryResponse) String() string { return fmt.Sprintf("%+v", *m) }
func (m *discoveryResponse) ProtoMessage()  {}

// sendDiscoveryRequest sends a DiscoveryRequest on the ADS stream.
func (c *Client) sendDiscoveryRequest(stream grpc.ClientStream, typeURL string, resourceNames []string, version, nonce string, nackErr error) error {
	req := &discoveryRequest{
		VersionInfo: version,
		Node: &node{
			ID:      c.config.NodeID,
			Cluster: c.config.NodeCluster,
		},
		TypeURL:       typeURL,
		ResponseNonce: nonce,
	}

	if c.config.NodeZone != "" {
		req.Node.Locality = &locality{Zone: c.config.NodeZone}
	}

	// Use subscribed resources if no specific names given
	if len(resourceNames) > 0 {
		req.ResourceNames = resourceNames
	} else {
		req.ResourceNames = c.subscriptions.GetSubscriptions(typeURL)
	}

	if nackErr != nil {
		req.ErrorDetail = &status{
			Code:    2, // UNKNOWN
			Message: nackErr.Error(),
		}
	}

	return stream.SendMsg(req)
}

// handleDiscoveryResponse processes a DiscoveryResponse and updates the resource cache.
func (c *Client) handleDiscoveryResponse(stream grpc.ClientStream, resp *discoveryResponse) error {
	c.resources.mu.Lock()
	defer c.resources.mu.Unlock()

	// Update version and nonce
	c.resources.versions[resp.TypeURL] = resp.VersionInfo
	c.resources.nonces[resp.TypeURL] = resp.Nonce

	// Parse and cache resources based on type
	switch resp.TypeURL {
	case ListenerType:
		c.parseListenerResources(resp)
	case RouteType:
		c.parseRouteResources(resp)
	case ClusterType:
		c.parseClusterResources(resp)
	case EndpointType:
		c.parseEndpointResources(resp)
	case SecretType:
		c.parseSecretResources(resp)
	default:
		return fmt.Errorf("unknown resource type: %s", resp.TypeURL)
	}

	// Trigger callbacks (must release lock first to avoid deadlock)
	go c.triggerCallbacks(resp.TypeURL)

	return nil
}

// parseListenerResources extracts listener resources from a response.
func (c *Client) parseListenerResources(resp *discoveryResponse) {
	for _, raw := range resp.Resources {
		if m, ok := raw.(map[string]any); ok {
			listener := &ListenerResource{
				Name: stringFromMap(m, "name"),
			}
			if addr, ok := m["address"].(map[string]any); ok {
				if sock, ok := addr["socket_address"].(map[string]any); ok {
					listener.Address = stringFromMap(sock, "address")
					listener.Port = uint32FromMap(sock, "port_value")
				}
			}
			c.resources.listeners[listener.Name] = listener
		}
	}
}

// parseRouteResources extracts route configuration resources from a response.
func (c *Client) parseRouteResources(resp *discoveryResponse) {
	for _, raw := range resp.Resources {
		if m, ok := raw.(map[string]any); ok {
			route := &RouteResource{
				Name: stringFromMap(m, "name"),
			}
			if vhosts, ok := m["virtual_hosts"].([]any); ok {
				for _, vh := range vhosts {
					if vhMap, ok := vh.(map[string]any); ok {
						vhr := VirtualHostResource{
							Name:    stringFromMap(vhMap, "name"),
							Domains: stringsFromMap(vhMap, "domains"),
						}
						if routes, ok := vhMap["routes"].([]any); ok {
							for _, rt := range routes {
								if rtMap, ok := rt.(map[string]any); ok {
									rcr := RouteConfigResource{}
									if matchMap, ok := rtMap["match"].(map[string]any); ok {
										rcr.Match.PathPrefix = stringFromMap(matchMap, "prefix")
										rcr.Match.PathExact = stringFromMap(matchMap, "path")
									}
									if routeAction, ok := rtMap["route"].(map[string]any); ok {
										rcr.Action.Cluster = stringFromMap(routeAction, "cluster")
									}
									vhr.Routes = append(vhr.Routes, rcr)
								}
							}
						}
						route.VirtualHosts = append(route.VirtualHosts, vhr)
					}
				}
			}
			c.resources.routes[route.Name] = route
		}
	}
}

// parseClusterResources extracts cluster resources from a response.
func (c *Client) parseClusterResources(resp *discoveryResponse) {
	for _, raw := range resp.Resources {
		if m, ok := raw.(map[string]any); ok {
			cl := &ClusterResource{
				Name:     stringFromMap(m, "name"),
				Type:     stringFromMap(m, "type"),
				LBPolicy: stringFromMap(m, "lb_policy"),
			}
			if ct, ok := m["connect_timeout"].(string); ok {
				if d, err := time.ParseDuration(ct); err == nil {
					cl.ConnectTimeout = d
				}
			}
			c.resources.clusters[cl.Name] = cl
		}
	}
}

// parseEndpointResources extracts endpoint resources from a response.
func (c *Client) parseEndpointResources(resp *discoveryResponse) {
	for _, raw := range resp.Resources {
		if m, ok := raw.(map[string]any); ok {
			la := &LoadAssignmentResource{
				ClusterName: stringFromMap(m, "cluster_name"),
			}
			if endpoints, ok := m["endpoints"].([]any); ok {
				for _, ep := range endpoints {
					if epMap, ok := ep.(map[string]any); ok {
						ler := LocalityEndpointsResource{}
						if loc, ok := epMap["locality"].(map[string]any); ok {
							ler.Locality.Region = stringFromMap(loc, "region")
							ler.Locality.Zone = stringFromMap(loc, "zone")
						}
						if lbEndpoints, ok := epMap["lb_endpoints"].([]any); ok {
							for _, lbep := range lbEndpoints {
								if lbepMap, ok := lbep.(map[string]any); ok {
									epr := EndpointResource{}
									if endpoint, ok := lbepMap["endpoint"].(map[string]any); ok {
										if addr, ok := endpoint["address"].(map[string]any); ok {
											if sock, ok := addr["socket_address"].(map[string]any); ok {
												epr.Address = stringFromMap(sock, "address")
												epr.Port = uint32FromMap(sock, "port_value")
											}
										}
									}
									ler.Endpoints = append(ler.Endpoints, epr)
								}
							}
						}
						la.Endpoints = append(la.Endpoints, ler)
					}
				}
			}
			c.resources.endpoints[la.ClusterName] = la
		}
	}
}

// parseSecretResources extracts secret resources from a response.
func (c *Client) parseSecretResources(resp *discoveryResponse) {
	for _, raw := range resp.Resources {
		if m, ok := raw.(map[string]any); ok {
			secret := &SecretResource{
				Name: stringFromMap(m, "name"),
			}
			if tlsCert, ok := m["tls_certificate"].(map[string]any); ok {
				if chain, ok := tlsCert["certificate_chain"].(map[string]any); ok {
					secret.CertificateChain = stringFromMap(chain, "inline_string")
				}
				if pk, ok := tlsCert["private_key"].(map[string]any); ok {
					secret.PrivateKey = stringFromMap(pk, "inline_string")
				}
			}
			if valCtx, ok := m["validation_context"].(map[string]any); ok {
				if ca, ok := valCtx["trusted_ca"].(map[string]any); ok {
					secret.TrustedCA = stringFromMap(ca, "inline_string")
				}
			}
			c.resources.secrets[secret.Name] = secret
		}
	}
}

// Helper functions for safe map access.

func stringFromMap(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func stringsFromMap(m map[string]any, key string) []string {
	if v, ok := m[key].([]any); ok {
		result := make([]string, 0, len(v))
		for _, s := range v {
			if str, ok := s.(string); ok {
				result = append(result, str)
			}
		}
		return result
	}
	return nil
}

func uint32FromMap(m map[string]any, key string) uint32 {
	switch v := m[key].(type) {
	case float64:
		return uint32(v)
	case int:
		return uint32(v)
	case int64:
		return uint32(v)
	}
	return 0
}

// subscribe subscribes to resources of a type.
func (c *Client) subscribe(typeURL string, resourceNames []string) error {
	for _, name := range resourceNames {
		c.subscriptions.Subscribe(typeURL, name)
	}
	return nil
}

// GetListeners returns all cached listeners.
func (c *Client) GetListeners() []*ListenerResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()

	result := make([]*ListenerResource, 0, len(c.resources.listeners))
	for _, l := range c.resources.listeners {
		result = append(result, l)
	}
	return result
}

// GetRoutes returns all cached routes.
func (c *Client) GetRoutes() []*RouteResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()

	result := make([]*RouteResource, 0, len(c.resources.routes))
	for _, r := range c.resources.routes {
		result = append(result, r)
	}
	return result
}

// GetClusters returns all cached clusters.
func (c *Client) GetClusters() []*ClusterResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()

	result := make([]*ClusterResource, 0, len(c.resources.clusters))
	for _, cl := range c.resources.clusters {
		result = append(result, cl)
	}
	return result
}

// GetEndpoints returns all cached endpoints.
func (c *Client) GetEndpoints() []*LoadAssignmentResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()

	result := make([]*LoadAssignmentResource, 0, len(c.resources.endpoints))
	for _, e := range c.resources.endpoints {
		result = append(result, e)
	}
	return result
}

// GetSecrets returns all cached SDS secrets.
func (c *Client) GetSecrets() []*SecretResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()

	result := make([]*SecretResource, 0, len(c.resources.secrets))
	for _, s := range c.resources.secrets {
		result = append(result, s)
	}
	return result
}

// GetSecret returns a specific cached secret by name.
func (c *Client) GetSecret(name string) *SecretResource {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()
	return c.resources.secrets[name]
}

// UpdateSecret updates a secret in the cache and notifies callbacks.
func (c *Client) UpdateSecret(secret *SecretResource) {
	c.resources.mu.Lock()
	c.resources.secrets[secret.Name] = secret
	c.resources.mu.Unlock()

	if c.callbacks != nil {
		c.callbacks.OnSecretUpdate([]*SecretResource{secret})
	}
}

// SubscribeSecret subscribes to a secret resource by name.
func (c *Client) SubscribeSecret(name string) {
	c.subscriptions.Subscribe(SecretType, name)
}

// ToTypes converts xDS resources to internal types.

// ToListenerConfig converts to internal ListenerConfig.
func (l *ListenerResource) ToListenerConfig() types.ListenerConfig {
	return types.ListenerConfig{
		Name:    l.Name,
		Address: l.Address,
		Port:    uint16(l.Port),
	}
}

// ToVirtualHosts converts to internal VirtualHost types.
func (r *RouteResource) ToVirtualHosts() []*types.VirtualHost {
	vhs := make([]*types.VirtualHost, 0, len(r.VirtualHosts))

	for _, vh := range r.VirtualHosts {
		routes := make([]*types.RouteConfig, 0, len(vh.Routes))
		for _, rt := range vh.Routes {
			wc := make([]types.WeightedCluster, 0, len(rt.Action.WeightedClusters))
			for _, w := range rt.Action.WeightedClusters {
				wc = append(wc, types.WeightedCluster{
					Name:   w.Name,
					Weight: w.Weight,
				})
			}

			routes = append(routes, &types.RouteConfig{
				Match: &types.RouteMatch{
					PathPrefix: rt.Match.PathPrefix,
					PathExact:  rt.Match.PathExact,
					Headers:    rt.Match.Headers,
				},
				Action: &types.RouteAction{
					Cluster:          rt.Action.Cluster,
					WeightedClusters: wc,
					Timeout:          rt.Action.Timeout,
				},
			})
		}

		vhs = append(vhs, &types.VirtualHost{
			Name:    vh.Name,
			Domains: vh.Domains,
			Routes:  routes,
		})
	}

	return vhs
}

// ToClusterConfig converts to internal ClusterConfig.
func (cl *ClusterResource) ToClusterConfig() types.ClusterConfig {
	cfg := types.ClusterConfig{
		Name:           cl.Name,
		ConnectTimeout: cl.ConnectTimeout,
	}

	// Convert cluster type
	switch cl.Type {
	case "STATIC":
		cfg.Type = types.ClusterTypeStatic
	case "STRICT_DNS":
		cfg.Type = types.ClusterTypeStrictDNS
	case "EDS":
		cfg.Type = types.ClusterTypeEDS
	}

	// Convert LB policy
	switch cl.LBPolicy {
	case "ROUND_ROBIN":
		cfg.LoadBalancer = types.LoadBalancerRoundRobin
	case "LEAST_REQUEST":
		cfg.LoadBalancer = types.LoadBalancerLeastRequest
	case "RANDOM":
		cfg.LoadBalancer = types.LoadBalancerRandom
	}

	// Convert circuit breakers
	if cl.CircuitBreakers != nil {
		cfg.CircuitBreaker = &types.CircuitBreakerConfig{
			MaxConnections:     cl.CircuitBreakers.MaxConnections,
			MaxPendingRequests: cl.CircuitBreakers.MaxPendingRequests,
			MaxRequests:        cl.CircuitBreakers.MaxRequests,
			MaxRetries:         cl.CircuitBreakers.MaxRetries,
		}
	}

	// Convert health checks
	if len(cl.HealthChecks) > 0 {
		hc := cl.HealthChecks[0]
		cfg.HealthCheck = &types.HealthCheckConfig{
			Timeout:            hc.Timeout,
			Interval:           hc.Interval,
			UnhealthyThreshold: hc.UnhealthyThreshold,
			HealthyThreshold:   hc.HealthyThreshold,
		}
		if hc.HTTPPath != "" {
			cfg.HealthCheck.HTTP = &types.HTTPHealthCheck{
				Path: hc.HTTPPath,
			}
		}
		if hc.GRPCServiceName != "" {
			cfg.HealthCheck.GRPC = &types.GRPCHealthCheck{
				ServiceName: hc.GRPCServiceName,
			}
		}
	}

	// Convert endpoints
	if cl.LoadAssignment != nil {
		for _, le := range cl.LoadAssignment.Endpoints {
			for _, ep := range le.Endpoints {
				cfg.Endpoints = append(cfg.Endpoints, types.EndpointConfig{
					Address: ep.Address,
					Port:    uint16(ep.Port),
					Weight:  ep.LoadBalancingWeight,
				})
			}
		}
	}

	return cfg
}

// Subscribe adds a resource subscription for incremental xDS.
func (c *Client) Subscribe(typeURL, resourceName string) {
	c.subscriptions.Subscribe(typeURL, resourceName)
}

// Unsubscribe removes a resource subscription for incremental xDS.
func (c *Client) Unsubscribe(typeURL, resourceName string) {
	c.subscriptions.Unsubscribe(typeURL, resourceName)
}

// IsDeltaEnabled returns whether delta xDS is enabled.
func (c *Client) IsDeltaEnabled() bool {
	return c.deltaEnabled
}

// BuildDeltaSubscription builds a delta subscription request for a type.
func (c *Client) BuildDeltaSubscription(typeURL string, unsubscribe []string) *DeltaSubscription {
	return &DeltaSubscription{
		TypeURL:                 typeURL,
		SubscribedResources:     c.subscriptions.GetSubscriptions(typeURL),
		UnsubscribedResources:   unsubscribe,
		InitialResourceVersions: c.subscriptions.GetResourceVersions(typeURL),
	}
}

// HandleDeltaResponse processes a delta discovery response.
func (c *Client) HandleDeltaResponse(resp *DeltaResponse) error {
	c.resources.mu.Lock()
	defer c.resources.mu.Unlock()

	// Store nonce for ACK
	c.resources.nonces[resp.TypeURL] = resp.Nonce

	// Process added/updated resources
	for _, res := range resp.Resources {
		// Update version tracking
		c.subscriptions.SetResourceVersion(resp.TypeURL, res.Name, res.Version)

		// Process based on type
		switch resp.TypeURL {
		case ListenerType:
			if listener, ok := res.Resource.(*ListenerResource); ok {
				c.resources.listeners[res.Name] = listener
			}
		case RouteType:
			if route, ok := res.Resource.(*RouteResource); ok {
				c.resources.routes[res.Name] = route
			}
		case ClusterType:
			if cluster, ok := res.Resource.(*ClusterResource); ok {
				c.resources.clusters[res.Name] = cluster
			}
		case EndpointType:
			if endpoint, ok := res.Resource.(*LoadAssignmentResource); ok {
				c.resources.endpoints[res.Name] = endpoint
			}
		}
	}

	// Process removed resources
	for _, name := range resp.RemovedResources {
		switch resp.TypeURL {
		case ListenerType:
			delete(c.resources.listeners, name)
		case RouteType:
			delete(c.resources.routes, name)
		case ClusterType:
			delete(c.resources.clusters, name)
		case EndpointType:
			delete(c.resources.endpoints, name)
		}
		// Clear version tracking for removed resources
		c.subscriptions.Unsubscribe(resp.TypeURL, name)
	}

	// Trigger callbacks
	c.triggerCallbacks(resp.TypeURL)

	return nil
}

// triggerCallbacks invokes the appropriate callback for a resource type.
func (c *Client) triggerCallbacks(typeURL string) {
	if c.callbacks == nil {
		return
	}

	switch typeURL {
	case ListenerType:
		listeners := make([]*ListenerResource, 0, len(c.resources.listeners))
		for _, l := range c.resources.listeners {
			listeners = append(listeners, l)
		}
		c.callbacks.OnListenerUpdate(listeners)
	case RouteType:
		routes := make([]*RouteResource, 0, len(c.resources.routes))
		for _, r := range c.resources.routes {
			routes = append(routes, r)
		}
		c.callbacks.OnRouteUpdate(routes)
	case ClusterType:
		clusters := make([]*ClusterResource, 0, len(c.resources.clusters))
		for _, cl := range c.resources.clusters {
			clusters = append(clusters, cl)
		}
		c.callbacks.OnClusterUpdate(clusters)
	case EndpointType:
		// Convert LoadAssignmentResource to EndpointResource for callback
		var endpoints []*EndpointResource
		for _, la := range c.resources.endpoints {
			for _, le := range la.Endpoints {
				for i := range le.Endpoints {
					endpoints = append(endpoints, &le.Endpoints[i])
				}
			}
		}
		c.callbacks.OnEndpointUpdate(endpoints)
	}
}

// GetNonce returns the last nonce for a type URL (for ACK/NACK).
func (c *Client) GetNonce(typeURL string) string {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()
	return c.resources.nonces[typeURL]
}

// SetNonce sets the nonce for a type URL.
func (c *Client) SetNonce(typeURL, nonce string) {
	c.resources.mu.Lock()
	defer c.resources.mu.Unlock()
	c.resources.nonces[typeURL] = nonce
}

// GetVersion returns the version for a type URL.
func (c *Client) GetVersion(typeURL string) string {
	c.resources.mu.RLock()
	defer c.resources.mu.RUnlock()
	return c.resources.versions[typeURL]
}

// SetVersion sets the version for a type URL.
func (c *Client) SetVersion(typeURL, version string) {
	c.resources.mu.Lock()
	defer c.resources.mu.Unlock()
	c.resources.versions[typeURL] = version
}
