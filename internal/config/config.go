// Package config handles Lattice configuration.
package config

import (
	"fmt"
	"os"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Config is the root configuration structure.
type Config struct {
	// Node identification
	Node NodeConfig `yaml:"node"`

	// Admin server configuration
	Admin AdminConfig `yaml:"admin"`

	// Server configuration
	Server ServerConfig `yaml:"server"`

	// Static configuration
	StaticResources StaticResources `yaml:"static_resources"`

	// Dynamic configuration
	DynamicResources DynamicResources `yaml:"dynamic_resources"`

	// Tracing configuration
	Tracing TracingConfig `yaml:"tracing"`

	// Logging configuration
	Logging LoggingConfig `yaml:"logging"`

	// Next-generation features configuration
	NextGen NextGenConfig `yaml:"nextgen"`
}

// ServerConfig configures the proxy server behavior.
type ServerConfig struct {
	// ShutdownTimeout is the maximum time to wait for graceful shutdown (default: 30s)
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	// MaxConcurrentRequests limits proxy-level concurrency. 0 = unlimited.
	MaxConcurrentRequests int `yaml:"max_concurrent_requests"`
	// DefaultRequestTimeout is the maximum time to wait for a request to complete (default: 60s, 0 = unlimited).
	DefaultRequestTimeout time.Duration `yaml:"default_request_timeout"`
	// ViaPseudonym is the identifier used in the Via header (default: "lattice").
	ViaPseudonym string `yaml:"via_pseudonym"`
	// MaxResponseBodySize is the maximum upstream response body size in bytes (default: 100MB, 0 = unlimited).
	MaxResponseBodySize int64 `yaml:"max_response_body_size"`
}

// NodeConfig identifies this node.
type NodeConfig struct {
	ID       string            `yaml:"id"`
	Cluster  string            `yaml:"cluster"`
	Zone     string            `yaml:"zone"`
	Metadata map[string]string `yaml:"metadata"`
}

// AdminConfig configures the admin server.
type AdminConfig struct {
	Address      string          `yaml:"address"`
	EnablePprof  bool            `yaml:"enable_pprof"`
	ReadTimeout  time.Duration   `yaml:"read_timeout"`
	WriteTimeout time.Duration   `yaml:"write_timeout"`
	CORS         AdminCORSConfig `yaml:"cors"`
	Auth         AdminAuthConfig `yaml:"auth"`
}

// AdminAuthConfig configures admin API authentication.
type AdminAuthConfig struct {
	Enabled         bool          `yaml:"enabled"`
	APIKey          string        `yaml:"api_key"`
	AllowedIPs      []string      `yaml:"allowed_ips"`
	RateLimitPerIP  int           `yaml:"rate_limit_per_ip"`
	RateLimitWindow time.Duration `yaml:"rate_limit_window"`
}

// AdminCORSConfig configures CORS for the admin API.
type AdminCORSConfig struct {
	Enabled        bool     `yaml:"enabled"`
	AllowedOrigins []string `yaml:"allowed_origins"`
	AllowedMethods []string `yaml:"allowed_methods"`
	AllowedHeaders []string `yaml:"allowed_headers"`
	MaxAge         int      `yaml:"max_age"`
}

// StaticResources contains static configuration.
type StaticResources struct {
	Listeners    []ListenerConfig    `yaml:"listeners"`
	Clusters     []ClusterConfig     `yaml:"clusters"`
	VirtualHosts []VirtualHostConfig `yaml:"virtual_hosts"`
	// FilterChains defines named filter chains that routes can reference.
	// Each chain is identified by name and contains an ordered list of filters.
	FilterChains []NamedFilterChainConfig `yaml:"filter_chains"`
}

// NamedFilterChainConfig defines a named filter chain for route-level use.
type NamedFilterChainConfig struct {
	// Name identifies this filter chain. Routes reference it via filter_chain field.
	Name string `yaml:"name"`
	// Filters is the ordered list of filters in this chain.
	Filters []FilterConfig `yaml:"filters"`
}

// VirtualHostConfig configures a virtual host with routes.
type VirtualHostConfig struct {
	Name    string        `yaml:"name"`
	Domains []string      `yaml:"domains"`
	Routes  []RouteConfig `yaml:"routes"`
}

// RouteConfig configures a route.
type RouteConfig struct {
	Name  string            `yaml:"name"`
	Match RouteMatchConfig  `yaml:"match"`
	Route RouteActionConfig `yaml:"route"`
	// FilterChain is the name of the filter chain to apply to this route.
	// If empty, the "default" filter chain is used.
	FilterChain string `yaml:"filter_chain"`
	// RequestTimeout overrides the server-level request timeout for this route.
	RequestTimeout time.Duration `yaml:"request_timeout"`
	// RetryPolicy configures retries for this route.
	RetryPolicy *RetryPolicyConfig `yaml:"retry_policy"`
}

// RouteMatchConfig configures route matching criteria.
type RouteMatchConfig struct {
	PathPrefix      string            `yaml:"prefix"`
	PathExact       string            `yaml:"path"`
	PathRegex       string            `yaml:"regex"`
	Headers         map[string]string `yaml:"headers"`
	HeaderRegex     map[string]string `yaml:"header_regex"`
	Methods         []string          `yaml:"methods"`
	QueryParams     map[string]string `yaml:"query_params"`
	QueryParamRegex map[string]string `yaml:"query_param_regex"`
}

// RouteActionConfig configures the route action.
type RouteActionConfig struct {
	Cluster          string                  `yaml:"cluster"`
	WeightedClusters []WeightedClusterConfig `yaml:"weighted_clusters"`
	HostRewrite      string                  `yaml:"host_rewrite"`
	PrefixRewrite    string                  `yaml:"prefix_rewrite"`
	Timeout          time.Duration           `yaml:"timeout"`
}

// WeightedClusterConfig configures a weighted cluster for traffic splitting.
type WeightedClusterConfig struct {
	Name   string `yaml:"name"`
	Weight uint32 `yaml:"weight"`
}

// RetryPolicyConfig configures retry behavior.
type RetryPolicyConfig struct {
	NumRetries           uint32        `yaml:"num_retries"`
	RetryOn              []string      `yaml:"retry_on"`
	PerTryTimeout        time.Duration `yaml:"per_try_timeout"`
	BackoffBase          time.Duration `yaml:"backoff_base"`
	BackoffMax           time.Duration `yaml:"backoff_max"`
	RetriableStatusCodes []int         `yaml:"retriable_status_codes"`
}

// DynamicResources contains dynamic configuration sources.
type DynamicResources struct {
	ADS *ADSConfig `yaml:"ads_config"`
}

// ADSConfig configures the ADS client.
type ADSConfig struct {
	APIType      string       `yaml:"api_type"`
	GRPCServices []GRPCConfig `yaml:"grpc_services"`
}

// GRPCConfig configures a gRPC service.
type GRPCConfig struct {
	Address string        `yaml:"address"`
	Timeout time.Duration `yaml:"timeout"`
	TLS     *TLSConfig    `yaml:"tls"`
}

// ListenerConfig configures a listener.
type ListenerConfig struct {
	Name         string              `yaml:"name"`
	Address      string              `yaml:"address"`
	Port         uint16              `yaml:"port"`
	FilterChains []FilterChainConfig `yaml:"filter_chains"`
}

// FilterChainConfig configures a filter chain.
type FilterChainConfig struct {
	Name    string         `yaml:"name"`
	TLS     *TLSConfig     `yaml:"tls"`
	Filters []FilterConfig `yaml:"filters"`
}

// TLSConfig configures TLS.
type TLSConfig struct {
	CertFile          string      `yaml:"cert_file"`
	KeyFile           string      `yaml:"key_file"`
	CAFile            string      `yaml:"ca_file"`
	RequireClientCert bool        `yaml:"require_client_cert"`
	ALPNProtocols     []string    `yaml:"alpn_protocols"`
	MinVersion        string      `yaml:"min_version"`
	ACME              *ACMEConfig `yaml:"acme"` // Automatic certificate provisioning
}

// ACMEConfig configures automatic certificate provisioning via ACME/Let's Encrypt.
type ACMEConfig struct {
	Enabled     bool     `yaml:"enabled"`
	Domains     []string `yaml:"domains"`
	Email       string   `yaml:"email"`
	CacheDir    string   `yaml:"cache_dir"`
	CAEndpoint  string   `yaml:"ca_endpoint"`  // Custom CA directory URL; empty = Let's Encrypt
	RenewBefore string   `yaml:"renew_before"` // Duration string, e.g., "720h" for 30 days
}

// FilterConfig configures a filter.
type FilterConfig struct {
	Name   string                 `yaml:"name"`
	Type   string                 `yaml:"type"`
	Config map[string]interface{} `yaml:"config"`
}

// ClusterConfig configures an upstream cluster.
type ClusterConfig struct {
	Name            string                `yaml:"name"`
	Type            string                `yaml:"type"`
	ConnectTimeout  time.Duration         `yaml:"connect_timeout"`
	LBPolicy        string                `yaml:"lb_policy"`
	HealthChecks    []HealthCheckConfig   `yaml:"health_checks"`
	CircuitBreakers *CircuitBreakerConfig `yaml:"circuit_breakers"`
	LoadAssignment  *LoadAssignmentConfig `yaml:"load_assignment"`
}

// HealthCheckConfig configures health checking.
type HealthCheckConfig struct {
	Timeout            time.Duration    `yaml:"timeout"`
	Interval           time.Duration    `yaml:"interval"`
	UnhealthyThreshold uint32           `yaml:"unhealthy_threshold"`
	HealthyThreshold   uint32           `yaml:"healthy_threshold"`
	HTTP               *HTTPCheckConfig `yaml:"http_health_check"`
	GRPC               *GRPCCheckConfig `yaml:"grpc_health_check"`
	TCP                *TCPCheckConfig  `yaml:"tcp_health_check"`
}

// HTTPCheckConfig configures HTTP health checks.
type HTTPCheckConfig struct {
	Path             string `yaml:"path"`
	Host             string `yaml:"host"`
	Scheme           string `yaml:"scheme"` // "http" or "https"; defaults to "http"
	ExpectedStatuses []int  `yaml:"expected_statuses"`
}

// GRPCCheckConfig configures gRPC health checks.
type GRPCCheckConfig struct {
	ServiceName string `yaml:"service_name"`
}

// TCPCheckConfig configures TCP health checks.
type TCPCheckConfig struct {
	Send    string `yaml:"send"`
	Receive string `yaml:"receive"`
}

// CircuitBreakerConfig configures circuit breakers.
type CircuitBreakerConfig struct {
	MaxConnections     uint32 `yaml:"max_connections"`
	MaxPendingRequests uint32 `yaml:"max_pending_requests"`
	MaxRequests        uint32 `yaml:"max_requests"`
	MaxRetries         uint32 `yaml:"max_retries"`
}

// LoadAssignmentConfig configures endpoint assignment.
type LoadAssignmentConfig struct {
	ClusterName string           `yaml:"cluster_name"`
	Endpoints   []EndpointConfig `yaml:"endpoints"`
}

// EndpointConfig configures an endpoint.
type EndpointConfig struct {
	Address string `yaml:"address"`
	Port    uint16 `yaml:"port"`
	Weight  uint32 `yaml:"weight"`
	Zone    string `yaml:"zone"`
}

// TracingConfig configures tracing.
type TracingConfig struct {
	Provider    string  `yaml:"provider"`
	Endpoint    string  `yaml:"endpoint"`
	SampleRate  float64 `yaml:"sample_rate"`
	ServiceName string  `yaml:"service_name"`
}

// LoggingConfig configures logging.
type LoggingConfig struct {
	Level     string `yaml:"level"`
	Format    string `yaml:"format"`
	AccessLog string `yaml:"access_log"`
}

// Load loads configuration from a file.
// MaxConfigFileSize is the maximum allowed config file size (10 MB).
const MaxConfigFileSize = 10 * 1024 * 1024

func Load(path string) (*Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}
	if info.Size() > MaxConfigFileSize {
		return nil, fmt.Errorf("config file too large: %d bytes (max %d)", info.Size(), MaxConfigFileSize)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	return Parse(data)
}

// Parse parses configuration from YAML data.
func Parse(data []byte) (*Config, error) {
	cfg := &Config{}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	cfg.ApplyDefaults()

	return cfg, nil
}

// Validate validates the configuration.
func (c *Config) Validate() error {
	// Validate node
	if c.Node.ID == "" {
		c.Node.ID = "lattice-node"
	}
	if c.Node.Cluster == "" {
		c.Node.Cluster = "lattice-cluster"
	}

	// Validate admin
	if c.Admin.Address == "" {
		c.Admin.Address = ":15000"
	}

	// Validate server config
	if c.Server.ShutdownTimeout < 0 {
		return fmt.Errorf("server: shutdown_timeout must be non-negative")
	}
	if c.Server.DefaultRequestTimeout < 0 {
		return fmt.Errorf("server: default_request_timeout must be non-negative")
	}

	// Validate listeners
	for i, l := range c.StaticResources.Listeners {
		if l.Name == "" {
			return fmt.Errorf("listener %d: name required", i)
		}
		if l.Port == 0 {
			return fmt.Errorf("listener %s: port required", l.Name)
		}
		// Port is uint16, so max is 65535; validate it's in valid range (1-65535)
		// Port 0 already checked above

		// Validate TLS configuration if present
		for j, fc := range l.FilterChains {
			if fc.TLS != nil {
				if err := validateTLSConfig(fc.TLS, fmt.Sprintf("listener %s filter_chain %d", l.Name, j)); err != nil {
					return err
				}
			}
		}
	}

	// Validate clusters
	for i, cl := range c.StaticResources.Clusters {
		if cl.Name == "" {
			return fmt.Errorf("cluster %d: name required", i)
		}

		// Validate connect timeout
		if cl.ConnectTimeout < 0 {
			return fmt.Errorf("cluster %s: connect_timeout must be non-negative", cl.Name)
		}

		// Validate health checks
		for j, hc := range cl.HealthChecks {
			if err := validateHealthCheck(&hc, fmt.Sprintf("cluster %s health_check %d", cl.Name, j)); err != nil {
				return err
			}
		}

		// Validate circuit breakers
		if cl.CircuitBreakers != nil {
			if err := validateCircuitBreaker(cl.CircuitBreakers, fmt.Sprintf("cluster %s", cl.Name)); err != nil {
				return err
			}
		}

		// Validate endpoints
		if cl.LoadAssignment != nil {
			for j, ep := range cl.LoadAssignment.Endpoints {
				if err := validateEndpoint(&ep, fmt.Sprintf("cluster %s endpoint %d", cl.Name, j)); err != nil {
					return err
				}
			}
		}
	}

	// Validate tracing
	if err := validateTracing(&c.Tracing); err != nil {
		return err
	}

	// Validate virtual hosts and routes
	clusterNames := make(map[string]bool)
	for _, cl := range c.StaticResources.Clusters {
		clusterNames[cl.Name] = true
	}
	for i, vh := range c.StaticResources.VirtualHosts {
		if vh.Name == "" {
			return fmt.Errorf("virtual_host %d: name required", i)
		}
		if len(vh.Domains) == 0 {
			return fmt.Errorf("virtual_host %s: at least one domain required", vh.Name)
		}
		for j, route := range vh.Routes {
			if route.Route.Cluster == "" && len(route.Route.WeightedClusters) == 0 {
				return fmt.Errorf("virtual_host %s route %d: cluster or weighted_clusters required", vh.Name, j)
			}
			if route.Route.Cluster != "" && !clusterNames[route.Route.Cluster] {
				return fmt.Errorf("virtual_host %s route %d: cluster %q not defined", vh.Name, j, route.Route.Cluster)
			}
			for _, wc := range route.Route.WeightedClusters {
				if !clusterNames[wc.Name] {
					return fmt.Errorf("virtual_host %s route %d: weighted cluster %q not defined", vh.Name, j, wc.Name)
				}
			}
			// Validate regex patterns compile
			if route.Match.PathRegex != "" {
				if _, err := regexp.Compile(route.Match.PathRegex); err != nil {
					return fmt.Errorf("virtual_host %s route %d: invalid path regex %q: %w", vh.Name, j, route.Match.PathRegex, err)
				}
			}
			for header, pattern := range route.Match.HeaderRegex {
				if _, err := regexp.Compile(pattern); err != nil {
					return fmt.Errorf("virtual_host %s route %d: invalid header_regex for %q pattern %q: %w", vh.Name, j, header, pattern, err)
				}
			}
			// Validate retry policy
			if route.RetryPolicy != nil {
				if err := validateRetryPolicy(route.RetryPolicy, fmt.Sprintf("virtual_host %s route %d", vh.Name, j)); err != nil {
					return err
				}
			}
		}
	}

	// Validate dynamic resources
	if c.DynamicResources.ADS != nil {
		for i, grpc := range c.DynamicResources.ADS.GRPCServices {
			if grpc.TLS != nil {
				if err := validateTLSConfig(grpc.TLS, fmt.Sprintf("ads grpc_service %d", i)); err != nil {
					return err
				}
			}
			if grpc.Timeout < 0 {
				return fmt.Errorf("ads grpc_service %d: timeout must be non-negative", i)
			}
		}
	}

	return nil
}

// validateTLSConfig validates TLS configuration and checks file existence.
func validateTLSConfig(tls *TLSConfig, context string) error {
	if tls.CertFile != "" {
		if _, err := os.Stat(tls.CertFile); os.IsNotExist(err) {
			return fmt.Errorf("%s: cert_file does not exist: %s", context, tls.CertFile)
		}
	}
	if tls.KeyFile != "" {
		if _, err := os.Stat(tls.KeyFile); os.IsNotExist(err) {
			return fmt.Errorf("%s: key_file does not exist: %s", context, tls.KeyFile)
		}
	}
	if tls.CAFile != "" {
		if _, err := os.Stat(tls.CAFile); os.IsNotExist(err) {
			return fmt.Errorf("%s: ca_file does not exist: %s", context, tls.CAFile)
		}
	}
	// Validate that cert and key are both provided or both absent
	if (tls.CertFile != "" && tls.KeyFile == "") || (tls.CertFile == "" && tls.KeyFile != "") {
		return fmt.Errorf("%s: cert_file and key_file must both be provided or both be empty", context)
	}
	// Validate min version (accepts both "1.2" and "TLS1.2" formats)
	if tls.MinVersion != "" {
		validVersions := map[string]bool{
			"1.0": true, "1.1": true, "1.2": true, "1.3": true,
			"TLS1.0": true, "TLS1.1": true, "TLS1.2": true, "TLS1.3": true,
		}
		if !validVersions[tls.MinVersion] {
			return fmt.Errorf("%s: invalid min_version %q, must be one of: 1.0, 1.1, 1.2, 1.3 (or TLS1.0, TLS1.1, TLS1.2, TLS1.3)", context, tls.MinVersion)
		}
	}
	return nil
}

// validateHealthCheck validates health check configuration.
func validateHealthCheck(hc *HealthCheckConfig, context string) error {
	if hc.Timeout < 0 {
		return fmt.Errorf("%s: timeout must be non-negative", context)
	}
	if hc.Interval < 0 {
		return fmt.Errorf("%s: interval must be non-negative", context)
	}
	if hc.Interval > 0 && hc.Timeout > hc.Interval {
		return fmt.Errorf("%s: timeout (%v) should not exceed interval (%v)", context, hc.Timeout, hc.Interval)
	}
	// Count configured check types
	checkTypes := 0
	if hc.HTTP != nil {
		checkTypes++
	}
	if hc.GRPC != nil {
		checkTypes++
	}
	if hc.TCP != nil {
		checkTypes++
	}
	if checkTypes > 1 {
		return fmt.Errorf("%s: only one health check type (http, grpc, tcp) can be configured", context)
	}
	return nil
}

// validateCircuitBreaker validates circuit breaker configuration.
func validateCircuitBreaker(cb *CircuitBreakerConfig, context string) error {
	// All values are uint32, so they can't be negative
	// Validate that at least one limit is set if circuit breaker is configured
	if cb.MaxConnections == 0 && cb.MaxPendingRequests == 0 && cb.MaxRequests == 0 && cb.MaxRetries == 0 {
		return fmt.Errorf("%s circuit_breakers: at least one limit must be configured", context)
	}
	return nil
}

// validateEndpoint validates endpoint configuration.
func validateEndpoint(ep *EndpointConfig, context string) error {
	if ep.Address == "" {
		return fmt.Errorf("%s: address required", context)
	}
	if ep.Port == 0 {
		return fmt.Errorf("%s: port required", context)
	}
	// Port is uint16, so it's already in range 0-65535; 0 is checked above
	// Weight of 0 is valid (means endpoint is disabled/standby)
	return nil
}

// validateTracing validates tracing configuration.
func validateTracing(t *TracingConfig) error {
	if t.SampleRate < 0 || t.SampleRate > 1 {
		return fmt.Errorf("tracing: sample_rate must be between 0 and 1, got %v", t.SampleRate)
	}
	return nil
}

// validRetryConditions defines the set of recognized retry conditions.
var validRetryConditions = map[string]bool{
	"5xx":                    true,
	"gateway-error":          true,
	"connect-failure":        true,
	"retriable-4xx":          true,
	"refused-stream":         true,
	"retriable-status-codes": true,
	"reset":                  true,
}

// validateRetryPolicy validates retry policy configuration.
func validateRetryPolicy(rp *RetryPolicyConfig, context string) error {
	if rp.PerTryTimeout < 0 {
		return fmt.Errorf("%s retry_policy: per_try_timeout must be non-negative", context)
	}
	if rp.BackoffBase < 0 {
		return fmt.Errorf("%s retry_policy: backoff_base must be non-negative", context)
	}
	if rp.BackoffMax < 0 {
		return fmt.Errorf("%s retry_policy: backoff_max must be non-negative", context)
	}
	if rp.BackoffBase > 0 && rp.BackoffMax > 0 && rp.BackoffMax < rp.BackoffBase {
		return fmt.Errorf("%s retry_policy: backoff_max (%v) must be >= backoff_base (%v)", context, rp.BackoffMax, rp.BackoffBase)
	}
	for _, condition := range rp.RetryOn {
		if !validRetryConditions[condition] {
			return fmt.Errorf("%s retry_policy: unknown retry_on condition %q", context, condition)
		}
		if condition == "retriable-status-codes" && len(rp.RetriableStatusCodes) == 0 {
			return fmt.Errorf("%s retry_policy: retriable-status-codes requires at least one status code in retriable_status_codes", context)
		}
	}
	return nil
}

// ToListenerConfigs converts to internal types.
func (c *Config) ToListenerConfigs() []types.ListenerConfig {
	configs := make([]types.ListenerConfig, 0, len(c.StaticResources.Listeners))

	for _, l := range c.StaticResources.Listeners {
		lc := types.ListenerConfig{
			Name:    l.Name,
			Address: l.Address,
			Port:    l.Port,
		}

		if len(l.FilterChains) > 0 && l.FilterChains[0].TLS != nil {
			lc.TLS = &types.TLSConfig{
				CertFile:          l.FilterChains[0].TLS.CertFile,
				KeyFile:           l.FilterChains[0].TLS.KeyFile,
				CAFile:            l.FilterChains[0].TLS.CAFile,
				RequireClientCert: l.FilterChains[0].TLS.RequireClientCert,
				ALPNProtocols:     l.FilterChains[0].TLS.ALPNProtocols,
			}
		}

		configs = append(configs, lc)
	}

	return configs
}

// ToClusterConfigs converts to internal types.
func (c *Config) ToClusterConfigs() []types.ClusterConfig {
	configs := make([]types.ClusterConfig, 0, len(c.StaticResources.Clusters))

	for _, cl := range c.StaticResources.Clusters {
		cc := types.ClusterConfig{
			Name:           cl.Name,
			ConnectTimeout: cl.ConnectTimeout,
		}

		// Convert type
		switch cl.Type {
		case "STATIC":
			cc.Type = types.ClusterTypeStatic
		case "STRICT_DNS":
			cc.Type = types.ClusterTypeStrictDNS
		case "EDS":
			cc.Type = types.ClusterTypeEDS
		}

		// Convert LB policy
		switch cl.LBPolicy {
		case "ROUND_ROBIN":
			cc.LoadBalancer = types.LoadBalancerRoundRobin
		case "LEAST_REQUEST":
			cc.LoadBalancer = types.LoadBalancerLeastRequest
		case "RANDOM":
			cc.LoadBalancer = types.LoadBalancerRandom
		case "RING_HASH":
			cc.LoadBalancer = types.LoadBalancerRingHash
		case "MAGLEV":
			cc.LoadBalancer = types.LoadBalancerMaglev
		case "WEIGHTED_ROUND_ROBIN":
			cc.LoadBalancer = types.LoadBalancerWeightedRoundRobin
		}

		// Convert health checks
		if len(cl.HealthChecks) > 0 {
			hc := cl.HealthChecks[0]
			cc.HealthCheck = &types.HealthCheckConfig{
				Timeout:            hc.Timeout,
				Interval:           hc.Interval,
				UnhealthyThreshold: hc.UnhealthyThreshold,
				HealthyThreshold:   hc.HealthyThreshold,
			}
			if hc.HTTP != nil {
				cc.HealthCheck.HTTP = &types.HTTPHealthCheck{
					Path:           hc.HTTP.Path,
					Host:           hc.HTTP.Host,
					Scheme:         hc.HTTP.Scheme,
					ExpectedStatus: hc.HTTP.ExpectedStatuses,
				}
			}
		}

		// Convert circuit breakers
		if cl.CircuitBreakers != nil {
			cc.CircuitBreaker = &types.CircuitBreakerConfig{
				MaxConnections:     cl.CircuitBreakers.MaxConnections,
				MaxPendingRequests: cl.CircuitBreakers.MaxPendingRequests,
				MaxRequests:        cl.CircuitBreakers.MaxRequests,
				MaxRetries:         cl.CircuitBreakers.MaxRetries,
			}
		}

		// Convert endpoints
		if cl.LoadAssignment != nil {
			for _, ep := range cl.LoadAssignment.Endpoints {
				cc.Endpoints = append(cc.Endpoints, types.EndpointConfig{
					Address: ep.Address,
					Port:    ep.Port,
					Weight:  ep.Weight,
					Zone:    ep.Zone,
				})
			}
		}

		configs = append(configs, cc)
	}

	return configs
}

// ToRouteConfigs converts static virtual host configuration to internal types.
func (c *Config) ToRouteConfigs() []*types.VirtualHost {
	vhosts := make([]*types.VirtualHost, 0, len(c.StaticResources.VirtualHosts))

	for _, vhCfg := range c.StaticResources.VirtualHosts {
		vh := &types.VirtualHost{
			Name:    vhCfg.Name,
			Domains: vhCfg.Domains,
			Routes:  make([]*types.RouteConfig, 0, len(vhCfg.Routes)),
		}

		for _, rc := range vhCfg.Routes {
			route := &types.RouteConfig{
				Name:           rc.Name,
				FilterChain:    rc.FilterChain,
				RequestTimeout: rc.RequestTimeout,
				Match: &types.RouteMatch{
					PathPrefix:      rc.Match.PathPrefix,
					PathExact:       rc.Match.PathExact,
					PathRegex:       rc.Match.PathRegex,
					Headers:         rc.Match.Headers,
					HeaderRegex:     rc.Match.HeaderRegex,
					Methods:         rc.Match.Methods,
					QueryParams:     rc.Match.QueryParams,
					QueryParamRegex: rc.Match.QueryParamRegex,
				},
				Action: &types.RouteAction{
					Cluster:       rc.Route.Cluster,
					HostRewrite:   rc.Route.HostRewrite,
					PrefixRewrite: rc.Route.PrefixRewrite,
					Timeout:       rc.Route.Timeout,
				},
			}

			// Convert weighted clusters
			for _, wc := range rc.Route.WeightedClusters {
				route.Action.WeightedClusters = append(route.Action.WeightedClusters, types.WeightedCluster{
					Name:   wc.Name,
					Weight: wc.Weight,
				})
			}

			// Convert retry policy
			if rc.RetryPolicy != nil {
				route.RetryPolicy = &types.RetryPolicy{
					NumRetries:           rc.RetryPolicy.NumRetries,
					RetryOn:              rc.RetryPolicy.RetryOn,
					PerTryTimeout:        rc.RetryPolicy.PerTryTimeout,
					RetriableStatusCodes: rc.RetryPolicy.RetriableStatusCodes,
				}
				if rc.RetryPolicy.BackoffBase > 0 {
					route.RetryPolicy.RetryBackoff = &types.BackoffConfig{
						BaseInterval: rc.RetryPolicy.BackoffBase,
						MaxInterval:  rc.RetryPolicy.BackoffMax,
					}
				}
			}

			vh.Routes = append(vh.Routes, route)
		}

		vhosts = append(vhosts, vh)
	}

	return vhosts
}
func DefaultConfig() *Config {
	return &Config{
		Node: NodeConfig{
			ID:      "lattice-node",
			Cluster: "lattice-cluster",
		},
		Admin: AdminConfig{
			Address:     ":15000",
			EnablePprof: true,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// SafeConfigDump returns a copy of the configuration suitable for the admin API.
// TLS file paths are included but secret references are masked.
type SafeConfigDump struct {
	Node            NodeConfig     `json:"node"`
	Admin           AdminConfig    `json:"admin"`
	Server          ServerConfig   `json:"server"`
	StaticResources SafeStaticDump `json:"static_resources"`
	Tracing         TracingConfig  `json:"tracing"`
	Logging         LoggingConfig  `json:"logging"`
}

// SafeStaticDump is static resources with sensitive fields masked.
type SafeStaticDump struct {
	Listeners []SafeListenerDump `json:"listeners"`
	Clusters  []ClusterConfig    `json:"clusters"`
}

// SafeListenerDump is a listener config with TLS key paths masked.
type SafeListenerDump struct {
	Name         string                `json:"name"`
	Address      string                `json:"address"`
	Port         uint16                `json:"port"`
	FilterChains []SafeFilterChainDump `json:"filter_chains"`
}

// SafeFilterChainDump is a filter chain with TLS secrets masked.
type SafeFilterChainDump struct {
	Name    string         `json:"name"`
	TLS     *SafeTLSDump   `json:"tls,omitempty"`
	Filters []FilterConfig `json:"filters"`
}

// SafeTLSDump is TLS config with key file path masked.
type SafeTLSDump struct {
	CertFile          string   `json:"cert_file"`
	KeyFile           string   `json:"key_file"`
	CAFile            string   `json:"ca_file,omitempty"`
	RequireClientCert bool     `json:"require_client_cert"`
	ALPNProtocols     []string `json:"alpn_protocols,omitempty"`
	MinVersion        string   `json:"min_version,omitempty"`
}

// ToSafeDump returns a config dump with sensitive values masked.
func (c *Config) ToSafeDump() *SafeConfigDump {
	dump := &SafeConfigDump{
		Node:    c.Node,
		Admin:   c.Admin,
		Server:  c.Server,
		Tracing: c.Tracing,
		Logging: c.Logging,
		StaticResources: SafeStaticDump{
			Clusters: c.StaticResources.Clusters,
		},
	}

	for _, l := range c.StaticResources.Listeners {
		sl := SafeListenerDump{
			Name:    l.Name,
			Address: l.Address,
			Port:    l.Port,
		}
		for _, fc := range l.FilterChains {
			sfc := SafeFilterChainDump{
				Name:    fc.Name,
				Filters: fc.Filters,
			}
			if fc.TLS != nil {
				sfc.TLS = &SafeTLSDump{
					CertFile:          MaskSecrets(fc.TLS.CertFile),
					KeyFile:           "***",
					CAFile:            fc.TLS.CAFile,
					RequireClientCert: fc.TLS.RequireClientCert,
					ALPNProtocols:     fc.TLS.ALPNProtocols,
					MinVersion:        fc.TLS.MinVersion,
				}
			}
			sl.FilterChains = append(sl.FilterChains, sfc)
		}
		dump.StaticResources.Listeners = append(dump.StaticResources.Listeners, sl)
	}

	return dump
}
