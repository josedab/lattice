// Package config handles Lattice configuration.
package config

import (
	"fmt"
	"os"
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
	Address     string `yaml:"address"`
	EnablePprof bool   `yaml:"enable_pprof"`
}

// StaticResources contains static configuration.
type StaticResources struct {
	Listeners []ListenerConfig `yaml:"listeners"`
	Clusters  []ClusterConfig  `yaml:"clusters"`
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
	CertFile          string   `yaml:"cert_file"`
	KeyFile           string   `yaml:"key_file"`
	CAFile            string   `yaml:"ca_file"`
	RequireClientCert bool     `yaml:"require_client_cert"`
	ALPNProtocols     []string `yaml:"alpn_protocols"`
	MinVersion        string   `yaml:"min_version"`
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
func Load(path string) (*Config, error) {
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
	// Validate min version
	if tls.MinVersion != "" {
		validVersions := map[string]bool{"1.0": true, "1.1": true, "1.2": true, "1.3": true}
		if !validVersions[tls.MinVersion] {
			return fmt.Errorf("%s: invalid min_version %q, must be one of: 1.0, 1.1, 1.2, 1.3", context, tls.MinVersion)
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
				})
			}
		}

		configs = append(configs, cc)
	}

	return configs
}

// DefaultConfig returns a default configuration.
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
