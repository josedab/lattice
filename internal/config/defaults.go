// Package config handles Lattice configuration.
package config

import "time"

// Default configuration values.
// These constants centralize all hardcoded defaults for easy modification
// and configuration file generation.
const (
	// Server defaults
	DefaultAdminAddress         = ":15000"
	DefaultShutdownTimeout      = 30 * time.Second
	DefaultReadTimeout          = 60 * time.Second
	DefaultWriteTimeout         = 60 * time.Second
	DefaultIdleTimeout          = 120 * time.Second
	DefaultMaxHeaderBytes       = 1 << 20 // 1 MB
	DefaultServerRequestTimeout = 60 * time.Second

	// Connection pool defaults
	DefaultMaxConnections     = 1000
	DefaultMaxIdleConnections = 100
	DefaultConnectionTimeout  = 5 * time.Second
	DefaultConnectionIdleTime = 90 * time.Second

	// Health check defaults
	DefaultHealthCheckInterval = 5 * time.Second
	DefaultHealthCheckTimeout  = 2 * time.Second
	DefaultUnhealthyThreshold  = 3
	DefaultHealthyThreshold    = 2
	DefaultHealthCheckJitter   = 1 * time.Second

	// Circuit breaker defaults
	DefaultCircuitBreakerThreshold    = 5
	DefaultCircuitBreakerTimeout      = 30 * time.Second
	DefaultCircuitBreakerHalfOpenMax  = 3
	DefaultCircuitBreakerFailureRatio = 0.5
	DefaultCircuitBreakerMinRequests  = 10

	// Rate limiting defaults
	DefaultRateLimitRequestsPerSecond = 1000
	DefaultRateLimitBurstSize         = 100
	DefaultRateLimitCleanupPeriod     = 1 * time.Minute

	// Retry defaults
	DefaultMaxRetries         = 3
	DefaultRetryBaseDelay     = 25 * time.Millisecond
	DefaultRetryMaxDelay      = 250 * time.Millisecond
	DefaultRetryBackoffFactor = 2.0

	// Timeout filter defaults
	DefaultRequestTimeout = 30 * time.Second

	// Compression defaults
	DefaultCompressionMinSize = 1024
	DefaultCompressionLevel   = 6

	// TLS defaults
	DefaultTLSMinVersion = "TLS1.2"

	// Tracing defaults
	DefaultTraceSampleRate = 1.0

	// Logging defaults
	DefaultLogLevel  = "info"
	DefaultLogFormat = "json"

	// Buffer defaults
	DefaultBufferSize    = 32 * 1024        // 32 KB
	DefaultMaxBufferSize = 10 * 1024 * 1024 // 10 MB

	// Response body limit defaults
	DefaultMaxResponseBodySize = 100 * 1024 * 1024 // 100 MB

	// Worker defaults
	DefaultWorkerPoolSize = 100

	// xDS defaults
	DefaultXDSTimeout       = 30 * time.Second
	DefaultXDSRetryInterval = 5 * time.Second
	DefaultXDSMaxRetries    = 10

	// Load balancer defaults
	DefaultVirtualNodes = 100 // For ring hash LB
)

// DefaultNodeID returns the default node ID.
func DefaultNodeID() string {
	return "lattice-node"
}

// DefaultNodeCluster returns the default node cluster name.
func DefaultNodeCluster() string {
	return "lattice-cluster"
}

// Defaults holds all default values as a struct for easy access.
type Defaults struct {
	Server         ServerDefaults
	ConnectionPool ConnectionPoolDefaults
	HealthCheck    HealthCheckDefaults
	CircuitBreaker CircuitBreakerDefaults
	RateLimit      RateLimitDefaults
	Retry          RetryDefaults
	Compression    CompressionDefaults
	Tracing        TracingDefaults
	Logging        LoggingDefaults
}

// ServerDefaults contains server-related defaults.
type ServerDefaults struct {
	AdminAddress    string
	ShutdownTimeout time.Duration
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	MaxHeaderBytes  int
}

// ConnectionPoolDefaults contains connection pool defaults.
type ConnectionPoolDefaults struct {
	MaxConnections     int
	MaxIdleConnections int
	ConnectionTimeout  time.Duration
	IdleTimeout        time.Duration
}

// HealthCheckDefaults contains health check defaults.
type HealthCheckDefaults struct {
	Interval           time.Duration
	Timeout            time.Duration
	UnhealthyThreshold uint32
	HealthyThreshold   uint32
	Jitter             time.Duration
}

// CircuitBreakerDefaults contains circuit breaker defaults.
type CircuitBreakerDefaults struct {
	Threshold    int
	Timeout      time.Duration
	HalfOpenMax  int
	FailureRatio float64
	MinRequests  int
}

// RateLimitDefaults contains rate limit defaults.
type RateLimitDefaults struct {
	RequestsPerSecond float64
	BurstSize         int
	CleanupPeriod     time.Duration
}

// RetryDefaults contains retry defaults.
type RetryDefaults struct {
	MaxRetries    int
	BaseDelay     time.Duration
	MaxDelay      time.Duration
	BackoffFactor float64
}

// CompressionDefaults contains compression defaults.
type CompressionDefaults struct {
	MinSize int
	Level   int
}

// TracingDefaults contains tracing defaults.
type TracingDefaults struct {
	SampleRate float64
}

// LoggingDefaults contains logging defaults.
type LoggingDefaults struct {
	Level  string
	Format string
}

// GetDefaults returns all default values.
func GetDefaults() *Defaults {
	return &Defaults{
		Server: ServerDefaults{
			AdminAddress:    DefaultAdminAddress,
			ShutdownTimeout: DefaultShutdownTimeout,
			ReadTimeout:     DefaultReadTimeout,
			WriteTimeout:    DefaultWriteTimeout,
			IdleTimeout:     DefaultIdleTimeout,
			MaxHeaderBytes:  DefaultMaxHeaderBytes,
		},
		ConnectionPool: ConnectionPoolDefaults{
			MaxConnections:     DefaultMaxConnections,
			MaxIdleConnections: DefaultMaxIdleConnections,
			ConnectionTimeout:  DefaultConnectionTimeout,
			IdleTimeout:        DefaultConnectionIdleTime,
		},
		HealthCheck: HealthCheckDefaults{
			Interval:           DefaultHealthCheckInterval,
			Timeout:            DefaultHealthCheckTimeout,
			UnhealthyThreshold: DefaultUnhealthyThreshold,
			HealthyThreshold:   DefaultHealthyThreshold,
			Jitter:             DefaultHealthCheckJitter,
		},
		CircuitBreaker: CircuitBreakerDefaults{
			Threshold:    DefaultCircuitBreakerThreshold,
			Timeout:      DefaultCircuitBreakerTimeout,
			HalfOpenMax:  DefaultCircuitBreakerHalfOpenMax,
			FailureRatio: DefaultCircuitBreakerFailureRatio,
			MinRequests:  DefaultCircuitBreakerMinRequests,
		},
		RateLimit: RateLimitDefaults{
			RequestsPerSecond: DefaultRateLimitRequestsPerSecond,
			BurstSize:         DefaultRateLimitBurstSize,
			CleanupPeriod:     DefaultRateLimitCleanupPeriod,
		},
		Retry: RetryDefaults{
			MaxRetries:    DefaultMaxRetries,
			BaseDelay:     DefaultRetryBaseDelay,
			MaxDelay:      DefaultRetryMaxDelay,
			BackoffFactor: DefaultRetryBackoffFactor,
		},
		Compression: CompressionDefaults{
			MinSize: DefaultCompressionMinSize,
			Level:   DefaultCompressionLevel,
		},
		Tracing: TracingDefaults{
			SampleRate: DefaultTraceSampleRate,
		},
		Logging: LoggingDefaults{
			Level:  DefaultLogLevel,
			Format: DefaultLogFormat,
		},
	}
}

// ApplyDefaults applies default values to the configuration where values are not set.
func (c *Config) ApplyDefaults() {
	defaults := GetDefaults()

	// Node defaults
	if c.Node.ID == "" {
		c.Node.ID = DefaultNodeID()
	}
	if c.Node.Cluster == "" {
		c.Node.Cluster = DefaultNodeCluster()
	}

	// Admin defaults
	if c.Admin.Address == "" {
		c.Admin.Address = defaults.Server.AdminAddress
	}

	// Server defaults
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = defaults.Server.ShutdownTimeout
	}
	if c.Server.DefaultRequestTimeout == 0 {
		c.Server.DefaultRequestTimeout = DefaultServerRequestTimeout
	}
	if c.Server.ViaPseudonym == "" {
		c.Server.ViaPseudonym = "lattice"
	}
	if c.Server.MaxResponseBodySize == 0 {
		c.Server.MaxResponseBodySize = DefaultMaxResponseBodySize
	}

	// Logging defaults
	if c.Logging.Level == "" {
		c.Logging.Level = defaults.Logging.Level
	}
	if c.Logging.Format == "" {
		c.Logging.Format = defaults.Logging.Format
	}

	// Tracing defaults
	if c.Tracing.SampleRate == 0 {
		c.Tracing.SampleRate = defaults.Tracing.SampleRate
	}

	// Apply defaults to clusters
	for i := range c.StaticResources.Clusters {
		c.applyClusterDefaults(&c.StaticResources.Clusters[i], defaults)
	}

	// Apply NextGen defaults for enabled features
	c.applyNextGenDefaults()
}

// applyClusterDefaults applies defaults to a cluster configuration.
func (c *Config) applyClusterDefaults(cluster *ClusterConfig, defaults *Defaults) {
	// Connect timeout
	if cluster.ConnectTimeout == 0 {
		cluster.ConnectTimeout = defaults.ConnectionPool.ConnectionTimeout
	}

	// Health check defaults
	for i := range cluster.HealthChecks {
		hc := &cluster.HealthChecks[i]
		if hc.Interval == 0 {
			hc.Interval = defaults.HealthCheck.Interval
		}
		if hc.Timeout == 0 {
			hc.Timeout = defaults.HealthCheck.Timeout
		}
		if hc.UnhealthyThreshold == 0 {
			hc.UnhealthyThreshold = defaults.HealthCheck.UnhealthyThreshold
		}
		if hc.HealthyThreshold == 0 {
			hc.HealthyThreshold = defaults.HealthCheck.HealthyThreshold
		}
		if hc.HTTP != nil && len(hc.HTTP.ExpectedStatuses) == 0 {
			hc.HTTP.ExpectedStatuses = []int{200}
		}
	}

	// Endpoint defaults
	if cluster.LoadAssignment != nil {
		for i := range cluster.LoadAssignment.Endpoints {
			ep := &cluster.LoadAssignment.Endpoints[i]
			if ep.Weight == 0 {
				ep.Weight = 1
			}
		}
	}
}

// applyNextGenDefaults applies defaults to enabled NextGen features.
// Only features with Enabled=true get defaults applied.
func (c *Config) applyNextGenDefaults() {
	d := DefaultNextGenConfig()

	// Edge computing defaults
	if c.NextGen.Edge.Enabled {
		if c.NextGen.Edge.Cache.Enabled {
			if c.NextGen.Edge.Cache.DefaultTTL == 0 {
				c.NextGen.Edge.Cache.DefaultTTL = d.Edge.Cache.DefaultTTL
			}
			if c.NextGen.Edge.Cache.MaxSize == 0 {
				c.NextGen.Edge.Cache.MaxSize = d.Edge.Cache.MaxSize
			}
			if c.NextGen.Edge.Cache.MaxEntries == 0 {
				c.NextGen.Edge.Cache.MaxEntries = d.Edge.Cache.MaxEntries
			}
			if c.NextGen.Edge.Cache.StaleWhileRevalidate == 0 {
				c.NextGen.Edge.Cache.StaleWhileRevalidate = d.Edge.Cache.StaleWhileRevalidate
			}
			if c.NextGen.Edge.Cache.StaleIfError == 0 {
				c.NextGen.Edge.Cache.StaleIfError = d.Edge.Cache.StaleIfError
			}
		}
		if c.NextGen.Edge.GeoRouting.Enabled && c.NextGen.Edge.GeoRouting.DefaultRegion == "" {
			c.NextGen.Edge.GeoRouting.DefaultRegion = d.Edge.GeoRouting.DefaultRegion
		}
		if c.NextGen.Edge.Functions.Enabled {
			if c.NextGen.Edge.Functions.MaxConcurrency == 0 {
				c.NextGen.Edge.Functions.MaxConcurrency = d.Edge.Functions.MaxConcurrency
			}
			if c.NextGen.Edge.Functions.DefaultTimeout == 0 {
				c.NextGen.Edge.Functions.DefaultTimeout = d.Edge.Functions.DefaultTimeout
			}
			if c.NextGen.Edge.Functions.MaxMemoryMB == 0 {
				c.NextGen.Edge.Functions.MaxMemoryMB = d.Edge.Functions.MaxMemoryMB
			}
			if c.NextGen.Edge.Functions.ColdStartPoolSize == 0 {
				c.NextGen.Edge.Functions.ColdStartPoolSize = d.Edge.Functions.ColdStartPoolSize
			}
		}
	}

	// gRPC-Web defaults
	if c.NextGen.GRPCWeb.Enabled {
		if c.NextGen.GRPCWeb.MaxMessageSize == 0 {
			c.NextGen.GRPCWeb.MaxMessageSize = d.GRPCWeb.MaxMessageSize
		}
		if c.NextGen.GRPCWeb.RequestTimeout == 0 {
			c.NextGen.GRPCWeb.RequestTimeout = d.GRPCWeb.RequestTimeout
		}
	}

	// Protocol detection defaults
	if c.NextGen.Protocol.Enabled {
		if c.NextGen.Protocol.ReadTimeout == 0 {
			c.NextGen.Protocol.ReadTimeout = d.Protocol.ReadTimeout
		}
		if c.NextGen.Protocol.MaxPeekBytes == 0 {
			c.NextGen.Protocol.MaxPeekBytes = d.Protocol.MaxPeekBytes
		}
		if c.NextGen.Protocol.DefaultProtocol == "" {
			c.NextGen.Protocol.DefaultProtocol = d.Protocol.DefaultProtocol
		}
	}

	// GitOps defaults
	if c.NextGen.GitOps.Enabled {
		if c.NextGen.GitOps.Syncer.SyncInterval == 0 {
			c.NextGen.GitOps.Syncer.SyncInterval = d.GitOps.Syncer.SyncInterval
		}
		if c.NextGen.GitOps.Syncer.MaxRetries == 0 {
			c.NextGen.GitOps.Syncer.MaxRetries = d.GitOps.Syncer.MaxRetries
		}
		if c.NextGen.GitOps.Syncer.RetryBackoff == 0 {
			c.NextGen.GitOps.Syncer.RetryBackoff = d.GitOps.Syncer.RetryBackoff
		}
		if c.NextGen.GitOps.Syncer.MergeStrategy == "" {
			c.NextGen.GitOps.Syncer.MergeStrategy = d.GitOps.Syncer.MergeStrategy
		}
		if c.NextGen.GitOps.DriftDetection.Enabled {
			if c.NextGen.GitOps.DriftDetection.CheckInterval == 0 {
				c.NextGen.GitOps.DriftDetection.CheckInterval = d.GitOps.DriftDetection.CheckInterval
			}
			if c.NextGen.GitOps.DriftDetection.AlertThreshold == 0 {
				c.NextGen.GitOps.DriftDetection.AlertThreshold = d.GitOps.DriftDetection.AlertThreshold
			}
			if c.NextGen.GitOps.DriftDetection.RemediateTimeout == 0 {
				c.NextGen.GitOps.DriftDetection.RemediateTimeout = d.GitOps.DriftDetection.RemediateTimeout
			}
		}
		if c.NextGen.GitOps.Webhooks.Enabled && c.NextGen.GitOps.Webhooks.Port == 0 {
			c.NextGen.GitOps.Webhooks.Port = d.GitOps.Webhooks.Port
		}
	}

	// GraphQL defaults
	if c.NextGen.GraphQL.Enabled {
		if c.NextGen.GraphQL.MaxQueryDepth == 0 {
			c.NextGen.GraphQL.MaxQueryDepth = d.GraphQL.MaxQueryDepth
		}
		if c.NextGen.GraphQL.MaxQueryComplexity == 0 {
			c.NextGen.GraphQL.MaxQueryComplexity = d.GraphQL.MaxQueryComplexity
		}
		if c.NextGen.GraphQL.CacheTTL == 0 {
			c.NextGen.GraphQL.CacheTTL = d.GraphQL.CacheTTL
		}
		if c.NextGen.GraphQL.BatchWait == 0 {
			c.NextGen.GraphQL.BatchWait = d.GraphQL.BatchWait
		}
		if c.NextGen.GraphQL.BatchMaxSize == 0 {
			c.NextGen.GraphQL.BatchMaxSize = d.GraphQL.BatchMaxSize
		}
	}
}
