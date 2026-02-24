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
	}
}
