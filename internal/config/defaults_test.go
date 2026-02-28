package config

import (
	"testing"
	"time"
)

// TestDefaultConstants verifies all default constants have expected values.
func TestDefaultConstants(t *testing.T) {
	t.Run("server defaults", func(t *testing.T) {
		if DefaultAdminAddress != ":15000" {
			t.Errorf("DefaultAdminAddress = %s, want :15000", DefaultAdminAddress)
		}
		if DefaultShutdownTimeout != 30*time.Second {
			t.Errorf("DefaultShutdownTimeout = %v, want 30s", DefaultShutdownTimeout)
		}
		if DefaultReadTimeout != 60*time.Second {
			t.Errorf("DefaultReadTimeout = %v, want 60s", DefaultReadTimeout)
		}
		if DefaultWriteTimeout != 60*time.Second {
			t.Errorf("DefaultWriteTimeout = %v, want 60s", DefaultWriteTimeout)
		}
		if DefaultIdleTimeout != 120*time.Second {
			t.Errorf("DefaultIdleTimeout = %v, want 120s", DefaultIdleTimeout)
		}
		if DefaultMaxHeaderBytes != 1<<20 {
			t.Errorf("DefaultMaxHeaderBytes = %d, want %d", DefaultMaxHeaderBytes, 1<<20)
		}
	})

	t.Run("connection pool defaults", func(t *testing.T) {
		if DefaultMaxConnections != 1000 {
			t.Errorf("DefaultMaxConnections = %d, want 1000", DefaultMaxConnections)
		}
		if DefaultMaxIdleConnections != 100 {
			t.Errorf("DefaultMaxIdleConnections = %d, want 100", DefaultMaxIdleConnections)
		}
		if DefaultConnectionTimeout != 5*time.Second {
			t.Errorf("DefaultConnectionTimeout = %v, want 5s", DefaultConnectionTimeout)
		}
		if DefaultConnectionIdleTime != 90*time.Second {
			t.Errorf("DefaultConnectionIdleTime = %v, want 90s", DefaultConnectionIdleTime)
		}
	})

	t.Run("health check defaults", func(t *testing.T) {
		if DefaultHealthCheckInterval != 5*time.Second {
			t.Errorf("DefaultHealthCheckInterval = %v, want 5s", DefaultHealthCheckInterval)
		}
		if DefaultHealthCheckTimeout != 2*time.Second {
			t.Errorf("DefaultHealthCheckTimeout = %v, want 2s", DefaultHealthCheckTimeout)
		}
		if DefaultUnhealthyThreshold != 3 {
			t.Errorf("DefaultUnhealthyThreshold = %d, want 3", DefaultUnhealthyThreshold)
		}
		if DefaultHealthyThreshold != 2 {
			t.Errorf("DefaultHealthyThreshold = %d, want 2", DefaultHealthyThreshold)
		}
		if DefaultHealthCheckJitter != 1*time.Second {
			t.Errorf("DefaultHealthCheckJitter = %v, want 1s", DefaultHealthCheckJitter)
		}
	})

	t.Run("circuit breaker defaults", func(t *testing.T) {
		if DefaultCircuitBreakerThreshold != 5 {
			t.Errorf("DefaultCircuitBreakerThreshold = %d, want 5", DefaultCircuitBreakerThreshold)
		}
		if DefaultCircuitBreakerTimeout != 30*time.Second {
			t.Errorf("DefaultCircuitBreakerTimeout = %v, want 30s", DefaultCircuitBreakerTimeout)
		}
		if DefaultCircuitBreakerHalfOpenMax != 3 {
			t.Errorf("DefaultCircuitBreakerHalfOpenMax = %d, want 3", DefaultCircuitBreakerHalfOpenMax)
		}
		if DefaultCircuitBreakerFailureRatio != 0.5 {
			t.Errorf("DefaultCircuitBreakerFailureRatio = %f, want 0.5", DefaultCircuitBreakerFailureRatio)
		}
		if DefaultCircuitBreakerMinRequests != 10 {
			t.Errorf("DefaultCircuitBreakerMinRequests = %d, want 10", DefaultCircuitBreakerMinRequests)
		}
	})

	t.Run("rate limiting defaults", func(t *testing.T) {
		if DefaultRateLimitRequestsPerSecond != 1000 {
			t.Errorf("DefaultRateLimitRequestsPerSecond = %d, want 1000", DefaultRateLimitRequestsPerSecond)
		}
		if DefaultRateLimitBurstSize != 100 {
			t.Errorf("DefaultRateLimitBurstSize = %d, want 100", DefaultRateLimitBurstSize)
		}
		if DefaultRateLimitCleanupPeriod != 1*time.Minute {
			t.Errorf("DefaultRateLimitCleanupPeriod = %v, want 1m", DefaultRateLimitCleanupPeriod)
		}
	})

	t.Run("retry defaults", func(t *testing.T) {
		if DefaultMaxRetries != 3 {
			t.Errorf("DefaultMaxRetries = %d, want 3", DefaultMaxRetries)
		}
		if DefaultRetryBaseDelay != 25*time.Millisecond {
			t.Errorf("DefaultRetryBaseDelay = %v, want 25ms", DefaultRetryBaseDelay)
		}
		if DefaultRetryMaxDelay != 250*time.Millisecond {
			t.Errorf("DefaultRetryMaxDelay = %v, want 250ms", DefaultRetryMaxDelay)
		}
		if DefaultRetryBackoffFactor != 2.0 {
			t.Errorf("DefaultRetryBackoffFactor = %f, want 2.0", DefaultRetryBackoffFactor)
		}
	})

	t.Run("timeout filter defaults", func(t *testing.T) {
		if DefaultRequestTimeout != 30*time.Second {
			t.Errorf("DefaultRequestTimeout = %v, want 30s", DefaultRequestTimeout)
		}
	})

	t.Run("compression defaults", func(t *testing.T) {
		if DefaultCompressionMinSize != 1024 {
			t.Errorf("DefaultCompressionMinSize = %d, want 1024", DefaultCompressionMinSize)
		}
		if DefaultCompressionLevel != 6 {
			t.Errorf("DefaultCompressionLevel = %d, want 6", DefaultCompressionLevel)
		}
	})

	t.Run("TLS defaults", func(t *testing.T) {
		if DefaultTLSMinVersion != "TLS1.2" {
			t.Errorf("DefaultTLSMinVersion = %s, want TLS1.2", DefaultTLSMinVersion)
		}
	})

	t.Run("tracing defaults", func(t *testing.T) {
		if DefaultTraceSampleRate != 1.0 {
			t.Errorf("DefaultTraceSampleRate = %f, want 1.0", DefaultTraceSampleRate)
		}
	})

	t.Run("logging defaults", func(t *testing.T) {
		if DefaultLogLevel != "info" {
			t.Errorf("DefaultLogLevel = %s, want info", DefaultLogLevel)
		}
		if DefaultLogFormat != "json" {
			t.Errorf("DefaultLogFormat = %s, want json", DefaultLogFormat)
		}
	})

	t.Run("buffer defaults", func(t *testing.T) {
		if DefaultBufferSize != 32*1024 {
			t.Errorf("DefaultBufferSize = %d, want %d", DefaultBufferSize, 32*1024)
		}
		if DefaultMaxBufferSize != 10*1024*1024 {
			t.Errorf("DefaultMaxBufferSize = %d, want %d", DefaultMaxBufferSize, 10*1024*1024)
		}
	})

	t.Run("worker defaults", func(t *testing.T) {
		if DefaultWorkerPoolSize != 100 {
			t.Errorf("DefaultWorkerPoolSize = %d, want 100", DefaultWorkerPoolSize)
		}
	})

	t.Run("xDS defaults", func(t *testing.T) {
		if DefaultXDSTimeout != 30*time.Second {
			t.Errorf("DefaultXDSTimeout = %v, want 30s", DefaultXDSTimeout)
		}
		if DefaultXDSRetryInterval != 5*time.Second {
			t.Errorf("DefaultXDSRetryInterval = %v, want 5s", DefaultXDSRetryInterval)
		}
		if DefaultXDSMaxRetries != 10 {
			t.Errorf("DefaultXDSMaxRetries = %d, want 10", DefaultXDSMaxRetries)
		}
	})

	t.Run("load balancer defaults", func(t *testing.T) {
		if DefaultVirtualNodes != 100 {
			t.Errorf("DefaultVirtualNodes = %d, want 100", DefaultVirtualNodes)
		}
	})
}

// TestGetDefaults_AllFields verifies GetDefaults returns a fully populated Defaults struct.
func TestGetDefaults_AllFields(t *testing.T) {
	defaults := GetDefaults()

	if defaults == nil {
		t.Fatal("GetDefaults returned nil")
	}

	// Server defaults
	if defaults.Server.AdminAddress != DefaultAdminAddress {
		t.Errorf("Server.AdminAddress = %s, want %s", defaults.Server.AdminAddress, DefaultAdminAddress)
	}
	if defaults.Server.ShutdownTimeout != DefaultShutdownTimeout {
		t.Errorf("Server.ShutdownTimeout = %v, want %v", defaults.Server.ShutdownTimeout, DefaultShutdownTimeout)
	}
	if defaults.Server.ReadTimeout != DefaultReadTimeout {
		t.Errorf("Server.ReadTimeout = %v, want %v", defaults.Server.ReadTimeout, DefaultReadTimeout)
	}
	if defaults.Server.WriteTimeout != DefaultWriteTimeout {
		t.Errorf("Server.WriteTimeout = %v, want %v", defaults.Server.WriteTimeout, DefaultWriteTimeout)
	}
	if defaults.Server.IdleTimeout != DefaultIdleTimeout {
		t.Errorf("Server.IdleTimeout = %v, want %v", defaults.Server.IdleTimeout, DefaultIdleTimeout)
	}
	if defaults.Server.MaxHeaderBytes != DefaultMaxHeaderBytes {
		t.Errorf("Server.MaxHeaderBytes = %d, want %d", defaults.Server.MaxHeaderBytes, DefaultMaxHeaderBytes)
	}

	// Connection pool defaults
	if defaults.ConnectionPool.MaxConnections != DefaultMaxConnections {
		t.Errorf("ConnectionPool.MaxConnections = %d, want %d", defaults.ConnectionPool.MaxConnections, DefaultMaxConnections)
	}
	if defaults.ConnectionPool.MaxIdleConnections != DefaultMaxIdleConnections {
		t.Errorf("ConnectionPool.MaxIdleConnections = %d, want %d", defaults.ConnectionPool.MaxIdleConnections, DefaultMaxIdleConnections)
	}
	if defaults.ConnectionPool.ConnectionTimeout != DefaultConnectionTimeout {
		t.Errorf("ConnectionPool.ConnectionTimeout = %v, want %v", defaults.ConnectionPool.ConnectionTimeout, DefaultConnectionTimeout)
	}
	if defaults.ConnectionPool.IdleTimeout != DefaultConnectionIdleTime {
		t.Errorf("ConnectionPool.IdleTimeout = %v, want %v", defaults.ConnectionPool.IdleTimeout, DefaultConnectionIdleTime)
	}

	// Health check defaults
	if defaults.HealthCheck.Interval != DefaultHealthCheckInterval {
		t.Errorf("HealthCheck.Interval = %v, want %v", defaults.HealthCheck.Interval, DefaultHealthCheckInterval)
	}
	if defaults.HealthCheck.Timeout != DefaultHealthCheckTimeout {
		t.Errorf("HealthCheck.Timeout = %v, want %v", defaults.HealthCheck.Timeout, DefaultHealthCheckTimeout)
	}
	if defaults.HealthCheck.UnhealthyThreshold != DefaultUnhealthyThreshold {
		t.Errorf("HealthCheck.UnhealthyThreshold = %d, want %d", defaults.HealthCheck.UnhealthyThreshold, DefaultUnhealthyThreshold)
	}
	if defaults.HealthCheck.HealthyThreshold != DefaultHealthyThreshold {
		t.Errorf("HealthCheck.HealthyThreshold = %d, want %d", defaults.HealthCheck.HealthyThreshold, DefaultHealthyThreshold)
	}
	if defaults.HealthCheck.Jitter != DefaultHealthCheckJitter {
		t.Errorf("HealthCheck.Jitter = %v, want %v", defaults.HealthCheck.Jitter, DefaultHealthCheckJitter)
	}

	// Circuit breaker defaults
	if defaults.CircuitBreaker.Threshold != DefaultCircuitBreakerThreshold {
		t.Errorf("CircuitBreaker.Threshold = %d, want %d", defaults.CircuitBreaker.Threshold, DefaultCircuitBreakerThreshold)
	}
	if defaults.CircuitBreaker.Timeout != DefaultCircuitBreakerTimeout {
		t.Errorf("CircuitBreaker.Timeout = %v, want %v", defaults.CircuitBreaker.Timeout, DefaultCircuitBreakerTimeout)
	}
	if defaults.CircuitBreaker.HalfOpenMax != DefaultCircuitBreakerHalfOpenMax {
		t.Errorf("CircuitBreaker.HalfOpenMax = %d, want %d", defaults.CircuitBreaker.HalfOpenMax, DefaultCircuitBreakerHalfOpenMax)
	}
	if defaults.CircuitBreaker.FailureRatio != DefaultCircuitBreakerFailureRatio {
		t.Errorf("CircuitBreaker.FailureRatio = %f, want %f", defaults.CircuitBreaker.FailureRatio, DefaultCircuitBreakerFailureRatio)
	}
	if defaults.CircuitBreaker.MinRequests != DefaultCircuitBreakerMinRequests {
		t.Errorf("CircuitBreaker.MinRequests = %d, want %d", defaults.CircuitBreaker.MinRequests, DefaultCircuitBreakerMinRequests)
	}

	// Rate limit defaults
	if defaults.RateLimit.RequestsPerSecond != DefaultRateLimitRequestsPerSecond {
		t.Errorf("RateLimit.RequestsPerSecond = %f, want %d", defaults.RateLimit.RequestsPerSecond, DefaultRateLimitRequestsPerSecond)
	}
	if defaults.RateLimit.BurstSize != DefaultRateLimitBurstSize {
		t.Errorf("RateLimit.BurstSize = %d, want %d", defaults.RateLimit.BurstSize, DefaultRateLimitBurstSize)
	}
	if defaults.RateLimit.CleanupPeriod != DefaultRateLimitCleanupPeriod {
		t.Errorf("RateLimit.CleanupPeriod = %v, want %v", defaults.RateLimit.CleanupPeriod, DefaultRateLimitCleanupPeriod)
	}

	// Retry defaults
	if defaults.Retry.MaxRetries != DefaultMaxRetries {
		t.Errorf("Retry.MaxRetries = %d, want %d", defaults.Retry.MaxRetries, DefaultMaxRetries)
	}
	if defaults.Retry.BaseDelay != DefaultRetryBaseDelay {
		t.Errorf("Retry.BaseDelay = %v, want %v", defaults.Retry.BaseDelay, DefaultRetryBaseDelay)
	}
	if defaults.Retry.MaxDelay != DefaultRetryMaxDelay {
		t.Errorf("Retry.MaxDelay = %v, want %v", defaults.Retry.MaxDelay, DefaultRetryMaxDelay)
	}
	if defaults.Retry.BackoffFactor != DefaultRetryBackoffFactor {
		t.Errorf("Retry.BackoffFactor = %f, want %f", defaults.Retry.BackoffFactor, DefaultRetryBackoffFactor)
	}

	// Compression defaults
	if defaults.Compression.MinSize != DefaultCompressionMinSize {
		t.Errorf("Compression.MinSize = %d, want %d", defaults.Compression.MinSize, DefaultCompressionMinSize)
	}
	if defaults.Compression.Level != DefaultCompressionLevel {
		t.Errorf("Compression.Level = %d, want %d", defaults.Compression.Level, DefaultCompressionLevel)
	}

	// Tracing defaults
	if defaults.Tracing.SampleRate != DefaultTraceSampleRate {
		t.Errorf("Tracing.SampleRate = %f, want %f", defaults.Tracing.SampleRate, DefaultTraceSampleRate)
	}

	// Logging defaults
	if defaults.Logging.Level != DefaultLogLevel {
		t.Errorf("Logging.Level = %s, want %s", defaults.Logging.Level, DefaultLogLevel)
	}
	if defaults.Logging.Format != DefaultLogFormat {
		t.Errorf("Logging.Format = %s, want %s", defaults.Logging.Format, DefaultLogFormat)
	}
}

// TestApplyDefaults_Tracing tests that tracing defaults are applied correctly.
func TestApplyDefaults_Tracing(t *testing.T) {
	cfg := &Config{}
	cfg.ApplyDefaults()

	if cfg.Tracing.SampleRate != DefaultTraceSampleRate {
		t.Errorf("Tracing.SampleRate = %f, want %f", cfg.Tracing.SampleRate, DefaultTraceSampleRate)
	}
}

// TestApplyDefaults_DoesNotOverwriteTracing tests that non-zero tracing values are preserved.
func TestApplyDefaults_DoesNotOverwriteTracing(t *testing.T) {
	cfg := &Config{
		Tracing: TracingConfig{
			SampleRate: 0.5,
		},
	}
	cfg.ApplyDefaults()

	if cfg.Tracing.SampleRate != 0.5 {
		t.Errorf("Tracing.SampleRate = %f, want 0.5", cfg.Tracing.SampleRate)
	}
}

// TestApplyClusterDefaults_MultipleHealthChecks tests that defaults are applied to multiple health checks.
func TestApplyClusterDefaults_MultipleHealthChecks(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name: "test-cluster",
					HealthChecks: []HealthCheckConfig{
						{}, // Empty, should get all defaults
						{
							Interval: 15 * time.Second, // Partial, should keep existing values
						},
					},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	cluster := cfg.StaticResources.Clusters[0]

	// First health check should have all defaults
	hc1 := cluster.HealthChecks[0]
	if hc1.Interval != DefaultHealthCheckInterval {
		t.Errorf("hc1.Interval = %v, want %v", hc1.Interval, DefaultHealthCheckInterval)
	}
	if hc1.Timeout != DefaultHealthCheckTimeout {
		t.Errorf("hc1.Timeout = %v, want %v", hc1.Timeout, DefaultHealthCheckTimeout)
	}
	if hc1.UnhealthyThreshold != DefaultUnhealthyThreshold {
		t.Errorf("hc1.UnhealthyThreshold = %d, want %d", hc1.UnhealthyThreshold, DefaultUnhealthyThreshold)
	}
	if hc1.HealthyThreshold != DefaultHealthyThreshold {
		t.Errorf("hc1.HealthyThreshold = %d, want %d", hc1.HealthyThreshold, DefaultHealthyThreshold)
	}

	// Second health check should keep its custom interval but get defaults for the rest
	hc2 := cluster.HealthChecks[1]
	if hc2.Interval != 15*time.Second {
		t.Errorf("hc2.Interval = %v, want 15s (should be preserved)", hc2.Interval)
	}
	if hc2.Timeout != DefaultHealthCheckTimeout {
		t.Errorf("hc2.Timeout = %v, want %v", hc2.Timeout, DefaultHealthCheckTimeout)
	}
}

// TestApplyClusterDefaults_PreserveConnectTimeout tests that non-zero connect timeout is preserved.
func TestApplyClusterDefaults_PreserveConnectTimeout(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name:           "test-cluster",
					ConnectTimeout: 10 * time.Second,
				},
			},
		},
	}
	cfg.ApplyDefaults()

	cluster := cfg.StaticResources.Clusters[0]
	if cluster.ConnectTimeout != 10*time.Second {
		t.Errorf("ConnectTimeout = %v, want 10s (should be preserved)", cluster.ConnectTimeout)
	}
}

// TestApplyDefaults_MultipleClusters tests that defaults are applied to all clusters.
func TestApplyDefaults_MultipleClusters(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "cluster-1"},
				{Name: "cluster-2"},
				{Name: "cluster-3"},
			},
		},
	}
	cfg.ApplyDefaults()

	for i, cluster := range cfg.StaticResources.Clusters {
		if cluster.ConnectTimeout != DefaultConnectionTimeout {
			t.Errorf("cluster[%d].ConnectTimeout = %v, want %v", i, cluster.ConnectTimeout, DefaultConnectionTimeout)
		}
	}
}

// TestDefaults_Types verifies that all types in Defaults struct have expected fields.
func TestDefaults_Types(t *testing.T) {
	t.Run("ServerDefaults", func(t *testing.T) {
		sd := ServerDefaults{}
		sd.AdminAddress = "test"
		sd.ShutdownTimeout = time.Second
		sd.ReadTimeout = time.Second
		sd.WriteTimeout = time.Second
		sd.IdleTimeout = time.Second
		sd.MaxHeaderBytes = 100
		// If this compiles, the type has all expected fields
	})

	t.Run("ConnectionPoolDefaults", func(t *testing.T) {
		cpd := ConnectionPoolDefaults{}
		cpd.MaxConnections = 100
		cpd.MaxIdleConnections = 50
		cpd.ConnectionTimeout = time.Second
		cpd.IdleTimeout = time.Second
	})

	t.Run("HealthCheckDefaults", func(t *testing.T) {
		hcd := HealthCheckDefaults{}
		hcd.Interval = time.Second
		hcd.Timeout = time.Second
		hcd.UnhealthyThreshold = 3
		hcd.HealthyThreshold = 2
		hcd.Jitter = time.Second
	})

	t.Run("CircuitBreakerDefaults", func(t *testing.T) {
		cbd := CircuitBreakerDefaults{}
		cbd.Threshold = 5
		cbd.Timeout = time.Second
		cbd.HalfOpenMax = 3
		cbd.FailureRatio = 0.5
		cbd.MinRequests = 10
	})

	t.Run("RateLimitDefaults", func(t *testing.T) {
		rld := RateLimitDefaults{}
		rld.RequestsPerSecond = 1000
		rld.BurstSize = 100
		rld.CleanupPeriod = time.Minute
	})

	t.Run("RetryDefaults", func(t *testing.T) {
		rd := RetryDefaults{}
		rd.MaxRetries = 3
		rd.BaseDelay = time.Millisecond
		rd.MaxDelay = time.Second
		rd.BackoffFactor = 2.0
	})

	t.Run("CompressionDefaults", func(t *testing.T) {
		cd := CompressionDefaults{}
		cd.MinSize = 1024
		cd.Level = 6
	})

	t.Run("TracingDefaults", func(t *testing.T) {
		td := TracingDefaults{}
		td.SampleRate = 1.0
	})

	t.Run("LoggingDefaults", func(t *testing.T) {
		ld := LoggingDefaults{}
		ld.Level = "info"
		ld.Format = "json"
	})
}

// TestDefaultValues_Reasonable verifies that default values are reasonable for production use.
func TestDefaultValues_Reasonable(t *testing.T) {
	// These tests verify that default values make sense for production

	t.Run("timeouts are positive", func(t *testing.T) {
		if DefaultShutdownTimeout <= 0 {
			t.Error("DefaultShutdownTimeout should be positive")
		}
		if DefaultReadTimeout <= 0 {
			t.Error("DefaultReadTimeout should be positive")
		}
		if DefaultWriteTimeout <= 0 {
			t.Error("DefaultWriteTimeout should be positive")
		}
		if DefaultIdleTimeout <= 0 {
			t.Error("DefaultIdleTimeout should be positive")
		}
		if DefaultConnectionTimeout <= 0 {
			t.Error("DefaultConnectionTimeout should be positive")
		}
		if DefaultHealthCheckInterval <= 0 {
			t.Error("DefaultHealthCheckInterval should be positive")
		}
		if DefaultHealthCheckTimeout <= 0 {
			t.Error("DefaultHealthCheckTimeout should be positive")
		}
	})

	t.Run("health check timeout less than interval", func(t *testing.T) {
		if DefaultHealthCheckTimeout >= DefaultHealthCheckInterval {
			t.Error("DefaultHealthCheckTimeout should be less than DefaultHealthCheckInterval")
		}
	})

	t.Run("retry delays in correct order", func(t *testing.T) {
		if DefaultRetryBaseDelay >= DefaultRetryMaxDelay {
			t.Error("DefaultRetryBaseDelay should be less than DefaultRetryMaxDelay")
		}
	})

	t.Run("backoff factor greater than 1", func(t *testing.T) {
		if DefaultRetryBackoffFactor <= 1 {
			t.Error("DefaultRetryBackoffFactor should be greater than 1")
		}
	})

	t.Run("thresholds are positive", func(t *testing.T) {
		if DefaultUnhealthyThreshold <= 0 {
			t.Error("DefaultUnhealthyThreshold should be positive")
		}
		if DefaultHealthyThreshold <= 0 {
			t.Error("DefaultHealthyThreshold should be positive")
		}
		if DefaultCircuitBreakerThreshold <= 0 {
			t.Error("DefaultCircuitBreakerThreshold should be positive")
		}
	})

	t.Run("connection limits are reasonable", func(t *testing.T) {
		if DefaultMaxConnections <= 0 {
			t.Error("DefaultMaxConnections should be positive")
		}
		if DefaultMaxIdleConnections > DefaultMaxConnections {
			t.Error("DefaultMaxIdleConnections should not exceed DefaultMaxConnections")
		}
	})

	t.Run("sample rate is valid", func(t *testing.T) {
		if DefaultTraceSampleRate < 0 || DefaultTraceSampleRate > 1 {
			t.Error("DefaultTraceSampleRate should be between 0 and 1")
		}
	})

	t.Run("failure ratio is valid", func(t *testing.T) {
		if DefaultCircuitBreakerFailureRatio <= 0 || DefaultCircuitBreakerFailureRatio > 1 {
			t.Error("DefaultCircuitBreakerFailureRatio should be between 0 and 1")
		}
	})

	t.Run("buffer sizes are positive powers of 2 (or reasonable)", func(t *testing.T) {
		if DefaultBufferSize <= 0 {
			t.Error("DefaultBufferSize should be positive")
		}
		if DefaultMaxBufferSize <= DefaultBufferSize {
			t.Error("DefaultMaxBufferSize should be greater than DefaultBufferSize")
		}
	})
}

func TestApplyDefaults_ServerConfig(t *testing.T) {
	cfg := &Config{}
	cfg.ApplyDefaults()

	if cfg.Server.ShutdownTimeout != DefaultShutdownTimeout {
		t.Errorf("expected ShutdownTimeout %v, got %v", DefaultShutdownTimeout, cfg.Server.ShutdownTimeout)
	}
	if cfg.Server.DefaultRequestTimeout != DefaultServerRequestTimeout {
		t.Errorf("expected DefaultRequestTimeout %v, got %v", DefaultServerRequestTimeout, cfg.Server.DefaultRequestTimeout)
	}
	if cfg.Server.ViaPseudonym != "lattice" {
		t.Errorf("expected ViaPseudonym 'lattice', got %q", cfg.Server.ViaPseudonym)
	}
}

func TestApplyDefaults_ServerConfigPreservesExisting(t *testing.T) {
	cfg := &Config{
		Server: ServerConfig{
			ShutdownTimeout:       10 * time.Second,
			DefaultRequestTimeout: 5 * time.Second,
			ViaPseudonym:          "custom-proxy",
		},
	}
	cfg.ApplyDefaults()

	if cfg.Server.ShutdownTimeout != 10*time.Second {
		t.Errorf("expected ShutdownTimeout to be preserved as 10s, got %v", cfg.Server.ShutdownTimeout)
	}
	if cfg.Server.DefaultRequestTimeout != 5*time.Second {
		t.Errorf("expected DefaultRequestTimeout to be preserved as 5s, got %v", cfg.Server.DefaultRequestTimeout)
	}
	if cfg.Server.ViaPseudonym != "custom-proxy" {
		t.Errorf("expected ViaPseudonym to be preserved as 'custom-proxy', got %q", cfg.Server.ViaPseudonym)
	}
}

func TestApplyDefaults_EndpointWeight(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name: "backend",
					LoadAssignment: &LoadAssignmentConfig{
						Endpoints: []EndpointConfig{
							{Address: "127.0.0.1", Port: 8080, Weight: 0},
							{Address: "127.0.0.1", Port: 8081, Weight: 5},
						},
					},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	eps := cfg.StaticResources.Clusters[0].LoadAssignment.Endpoints
	if eps[0].Weight != 1 {
		t.Errorf("expected default weight 1 for endpoint with weight 0, got %d", eps[0].Weight)
	}
	if eps[1].Weight != 5 {
		t.Errorf("expected preserved weight 5, got %d", eps[1].Weight)
	}
}

func TestApplyDefaults_HTTPHealthCheckStatuses(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name: "backend",
					HealthChecks: []HealthCheckConfig{
						{
							HTTP: &HTTPCheckConfig{
								Path: "/health",
							},
						},
					},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	statuses := cfg.StaticResources.Clusters[0].HealthChecks[0].HTTP.ExpectedStatuses
	if len(statuses) != 1 || statuses[0] != 200 {
		t.Errorf("expected default expected_statuses [200], got %v", statuses)
	}
}

func TestApplyDefaults_HTTPHealthCheckPreservesStatuses(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name: "backend",
					HealthChecks: []HealthCheckConfig{
						{
							HTTP: &HTTPCheckConfig{
								Path:             "/health",
								ExpectedStatuses: []int{200, 204},
							},
						},
					},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	statuses := cfg.StaticResources.Clusters[0].HealthChecks[0].HTTP.ExpectedStatuses
	if len(statuses) != 2 || statuses[0] != 200 || statuses[1] != 204 {
		t.Errorf("expected preserved expected_statuses [200, 204], got %v", statuses)
	}
}

func TestApplyNextGenDefaults_EdgeCache(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			Edge: EdgeConfig{
				Enabled: true,
				Cache: EdgeCacheConfig{
					Enabled: true,
				},
			},
		},
	}
	cfg.ApplyDefaults()

	d := DefaultNextGenConfig()
	if cfg.NextGen.Edge.Cache.DefaultTTL != d.Edge.Cache.DefaultTTL {
		t.Errorf("expected DefaultTTL %v, got %v", d.Edge.Cache.DefaultTTL, cfg.NextGen.Edge.Cache.DefaultTTL)
	}
	if cfg.NextGen.Edge.Cache.MaxSize != d.Edge.Cache.MaxSize {
		t.Errorf("expected MaxSize %v, got %v", d.Edge.Cache.MaxSize, cfg.NextGen.Edge.Cache.MaxSize)
	}
	if cfg.NextGen.Edge.Cache.MaxEntries != d.Edge.Cache.MaxEntries {
		t.Errorf("expected MaxEntries %v, got %v", d.Edge.Cache.MaxEntries, cfg.NextGen.Edge.Cache.MaxEntries)
	}
}

func TestApplyNextGenDefaults_DisabledFeatureNoDefaults(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			Edge: EdgeConfig{
				Enabled: false,
				Cache: EdgeCacheConfig{
					Enabled: true,
				},
			},
		},
	}
	cfg.ApplyDefaults()

	// Disabled feature should not get defaults applied
	if cfg.NextGen.Edge.Cache.DefaultTTL != 0 {
		t.Errorf("expected no DefaultTTL for disabled edge, got %v", cfg.NextGen.Edge.Cache.DefaultTTL)
	}
}

func TestApplyNextGenDefaults_GraphQL(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GraphQL: GraphQLConfig{
				Enabled: true,
				Upstreams: []GraphQLUpstreamConfig{
					{Name: "test", URL: "http://localhost:4000/graphql"},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	d := DefaultNextGenConfig()
	if cfg.NextGen.GraphQL.MaxQueryDepth != d.GraphQL.MaxQueryDepth {
		t.Errorf("expected MaxQueryDepth %d, got %d", d.GraphQL.MaxQueryDepth, cfg.NextGen.GraphQL.MaxQueryDepth)
	}
	if cfg.NextGen.GraphQL.MaxQueryComplexity != d.GraphQL.MaxQueryComplexity {
		t.Errorf("expected MaxQueryComplexity %d, got %d", d.GraphQL.MaxQueryComplexity, cfg.NextGen.GraphQL.MaxQueryComplexity)
	}
	if cfg.NextGen.GraphQL.CacheTTL != d.GraphQL.CacheTTL {
		t.Errorf("expected CacheTTL %v, got %v", d.GraphQL.CacheTTL, cfg.NextGen.GraphQL.CacheTTL)
	}
}

func TestApplyNextGenDefaults_GitOps(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GitOps: GitOpsConfigSchema{
				Enabled: true,
				Syncer: SyncerConfigSchema{
					SourcePath: "/tmp/config",
				},
			},
		},
	}
	cfg.ApplyDefaults()

	d := DefaultNextGenConfig()
	if cfg.NextGen.GitOps.Syncer.SyncInterval != d.GitOps.Syncer.SyncInterval {
		t.Errorf("expected SyncInterval %v, got %v", d.GitOps.Syncer.SyncInterval, cfg.NextGen.GitOps.Syncer.SyncInterval)
	}
	if cfg.NextGen.GitOps.Syncer.MergeStrategy != d.GitOps.Syncer.MergeStrategy {
		t.Errorf("expected MergeStrategy %q, got %q", d.GitOps.Syncer.MergeStrategy, cfg.NextGen.GitOps.Syncer.MergeStrategy)
	}
	if cfg.NextGen.GitOps.Syncer.MaxRetries != d.GitOps.Syncer.MaxRetries {
		t.Errorf("expected MaxRetries %d, got %d", d.GitOps.Syncer.MaxRetries, cfg.NextGen.GitOps.Syncer.MaxRetries)
	}
}

func TestApplyNextGenDefaults_Protocol(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			Protocol: ProtocolConfig{
				Enabled: true,
			},
		},
	}
	cfg.ApplyDefaults()

	d := DefaultNextGenConfig()
	if cfg.NextGen.Protocol.ReadTimeout != d.Protocol.ReadTimeout {
		t.Errorf("expected ReadTimeout %v, got %v", d.Protocol.ReadTimeout, cfg.NextGen.Protocol.ReadTimeout)
	}
	if cfg.NextGen.Protocol.MaxPeekBytes != d.Protocol.MaxPeekBytes {
		t.Errorf("expected MaxPeekBytes %d, got %d", d.Protocol.MaxPeekBytes, cfg.NextGen.Protocol.MaxPeekBytes)
	}
	if cfg.NextGen.Protocol.DefaultProtocol != d.Protocol.DefaultProtocol {
		t.Errorf("expected DefaultProtocol %q, got %q", d.Protocol.DefaultProtocol, cfg.NextGen.Protocol.DefaultProtocol)
	}
}

func TestApplyNextGenDefaults_PreservesUserValues(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GraphQL: GraphQLConfig{
				Enabled:       true,
				MaxQueryDepth: 25,
				CacheTTL:      120 * time.Second,
				Upstreams: []GraphQLUpstreamConfig{
					{Name: "test", URL: "http://localhost:4000"},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	if cfg.NextGen.GraphQL.MaxQueryDepth != 25 {
		t.Errorf("expected preserved MaxQueryDepth 25, got %d", cfg.NextGen.GraphQL.MaxQueryDepth)
	}
	if cfg.NextGen.GraphQL.CacheTTL != 120*time.Second {
		t.Errorf("expected preserved CacheTTL 120s, got %v", cfg.NextGen.GraphQL.CacheTTL)
	}
}
