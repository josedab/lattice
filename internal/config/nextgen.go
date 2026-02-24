// Package config handles Lattice configuration.
package config

import "time"

// NextGenConfig contains configuration for next-generation features.
type NextGenConfig struct {
	// Edge computing configuration
	Edge EdgeConfig `yaml:"edge"`

	// gRPC-Web gateway configuration
	GRPCWeb GRPCWebConfig `yaml:"grpc_web"`

	// Protocol detection configuration
	Protocol ProtocolConfig `yaml:"protocol"`

	// GitOps configuration
	GitOps GitOpsConfigSchema `yaml:"gitops"`

	// GraphQL federation configuration
	GraphQL GraphQLConfig `yaml:"graphql"`
}

// ============================================================================
// Edge Computing Configuration
// ============================================================================

// EdgeConfig configures edge computing features.
type EdgeConfig struct {
	// Enabled enables edge computing features
	Enabled bool `yaml:"enabled"`

	// Cache configuration
	Cache EdgeCacheConfig `yaml:"cache"`

	// Geo-routing configuration
	GeoRouting GeoRoutingConfig `yaml:"geo_routing"`

	// Edge functions configuration
	Functions EdgeFunctionsConfig `yaml:"functions"`
}

// EdgeCacheConfig configures edge caching.
type EdgeCacheConfig struct {
	// Enabled enables edge caching
	Enabled bool `yaml:"enabled"`

	// DefaultTTL is the default cache TTL
	DefaultTTL time.Duration `yaml:"default_ttl"`

	// MaxSize is the maximum cache size in bytes
	MaxSize int64 `yaml:"max_size"`

	// MaxEntries is the maximum number of cache entries
	MaxEntries int `yaml:"max_entries"`

	// StaleWhileRevalidate allows serving stale content while revalidating
	StaleWhileRevalidate time.Duration `yaml:"stale_while_revalidate"`

	// StaleIfError serves stale content if upstream errors
	StaleIfError time.Duration `yaml:"stale_if_error"`

	// CacheRules defines caching rules
	CacheRules []CacheRuleConfig `yaml:"rules"`
}

// CacheRuleConfig configures a cache rule.
type CacheRuleConfig struct {
	// PathPrefix matches requests by path prefix
	PathPrefix string `yaml:"path_prefix"`

	// Methods is the list of HTTP methods to cache
	Methods []string `yaml:"methods"`

	// TTL is the cache TTL for matching requests
	TTL time.Duration `yaml:"ttl"`

	// CacheableStatuses are HTTP status codes to cache
	CacheableStatuses []int `yaml:"cacheable_statuses"`

	// VaryHeaders are headers to include in cache key
	VaryHeaders []string `yaml:"vary_headers"`
}

// GeoRoutingConfig configures geographic routing.
type GeoRoutingConfig struct {
	// Enabled enables geo-routing
	Enabled bool `yaml:"enabled"`

	// Provider specifies the GeoIP provider (maxmind, ip2location, etc.)
	Provider string `yaml:"provider"`

	// DatabasePath is the path to the GeoIP database
	DatabasePath string `yaml:"database_path"`

	// DefaultRegion is the default region for unresolved IPs
	DefaultRegion string `yaml:"default_region"`

	// Regions defines geographic regions
	Regions []GeoRegionConfig `yaml:"regions"`

	// GeoFences defines geographic fences
	GeoFences []GeoFenceConfig `yaml:"geo_fences"`
}

// GeoRegionConfig configures a geographic region.
type GeoRegionConfig struct {
	// Name is the region name
	Name string `yaml:"name"`

	// Countries lists country codes in this region
	Countries []string `yaml:"countries"`

	// Endpoints are preferred endpoints for this region
	Endpoints []string `yaml:"endpoints"`

	// Priority is the region priority
	Priority int `yaml:"priority"`
}

// GeoFenceConfig configures a geo fence.
type GeoFenceConfig struct {
	// ID is the fence identifier
	ID string `yaml:"id"`

	// Name is the fence name
	Name string `yaml:"name"`

	// Type is the fence type (country, circle, polygon)
	Type string `yaml:"type"`

	// Countries for country-type fences
	Countries []string `yaml:"countries"`

	// Action when fence matches (allow, deny, redirect, route)
	Action string `yaml:"action"`

	// RedirectURL for redirect actions
	RedirectURL string `yaml:"redirect_url"`

	// TargetCluster for route actions
	TargetCluster string `yaml:"target_cluster"`
}

// EdgeFunctionsConfig configures edge functions.
type EdgeFunctionsConfig struct {
	// Enabled enables edge functions
	Enabled bool `yaml:"enabled"`

	// MaxConcurrency is the maximum concurrent function executions
	MaxConcurrency int `yaml:"max_concurrency"`

	// DefaultTimeout is the default function execution timeout
	DefaultTimeout time.Duration `yaml:"default_timeout"`

	// MaxMemoryMB is the maximum memory per function in MB
	MaxMemoryMB int `yaml:"max_memory_mb"`

	// ColdStartPoolSize is the size of the cold start pool
	ColdStartPoolSize int `yaml:"cold_start_pool_size"`

	// Functions defines edge functions
	Functions []EdgeFunctionConfig `yaml:"functions"`
}

// EdgeFunctionConfig configures an edge function.
type EdgeFunctionConfig struct {
	// ID is the function identifier
	ID string `yaml:"id"`

	// Name is the function name
	Name string `yaml:"name"`

	// Runtime is the function runtime (js, wasm, lua, native)
	Runtime string `yaml:"runtime"`

	// SourcePath is the path to the function source
	SourcePath string `yaml:"source_path"`

	// Handler is the function handler name
	Handler string `yaml:"handler"`

	// Triggers defines when the function is invoked
	Triggers []EdgeTriggerConfig `yaml:"triggers"`

	// Timeout is the function timeout
	Timeout time.Duration `yaml:"timeout"`

	// MemoryMB is the memory limit in MB
	MemoryMB int `yaml:"memory_mb"`
}

// EdgeTriggerConfig configures a function trigger.
type EdgeTriggerConfig struct {
	// Type is the trigger type (request, schedule, event)
	Type string `yaml:"type"`

	// PathPrefix for request triggers
	PathPrefix string `yaml:"path_prefix"`

	// Methods for request triggers
	Methods []string `yaml:"methods"`

	// Schedule for schedule triggers (cron format)
	Schedule string `yaml:"schedule"`
}

// ============================================================================
// gRPC-Web Gateway Configuration
// ============================================================================

// GRPCWebConfig configures the gRPC-Web gateway.
type GRPCWebConfig struct {
	// Enabled enables the gRPC-Web gateway
	Enabled bool `yaml:"enabled"`

	// BackendAddr is the gRPC backend address
	BackendAddr string `yaml:"backend_addr"`

	// AllowedOrigins for CORS
	AllowedOrigins []string `yaml:"allowed_origins"`

	// AllowAllOrigins allows all origins (use with caution)
	AllowAllOrigins bool `yaml:"allow_all_origins"`

	// MaxMessageSize is the maximum message size in bytes
	MaxMessageSize int `yaml:"max_message_size"`

	// RequestTimeout is the request timeout
	RequestTimeout time.Duration `yaml:"request_timeout"`

	// EnableWebsocket enables WebSocket support
	EnableWebsocket bool `yaml:"enable_websocket"`

	// EnableStreaming enables streaming support
	EnableStreaming bool `yaml:"enable_streaming"`

	// EnableCompression enables compression
	EnableCompression bool `yaml:"enable_compression"`
}

// ============================================================================
// Protocol Detection Configuration
// ============================================================================

// ProtocolConfig configures protocol detection.
type ProtocolConfig struct {
	// Enabled enables protocol auto-detection
	Enabled bool `yaml:"enabled"`

	// ReadTimeout for reading protocol hints
	ReadTimeout time.Duration `yaml:"read_timeout"`

	// MaxPeekBytes is the maximum bytes to peek for detection
	MaxPeekBytes int `yaml:"max_peek_bytes"`

	// EnableTLSDetection enables TLS protocol detection
	EnableTLSDetection bool `yaml:"enable_tls_detection"`

	// EnableH2CDetection enables HTTP/2 cleartext detection
	EnableH2CDetection bool `yaml:"enable_h2c_detection"`

	// DefaultProtocol when detection fails
	DefaultProtocol string `yaml:"default_protocol"`

	// CustomRules defines custom detection rules
	CustomRules []ProtocolRuleConfig `yaml:"custom_rules"`
}

// ProtocolRuleConfig configures a protocol detection rule.
type ProtocolRuleConfig struct {
	// Name is the rule name
	Name string `yaml:"name"`

	// Protocol is the detected protocol
	Protocol string `yaml:"protocol"`

	// Priority is the rule priority
	Priority int `yaml:"priority"`

	// MagicBytes matches by magic bytes (hex encoded)
	MagicBytes string `yaml:"magic_bytes"`

	// ContentType matches by Content-Type header
	ContentType string `yaml:"content_type"`

	// SNIPattern matches by SNI pattern (glob)
	SNIPattern string `yaml:"sni_pattern"`
}

// ============================================================================
// GitOps Configuration
// ============================================================================

// GitOpsConfigSchema configures GitOps synchronization.
type GitOpsConfigSchema struct {
	// Enabled enables GitOps mode
	Enabled bool `yaml:"enabled"`

	// Syncer configuration
	Syncer SyncerConfigSchema `yaml:"syncer"`

	// DriftDetection configuration
	DriftDetection DriftDetectionConfig `yaml:"drift_detection"`

	// Webhooks configuration
	Webhooks WebhookConfigSchema `yaml:"webhooks"`

	// Integration configuration
	Integration IntegrationConfigSchema `yaml:"integration"`
}

// SyncerConfigSchema configures configuration synchronization.
type SyncerConfigSchema struct {
	// SourcePath is the path to watch for config changes
	SourcePath string `yaml:"source_path"`

	// TargetConfig is the path to write merged config
	TargetConfig string `yaml:"target_config"`

	// SyncInterval is the sync interval
	SyncInterval time.Duration `yaml:"sync_interval"`

	// ValidationEnabled enables config validation before apply
	ValidationEnabled bool `yaml:"validation_enabled"`

	// DryRun enables dry-run mode
	DryRun bool `yaml:"dry_run"`

	// MaxRetries is the maximum retry attempts
	MaxRetries int `yaml:"max_retries"`

	// RetryBackoff is the retry backoff duration
	RetryBackoff time.Duration `yaml:"retry_backoff"`

	// MergeStrategy is the config merge strategy (replace, patch, deep)
	MergeStrategy string `yaml:"merge_strategy"`
}

// DriftDetectionConfig configures drift detection.
type DriftDetectionConfig struct {
	// Enabled enables drift detection
	Enabled bool `yaml:"enabled"`

	// CheckInterval is the drift check interval
	CheckInterval time.Duration `yaml:"check_interval"`

	// AlertThreshold is the threshold for alerting (0-1)
	AlertThreshold float64 `yaml:"alert_threshold"`

	// IgnorePaths are paths to ignore for drift detection
	IgnorePaths []string `yaml:"ignore_paths"`

	// SensitivePaths are high-priority paths to always alert on
	SensitivePaths []string `yaml:"sensitive_paths"`

	// AutoRemediate enables automatic drift remediation
	AutoRemediate bool `yaml:"auto_remediate"`

	// RemediateTimeout before automatic remediation
	RemediateTimeout time.Duration `yaml:"remediate_timeout"`
}

// WebhookConfigSchema configures GitOps webhooks.
type WebhookConfigSchema struct {
	// Enabled enables webhook server
	Enabled bool `yaml:"enabled"`

	// Port for webhook server
	Port int `yaml:"port"`

	// SecretToken for webhook validation
	SecretToken string `yaml:"secret_token"`

	// TLS configuration for webhook server
	TLS *TLSConfig `yaml:"tls"`
}

// IntegrationConfigSchema configures GitOps tool integration.
type IntegrationConfigSchema struct {
	// EnableFlux enables Flux integration
	EnableFlux bool `yaml:"enable_flux"`

	// EnableArgoCD enables ArgoCD integration
	EnableArgoCD bool `yaml:"enable_argocd"`

	// StatusReporting enables status reporting back to Git
	StatusReporting bool `yaml:"status_reporting"`

	// SyncWaves enables sync wave support
	SyncWaves bool `yaml:"sync_waves"`
}

// ============================================================================
// GraphQL Configuration
// ============================================================================

// GraphQLConfig configures GraphQL federation.
type GraphQLConfig struct {
	// Enabled enables GraphQL federation
	Enabled bool `yaml:"enabled"`

	// PathPrefix is the URL path prefix for GraphQL requests (default: /graphql)
	PathPrefix string `yaml:"path_prefix"`

	// Upstreams defines GraphQL upstream services
	Upstreams []GraphQLUpstreamConfig `yaml:"upstreams"`

	// MaxQueryDepth limits query depth
	MaxQueryDepth int `yaml:"max_query_depth"`

	// MaxQueryComplexity limits query complexity
	MaxQueryComplexity int `yaml:"max_query_complexity"`

	// EnableIntrospection enables introspection
	EnableIntrospection bool `yaml:"enable_introspection"`

	// EnableCaching enables query caching
	EnableCaching bool `yaml:"enable_caching"`

	// CacheTTL is the cache TTL for queries
	CacheTTL time.Duration `yaml:"cache_ttl"`

	// EnableBatching enables query batching
	EnableBatching bool `yaml:"enable_batching"`

	// BatchWait is the wait time for batching
	BatchWait time.Duration `yaml:"batch_wait"`

	// BatchMaxSize is the maximum batch size
	BatchMaxSize int `yaml:"batch_max_size"`

	// PersistedQueries enables persisted queries
	PersistedQueries bool `yaml:"persisted_queries"`
}

// GraphQLUpstreamConfig configures a GraphQL upstream.
type GraphQLUpstreamConfig struct {
	// Name is the upstream name
	Name string `yaml:"name"`

	// URL is the GraphQL endpoint URL
	URL string `yaml:"url"`

	// Timeout is the request timeout
	Timeout time.Duration `yaml:"timeout"`

	// Headers are custom headers to send
	Headers map[string]string `yaml:"headers"`
}

// DefaultNextGenConfig returns the default next-gen configuration.
func DefaultNextGenConfig() *NextGenConfig {
	return &NextGenConfig{
		Edge: EdgeConfig{
			Enabled: false,
			Cache: EdgeCacheConfig{
				Enabled:              false,
				DefaultTTL:           5 * time.Minute,
				MaxSize:              100 * 1024 * 1024, // 100MB
				MaxEntries:           10000,
				StaleWhileRevalidate: 60 * time.Second,
				StaleIfError:         300 * time.Second,
			},
			GeoRouting: GeoRoutingConfig{
				Enabled:       false,
				DefaultRegion: "default",
			},
			Functions: EdgeFunctionsConfig{
				Enabled:           false,
				MaxConcurrency:    100,
				DefaultTimeout:    30 * time.Second,
				MaxMemoryMB:       128,
				ColdStartPoolSize: 5,
			},
		},
		GRPCWeb: GRPCWebConfig{
			Enabled:           false,
			MaxMessageSize:    4 * 1024 * 1024, // 4MB
			RequestTimeout:    30 * time.Second,
			EnableWebsocket:   true,
			EnableStreaming:   true,
			EnableCompression: true,
		},
		Protocol: ProtocolConfig{
			Enabled:            false,
			ReadTimeout:        5 * time.Second,
			MaxPeekBytes:       1024,
			EnableTLSDetection: true,
			EnableH2CDetection: true,
			DefaultProtocol:    "http/1.1",
		},
		GitOps: GitOpsConfigSchema{
			Enabled: false,
			Syncer: SyncerConfigSchema{
				SyncInterval:      30 * time.Second,
				ValidationEnabled: true,
				MaxRetries:        3,
				RetryBackoff:      time.Second,
				MergeStrategy:     "deep",
			},
			DriftDetection: DriftDetectionConfig{
				Enabled:          false,
				CheckInterval:    60 * time.Second,
				AlertThreshold:   0.1,
				AutoRemediate:    false,
				RemediateTimeout: 5 * time.Minute,
			},
			Webhooks: WebhookConfigSchema{
				Enabled: false,
				Port:    9443,
			},
			Integration: IntegrationConfigSchema{
				EnableFlux:      true,
				EnableArgoCD:    true,
				StatusReporting: true,
				SyncWaves:       true,
			},
		},
		GraphQL: GraphQLConfig{
			Enabled:             false,
			MaxQueryDepth:       10,
			MaxQueryComplexity:  100,
			EnableIntrospection: true,
			EnableCaching:       true,
			CacheTTL:            60 * time.Second,
			EnableBatching:      true,
			BatchWait:           10 * time.Millisecond,
			BatchMaxSize:        10,
			PersistedQueries:    true,
		},
	}
}
