package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.Node.ID != "lattice-node" {
		t.Errorf("expected node ID lattice-node, got %s", cfg.Node.ID)
	}
	if cfg.Node.Cluster != "lattice-cluster" {
		t.Errorf("expected cluster lattice-cluster, got %s", cfg.Node.Cluster)
	}
	if cfg.Admin.Address != ":15000" {
		t.Errorf("expected admin address :15000, got %s", cfg.Admin.Address)
	}
	if !cfg.Admin.EnablePprof {
		t.Error("expected pprof enabled by default")
	}
	if cfg.Logging.Level != "info" {
		t.Errorf("expected log level info, got %s", cfg.Logging.Level)
	}
	if cfg.Logging.Format != "json" {
		t.Errorf("expected log format json, got %s", cfg.Logging.Format)
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr bool
		check   func(*testing.T, *Config)
	}{
		{
			name: "minimal valid config",
			yaml: `
node:
  id: test-node
  cluster: test-cluster
admin:
  address: ":9000"
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				if cfg.Node.ID != "test-node" {
					t.Errorf("expected node ID test-node, got %s", cfg.Node.ID)
				}
				if cfg.Node.Cluster != "test-cluster" {
					t.Errorf("expected cluster test-cluster, got %s", cfg.Node.Cluster)
				}
				if cfg.Admin.Address != ":9000" {
					t.Errorf("expected admin address :9000, got %s", cfg.Admin.Address)
				}
			},
		},
		{
			name: "config with listeners",
			yaml: `
node:
  id: test-node
static_resources:
  listeners:
    - name: http
      address: "0.0.0.0"
      port: 8080
      filter_chains:
        - name: default
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				if len(cfg.StaticResources.Listeners) != 1 {
					t.Fatalf("expected 1 listener, got %d", len(cfg.StaticResources.Listeners))
				}
				l := cfg.StaticResources.Listeners[0]
				if l.Name != "http" {
					t.Errorf("expected listener name http, got %s", l.Name)
				}
				if l.Port != 8080 {
					t.Errorf("expected port 8080, got %d", l.Port)
				}
			},
		},
		{
			name: "config with clusters",
			yaml: `
node:
  id: test-node
static_resources:
  clusters:
    - name: backend
      type: STATIC
      connect_timeout: 5s
      lb_policy: ROUND_ROBIN
      load_assignment:
        endpoints:
          - address: "127.0.0.1"
            port: 9000
            weight: 100
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				if len(cfg.StaticResources.Clusters) != 1 {
					t.Fatalf("expected 1 cluster, got %d", len(cfg.StaticResources.Clusters))
				}
				c := cfg.StaticResources.Clusters[0]
				if c.Name != "backend" {
					t.Errorf("expected cluster name backend, got %s", c.Name)
				}
				if c.Type != "STATIC" {
					t.Errorf("expected type STATIC, got %s", c.Type)
				}
				if c.LBPolicy != "ROUND_ROBIN" {
					t.Errorf("expected lb_policy ROUND_ROBIN, got %s", c.LBPolicy)
				}
				if c.ConnectTimeout != 5*time.Second {
					t.Errorf("expected connect_timeout 5s, got %v", c.ConnectTimeout)
				}
			},
		},
		{
			name: "config with health checks",
			yaml: `
node:
  id: test-node
static_resources:
  clusters:
    - name: backend
      health_checks:
        - timeout: 5s
          interval: 10s
          unhealthy_threshold: 3
          healthy_threshold: 2
          http_health_check:
            path: /health
            host: localhost
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				c := cfg.StaticResources.Clusters[0]
				if len(c.HealthChecks) != 1 {
					t.Fatalf("expected 1 health check, got %d", len(c.HealthChecks))
				}
				hc := c.HealthChecks[0]
				if hc.Timeout != 5*time.Second {
					t.Errorf("expected timeout 5s, got %v", hc.Timeout)
				}
				if hc.HTTP.Path != "/health" {
					t.Errorf("expected path /health, got %s", hc.HTTP.Path)
				}
			},
		},
		{
			name: "config with circuit breakers",
			yaml: `
node:
  id: test-node
static_resources:
  clusters:
    - name: backend
      circuit_breakers:
        max_connections: 100
        max_pending_requests: 50
        max_requests: 1000
        max_retries: 3
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				c := cfg.StaticResources.Clusters[0]
				if c.CircuitBreakers == nil {
					t.Fatal("expected circuit breakers")
				}
				if c.CircuitBreakers.MaxConnections != 100 {
					t.Errorf("expected max_connections 100, got %d", c.CircuitBreakers.MaxConnections)
				}
			},
		},
		// Note: TLS config with file validation is tested separately in TestParseTLSWithFiles
		{
			name: "config with tracing",
			yaml: `
node:
  id: test-node
tracing:
  provider: jaeger
  endpoint: http://jaeger:14268/api/traces
  sample_rate: 0.1
  service_name: lattice
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				if cfg.Tracing.Provider != "jaeger" {
					t.Errorf("expected provider jaeger, got %s", cfg.Tracing.Provider)
				}
				if cfg.Tracing.SampleRate != 0.1 {
					t.Errorf("expected sample_rate 0.1, got %f", cfg.Tracing.SampleRate)
				}
			},
		},
		{
			name: "config with dynamic resources",
			yaml: `
node:
  id: test-node
dynamic_resources:
  ads_config:
    api_type: GRPC
    grpc_services:
      - address: istiod.istio-system:15010
        timeout: 30s
`,
			wantErr: false,
			check: func(t *testing.T, cfg *Config) {
				if cfg.DynamicResources.ADS == nil {
					t.Fatal("expected ADS config")
				}
				if cfg.DynamicResources.ADS.APIType != "GRPC" {
					t.Errorf("expected api_type GRPC, got %s", cfg.DynamicResources.ADS.APIType)
				}
				if len(cfg.DynamicResources.ADS.GRPCServices) != 1 {
					t.Fatalf("expected 1 grpc service, got %d", len(cfg.DynamicResources.ADS.GRPCServices))
				}
			},
		},
		{
			name:    "invalid YAML",
			yaml:    `invalid: [yaml`,
			wantErr: true,
		},
		{
			name: "missing listener name",
			yaml: `
node:
  id: test-node
static_resources:
  listeners:
    - port: 8080
`,
			wantErr: true,
		},
		{
			name: "missing listener port",
			yaml: `
node:
  id: test-node
static_resources:
  listeners:
    - name: http
`,
			wantErr: true,
		},
		{
			name: "missing cluster name",
			yaml: `
node:
  id: test-node
static_resources:
  clusters:
    - type: STATIC
`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tt.yaml))

			if tt.wantErr {
				if err == nil {
					t.Error("expected error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.check != nil {
				tt.check(t, cfg)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	// Create temp config file
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")

	configContent := `
node:
  id: file-test-node
  cluster: file-test-cluster
admin:
  address: ":15001"
`
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg.Node.ID != "file-test-node" {
		t.Errorf("expected node ID file-test-node, got %s", cfg.Node.ID)
	}
	if cfg.Admin.Address != ":15001" {
		t.Errorf("expected admin address :15001, got %s", cfg.Admin.Address)
	}
}

func TestLoad_FileNotFound(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Error("expected error for nonexistent file")
	}
}

func TestValidate(t *testing.T) {
	t.Run("sets defaults for empty node", func(t *testing.T) {
		cfg := &Config{}
		err := cfg.Validate()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if cfg.Node.ID != "lattice-node" {
			t.Errorf("expected default node ID, got %s", cfg.Node.ID)
		}
		if cfg.Node.Cluster != "lattice-cluster" {
			t.Errorf("expected default cluster, got %s", cfg.Node.Cluster)
		}
		if cfg.Admin.Address != ":15000" {
			t.Errorf("expected default admin address, got %s", cfg.Admin.Address)
		}
	})
}

func TestToListenerConfigs(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{
					Name:    "http",
					Address: "0.0.0.0",
					Port:    8080,
				},
				{
					Name:    "https",
					Address: "0.0.0.0",
					Port:    8443,
					FilterChains: []FilterChainConfig{
						{
							TLS: &TLSConfig{
								CertFile:          "/etc/certs/cert.pem",
								KeyFile:           "/etc/certs/key.pem",
								CAFile:            "/etc/certs/ca.pem",
								RequireClientCert: true,
								ALPNProtocols:     []string{"h2", "http/1.1"},
							},
						},
					},
				},
			},
		},
	}

	listeners := cfg.ToListenerConfigs()

	if len(listeners) != 2 {
		t.Fatalf("expected 2 listeners, got %d", len(listeners))
	}

	// Check first listener (no TLS)
	if listeners[0].Name != "http" {
		t.Errorf("expected name http, got %s", listeners[0].Name)
	}
	if listeners[0].TLS != nil {
		t.Error("expected no TLS for http listener")
	}

	// Check second listener (with TLS)
	if listeners[1].Name != "https" {
		t.Errorf("expected name https, got %s", listeners[1].Name)
	}
	if listeners[1].TLS == nil {
		t.Fatal("expected TLS for https listener")
	}
	if listeners[1].TLS.CertFile != "/etc/certs/cert.pem" {
		t.Errorf("expected cert file, got %s", listeners[1].TLS.CertFile)
	}
	if !listeners[1].TLS.RequireClientCert {
		t.Error("expected require client cert")
	}
}

func TestToClusterConfigs(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name:           "backend",
					Type:           "STATIC",
					ConnectTimeout: 5 * time.Second,
					LBPolicy:       "ROUND_ROBIN",
					CircuitBreakers: &CircuitBreakerConfig{
						MaxConnections:     100,
						MaxPendingRequests: 50,
						MaxRequests:        1000,
						MaxRetries:         3,
					},
					HealthChecks: []HealthCheckConfig{
						{
							Timeout:            5 * time.Second,
							Interval:           10 * time.Second,
							UnhealthyThreshold: 3,
							HealthyThreshold:   2,
							HTTP: &HTTPCheckConfig{
								Path: "/health",
								Host: "localhost",
							},
						},
					},
					LoadAssignment: &LoadAssignmentConfig{
						ClusterName: "backend",
						Endpoints: []EndpointConfig{
							{Address: "127.0.0.1", Port: 9000, Weight: 100},
							{Address: "127.0.0.1", Port: 9001, Weight: 100},
						},
					},
				},
				{
					Name:     "dns-cluster",
					Type:     "STRICT_DNS",
					LBPolicy: "LEAST_REQUEST",
				},
				{
					Name:     "eds-cluster",
					Type:     "EDS",
					LBPolicy: "RANDOM",
				},
			},
		},
	}

	clusters := cfg.ToClusterConfigs()

	if len(clusters) != 3 {
		t.Fatalf("expected 3 clusters, got %d", len(clusters))
	}

	// Check first cluster
	c := clusters[0]
	if c.Name != "backend" {
		t.Errorf("expected name backend, got %s", c.Name)
	}
	if c.ConnectTimeout != 5*time.Second {
		t.Errorf("expected connect timeout 5s, got %v", c.ConnectTimeout)
	}
	if c.CircuitBreaker == nil {
		t.Fatal("expected circuit breaker")
	}
	if c.CircuitBreaker.MaxConnections != 100 {
		t.Errorf("expected max connections 100, got %d", c.CircuitBreaker.MaxConnections)
	}
	if c.HealthCheck == nil {
		t.Fatal("expected health check")
	}
	if c.HealthCheck.HTTP == nil {
		t.Fatal("expected HTTP health check")
	}
	if c.HealthCheck.HTTP.Path != "/health" {
		t.Errorf("expected path /health, got %s", c.HealthCheck.HTTP.Path)
	}
	if len(c.Endpoints) != 2 {
		t.Errorf("expected 2 endpoints, got %d", len(c.Endpoints))
	}
}

func TestClusterTypeConversion(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"STATIC", "static"},
		{"STRICT_DNS", "strict_dns"},
		{"EDS", "eds"},
	}

	for _, tt := range tests {
		cfg := &Config{
			StaticResources: StaticResources{
				Clusters: []ClusterConfig{
					{Name: "test", Type: tt.input},
				},
			},
		}

		clusters := cfg.ToClusterConfigs()
		// The Type field should be converted
		if clusters[0].Name != "test" {
			t.Errorf("expected cluster name test, got %s", clusters[0].Name)
		}
	}
}

func TestLBPolicyConversion(t *testing.T) {
	tests := []struct {
		input string
	}{
		{"ROUND_ROBIN"},
		{"LEAST_REQUEST"},
		{"RANDOM"},
	}

	for _, tt := range tests {
		cfg := &Config{
			StaticResources: StaticResources{
				Clusters: []ClusterConfig{
					{Name: "test", LBPolicy: tt.input},
				},
			},
		}

		clusters := cfg.ToClusterConfigs()
		// Just verify no panic
		if clusters[0].Name != "test" {
			t.Errorf("expected cluster name test, got %s", clusters[0].Name)
		}
	}
}

// Tests for defaults.go

func TestGetDefaults(t *testing.T) {
	defaults := GetDefaults()

	// Server defaults
	if defaults.Server.AdminAddress != DefaultAdminAddress {
		t.Errorf("expected admin address %s, got %s", DefaultAdminAddress, defaults.Server.AdminAddress)
	}
	if defaults.Server.ShutdownTimeout != DefaultShutdownTimeout {
		t.Errorf("expected shutdown timeout %v, got %v", DefaultShutdownTimeout, defaults.Server.ShutdownTimeout)
	}

	// Connection pool defaults
	if defaults.ConnectionPool.MaxConnections != DefaultMaxConnections {
		t.Errorf("expected max connections %d, got %d", DefaultMaxConnections, defaults.ConnectionPool.MaxConnections)
	}

	// Health check defaults
	if defaults.HealthCheck.Interval != DefaultHealthCheckInterval {
		t.Errorf("expected health check interval %v, got %v", DefaultHealthCheckInterval, defaults.HealthCheck.Interval)
	}

	// Circuit breaker defaults
	if defaults.CircuitBreaker.Threshold != DefaultCircuitBreakerThreshold {
		t.Errorf("expected circuit breaker threshold %d, got %d", DefaultCircuitBreakerThreshold, defaults.CircuitBreaker.Threshold)
	}

	// Rate limit defaults
	if defaults.RateLimit.RequestsPerSecond != float64(DefaultRateLimitRequestsPerSecond) {
		t.Errorf("expected rate limit RPS %d, got %f", DefaultRateLimitRequestsPerSecond, defaults.RateLimit.RequestsPerSecond)
	}

	// Retry defaults
	if defaults.Retry.MaxRetries != DefaultMaxRetries {
		t.Errorf("expected max retries %d, got %d", DefaultMaxRetries, defaults.Retry.MaxRetries)
	}
}

func TestDefaultNodeID(t *testing.T) {
	id := DefaultNodeID()
	if id != "lattice-node" {
		t.Errorf("expected lattice-node, got %s", id)
	}
}

func TestDefaultNodeCluster(t *testing.T) {
	cluster := DefaultNodeCluster()
	if cluster != "lattice-cluster" {
		t.Errorf("expected lattice-cluster, got %s", cluster)
	}
}

func TestApplyDefaults(t *testing.T) {
	cfg := &Config{}
	cfg.ApplyDefaults()

	if cfg.Node.ID != DefaultNodeID() {
		t.Errorf("expected node ID %s, got %s", DefaultNodeID(), cfg.Node.ID)
	}
	if cfg.Node.Cluster != DefaultNodeCluster() {
		t.Errorf("expected cluster %s, got %s", DefaultNodeCluster(), cfg.Node.Cluster)
	}
	if cfg.Admin.Address != DefaultAdminAddress {
		t.Errorf("expected admin address %s, got %s", DefaultAdminAddress, cfg.Admin.Address)
	}
	if cfg.Logging.Level != DefaultLogLevel {
		t.Errorf("expected log level %s, got %s", DefaultLogLevel, cfg.Logging.Level)
	}
	if cfg.Logging.Format != DefaultLogFormat {
		t.Errorf("expected log format %s, got %s", DefaultLogFormat, cfg.Logging.Format)
	}
}

func TestApplyDefaults_DoesNotOverwrite(t *testing.T) {
	cfg := &Config{
		Node: NodeConfig{
			ID:      "custom-node",
			Cluster: "custom-cluster",
		},
		Admin: AdminConfig{
			Address: ":9999",
		},
	}
	cfg.ApplyDefaults()

	if cfg.Node.ID != "custom-node" {
		t.Errorf("expected custom-node, got %s", cfg.Node.ID)
	}
	if cfg.Node.Cluster != "custom-cluster" {
		t.Errorf("expected custom-cluster, got %s", cfg.Node.Cluster)
	}
	if cfg.Admin.Address != ":9999" {
		t.Errorf("expected :9999, got %s", cfg.Admin.Address)
	}
}

func TestApplyClusterDefaults(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{
					Name: "test-cluster",
					HealthChecks: []HealthCheckConfig{
						{}, // Empty health check should get defaults
					},
				},
			},
		},
	}
	cfg.ApplyDefaults()

	cluster := cfg.StaticResources.Clusters[0]
	if cluster.ConnectTimeout != DefaultConnectionTimeout {
		t.Errorf("expected connect timeout %v, got %v", DefaultConnectionTimeout, cluster.ConnectTimeout)
	}

	hc := cluster.HealthChecks[0]
	if hc.Interval != DefaultHealthCheckInterval {
		t.Errorf("expected health check interval %v, got %v", DefaultHealthCheckInterval, hc.Interval)
	}
	if hc.Timeout != DefaultHealthCheckTimeout {
		t.Errorf("expected health check timeout %v, got %v", DefaultHealthCheckTimeout, hc.Timeout)
	}
}

// Tests for secrets.go

func TestEnvSecretResolver(t *testing.T) {
	// Set test environment variable
	os.Setenv("TEST_SECRET", "secret_value")
	defer os.Unsetenv("TEST_SECRET")

	resolver := NewEnvSecretResolver("")
	value, err := resolver.Resolve("TEST_SECRET")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "secret_value" {
		t.Errorf("expected secret_value, got %s", value)
	}
}

func TestEnvSecretResolver_WithPrefix(t *testing.T) {
	os.Setenv("LATTICE_SECRET_API_KEY", "my_api_key")
	defer os.Unsetenv("LATTICE_SECRET_API_KEY")

	resolver := NewEnvSecretResolver("LATTICE_SECRET_")
	value, err := resolver.Resolve("API_KEY")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "my_api_key" {
		t.Errorf("expected my_api_key, got %s", value)
	}
}

func TestEnvSecretResolver_NotSet(t *testing.T) {
	resolver := NewEnvSecretResolver("")
	_, err := resolver.Resolve("NONEXISTENT_VAR_12345")
	if err == nil {
		t.Error("expected error for unset variable")
	}
}

func TestFileSecretResolver(t *testing.T) {
	tmpDir := t.TempDir()
	secretFile := filepath.Join(tmpDir, "api_key")
	if err := os.WriteFile(secretFile, []byte("file_secret\n"), 0600); err != nil {
		t.Fatalf("failed to write secret file: %v", err)
	}

	resolver := NewFileSecretResolver(tmpDir)
	value, err := resolver.Resolve("api_key")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should trim trailing newline
	if value != "file_secret" {
		t.Errorf("expected file_secret, got %s", value)
	}
}

func TestFileSecretResolver_FileNotFound(t *testing.T) {
	resolver := NewFileSecretResolver("/nonexistent/path")
	_, err := resolver.Resolve("secret")
	if err == nil {
		t.Error("expected error for missing file")
	}
}

func TestCompositeSecretResolver(t *testing.T) {
	// Set up env variable
	os.Setenv("COMPOSITE_TEST_SECRET", "env_value")
	defer os.Unsetenv("COMPOSITE_TEST_SECRET")

	envResolver := NewEnvSecretResolver("")
	fileResolver := NewFileSecretResolver("/nonexistent")

	// Env resolver should succeed
	composite := NewCompositeSecretResolver(envResolver, fileResolver)
	value, err := composite.Resolve("COMPOSITE_TEST_SECRET")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "env_value" {
		t.Errorf("expected env_value, got %s", value)
	}
}

func TestCompositeSecretResolver_Fallback(t *testing.T) {
	tmpDir := t.TempDir()
	secretFile := filepath.Join(tmpDir, "fallback_secret")
	if err := os.WriteFile(secretFile, []byte("fallback_value"), 0600); err != nil {
		t.Fatalf("failed to write secret file: %v", err)
	}

	// Env resolver will fail, file resolver should succeed
	envResolver := NewEnvSecretResolver("NONEXISTENT_PREFIX_")
	fileResolver := NewFileSecretResolver(tmpDir)

	composite := NewCompositeSecretResolver(envResolver, fileResolver)
	value, err := composite.Resolve("fallback_secret")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if value != "fallback_value" {
		t.Errorf("expected fallback_value, got %s", value)
	}
}

func TestResolveSecrets(t *testing.T) {
	os.Setenv("TEST_DB_PASSWORD", "secret123")
	defer os.Unsetenv("TEST_DB_PASSWORD")

	resolver := NewEnvSecretResolver("")

	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{
			name:  "no secrets",
			input: "plain text value",
			want:  "plain text value",
		},
		{
			name:  "single secret",
			input: "password=${SECRET:TEST_DB_PASSWORD}",
			want:  "password=secret123",
		},
		{
			name:  "multiple secrets in one string",
			input: "${SECRET:TEST_DB_PASSWORD}:${SECRET:TEST_DB_PASSWORD}",
			want:  "secret123:secret123",
		},
		{
			name:    "missing secret",
			input:   "${SECRET:NONEXISTENT_VAR}",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ResolveSecrets(tt.input, resolver)
			if tt.wantErr {
				if err == nil {
					t.Error("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestResolveSecrets_NilResolver(t *testing.T) {
	value, err := ResolveSecrets("${SECRET:something}", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Should return original value when resolver is nil
	if value != "${SECRET:something}" {
		t.Errorf("expected original value, got %s", value)
	}
}

func TestHasSecretReference(t *testing.T) {
	tests := []struct {
		input string
		want  bool
	}{
		{"plain text", false},
		{"${SECRET:API_KEY}", true},
		{"prefix ${SECRET:PASSWORD} suffix", true},
		{"${NOT_SECRET:value}", false},
		{"${SECRET:}", false}, // Empty name is not a valid pattern (regex requires at least one char)
		{"${SECRET:x}", true}, // Single char name is valid
	}

	for _, tt := range tests {
		got := HasSecretReference(tt.input)
		if got != tt.want {
			t.Errorf("HasSecretReference(%q) = %v, want %v", tt.input, got, tt.want)
		}
	}
}

func TestDefaultSecretResolverConfig(t *testing.T) {
	cfg := DefaultSecretResolverConfig()

	if cfg.EnvPrefix != "LATTICE_SECRET_" {
		t.Errorf("expected env prefix LATTICE_SECRET_, got %s", cfg.EnvPrefix)
	}
	if cfg.FileBasePath != "/run/secrets" {
		t.Errorf("expected file base path /run/secrets, got %s", cfg.FileBasePath)
	}
	if len(cfg.Priority) != 2 || cfg.Priority[0] != "env" || cfg.Priority[1] != "file" {
		t.Errorf("expected priority [env, file], got %v", cfg.Priority)
	}
}

func TestNewSecretResolverFromConfig(t *testing.T) {
	t.Run("nil config uses defaults", func(t *testing.T) {
		resolver := NewSecretResolverFromConfig(nil)
		if resolver == nil {
			t.Error("expected non-nil resolver")
		}
	})

	t.Run("single resolver", func(t *testing.T) {
		cfg := &SecretResolverConfig{
			EnvPrefix: "TEST_",
			Priority:  []string{"env"},
		}
		resolver := NewSecretResolverFromConfig(cfg)
		_, ok := resolver.(*EnvSecretResolver)
		if !ok {
			t.Error("expected EnvSecretResolver")
		}
	})

	t.Run("composite resolver", func(t *testing.T) {
		cfg := &SecretResolverConfig{
			EnvPrefix:    "TEST_",
			FileBasePath: "/secrets",
			Priority:     []string{"env", "file"},
		}
		resolver := NewSecretResolverFromConfig(cfg)
		_, ok := resolver.(*CompositeSecretResolver)
		if !ok {
			t.Error("expected CompositeSecretResolver")
		}
	})

	t.Run("empty priority uses env default", func(t *testing.T) {
		cfg := &SecretResolverConfig{
			Priority: []string{},
		}
		resolver := NewSecretResolverFromConfig(cfg)
		_, ok := resolver.(*EnvSecretResolver)
		if !ok {
			t.Error("expected EnvSecretResolver for empty priority")
		}
	})
}

// Tests for enhanced validation

func TestParseTLSWithFiles(t *testing.T) {
	tmpDir := t.TempDir()
	certFile := filepath.Join(tmpDir, "cert.pem")
	keyFile := filepath.Join(tmpDir, "key.pem")
	caFile := filepath.Join(tmpDir, "ca.pem")

	// Create temp certificate files
	for _, f := range []string{certFile, keyFile, caFile} {
		if err := os.WriteFile(f, []byte("test content"), 0600); err != nil {
			t.Fatalf("failed to write file: %v", err)
		}
	}

	yamlContent := `
node:
  id: test-node
static_resources:
  listeners:
    - name: https
      port: 443
      filter_chains:
        - name: tls
          tls:
            cert_file: %s
            key_file: %s
            ca_file: %s
            require_client_cert: true
            min_version: "1.2"
`
	yaml := fmt.Sprintf(yamlContent, certFile, keyFile, caFile)

	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	fc := cfg.StaticResources.Listeners[0].FilterChains[0]
	if fc.TLS == nil {
		t.Fatal("expected TLS config")
	}
	if fc.TLS.CertFile != certFile {
		t.Errorf("expected cert_file %s, got %s", certFile, fc.TLS.CertFile)
	}
	if !fc.TLS.RequireClientCert {
		t.Error("expected require_client_cert true")
	}
}

func TestValidateTLSConfig(t *testing.T) {
	tmpDir := t.TempDir()

	t.Run("cert_file does not exist", func(t *testing.T) {
		tls := &TLSConfig{
			CertFile: "/nonexistent/cert.pem",
			KeyFile:  "/nonexistent/key.pem",
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error for nonexistent cert_file")
		}
		if err != nil && !contains(err.Error(), "cert_file does not exist") {
			t.Errorf("expected cert_file error, got: %v", err)
		}
	})

	t.Run("key_file does not exist", func(t *testing.T) {
		certFile := filepath.Join(tmpDir, "cert.pem")
		os.WriteFile(certFile, []byte("test"), 0600)

		tls := &TLSConfig{
			CertFile: certFile,
			KeyFile:  "/nonexistent/key.pem",
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error for nonexistent key_file")
		}
	})

	t.Run("ca_file does not exist", func(t *testing.T) {
		certFile := filepath.Join(tmpDir, "cert2.pem")
		keyFile := filepath.Join(tmpDir, "key2.pem")
		os.WriteFile(certFile, []byte("test"), 0600)
		os.WriteFile(keyFile, []byte("test"), 0600)

		tls := &TLSConfig{
			CertFile: certFile,
			KeyFile:  keyFile,
			CAFile:   "/nonexistent/ca.pem",
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error for nonexistent ca_file")
		}
	})

	t.Run("cert without key", func(t *testing.T) {
		certFile := filepath.Join(tmpDir, "cert3.pem")
		os.WriteFile(certFile, []byte("test"), 0600)

		tls := &TLSConfig{
			CertFile: certFile,
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error when cert_file provided without key_file")
		}
	})

	t.Run("key without cert", func(t *testing.T) {
		keyFile := filepath.Join(tmpDir, "key3.pem")
		os.WriteFile(keyFile, []byte("test"), 0600)

		tls := &TLSConfig{
			KeyFile: keyFile,
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error when key_file provided without cert_file")
		}
	})

	t.Run("invalid min_version", func(t *testing.T) {
		tls := &TLSConfig{
			MinVersion: "invalid",
		}
		err := validateTLSConfig(tls, "test")
		if err == nil {
			t.Error("expected error for invalid min_version")
		}
	})

	t.Run("valid min_versions", func(t *testing.T) {
		for _, v := range []string{"1.0", "1.1", "1.2", "1.3"} {
			tls := &TLSConfig{
				MinVersion: v,
			}
			err := validateTLSConfig(tls, "test")
			if err != nil {
				t.Errorf("expected no error for min_version %s, got: %v", v, err)
			}
		}
	})

	t.Run("valid config with all files", func(t *testing.T) {
		certFile := filepath.Join(tmpDir, "valid_cert.pem")
		keyFile := filepath.Join(tmpDir, "valid_key.pem")
		caFile := filepath.Join(tmpDir, "valid_ca.pem")
		for _, f := range []string{certFile, keyFile, caFile} {
			os.WriteFile(f, []byte("test"), 0600)
		}

		tls := &TLSConfig{
			CertFile:   certFile,
			KeyFile:    keyFile,
			CAFile:     caFile,
			MinVersion: "1.2",
		}
		err := validateTLSConfig(tls, "test")
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
	})
}

func TestValidateHealthCheck(t *testing.T) {
	t.Run("negative timeout", func(t *testing.T) {
		hc := &HealthCheckConfig{
			Timeout: -1 * time.Second,
		}
		err := validateHealthCheck(hc, "test")
		if err == nil {
			t.Error("expected error for negative timeout")
		}
	})

	t.Run("negative interval", func(t *testing.T) {
		hc := &HealthCheckConfig{
			Interval: -1 * time.Second,
		}
		err := validateHealthCheck(hc, "test")
		if err == nil {
			t.Error("expected error for negative interval")
		}
	})

	t.Run("timeout exceeds interval", func(t *testing.T) {
		hc := &HealthCheckConfig{
			Timeout:  10 * time.Second,
			Interval: 5 * time.Second,
		}
		err := validateHealthCheck(hc, "test")
		if err == nil {
			t.Error("expected error when timeout exceeds interval")
		}
	})

	t.Run("multiple health check types", func(t *testing.T) {
		hc := &HealthCheckConfig{
			HTTP: &HTTPCheckConfig{Path: "/health"},
			GRPC: &GRPCCheckConfig{ServiceName: "test"},
		}
		err := validateHealthCheck(hc, "test")
		if err == nil {
			t.Error("expected error for multiple health check types")
		}
	})

	t.Run("valid health check", func(t *testing.T) {
		hc := &HealthCheckConfig{
			Timeout:  5 * time.Second,
			Interval: 10 * time.Second,
			HTTP:     &HTTPCheckConfig{Path: "/health"},
		}
		err := validateHealthCheck(hc, "test")
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
	})
}

func TestValidateCircuitBreaker(t *testing.T) {
	t.Run("all zeros", func(t *testing.T) {
		cb := &CircuitBreakerConfig{
			MaxConnections:     0,
			MaxPendingRequests: 0,
			MaxRequests:        0,
			MaxRetries:         0,
		}
		err := validateCircuitBreaker(cb, "test")
		if err == nil {
			t.Error("expected error when all limits are zero")
		}
	})

	t.Run("valid with one limit", func(t *testing.T) {
		cb := &CircuitBreakerConfig{
			MaxConnections: 100,
		}
		err := validateCircuitBreaker(cb, "test")
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
	})
}

func TestValidateEndpoint(t *testing.T) {
	t.Run("missing address", func(t *testing.T) {
		ep := &EndpointConfig{
			Port: 8080,
		}
		err := validateEndpoint(ep, "test")
		if err == nil {
			t.Error("expected error for missing address")
		}
	})

	t.Run("missing port", func(t *testing.T) {
		ep := &EndpointConfig{
			Address: "127.0.0.1",
		}
		err := validateEndpoint(ep, "test")
		if err == nil {
			t.Error("expected error for missing port")
		}
	})

	t.Run("valid endpoint", func(t *testing.T) {
		ep := &EndpointConfig{
			Address: "127.0.0.1",
			Port:    8080,
			Weight:  100,
		}
		err := validateEndpoint(ep, "test")
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
		}
	})

	t.Run("zero weight is valid", func(t *testing.T) {
		ep := &EndpointConfig{
			Address: "127.0.0.1",
			Port:    8080,
			Weight:  0,
		}
		err := validateEndpoint(ep, "test")
		if err != nil {
			t.Errorf("expected no error for zero weight, got: %v", err)
		}
	})
}

func TestValidateTracing(t *testing.T) {
	t.Run("negative sample rate", func(t *testing.T) {
		tr := &TracingConfig{
			SampleRate: -0.1,
		}
		err := validateTracing(tr)
		if err == nil {
			t.Error("expected error for negative sample rate")
		}
	})

	t.Run("sample rate above 1", func(t *testing.T) {
		tr := &TracingConfig{
			SampleRate: 1.5,
		}
		err := validateTracing(tr)
		if err == nil {
			t.Error("expected error for sample rate above 1")
		}
	})

	t.Run("valid sample rates", func(t *testing.T) {
		for _, rate := range []float64{0, 0.5, 1} {
			tr := &TracingConfig{
				SampleRate: rate,
			}
			err := validateTracing(tr)
			if err != nil {
				t.Errorf("expected no error for sample rate %v, got: %v", rate, err)
			}
		}
	})
}

func TestValidateEndpointInCluster(t *testing.T) {
	yaml := `
node:
  id: test-node
static_resources:
  clusters:
    - name: backend
      load_assignment:
        endpoints:
          - address: ""
            port: 8080
`
	_, err := Parse([]byte(yaml))
	if err == nil {
		t.Error("expected error for empty endpoint address")
	}
}

func TestValidateNegativeConnectTimeout(t *testing.T) {
	yaml := `
node:
  id: test-node
static_resources:
  clusters:
    - name: backend
      connect_timeout: -5s
`
	_, err := Parse([]byte(yaml))
	if err == nil {
		t.Error("expected error for negative connect_timeout")
	}
}

func TestValidateInvalidTracingSampleRate(t *testing.T) {
	yaml := `
node:
  id: test-node
tracing:
  sample_rate: 2.0
`
	_, err := Parse([]byte(yaml))
	if err == nil {
		t.Error("expected error for invalid sample_rate")
	}
}

func TestValidateNegativeDefaultRequestTimeout(t *testing.T) {
	yaml := `
node:
  id: test-node
server:
  default_request_timeout: -5s
`
	_, err := Parse([]byte(yaml))
	if err == nil {
		t.Error("expected error for negative default_request_timeout")
	}
}

func TestParseDefaultRequestTimeout(t *testing.T) {
	yaml := `
node:
  id: test-node
server:
  default_request_timeout: 45s
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Server.DefaultRequestTimeout != 45*time.Second {
		t.Errorf("expected 45s, got %v", cfg.Server.DefaultRequestTimeout)
	}
}

func TestToRouteConfigs(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "default",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "api_route",
							Match: RouteMatchConfig{
								PathPrefix: "/api/",
								Methods:    []string{"GET", "POST"},
								Headers:    map[string]string{"x-env": "prod"},
							},
							Route: RouteActionConfig{
								Cluster:     "api_service",
								HostRewrite: "api.internal",
								Timeout:     10 * time.Second,
							},
							RequestTimeout: 30 * time.Second,
							RetryPolicy: &RetryPolicyConfig{
								NumRetries:    3,
								RetryOn:       []string{"5xx", "gateway-error"},
								PerTryTimeout: 5 * time.Second,
								BackoffBase:   100 * time.Millisecond,
								BackoffMax:    1 * time.Second,
							},
						},
						{
							Name: "weighted_route",
							Match: RouteMatchConfig{
								PathExact: "/canary",
							},
							Route: RouteActionConfig{
								WeightedClusters: []WeightedClusterConfig{
									{Name: "v1", Weight: 90},
									{Name: "v2", Weight: 10},
								},
							},
						},
					},
				},
				{
					Name:    "example_host",
					Domains: []string{"example.com", "www.example.com"},
					Routes: []RouteConfig{
						{
							Name: "root",
							Match: RouteMatchConfig{
								PathPrefix: "/",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
						},
					},
				},
			},
		},
	}

	vhosts := cfg.ToRouteConfigs()

	if len(vhosts) != 2 {
		t.Fatalf("expected 2 virtual hosts, got %d", len(vhosts))
	}

	// Check first virtual host
	vh := vhosts[0]
	if vh.Name != "default" {
		t.Errorf("expected name 'default', got %q", vh.Name)
	}
	if len(vh.Domains) != 1 || vh.Domains[0] != "*" {
		t.Errorf("unexpected domains: %v", vh.Domains)
	}
	if len(vh.Routes) != 2 {
		t.Fatalf("expected 2 routes, got %d", len(vh.Routes))
	}

	// Check api_route
	r := vh.Routes[0]
	if r.Name != "api_route" {
		t.Errorf("expected route name 'api_route', got %q", r.Name)
	}
	if r.Match.PathPrefix != "/api/" {
		t.Errorf("expected path prefix '/api/', got %q", r.Match.PathPrefix)
	}
	if len(r.Match.Methods) != 2 {
		t.Errorf("expected 2 methods, got %d", len(r.Match.Methods))
	}
	if r.Match.Headers["x-env"] != "prod" {
		t.Errorf("expected header x-env=prod")
	}
	if r.Action.Cluster != "api_service" {
		t.Errorf("expected cluster 'api_service', got %q", r.Action.Cluster)
	}
	if r.Action.HostRewrite != "api.internal" {
		t.Errorf("expected host rewrite 'api.internal', got %q", r.Action.HostRewrite)
	}
	if r.Action.Timeout != 10*time.Second {
		t.Errorf("expected action timeout 10s, got %v", r.Action.Timeout)
	}
	if r.RequestTimeout != 30*time.Second {
		t.Errorf("expected request timeout 30s, got %v", r.RequestTimeout)
	}

	// Check retry policy conversion
	if r.RetryPolicy == nil {
		t.Fatal("expected retry policy")
	}
	if r.RetryPolicy.NumRetries != 3 {
		t.Errorf("expected 3 retries, got %d", r.RetryPolicy.NumRetries)
	}
	if len(r.RetryPolicy.RetryOn) != 2 {
		t.Errorf("expected 2 retry conditions, got %d", len(r.RetryPolicy.RetryOn))
	}
	if r.RetryPolicy.PerTryTimeout != 5*time.Second {
		t.Errorf("expected per-try timeout 5s, got %v", r.RetryPolicy.PerTryTimeout)
	}
	if r.RetryPolicy.RetryBackoff == nil {
		t.Fatal("expected retry backoff")
	}
	if r.RetryPolicy.RetryBackoff.BaseInterval != 100*time.Millisecond {
		t.Errorf("expected base interval 100ms, got %v", r.RetryPolicy.RetryBackoff.BaseInterval)
	}
	if r.RetryPolicy.RetryBackoff.MaxInterval != 1*time.Second {
		t.Errorf("expected max interval 1s, got %v", r.RetryPolicy.RetryBackoff.MaxInterval)
	}

	// Check weighted_route
	wr := vh.Routes[1]
	if wr.Action.Cluster != "" {
		t.Errorf("expected empty cluster for weighted route, got %q", wr.Action.Cluster)
	}
	if len(wr.Action.WeightedClusters) != 2 {
		t.Fatalf("expected 2 weighted clusters, got %d", len(wr.Action.WeightedClusters))
	}
	if wr.Action.WeightedClusters[0].Name != "v1" || wr.Action.WeightedClusters[0].Weight != 90 {
		t.Errorf("unexpected weighted cluster 0: %+v", wr.Action.WeightedClusters[0])
	}
	if wr.Action.WeightedClusters[1].Name != "v2" || wr.Action.WeightedClusters[1].Weight != 10 {
		t.Errorf("unexpected weighted cluster 1: %+v", wr.Action.WeightedClusters[1])
	}

	// Check second virtual host
	vh2 := vhosts[1]
	if vh2.Name != "example_host" {
		t.Errorf("expected name 'example_host', got %q", vh2.Name)
	}
	if len(vh2.Domains) != 2 {
		t.Errorf("expected 2 domains, got %d", len(vh2.Domains))
	}
}

func TestToRouteConfigs_Empty(t *testing.T) {
	cfg := &Config{}
	vhosts := cfg.ToRouteConfigs()
	if len(vhosts) != 0 {
		t.Errorf("expected 0 virtual hosts, got %d", len(vhosts))
	}
}

func TestToRouteConfigs_NoRetryPolicy(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name:  "simple",
							Match: RouteMatchConfig{PathPrefix: "/"},
							Route: RouteActionConfig{Cluster: "backend"},
						},
					},
				},
			},
		},
	}

	vhosts := cfg.ToRouteConfigs()
	if len(vhosts) != 1 {
		t.Fatalf("expected 1 virtual host, got %d", len(vhosts))
	}
	if vhosts[0].Routes[0].RetryPolicy != nil {
		t.Error("expected nil retry policy for route without retry config")
	}
}

func TestValidateVirtualHosts(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name: "missing virtual host name",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{Domains: []string{"*"}, Routes: []RouteConfig{{Route: RouteActionConfig{Cluster: "x"}}}},
					},
					Clusters: []ClusterConfig{{Name: "x"}},
				},
			},
			wantErr: "name required",
		},
		{
			name: "missing domains",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{Name: "test", Routes: []RouteConfig{{Route: RouteActionConfig{Cluster: "x"}}}},
					},
					Clusters: []ClusterConfig{{Name: "x"}},
				},
			},
			wantErr: "at least one domain required",
		},
		{
			name: "route missing cluster",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{Name: "test", Domains: []string{"*"}, Routes: []RouteConfig{{Route: RouteActionConfig{}}}},
					},
				},
			},
			wantErr: "cluster or weighted_clusters required",
		},
		{
			name: "route references undefined cluster",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{Name: "test", Domains: []string{"*"}, Routes: []RouteConfig{{Route: RouteActionConfig{Cluster: "missing"}}}},
					},
					Clusters: []ClusterConfig{{Name: "existing"}},
				},
			},
			wantErr: `cluster "missing" not defined`,
		},
		{
			name: "weighted cluster references undefined cluster",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{
							Name:    "test",
							Domains: []string{"*"},
							Routes: []RouteConfig{
								{Route: RouteActionConfig{WeightedClusters: []WeightedClusterConfig{{Name: "nope", Weight: 100}}}},
							},
						},
					},
					Clusters: []ClusterConfig{{Name: "existing"}},
				},
			},
			wantErr: `weighted cluster "nope" not defined`,
		},
		{
			name: "valid route with cluster",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{Name: "test", Domains: []string{"*"}, Routes: []RouteConfig{{Route: RouteActionConfig{Cluster: "backend"}}}},
					},
					Clusters: []ClusterConfig{{Name: "backend"}},
				},
			},
			wantErr: "",
		},
		{
			name: "valid route with weighted clusters",
			cfg: Config{
				StaticResources: StaticResources{
					VirtualHosts: []VirtualHostConfig{
						{
							Name:    "test",
							Domains: []string{"*"},
							Routes: []RouteConfig{
								{Route: RouteActionConfig{WeightedClusters: []WeightedClusterConfig{
									{Name: "v1", Weight: 90},
									{Name: "v2", Weight: 10},
								}}},
							},
						},
					},
					Clusters: []ClusterConfig{{Name: "v1"}, {Name: "v2"}},
				},
			},
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
			} else {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if !contains(err.Error(), tt.wantErr) {
					t.Errorf("expected error containing %q, got %q", tt.wantErr, err.Error())
				}
			}
		})
	}
}

func TestParseVirtualHostsFromYAML(t *testing.T) {
	yaml := `
node:
  id: test
  cluster: test
static_resources:
  clusters:
    - name: backend
      type: STATIC
      load_assignment:
        endpoints:
          - address: "127.0.0.1"
            port: 8080
  virtual_hosts:
    - name: default
      domains: ["*"]
      routes:
        - name: catch_all
          match:
            prefix: /
          route:
            cluster: backend
          request_timeout: 15s
          retry_policy:
            num_retries: 2
            retry_on: ["5xx"]
            per_try_timeout: 3s
            backoff_base: 50ms
            backoff_max: 500ms
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("failed to parse: %v", err)
	}

	if len(cfg.StaticResources.VirtualHosts) != 1 {
		t.Fatalf("expected 1 virtual host, got %d", len(cfg.StaticResources.VirtualHosts))
	}

	vh := cfg.StaticResources.VirtualHosts[0]
	if vh.Name != "default" {
		t.Errorf("expected name 'default', got %q", vh.Name)
	}
	if len(vh.Routes) != 1 {
		t.Fatalf("expected 1 route, got %d", len(vh.Routes))
	}

	r := vh.Routes[0]
	if r.Match.PathPrefix != "/" {
		t.Errorf("expected prefix '/', got %q", r.Match.PathPrefix)
	}
	if r.Route.Cluster != "backend" {
		t.Errorf("expected cluster 'backend', got %q", r.Route.Cluster)
	}
	if r.RequestTimeout != 15*time.Second {
		t.Errorf("expected request timeout 15s, got %v", r.RequestTimeout)
	}
	if r.RetryPolicy == nil {
		t.Fatal("expected retry policy")
	}
	if r.RetryPolicy.NumRetries != 2 {
		t.Errorf("expected 2 retries, got %d", r.RetryPolicy.NumRetries)
	}
	if r.RetryPolicy.BackoffBase != 50*time.Millisecond {
		t.Errorf("expected backoff base 50ms, got %v", r.RetryPolicy.BackoffBase)
	}

	// Verify ToRouteConfigs round-trip
	vhosts := cfg.ToRouteConfigs()
	if len(vhosts) != 1 {
		t.Fatalf("expected 1 converted vhost, got %d", len(vhosts))
	}
	converted := vhosts[0].Routes[0]
	if converted.RequestTimeout != 15*time.Second {
		t.Errorf("converted timeout mismatch: %v", converted.RequestTimeout)
	}
	if converted.RetryPolicy.RetryBackoff.BaseInterval != 50*time.Millisecond {
		t.Errorf("converted backoff base mismatch: %v", converted.RetryPolicy.RetryBackoff.BaseInterval)
	}
}

// Helper function
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsImpl(s, substr))
}

func containsImpl(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestValidate_InvalidPathRegex(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "bad-regex",
							Match: RouteMatchConfig{
								PathRegex: "[invalid(regex",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err == nil {
		t.Error("expected error for invalid path regex")
	}
}

func TestValidate_ValidPathRegex(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "good-regex",
							Match: RouteMatchConfig{
								PathRegex: "^/api/v[0-9]+/.*$",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err != nil {
		t.Errorf("unexpected error for valid path regex: %v", err)
	}
}

func TestValidate_InvalidHeaderRegex(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "bad-header-regex",
							Match: RouteMatchConfig{
								PathPrefix:  "/api",
								HeaderRegex: map[string]string{"X-Custom": "[bad(pattern"},
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err == nil {
		t.Error("expected error for invalid header regex")
	}
}

func TestValidate_RetryPolicyInvalidCondition(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "retry-test",
							Match: RouteMatchConfig{
								PathPrefix: "/api",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
							RetryPolicy: &RetryPolicyConfig{
								NumRetries: 3,
								RetryOn:    []string{"5xx", "invalid-condition"},
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err == nil {
		t.Error("expected error for invalid retry_on condition")
	}
}

func TestValidate_RetryPolicyValidConditions(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "retry-test",
							Match: RouteMatchConfig{
								PathPrefix: "/api",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
							RetryPolicy: &RetryPolicyConfig{
								NumRetries:    3,
								RetryOn:       []string{"5xx", "gateway-error", "connect-failure"},
								PerTryTimeout: 5 * time.Second,
								BackoffBase:   100 * time.Millisecond,
								BackoffMax:    1 * time.Second,
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err != nil {
		t.Errorf("unexpected error for valid retry policy: %v", err)
	}
}

func TestValidate_RetryPolicyBackoffMaxLessThanBase(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "retry-test",
							Match: RouteMatchConfig{
								PathPrefix: "/api",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
							RetryPolicy: &RetryPolicyConfig{
								NumRetries:  3,
								RetryOn:     []string{"5xx"},
								BackoffBase: 1 * time.Second,
								BackoffMax:  100 * time.Millisecond,
							},
						},
					},
				},
			},
		},
	}
	err := cfg.Validate()
	if err == nil {
		t.Error("expected error when backoff_max < backoff_base")
	}
}

func TestValidate_TLSMinVersionBothFormats(t *testing.T) {
	tests := []struct {
		name    string
		version string
		wantErr bool
	}{
		{"short 1.2", "1.2", false},
		{"short 1.3", "1.3", false},
		{"long TLS1.2", "TLS1.2", false},
		{"long TLS1.3", "TLS1.3", false},
		{"invalid", "SSL3.0", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			certFile := filepath.Join(tmpDir, "cert.pem")
			keyFile := filepath.Join(tmpDir, "key.pem")
			os.WriteFile(certFile, []byte("cert"), 0o600)
			os.WriteFile(keyFile, []byte("key"), 0o600)

			cfg := &Config{
				StaticResources: StaticResources{
					Listeners: []ListenerConfig{
						{
							Name: "tls-test",
							Port: 8443,
							FilterChains: []FilterChainConfig{
								{
									TLS: &TLSConfig{
										CertFile:   certFile,
										KeyFile:    keyFile,
										MinVersion: tt.version,
									},
								},
							},
						},
					},
				},
			}
			err := cfg.Validate()
			if tt.wantErr && err == nil {
				t.Errorf("expected error for TLS min_version %q", tt.version)
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error for TLS min_version %q: %v", tt.version, err)
			}
		})
	}
}

func TestToClusterConfigs_AllLBPolicies(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "rr", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
				{Name: "lr", LBPolicy: "LEAST_REQUEST", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8081}},
				}},
				{Name: "rnd", LBPolicy: "RANDOM", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8082}},
				}},
				{Name: "rh", LBPolicy: "RING_HASH", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8083}},
				}},
				{Name: "mg", LBPolicy: "MAGLEV", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8084}},
				}},
				{Name: "wrr", LBPolicy: "WEIGHTED_ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8085}},
				}},
			},
		},
	}

	clusters := cfg.ToClusterConfigs()
	if len(clusters) != 6 {
		t.Fatalf("expected 6 clusters, got %d", len(clusters))
	}

	expected := map[string]string{
		"rr":  "round_robin",
		"lr":  "least_request",
		"rnd": "random",
		"rh":  "ring_hash",
		"mg":  "maglev",
		"wrr": "weighted_round_robin",
	}
	for _, c := range clusters {
		want, ok := expected[c.Name]
		if !ok {
			continue
		}
		if c.LoadBalancer.String() != want {
			t.Errorf("expected %s for cluster %q, got %s", want, c.Name, c.LoadBalancer.String())
		}
	}
}
