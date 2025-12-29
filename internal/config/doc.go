// Package config handles Lattice configuration loading, parsing,
// validation, and secret resolution.
//
// # Configuration Loading
//
// Load configuration from a YAML file:
//
//	cfg, err := config.Load("/etc/lattice/config.yaml")
//
// Or parse from bytes:
//
//	cfg, err := config.Parse(yamlBytes)
//
// # Configuration Structure
//
// The configuration follows an Envoy-compatible structure:
//
//	node:
//	  id: my-node
//	  cluster: my-cluster
//	admin:
//	  address: ":15000"
//	static_resources:
//	  listeners:
//	    - name: http
//	      port: 8080
//	      filter_chains:
//	        - filters:
//	            - name: rate_limit
//	              config:
//	                requests_per_second: 100
//	  clusters:
//	    - name: backend
//	      type: STATIC
//	      lb_policy: ROUND_ROBIN
//	      load_assignment:
//	        endpoints:
//	          - address: "10.0.0.1"
//	            port: 8080
//
// # Default Values
//
// The defaults.go file provides centralized default values:
//
//	defaults := config.GetDefaults()
//	// Server defaults
//	defaults.Server.AdminAddress     // ":15000"
//	defaults.Server.ShutdownTimeout  // 30s
//
//	// Health check defaults
//	defaults.HealthCheck.Interval    // 5s
//	defaults.HealthCheck.Timeout     // 2s
//
// Apply defaults to a configuration:
//
//	cfg.ApplyDefaults()
//
// # Secret Resolution
//
// Secrets can be referenced in configuration using the syntax:
//
//	${SECRET:SECRET_NAME}
//
// Resolvers fetch secret values from various sources:
//
//	// Environment variable resolver
//	resolver := config.NewEnvSecretResolver("LATTICE_SECRET_")
//	value, err := resolver.Resolve("API_KEY")
//	// Looks up LATTICE_SECRET_API_KEY
//
//	// File-based resolver (for Kubernetes secrets, etc.)
//	resolver := config.NewFileSecretResolver("/run/secrets")
//	value, err := resolver.Resolve("db-password")
//	// Reads /run/secrets/db-password
//
//	// Composite resolver (tries multiple sources)
//	resolver := config.NewCompositeSecretResolver(envResolver, fileResolver)
//
// Resolve all secrets in a configuration:
//
//	resolver := config.NewSecretResolverFromConfig(nil) // Uses defaults
//	err := cfg.ResolveSecrets(resolver)
//
// # Validation
//
// Configuration is validated during loading:
//
//	err := cfg.Validate()
//
// Validation checks:
//   - Required fields are present (listener names, ports, etc.)
//   - Values are within valid ranges
//   - References to clusters exist
//
// # Dynamic Configuration
//
// For xDS-based dynamic configuration, see the xds package.
// Dynamic configuration can be combined with static configuration:
//
//	static_resources:
//	  listeners: [...] # Static listeners
//	dynamic_resources:
//	  ads_config:
//	    api_type: GRPC
//	    grpc_services:
//	      - address: istiod:15010
package config
