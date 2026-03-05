package config

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

// ValidationResult contains the results of semantic config validation.
type ValidationResult struct {
	Errors   []string
	Warnings []string
}

// IsValid returns true if no errors were found.
func (r *ValidationResult) IsValid() bool {
	return len(r.Errors) == 0
}

// validLBPolicies defines the set of recognized load balancer policies.
var validLBPolicies = map[string]bool{
	"":                     true, // empty defaults to ROUND_ROBIN
	"ROUND_ROBIN":          true,
	"LEAST_REQUEST":        true,
	"RANDOM":               true,
	"WEIGHTED_ROUND_ROBIN": true,
	"RING_HASH":            true,
	"MAGLEV":               true,
}

// Validate performs semantic validation on the configuration.
// It checks for logical consistency beyond YAML structure.
func Validate(cfg *Config) *ValidationResult {
	result := &ValidationResult{}

	// Validate server config bounds
	validateServerConfig(&cfg.Server, result)

	// Check cluster name uniqueness and validate cluster configs
	validateClusters(cfg.StaticResources.Clusters, result)

	// Check listener name uniqueness and port conflicts
	validateListeners(cfg.StaticResources.Listeners, result)

	// Check TLS cert files exist
	for _, l := range cfg.StaticResources.Listeners {
		for _, fc := range l.FilterChains {
			if fc.TLS != nil {
				checkFileExists(result, fc.TLS.CertFile, "TLS cert", l.Name)
				checkFileExists(result, fc.TLS.KeyFile, "TLS key", l.Name)
				if fc.TLS.CAFile != "" {
					checkFileExists(result, fc.TLS.CAFile, "TLS CA", l.Name)
				}
			}
		}
	}

	// Check admin address is set
	if cfg.Admin.Address == "" {
		result.Warnings = append(result.Warnings, "admin address is empty — admin API will not be available")
	}

	// Validate admin CORS config
	if cfg.Admin.CORS.Enabled && cfg.Admin.CORS.MaxAge < 0 {
		result.Errors = append(result.Errors,
			fmt.Sprintf("admin.cors.max_age must be non-negative, got %d", cfg.Admin.CORS.MaxAge))
	}

	// Validate route-to-cluster references and weighted cluster weights
	validateRouteClusterRefs(cfg, result)

	// Validate static virtual host routes
	validateVirtualHostRoutes(cfg, result)

	// Validate named filter chains
	validateNamedFilterChains(cfg, result)

	// Validate NextGen config
	validateNextGen(&cfg.NextGen, result)

	// Validate regex patterns in routes for compilability and complexity
	validateRegexPatterns(cfg, result)

	return result
}

// validateServerConfig validates server-level numeric configuration.
func validateServerConfig(sc *ServerConfig, result *ValidationResult) {
	if sc.MaxConcurrentRequests < 0 {
		result.Errors = append(result.Errors,
			fmt.Sprintf("server.max_concurrent_requests must be non-negative, got %d", sc.MaxConcurrentRequests))
	}
	if sc.DefaultRequestTimeout < 0 {
		result.Errors = append(result.Errors,
			"server.default_request_timeout must be non-negative")
	}
	if sc.ShutdownTimeout < 0 {
		result.Errors = append(result.Errors,
			"server.shutdown_timeout must be non-negative")
	}
	if sc.MaxResponseBodySize < 0 {
		result.Errors = append(result.Errors,
			"server.max_response_body_size must be non-negative")
	}
}

// validateClusters checks cluster name uniqueness, endpoints, LB policy, and port ranges.
func validateClusters(clusters []ClusterConfig, result *ValidationResult) {
	clusterNames := make(map[string]int) // name -> first occurrence index

	for i, c := range clusters {
		// Check cluster name uniqueness
		if c.Name != "" {
			if firstIdx, exists := clusterNames[c.Name]; exists {
				result.Errors = append(result.Errors,
					fmt.Sprintf("duplicate cluster name %q (clusters[%d] and clusters[%d])", c.Name, firstIdx, i))
			} else {
				clusterNames[c.Name] = i
			}
		}

		// Validate LB policy
		if !validLBPolicies[c.LBPolicy] {
			result.Errors = append(result.Errors,
				fmt.Sprintf("cluster %q has invalid lb_policy %q — must be one of: ROUND_ROBIN, LEAST_REQUEST, RANDOM, WEIGHTED_ROUND_ROBIN, RING_HASH, MAGLEV", c.Name, c.LBPolicy))
		}

		// Check endpoints
		if c.LoadAssignment == nil || len(c.LoadAssignment.Endpoints) == 0 {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("cluster %q has no endpoints configured", c.Name))
		} else {
			for j, ep := range c.LoadAssignment.Endpoints {
				if ep.Address == "" {
					result.Errors = append(result.Errors,
						fmt.Sprintf("cluster %q endpoint[%d] has empty address", c.Name, j))
				}
				if ep.Port == 0 {
					result.Warnings = append(result.Warnings,
						fmt.Sprintf("cluster %q endpoint[%d] has port 0", c.Name, j))
				}
				if ep.Port > 65535 {
					result.Errors = append(result.Errors,
						fmt.Sprintf("cluster %q endpoint[%d] has invalid port %d (must be 1-65535)", c.Name, j, ep.Port))
				}
			}
		}

		// Validate circuit breaker limits
		if c.CircuitBreakers != nil {
			if c.CircuitBreakers.MaxConnections > 1000000 {
				result.Warnings = append(result.Warnings,
					fmt.Sprintf("cluster %q has very high circuit_breakers.max_connections %d", c.Name, c.CircuitBreakers.MaxConnections))
			}
			if c.CircuitBreakers.MaxRetries > 10 {
				result.Warnings = append(result.Warnings,
					fmt.Sprintf("cluster %q has high circuit_breakers.max_retries %d (recommended max: 10)", c.Name, c.CircuitBreakers.MaxRetries))
			}
		}
	}
}

// validateListeners checks listener name uniqueness and port conflicts.
func validateListeners(listeners []ListenerConfig, result *ValidationResult) {
	ports := make(map[uint16]string)
	listenerNames := make(map[string]int) // name -> first occurrence index

	for i, l := range listeners {
		// Check listener name uniqueness
		if l.Name != "" {
			if firstIdx, exists := listenerNames[l.Name]; exists {
				result.Errors = append(result.Errors,
					fmt.Sprintf("duplicate listener name %q (listeners[%d] and listeners[%d])", l.Name, firstIdx, i))
			} else {
				listenerNames[l.Name] = i
			}
		}

		// Check port conflicts
		if l.Port == 0 {
			result.Errors = append(result.Errors,
				fmt.Sprintf("listener %q has port 0", l.Name))
			continue
		}
		if existing, ok := ports[l.Port]; ok {
			result.Errors = append(result.Errors,
				fmt.Sprintf("port %d conflict between listeners %q and %q", l.Port, existing, l.Name))
		}
		ports[l.Port] = l.Name
	}
}

// validateVirtualHostRoutes validates routes defined in static virtual hosts,
// including weighted cluster weight sums.
func validateVirtualHostRoutes(cfg *Config, result *ValidationResult) {
	clusterNames := make(map[string]bool)
	for _, c := range cfg.StaticResources.Clusters {
		clusterNames[c.Name] = true
	}

	for _, vh := range cfg.StaticResources.VirtualHosts {
		for j, r := range vh.Routes {
			// Warn about routes with no match criteria (catch-all)
			if r.Match.PathPrefix == "" && r.Match.PathExact == "" && r.Match.PathRegex == "" &&
				len(r.Match.Headers) == 0 && len(r.Match.HeaderRegex) == 0 &&
				len(r.Match.Methods) == 0 && len(r.Match.QueryParams) == 0 {
				result.Warnings = append(result.Warnings,
					fmt.Sprintf("virtual_host %q route[%d] %q: no match criteria — will match all requests", vh.Name, j, r.Name))
			}

			// Validate weighted cluster weights
			if len(r.Route.WeightedClusters) > 0 {
				var totalWeight uint32
				for _, wc := range r.Route.WeightedClusters {
					if wc.Weight == 0 {
						result.Warnings = append(result.Warnings,
							fmt.Sprintf("virtual_host %q route[%d]: weighted cluster %q has zero weight", vh.Name, j, wc.Name))
					}
					totalWeight += wc.Weight

					if !clusterNames[wc.Name] {
						result.Errors = append(result.Errors,
							fmt.Sprintf("virtual_host %q route[%d]: weighted cluster references unknown cluster %q", vh.Name, j, wc.Name))
					}
				}
				if totalWeight == 0 {
					result.Errors = append(result.Errors,
						fmt.Sprintf("virtual_host %q route[%d]: weighted clusters have zero total weight", vh.Name, j))
				}
			}

			// Validate direct cluster reference
			if r.Route.Cluster != "" && !clusterNames[r.Route.Cluster] {
				result.Errors = append(result.Errors,
					fmt.Sprintf("virtual_host %q route[%d]: references unknown cluster %q", vh.Name, j, r.Route.Cluster))
			}

			// Validate retry policy bounds
			if r.RetryPolicy != nil {
				if r.RetryPolicy.NumRetries > 10 {
					result.Warnings = append(result.Warnings,
						fmt.Sprintf("virtual_host %q route[%d]: retry num_retries %d is very high (recommended max: 10)", vh.Name, j, r.RetryPolicy.NumRetries))
				}
				if r.RetryPolicy.PerTryTimeout < 0 {
					result.Errors = append(result.Errors,
						fmt.Sprintf("virtual_host %q route[%d]: retry per_try_timeout must be non-negative", vh.Name, j))
				}
				if r.RetryPolicy.BackoffBase < 0 {
					result.Errors = append(result.Errors,
						fmt.Sprintf("virtual_host %q route[%d]: retry backoff_base must be non-negative", vh.Name, j))
				}
				if r.RetryPolicy.BackoffMax < 0 {
					result.Errors = append(result.Errors,
						fmt.Sprintf("virtual_host %q route[%d]: retry backoff_max must be non-negative", vh.Name, j))
				}
				if r.RetryPolicy.BackoffBase > 0 && r.RetryPolicy.BackoffMax > 0 &&
					r.RetryPolicy.BackoffMax < r.RetryPolicy.BackoffBase {
					result.Errors = append(result.Errors,
						fmt.Sprintf("virtual_host %q route[%d]: retry backoff_max must be >= backoff_base", vh.Name, j))
				}
			}
		}
	}
}

// validateNamedFilterChains validates named filter chain configurations.
func validateNamedFilterChains(cfg *Config, result *ValidationResult) {
	chainNames := make(map[string]int) // name -> first occurrence index

	for i, fc := range cfg.StaticResources.FilterChains {
		if fc.Name == "" {
			result.Errors = append(result.Errors,
				fmt.Sprintf("filter_chains[%d]: name is required", i))
			continue
		}
		if firstIdx, exists := chainNames[fc.Name]; exists {
			result.Errors = append(result.Errors,
				fmt.Sprintf("duplicate filter chain name %q (filter_chains[%d] and filter_chains[%d])", fc.Name, firstIdx, i))
		} else {
			chainNames[fc.Name] = i
		}
		if len(fc.Filters) == 0 {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("filter_chains[%d] %q: has no filters", i, fc.Name))
		}
	}

	// Verify that route filter_chain references point to defined chains
	// Also include listener-defined chain names
	for _, l := range cfg.StaticResources.Listeners {
		for _, lfc := range l.FilterChains {
			name := "default"
			if lfc.Name != "" {
				name = lfc.Name
			}
			chainNames[name] = -1
		}
	}

	for _, vh := range cfg.StaticResources.VirtualHosts {
		for j, r := range vh.Routes {
			if r.FilterChain != "" && r.FilterChain != "default" {
				if _, exists := chainNames[r.FilterChain]; !exists {
					result.Warnings = append(result.Warnings,
						fmt.Sprintf("virtual_host %q route[%d] %q: references undefined filter chain %q", vh.Name, j, r.Name, r.FilterChain))
				}
			}
		}
	}
}

// validateRouteClusterRefs checks that route actions reference existing clusters.
func validateRouteClusterRefs(cfg *Config, result *ValidationResult) {
	clusterNames := make(map[string]bool)
	for _, c := range cfg.StaticResources.Clusters {
		clusterNames[c.Name] = true
	}

	for _, l := range cfg.StaticResources.Listeners {
		for _, fc := range l.FilterChains {
			for _, f := range fc.Filters {
				if f.Config == nil {
					continue
				}
				// Check route_config -> virtual_hosts -> routes -> route -> cluster
				if rc, ok := f.Config["route_config"]; ok {
					validateRouteConfigRefs(rc, clusterNames, l.Name, result)
				}
			}
		}
	}
}

func validateRouteConfigRefs(rc interface{}, clusterNames map[string]bool, listener string, result *ValidationResult) {
	rcMap, ok := rc.(map[string]interface{})
	if !ok {
		return
	}
	vhosts, ok := rcMap["virtual_hosts"]
	if !ok {
		return
	}
	vhostList, ok := vhosts.([]interface{})
	if !ok {
		return
	}
	for _, vh := range vhostList {
		vhMap, ok := vh.(map[string]interface{})
		if !ok {
			continue
		}
		routes, ok := vhMap["routes"]
		if !ok {
			continue
		}
		routeList, ok := routes.([]interface{})
		if !ok {
			continue
		}
		for _, r := range routeList {
			rMap, ok := r.(map[string]interface{})
			if !ok {
				continue
			}
			route, ok := rMap["route"]
			if !ok {
				continue
			}
			routeMap, ok := route.(map[string]interface{})
			if !ok {
				continue
			}
			if cluster, ok := routeMap["cluster"].(string); ok {
				if !clusterNames[cluster] {
					result.Errors = append(result.Errors,
						fmt.Sprintf("listener %q: route references unknown cluster %q", listener, cluster))
				}
			}
			if wcs, ok := routeMap["weighted_clusters"].([]interface{}); ok {
				for _, wc := range wcs {
					wcMap, ok := wc.(map[string]interface{})
					if !ok {
						continue
					}
					if name, ok := wcMap["name"].(string); ok {
						if !clusterNames[name] {
							result.Errors = append(result.Errors,
								fmt.Sprintf("listener %q: weighted cluster references unknown cluster %q", listener, name))
						}
					}
				}
			}
		}
	}
}

// validateNextGen validates NextGen feature configurations.
func validateNextGen(ng *NextGenConfig, result *ValidationResult) {
	// Edge computing validation
	if ng.Edge.Enabled {
		if ng.Edge.Cache.Enabled {
			if ng.Edge.Cache.DefaultTTL < 0 {
				result.Errors = append(result.Errors, "nextgen.edge.cache: default_ttl must be non-negative")
			}
			if ng.Edge.Cache.MaxSize < 0 {
				result.Errors = append(result.Errors, "nextgen.edge.cache: max_size must be non-negative")
			}
			if ng.Edge.Cache.MaxEntries < 0 {
				result.Errors = append(result.Errors, "nextgen.edge.cache: max_entries must be non-negative")
			}
		}
		if ng.Edge.GeoRouting.Enabled && ng.Edge.GeoRouting.Provider != "" && ng.Edge.GeoRouting.DatabasePath == "" {
			result.Warnings = append(result.Warnings,
				"nextgen.edge.geo_routing: provider set but database_path is empty")
		}
		if ng.Edge.Functions.Enabled {
			if ng.Edge.Functions.MaxConcurrency <= 0 {
				result.Warnings = append(result.Warnings,
					"nextgen.edge.functions: max_concurrency should be positive")
			}
		}
	}

	// gRPC-Web gateway validation
	if ng.GRPCWeb.Enabled {
		if ng.GRPCWeb.BackendAddr == "" {
			result.Errors = append(result.Errors,
				"nextgen.grpc_web: backend_addr is required when enabled")
		}
		if !ng.GRPCWeb.AllowAllOrigins && len(ng.GRPCWeb.AllowedOrigins) == 0 {
			result.Warnings = append(result.Warnings,
				"nextgen.grpc_web: no allowed_origins configured and allow_all_origins is false — CORS will block all cross-origin requests")
		}
	}

	// Protocol detection validation
	if ng.Protocol.Enabled {
		validProtocols := map[string]bool{
			"http/1.1": true, "http/2": true, "grpc": true, "tcp": true, "": true,
		}
		if !validProtocols[ng.Protocol.DefaultProtocol] {
			result.Errors = append(result.Errors,
				fmt.Sprintf("nextgen.protocol: invalid default_protocol %q — must be one of: http/1.1, http/2, grpc, tcp", ng.Protocol.DefaultProtocol))
		}
		if ng.Protocol.MaxPeekBytes <= 0 {
			result.Warnings = append(result.Warnings,
				"nextgen.protocol: max_peek_bytes should be positive for protocol detection")
		}
	}

	// GitOps validation
	if ng.GitOps.Enabled {
		if ng.GitOps.Syncer.SourcePath == "" {
			result.Errors = append(result.Errors,
				"nextgen.gitops: syncer.source_path is required when enabled")
		}
		if ng.GitOps.Syncer.SyncInterval < 0 {
			result.Errors = append(result.Errors,
				"nextgen.gitops: syncer.sync_interval must be non-negative")
		}
		if ng.GitOps.DriftDetection.Enabled {
			if ng.GitOps.DriftDetection.AlertThreshold < 0 || ng.GitOps.DriftDetection.AlertThreshold > 1 {
				result.Errors = append(result.Errors,
					"nextgen.gitops: drift_detection.alert_threshold must be between 0 and 1")
			}
		}
	}

	// GraphQL validation
	if ng.GraphQL.Enabled {
		if len(ng.GraphQL.Upstreams) == 0 {
			result.Errors = append(result.Errors,
				"nextgen.graphql: at least one upstream is required when enabled")
		}
		for i, u := range ng.GraphQL.Upstreams {
			if u.URL == "" {
				result.Errors = append(result.Errors,
					fmt.Sprintf("nextgen.graphql: upstream[%d] %q has empty URL", i, u.Name))
			}
		}
		if ng.GraphQL.MaxQueryDepth < 0 {
			result.Errors = append(result.Errors,
				"nextgen.graphql: max_query_depth must be non-negative")
		}
	}
}

// maxRegexLength is the maximum allowed length for regex patterns to limit ReDoS risk.
const maxRegexLength = 512

// validateRegexPatterns validates all regex patterns in routes for compilability
// and guards against ReDoS by limiting pattern length.
func validateRegexPatterns(cfg *Config, result *ValidationResult) {
	for _, vh := range cfg.StaticResources.VirtualHosts {
		for j, r := range vh.Routes {
			prefix := fmt.Sprintf("virtual_host %q route[%d] %q", vh.Name, j, r.Name)

			// Validate path regex
			if r.Match.PathRegex != "" {
				validateRegex(r.Match.PathRegex, prefix+": path_regex", result)
			}

			// Validate header regex patterns
			for hdr, pattern := range r.Match.HeaderRegex {
				validateRegex(pattern, fmt.Sprintf("%s: header_regex[%s]", prefix, hdr), result)
			}

			// Validate query param regex patterns
			for param, pattern := range r.Match.QueryParamRegex {
				validateRegex(pattern, fmt.Sprintf("%s: query_param_regex[%s]", prefix, param), result)
			}
		}
	}
}

// validateRegex checks a single regex pattern for compilability and excessive length.
func validateRegex(pattern, context string, result *ValidationResult) {
	if len(pattern) > maxRegexLength {
		result.Errors = append(result.Errors,
			fmt.Sprintf("%s: regex pattern exceeds max length %d (got %d) — risk of ReDoS",
				context, maxRegexLength, len(pattern)))
		return
	}
	if _, err := regexp.Compile(pattern); err != nil {
		result.Errors = append(result.Errors,
			fmt.Sprintf("%s: invalid regex %q: %v", context, pattern, err))
	}
}

func checkFileExists(result *ValidationResult, path, kind, listener string) {
	if path == "" {
		return
	}
	// Ignore secret references
	if strings.HasPrefix(path, "${") {
		return
	}
	if _, err := os.Stat(path); err != nil {
		result.Warnings = append(result.Warnings,
			fmt.Sprintf("listener %q: %s file %q not found: %v", listener, kind, path, err))
	}
}

// String returns a human-readable summary of validation results.
func (r *ValidationResult) String() string {
	if r.IsValid() && len(r.Warnings) == 0 {
		return "Configuration is valid."
	}

	var b strings.Builder
	for _, e := range r.Errors {
		fmt.Fprintf(&b, "ERROR: %s\n", e)
	}
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "WARNING: %s\n", w)
	}
	return b.String()
}
