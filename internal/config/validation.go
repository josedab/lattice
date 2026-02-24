package config

import (
	"fmt"
	"os"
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

// Validate performs semantic validation on the configuration.
// It checks for logical consistency beyond YAML structure.
func Validate(cfg *Config) *ValidationResult {
	result := &ValidationResult{}

	// Check clusters have endpoints
	for _, c := range cfg.StaticResources.Clusters {
		if c.LoadAssignment == nil || len(c.LoadAssignment.Endpoints) == 0 {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("cluster %q has no endpoints configured", c.Name))
		} else {
			for i, ep := range c.LoadAssignment.Endpoints {
				if ep.Address == "" {
					result.Errors = append(result.Errors,
						fmt.Sprintf("cluster %q endpoint[%d] has empty address", c.Name, i))
				}
			}
		}
	}

	// Check listener port conflicts
	ports := make(map[uint16]string)
	for _, l := range cfg.StaticResources.Listeners {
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

	// Validate route-to-cluster references
	validateRouteClusterRefs(cfg, result)

	// Validate NextGen config
	validateNextGen(&cfg.NextGen, result)

	return result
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
