package config

import (
	"strings"
	"testing"
)

func TestValidateServerConfig_NegativeMaxConcurrentRequests(t *testing.T) {
	cfg := &Config{
		Server: ServerConfig{MaxConcurrentRequests: -1},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "max_concurrent_requests must be non-negative") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about negative max_concurrent_requests")
	}
}

func TestValidateServerConfig_NegativeDefaultRequestTimeout(t *testing.T) {
	cfg := &Config{
		Server: ServerConfig{DefaultRequestTimeout: -1},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "default_request_timeout must be non-negative") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about negative default_request_timeout")
	}
}

func TestValidateServerConfig_NegativeShutdownTimeout(t *testing.T) {
	cfg := &Config{
		Server: ServerConfig{ShutdownTimeout: -1},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "shutdown_timeout must be non-negative") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about negative shutdown_timeout")
	}
}

func TestValidateServerConfig_ValidZeroValues(t *testing.T) {
	cfg := &Config{
		Server: ServerConfig{
			MaxConcurrentRequests: 0,
			DefaultRequestTimeout: 0,
			ShutdownTimeout:       0,
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "server.") {
			t.Errorf("unexpected server config error for zero values: %s", e)
		}
	}
}

func TestValidate_DuplicateClusterNames(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
				{Name: "backend", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8081}},
				}},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "duplicate cluster name") && strings.Contains(e, "backend") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about duplicate cluster name")
	}
}

func TestValidate_UniqueClusterNamesNoError(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend-v1", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
				{Name: "backend-v2", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8081}},
				}},
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "duplicate cluster name") {
			t.Errorf("unexpected duplicate cluster name error: %s", e)
		}
	}
}

func TestValidate_DuplicateListenerNames(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{Name: "http", Port: 8080},
				{Name: "http", Port: 8081},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "duplicate listener name") && strings.Contains(e, "http") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about duplicate listener name")
	}
}

func TestValidate_UniqueListenerNamesNoError(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{Name: "http", Port: 8080},
				{Name: "https", Port: 8443},
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "duplicate listener name") {
			t.Errorf("unexpected duplicate listener name error: %s", e)
		}
	}
}

func TestValidate_EndpointPortZeroWarning(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 0}},
				}},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "has port 0") {
			found = true
		}
	}
	if !found {
		t.Error("expected warning about endpoint port 0")
	}
}

func TestValidate_InvalidLBPolicy(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "INVALID_POLICY", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "invalid lb_policy") && strings.Contains(e, "INVALID_POLICY") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about invalid lb_policy")
	}
}

func TestValidate_ValidLBPolicies(t *testing.T) {
	policies := []string{"", "ROUND_ROBIN", "LEAST_REQUEST", "RANDOM", "WEIGHTED_ROUND_ROBIN", "RING_HASH", "MAGLEV"}
	for _, policy := range policies {
		cfg := &Config{
			StaticResources: StaticResources{
				Clusters: []ClusterConfig{
					{Name: "backend", LBPolicy: policy, LoadAssignment: &LoadAssignmentConfig{
						Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
					}},
				},
			},
		}
		result := Validate(cfg)
		for _, e := range result.Errors {
			if strings.Contains(e, "lb_policy") {
				t.Errorf("unexpected lb_policy error for valid policy %q: %s", policy, e)
			}
		}
	}
}

func TestValidate_WeightedClustersZeroTotalWeight(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "v1", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
				{Name: "v2", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8081}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "default",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name:  "split",
							Match: RouteMatchConfig{PathPrefix: "/"},
							Route: RouteActionConfig{
								WeightedClusters: []WeightedClusterConfig{
									{Name: "v1", Weight: 0},
									{Name: "v2", Weight: 0},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "zero total weight") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about zero total weight for weighted clusters")
	}
}

func TestValidate_WeightedClustersValidWeights(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "v1", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
				{Name: "v2", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8081}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "default",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name:  "split",
							Match: RouteMatchConfig{PathPrefix: "/"},
							Route: RouteActionConfig{
								WeightedClusters: []WeightedClusterConfig{
									{Name: "v1", Weight: 80},
									{Name: "v2", Weight: 20},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "weight") {
			t.Errorf("unexpected weight error for valid config: %s", e)
		}
	}
}

func TestValidate_WeightedClustersUnknownCluster(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "v1", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "default",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name:  "split",
							Match: RouteMatchConfig{PathPrefix: "/"},
							Route: RouteActionConfig{
								WeightedClusters: []WeightedClusterConfig{
									{Name: "v1", Weight: 80},
									{Name: "v2-missing", Weight: 20},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "v2-missing") && strings.Contains(e, "unknown cluster") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about unknown weighted cluster v2-missing")
	}
}

func TestValidateNextGen_GRPCWebRequiresBackendAddr(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GRPCWeb: GRPCWebConfig{
				Enabled: true,
				// BackendAddr intentionally empty
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "backend_addr is required") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about missing backend_addr when grpc_web is enabled")
	}
}

func TestValidateNextGen_GRPCWebDisabledSkipsValidation(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GRPCWeb: GRPCWebConfig{
				Enabled: false,
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "grpc_web") {
			t.Errorf("unexpected grpc_web error when disabled: %s", e)
		}
	}
}

func TestValidateNextGen_GRPCWebCORSWarning(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GRPCWeb: GRPCWebConfig{
				Enabled:     true,
				BackendAddr: "localhost:9090",
				// No allowed origins, not allow all
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "CORS") {
			found = true
		}
	}
	if !found {
		t.Error("expected CORS warning when no allowed_origins configured")
	}
}

func TestValidateNextGen_GraphQLRequiresUpstreams(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GraphQL: GraphQLConfig{
				Enabled: true,
				// No upstreams
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "at least one upstream") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about missing upstreams when graphql is enabled")
	}
}

func TestValidateNextGen_GraphQLUpstreamRequiresURL(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GraphQL: GraphQLConfig{
				Enabled: true,
				Upstreams: []GraphQLUpstreamConfig{
					{Name: "users", URL: ""},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "empty URL") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about empty upstream URL")
	}
}

func TestValidateNextGen_GitOpsRequiresSourcePath(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GitOps: GitOpsConfigSchema{
				Enabled: true,
				Syncer: SyncerConfigSchema{
					SourcePath: "", // empty
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "source_path is required") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about missing source_path when gitops is enabled")
	}
}

func TestValidateNextGen_GitOpsDriftThreshold(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			GitOps: GitOpsConfigSchema{
				Enabled: true,
				Syncer: SyncerConfigSchema{
					SourcePath: "/config",
				},
				DriftDetection: DriftDetectionConfig{
					Enabled:        true,
					AlertThreshold: 1.5, // out of range
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "alert_threshold must be between") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about alert_threshold out of range")
	}
}

func TestValidateNextGen_ProtocolInvalidDefault(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			Protocol: ProtocolConfig{
				Enabled:         true,
				DefaultProtocol: "invalid-proto",
				MaxPeekBytes:    1024,
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "invalid default_protocol") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about invalid default_protocol")
	}
}

func TestValidateNextGen_ProtocolValidDefaults(t *testing.T) {
	for _, proto := range []string{"http/1.1", "http/2", "grpc", "tcp"} {
		cfg := &Config{
			NextGen: NextGenConfig{
				Protocol: ProtocolConfig{
					Enabled:         true,
					DefaultProtocol: proto,
					MaxPeekBytes:    1024,
				},
			},
		}
		result := Validate(cfg)
		for _, e := range result.Errors {
			if strings.Contains(e, "default_protocol") {
				t.Errorf("unexpected error for valid protocol %q: %s", proto, e)
			}
		}
	}
}

func TestValidateNextGen_EdgeGeoRoutingWarning(t *testing.T) {
	cfg := &Config{
		NextGen: NextGenConfig{
			Edge: EdgeConfig{
				Enabled: true,
				GeoRouting: GeoRoutingConfig{
					Enabled:  true,
					Provider: "maxmind",
					// DatabasePath intentionally empty
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "database_path is empty") {
			found = true
		}
	}
	if !found {
		t.Error("expected warning about missing geo database_path")
	}
}

func TestValidateNextGen_AllDisabledNoErrors(t *testing.T) {
	cfg := &Config{
		NextGen: *DefaultNextGenConfig(),
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "nextgen") {
			t.Errorf("unexpected nextgen error with all disabled: %s", e)
		}
	}
}

func TestValidateRouteClusterRefs(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			Listeners: []ListenerConfig{
				{
					Name: "http",
					Port: 8080,
					FilterChains: []FilterChainConfig{
						{
							Filters: []FilterConfig{
								{
									Name: "http_connection_manager",
									Config: map[string]interface{}{
										"route_config": map[string]interface{}{
											"virtual_hosts": []interface{}{
												map[string]interface{}{
													"name":    "default",
													"domains": []interface{}{"*"},
													"routes": []interface{}{
														map[string]interface{}{
															"match": map[string]interface{}{"prefix": "/"},
															"route": map[string]interface{}{
																"cluster": "nonexistent",
															},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "unknown cluster") && strings.Contains(e, "nonexistent") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about unknown cluster reference")
	}
}

func TestValidateRouteClusterRefs_ValidCluster(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			Listeners: []ListenerConfig{
				{
					Name: "http",
					Port: 8080,
					FilterChains: []FilterChainConfig{
						{
							Filters: []FilterConfig{
								{
									Name: "http_connection_manager",
									Config: map[string]interface{}{
										"route_config": map[string]interface{}{
											"virtual_hosts": []interface{}{
												map[string]interface{}{
													"name":    "default",
													"domains": []interface{}{"*"},
													"routes": []interface{}{
														map[string]interface{}{
															"match": map[string]interface{}{"prefix": "/"},
															"route": map[string]interface{}{
																"cluster": "backend",
															},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "unknown cluster") {
			t.Errorf("unexpected error for valid cluster reference: %s", e)
		}
	}
}

func TestValidateRouteClusterRefs_WeightedClusters(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "v1", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			Listeners: []ListenerConfig{
				{
					Name: "http",
					Port: 8080,
					FilterChains: []FilterChainConfig{
						{
							Filters: []FilterConfig{
								{
									Name: "http_connection_manager",
									Config: map[string]interface{}{
										"route_config": map[string]interface{}{
											"virtual_hosts": []interface{}{
												map[string]interface{}{
													"name":    "default",
													"domains": []interface{}{"*"},
													"routes": []interface{}{
														map[string]interface{}{
															"match": map[string]interface{}{"prefix": "/"},
															"route": map[string]interface{}{
																"weighted_clusters": []interface{}{
																	map[string]interface{}{"name": "v1", "weight": 80},
																	map[string]interface{}{"name": "v2-missing", "weight": 20},
																},
															},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "v2-missing") {
			found = true
		}
	}
	if !found {
		t.Error("expected error about unknown weighted cluster v2-missing")
	}
}

func TestToSafeDump_MasksKeyFile(t *testing.T) {
	cfg := &Config{
		Node:  NodeConfig{ID: "node-1", Cluster: "test"},
		Admin: AdminConfig{Address: ":15000"},
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{
					Name:    "https",
					Address: "0.0.0.0",
					Port:    443,
					FilterChains: []FilterChainConfig{
						{
							Name: "tls",
							TLS: &TLSConfig{
								CertFile:          "/certs/server.crt",
								KeyFile:           "/certs/server.key",
								CAFile:            "/certs/ca.crt",
								RequireClientCert: true,
								MinVersion:        "1.2",
							},
						},
					},
				},
			},
			Clusters: []ClusterConfig{
				{Name: "backend"},
			},
		},
	}

	dump := cfg.ToSafeDump()

	if dump.Node.ID != "node-1" {
		t.Errorf("expected node ID node-1, got %s", dump.Node.ID)
	}

	if len(dump.StaticResources.Listeners) != 1 {
		t.Fatalf("expected 1 listener, got %d", len(dump.StaticResources.Listeners))
	}

	listener := dump.StaticResources.Listeners[0]
	if listener.Port != 443 {
		t.Errorf("expected port 443, got %d", listener.Port)
	}

	if len(listener.FilterChains) != 1 {
		t.Fatalf("expected 1 filter chain, got %d", len(listener.FilterChains))
	}

	tls := listener.FilterChains[0].TLS
	if tls == nil {
		t.Fatal("expected TLS config in dump")
	}

	// Key file should be masked
	if tls.KeyFile != "***" {
		t.Errorf("expected KeyFile to be masked, got %s", tls.KeyFile)
	}

	// Cert file path should be kept (not a secret)
	if tls.CertFile != "/certs/server.crt" {
		t.Errorf("expected CertFile to be preserved, got %s", tls.CertFile)
	}

	// CA file should be preserved
	if tls.CAFile != "/certs/ca.crt" {
		t.Errorf("expected CAFile to be preserved, got %s", tls.CAFile)
	}
}

func TestToSafeDump_MasksSecretReferences(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{
					Name: "https",
					Port: 443,
					FilterChains: []FilterChainConfig{
						{
							TLS: &TLSConfig{
								CertFile: "${SECRET:CERT_PATH}",
								KeyFile:  "${SECRET:KEY_PATH}",
							},
						},
					},
				},
			},
		},
	}

	dump := cfg.ToSafeDump()
	tls := dump.StaticResources.Listeners[0].FilterChains[0].TLS

	if tls.CertFile != "${SECRET:***}" {
		t.Errorf("expected cert secret reference to be masked, got %s", tls.CertFile)
	}
	if tls.KeyFile != "***" {
		t.Errorf("expected key file to be masked, got %s", tls.KeyFile)
	}
}

func TestToSafeDump_NoTLS(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{
					Name: "http",
					Port: 8080,
					FilterChains: []FilterChainConfig{
						{Name: "plain"},
					},
				},
			},
		},
	}

	dump := cfg.ToSafeDump()
	if dump.StaticResources.Listeners[0].FilterChains[0].TLS != nil {
		t.Error("expected nil TLS for plain listener")
	}
}

func TestValidate_CORSMaxAgeNegative(t *testing.T) {
	cfg := &Config{
		Admin: AdminConfig{
			Address: ":15000",
			CORS: AdminCORSConfig{
				Enabled: true,
				MaxAge:  -1,
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "max_age") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected error about negative CORS max_age")
	}
}

func TestValidate_CORSMaxAgeZeroValid(t *testing.T) {
	cfg := &Config{
		Admin: AdminConfig{
			Address: ":15000",
			CORS: AdminCORSConfig{
				Enabled: true,
				MaxAge:  0,
			},
		},
	}
	result := Validate(cfg)
	for _, e := range result.Errors {
		if strings.Contains(e, "max_age") {
			t.Errorf("unexpected error for zero CORS max_age: %s", e)
		}
	}
}

func TestValidate_RouteNoMatchCriteriaWarning(t *testing.T) {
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
							Name: "catch-all",
							Route: RouteActionConfig{
								Cluster: "backend",
							},
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "no match criteria") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected warning about route with no match criteria")
	}
}

func TestValidate_RouteWithMatchCriteriaNoWarning(t *testing.T) {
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
							Name: "api-route",
							Match: RouteMatchConfig{
								PathPrefix: "/api",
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
	result := Validate(cfg)
	for _, w := range result.Warnings {
		if strings.Contains(w, "no match criteria") {
			t.Errorf("unexpected warning for route with match criteria: %s", w)
		}
	}
}

func TestValidate_NamedFilterChainDuplicate(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			FilterChains: []NamedFilterChainConfig{
				{Name: "auth", Filters: []FilterConfig{{Name: "jwt", Type: "auth"}}},
				{Name: "auth", Filters: []FilterConfig{{Name: "apikey", Type: "auth"}}},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "duplicate filter chain name") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected error about duplicate filter chain name")
	}
}

func TestValidate_NamedFilterChainMissingName(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			FilterChains: []NamedFilterChainConfig{
				{Filters: []FilterConfig{{Name: "jwt", Type: "auth"}}},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, e := range result.Errors {
		if strings.Contains(e, "name is required") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected error about missing filter chain name")
	}
}

func TestValidate_NamedFilterChainEmptyWarning(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			FilterChains: []NamedFilterChainConfig{
				{Name: "empty-chain"},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "has no filters") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected warning about empty filter chain")
	}
}

func TestValidate_RouteReferencesUndefinedFilterChain(t *testing.T) {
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
							Name: "premium-route",
							Match: RouteMatchConfig{
								PathPrefix: "/premium",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
							FilterChain: "nonexistent-chain",
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	found := false
	for _, w := range result.Warnings {
		if strings.Contains(w, "undefined filter chain") {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected warning about undefined filter chain reference")
	}
}

func TestValidate_RouteReferencesDefinedFilterChain(t *testing.T) {
	cfg := &Config{
		StaticResources: StaticResources{
			Clusters: []ClusterConfig{
				{Name: "backend", LBPolicy: "ROUND_ROBIN", LoadAssignment: &LoadAssignmentConfig{
					Endpoints: []EndpointConfig{{Address: "127.0.0.1", Port: 8080}},
				}},
			},
			FilterChains: []NamedFilterChainConfig{
				{Name: "premium", Filters: []FilterConfig{{Name: "rate", Type: "rate_limit"}}},
			},
			VirtualHosts: []VirtualHostConfig{
				{
					Name:    "test",
					Domains: []string{"*"},
					Routes: []RouteConfig{
						{
							Name: "premium-route",
							Match: RouteMatchConfig{
								PathPrefix: "/premium",
							},
							Route: RouteActionConfig{
								Cluster: "backend",
							},
							FilterChain: "premium",
						},
					},
				},
			},
		},
	}
	result := Validate(cfg)
	for _, w := range result.Warnings {
		if strings.Contains(w, "undefined filter chain") {
			t.Errorf("unexpected warning for defined filter chain: %s", w)
		}
	}
}
