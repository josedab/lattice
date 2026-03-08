package nextgen

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/lattice-proxy/lattice/internal/admin"
	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/internal/edge"
	"github.com/lattice-proxy/lattice/internal/gitops"
	"github.com/lattice-proxy/lattice/internal/graphql"
	"github.com/lattice-proxy/lattice/internal/grpcweb"
	"github.com/lattice-proxy/lattice/internal/protocol"
)

// Logger interface for compatibility with observability.Logger.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
	Debug(msg string, fields ...map[string]any)
}

// ProxyServer defines the interface for wiring next-gen components into the proxy.
// This avoids circular imports between nextgen and proxy packages.
type ProxyServer interface {
	SetEdgeCacheMiddleware(middleware func(http.Handler) http.Handler)
	SetGraphQLHandler(handler http.Handler, pathPrefix string)
	SetGRPCWebHandler(handler http.Handler)
}

// Components holds references to next-gen feature components.
type Components struct {
	EdgeCache        *edge.Cache
	GeoRouter        *edge.GeoRouter
	FunctionRuntime  *edge.FunctionRuntime
	GRPCWebGateway   *grpcweb.Gateway
	ProtocolDetector *protocol.Detector
	GitOpsController *gitops.GitOpsController
	GraphQLGateway   *graphql.Gateway
	logger           Logger
}

// Stop gracefully shuts down all next-gen components.
func (c *Components) Stop() {
	if c == nil {
		return
	}
	if c.GitOpsController != nil {
		if err := c.GitOpsController.Stop(); err != nil && c.logger != nil {
			c.logger.Error("error stopping GitOps controller", map[string]any{"error": err.Error()})
		}
	}
}

// HealthStatus represents the health status of next-gen components.
type HealthStatus struct {
	Healthy    bool                        `json:"healthy"`
	Components map[string]*ComponentHealth `json:"components"`
}

// ComponentHealth represents health status of a single component.
type ComponentHealth struct {
	Healthy bool   `json:"healthy"`
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
}

// InitComponents initializes next-generation components based on configuration.
func InitComponents(ctx context.Context, cfg *config.Config, logger Logger) *Components {
	components := &Components{logger: logger}

	// Initialize Edge Cache
	if cfg.NextGen.Edge.Cache.Enabled {
		logger.Info("initializing edge cache", nil)
		store := edge.NewMemoryCacheStore(cfg.NextGen.Edge.Cache.MaxSize, cfg.NextGen.Edge.Cache.MaxEntries)
		components.EdgeCache = edge.NewCache(&edge.CacheConfig{
			DefaultTTL:           cfg.NextGen.Edge.Cache.DefaultTTL,
			StaleWhileRevalidate: cfg.NextGen.Edge.Cache.StaleWhileRevalidate,
			StaleIfError:         cfg.NextGen.Edge.Cache.StaleIfError,
		}, store)
	}

	// Initialize Geo Router
	if cfg.NextGen.Edge.GeoRouting.Enabled {
		logger.Info("initializing geo router", nil)
		components.GeoRouter = edge.NewGeoRouter(&edge.GeoRouterConfig{
			DefaultRegion: cfg.NextGen.Edge.GeoRouting.DefaultRegion,
		})

		for _, regionCfg := range cfg.NextGen.Edge.GeoRouting.Regions {
			components.GeoRouter.AddRegion(&edge.Region{
				ID:       regionCfg.Name,
				Name:     regionCfg.Name,
				Priority: regionCfg.Priority,
				Enabled:  true,
			})
		}
	}

	// Initialize Function Runtime
	if cfg.NextGen.Edge.Functions.Enabled {
		logger.Info("initializing edge functions runtime", nil)
		components.FunctionRuntime = edge.NewFunctionRuntime(&edge.RuntimeConfig{
			MaxConcurrency:    cfg.NextGen.Edge.Functions.MaxConcurrency,
			DefaultTimeout:    cfg.NextGen.Edge.Functions.DefaultTimeout,
			MaxMemoryMB:       cfg.NextGen.Edge.Functions.MaxMemoryMB,
			ColdStartPoolSize: cfg.NextGen.Edge.Functions.ColdStartPoolSize,
		})
	}

	// Initialize gRPC-Web Gateway
	if cfg.NextGen.GRPCWeb.Enabled {
		logger.Info("initializing grpc-web gateway", map[string]any{"backend": cfg.NextGen.GRPCWeb.BackendAddr})
		components.GRPCWebGateway = grpcweb.NewGateway(&grpcweb.GatewayConfig{
			BackendAddr:       cfg.NextGen.GRPCWeb.BackendAddr,
			AllowedOrigins:    cfg.NextGen.GRPCWeb.AllowedOrigins,
			AllowAllOrigins:   cfg.NextGen.GRPCWeb.AllowAllOrigins,
			MaxMessageSize:    cfg.NextGen.GRPCWeb.MaxMessageSize,
			RequestTimeout:    cfg.NextGen.GRPCWeb.RequestTimeout,
			EnableWebsocket:   cfg.NextGen.GRPCWeb.EnableWebsocket,
			EnableStreaming:   cfg.NextGen.GRPCWeb.EnableStreaming,
			EnableCompression: cfg.NextGen.GRPCWeb.EnableCompression,
		})
	}

	// Initialize Protocol Detector
	if cfg.NextGen.Protocol.Enabled {
		logger.Info("initializing protocol detector", nil)
		components.ProtocolDetector = protocol.NewDetector(&protocol.DetectorConfig{
			ReadTimeout:        cfg.NextGen.Protocol.ReadTimeout,
			MaxPeekBytes:       cfg.NextGen.Protocol.MaxPeekBytes,
			EnableTLSDetection: cfg.NextGen.Protocol.EnableTLSDetection,
			EnableH2CDetection: cfg.NextGen.Protocol.EnableH2CDetection,
			DefaultProtocol:    protocol.Protocol(cfg.NextGen.Protocol.DefaultProtocol),
		})
	}

	// Initialize GitOps Controller
	if cfg.NextGen.GitOps.Enabled {
		logger.Info("initializing gitops controller", nil)
		controller, err := gitops.NewGitOpsController(&gitops.GitOpsConfig{
			SyncerConfig: &gitops.SyncerConfig{
				SourcePath:        cfg.NextGen.GitOps.Syncer.SourcePath,
				TargetConfig:      cfg.NextGen.GitOps.Syncer.TargetConfig,
				SyncInterval:      cfg.NextGen.GitOps.Syncer.SyncInterval,
				ValidationEnabled: cfg.NextGen.GitOps.Syncer.ValidationEnabled,
				DryRun:            cfg.NextGen.GitOps.Syncer.DryRun,
				MaxRetries:        cfg.NextGen.GitOps.Syncer.MaxRetries,
				RetryBackoff:      cfg.NextGen.GitOps.Syncer.RetryBackoff,
				MergeStrategy:     gitops.MergeStrategy(cfg.NextGen.GitOps.Syncer.MergeStrategy),
			},
			DriftConfig: &gitops.DriftDetectorConfig{
				CheckInterval:  cfg.NextGen.GitOps.DriftDetection.CheckInterval,
				AlertThreshold: cfg.NextGen.GitOps.DriftDetection.AlertThreshold,
				IgnorePaths:    cfg.NextGen.GitOps.DriftDetection.IgnorePaths,
				SensitivePaths: cfg.NextGen.GitOps.DriftDetection.SensitivePaths,
				AutoRemediate:  cfg.NextGen.GitOps.DriftDetection.AutoRemediate,
			},
			WebhookPort:             cfg.NextGen.GitOps.Webhooks.Port,
			HealthCheckInterval:     10 * time.Second,
			EnableFluxIntegration:   cfg.NextGen.GitOps.Integration.EnableFlux,
			EnableArgoCDIntegration: cfg.NextGen.GitOps.Integration.EnableArgoCD,
			StatusReportingEnabled:  cfg.NextGen.GitOps.Integration.StatusReporting,
			SyncWaveEnabled:         cfg.NextGen.GitOps.Integration.SyncWaves,
		})
		if err != nil {
			logger.Error("failed to create gitops controller", map[string]any{"error": err.Error()})
		} else {
			components.GitOpsController = controller
			go func() {
				if err := controller.Start(ctx); err != nil {
					logger.Error("gitops controller error", map[string]any{"error": err.Error()})
				}
			}()
		}
	}

	// Initialize GraphQL Gateway
	if cfg.NextGen.GraphQL.Enabled {
		logger.Info("initializing graphql gateway", nil)
		upstreams := make([]graphql.UpstreamConfig, len(cfg.NextGen.GraphQL.Upstreams))
		for i, u := range cfg.NextGen.GraphQL.Upstreams {
			upstreams[i] = graphql.UpstreamConfig{
				Name:    u.Name,
				URL:     u.URL,
				Timeout: u.Timeout,
				Headers: u.Headers,
			}
		}

		gw, err := graphql.NewGateway(&graphql.GatewayConfig{
			Upstreams:              upstreams,
			MaxQueryDepth:          cfg.NextGen.GraphQL.MaxQueryDepth,
			MaxQueryComplexity:     cfg.NextGen.GraphQL.MaxQueryComplexity,
			EnableIntrospection:    cfg.NextGen.GraphQL.EnableIntrospection,
			EnableCaching:          cfg.NextGen.GraphQL.EnableCaching,
			CacheTTL:               cfg.NextGen.GraphQL.CacheTTL,
			EnableBatching:         cfg.NextGen.GraphQL.EnableBatching,
			BatchWindow:            cfg.NextGen.GraphQL.BatchWait,
			MaxBatchSize:           cfg.NextGen.GraphQL.BatchMaxSize,
			EnablePersistedQueries: cfg.NextGen.GraphQL.PersistedQueries,
		})
		if err != nil {
			logger.Error("failed to create graphql gateway", map[string]any{"error": err.Error()})
		} else {
			components.GraphQLGateway = gw
		}
	}

	return components
}

// WireProxyComponents connects next-gen components to the proxy request flow.
func WireProxyComponents(server ProxyServer, components *Components, cfg *config.Config) {
	if components == nil {
		return
	}

	// Wire edge cache as middleware around the proxy handler
	if components.EdgeCache != nil {
		server.SetEdgeCacheMiddleware(components.EdgeCache.Middleware)
	}

	// Wire GraphQL gateway to handle requests at the configured path prefix
	if components.GraphQLGateway != nil {
		pathPrefix := cfg.NextGen.GraphQL.PathPrefix
		if pathPrefix == "" {
			pathPrefix = "/graphql"
		}
		server.SetGraphQLHandler(components.GraphQLGateway, pathPrefix)
	}

	// Wire gRPC-Web gateway to handle gRPC-Web requests
	if components.GRPCWebGateway != nil {
		server.SetGRPCWebHandler(components.GRPCWebGateway)
	}
}

// RegisterAdminEndpoints registers admin API endpoints for next-gen components.
func RegisterAdminEndpoints(adminServer *admin.Server, components *Components) {
	if components == nil {
		return
	}

	// Register component health checks for the main /health?verbose=true endpoint
	RegisterHealthChecks(adminServer, components)

	adminServer.HandleFunc("/v1/nextgen/health", func(w http.ResponseWriter, r *http.Request) {
		health := GetHealth(components)
		if !health.Healthy {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		writeJSON(w, health)
	})

	if components.EdgeCache != nil {
		adminServer.HandleFunc("/v1/nextgen/edge/cache/stats", func(w http.ResponseWriter, r *http.Request) {
			stats := components.EdgeCache.GetStats()
			writeJSON(w, stats)
		})
		adminServer.HandleFunc("/v1/nextgen/edge/cache/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkEdgeCacheHealth(components.EdgeCache)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.GeoRouter != nil {
		adminServer.HandleFunc("/v1/nextgen/edge/geo/regions", func(w http.ResponseWriter, r *http.Request) {
			regions := components.GeoRouter.ListRegions()
			writeJSON(w, regions)
		})
		adminServer.HandleFunc("/v1/nextgen/edge/geo/stats", func(w http.ResponseWriter, r *http.Request) {
			stats := components.GeoRouter.GetStats()
			writeJSON(w, stats)
		})
		adminServer.HandleFunc("/v1/nextgen/edge/geo/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkGeoRouterHealth(components.GeoRouter)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.FunctionRuntime != nil {
		adminServer.HandleFunc("/v1/nextgen/edge/functions", func(w http.ResponseWriter, r *http.Request) {
			functions := components.FunctionRuntime.List()
			writeJSON(w, functions)
		})
		adminServer.HandleFunc("/v1/nextgen/edge/functions/stats", func(w http.ResponseWriter, r *http.Request) {
			functions := components.FunctionRuntime.List()
			allStats := make(map[string]*edge.FunctionStats)
			for _, fn := range functions {
				allStats[fn.ID] = components.FunctionRuntime.Stats(fn.ID)
			}
			writeJSON(w, allStats)
		})
		adminServer.HandleFunc("/v1/nextgen/edge/functions/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkFunctionRuntimeHealth(components.FunctionRuntime)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.GRPCWebGateway != nil {
		adminServer.HandleFunc("/v1/nextgen/grpcweb/stats", func(w http.ResponseWriter, r *http.Request) {
			stats := components.GRPCWebGateway.GetStats()
			writeJSON(w, stats)
		})
		adminServer.HandleFunc("/v1/nextgen/grpcweb/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkGRPCWebHealth(components.GRPCWebGateway)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.ProtocolDetector != nil {
		adminServer.HandleFunc("/v1/nextgen/protocol/stats", func(w http.ResponseWriter, r *http.Request) {
			stats := components.ProtocolDetector.GetStats()
			writeJSON(w, stats)
		})
		adminServer.HandleFunc("/v1/nextgen/protocol/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkProtocolDetectorHealth(components.ProtocolDetector)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.GitOpsController != nil {
		adminServer.HandleFunc("/v1/nextgen/gitops/status", func(w http.ResponseWriter, r *http.Request) {
			status := components.GitOpsController.GetStatus()
			writeJSON(w, status)
		})
		adminServer.HandleFunc("/v1/nextgen/gitops/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkGitOpsHealth(components.GitOpsController)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}

	if components.GraphQLGateway != nil {
		adminServer.HandleFunc("/v1/nextgen/graphql/stats", func(w http.ResponseWriter, r *http.Request) {
			stats := components.GraphQLGateway.GetStats()
			writeJSON(w, stats)
		})
		adminServer.HandleFunc("/v1/nextgen/graphql/health", func(w http.ResponseWriter, r *http.Request) {
			health := checkGraphQLHealth(components.GraphQLGateway)
			if !health.Healthy {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			writeJSON(w, health)
		})
	}
}

func writeJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
	}
}

// GetHealth returns aggregated health status of all next-gen components.
func GetHealth(components *Components) *HealthStatus {
	health := &HealthStatus{
		Healthy:    true,
		Components: make(map[string]*ComponentHealth),
	}

	if components.EdgeCache != nil {
		ch := checkEdgeCacheHealth(components.EdgeCache)
		health.Components["edge_cache"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.GeoRouter != nil {
		ch := checkGeoRouterHealth(components.GeoRouter)
		health.Components["geo_router"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.FunctionRuntime != nil {
		ch := checkFunctionRuntimeHealth(components.FunctionRuntime)
		health.Components["function_runtime"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.GRPCWebGateway != nil {
		ch := checkGRPCWebHealth(components.GRPCWebGateway)
		health.Components["grpcweb_gateway"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.ProtocolDetector != nil {
		ch := checkProtocolDetectorHealth(components.ProtocolDetector)
		health.Components["protocol_detector"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.GitOpsController != nil {
		ch := checkGitOpsHealth(components.GitOpsController)
		health.Components["gitops_controller"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	if components.GraphQLGateway != nil {
		ch := checkGraphQLHealth(components.GraphQLGateway)
		health.Components["graphql_gateway"] = ch
		if !ch.Healthy {
			health.Healthy = false
		}
	}

	return health
}

func checkEdgeCacheHealth(cache *edge.Cache) *ComponentHealth {
	if cache == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "cache not initialized"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

func checkGeoRouterHealth(router *edge.GeoRouter) *ComponentHealth {
	if router == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "router not initialized"}
	}
	regions := router.ListRegions()
	if len(regions) == 0 {
		return &ComponentHealth{Healthy: true, Status: "healthy", Message: "no regions configured"}
	}
	hasEnabled := false
	for _, r := range regions {
		if r.Enabled {
			hasEnabled = true
			break
		}
	}
	if !hasEnabled {
		return &ComponentHealth{Healthy: false, Status: "degraded", Message: "no enabled regions"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

func checkFunctionRuntimeHealth(runtime *edge.FunctionRuntime) *ComponentHealth {
	if runtime == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "runtime not initialized"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

func checkGRPCWebHealth(gateway *grpcweb.Gateway) *ComponentHealth {
	if gateway == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "gateway not initialized"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

func checkProtocolDetectorHealth(detector *protocol.Detector) *ComponentHealth {
	if detector == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "detector not initialized"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

func checkGitOpsHealth(controller *gitops.GitOpsController) *ComponentHealth {
	if controller == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "controller not initialized"}
	}
	status := controller.GetStatus()
	syncStatus := string(status.SyncStatus)

	if status.SyncStatus == gitops.SyncStatusSynced {
		return &ComponentHealth{Healthy: true, Status: "healthy"}
	}
	if status.SyncStatus == gitops.SyncStatusFailed {
		return &ComponentHealth{Healthy: false, Status: "error", Message: "sync failed"}
	}

	if status.Health != nil {
		if status.Health.Live && status.Health.Ready {
			return &ComponentHealth{Healthy: true, Status: syncStatus}
		}
		if !status.Health.Live {
			return &ComponentHealth{Healthy: false, Status: "not_live", Message: "controller not live"}
		}
	}

	return &ComponentHealth{Healthy: true, Status: syncStatus}
}

func checkGraphQLHealth(gateway *graphql.Gateway) *ComponentHealth {
	if gateway == nil {
		return &ComponentHealth{Healthy: false, Status: "not_initialized", Message: "gateway not initialized"}
	}
	return &ComponentHealth{Healthy: true, Status: "healthy"}
}

// RegisterHealthChecks registers each enabled next-gen component as a named health
// check on the admin server, making them visible via /health?verbose=true.
func RegisterHealthChecks(adminServer *admin.Server, components *Components) {
	if components == nil {
		return
	}

	if components.EdgeCache != nil {
		adminServer.AddHealthCheck("nextgen.edge_cache", func() error {
			ch := checkEdgeCacheHealth(components.EdgeCache)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.GeoRouter != nil {
		adminServer.AddHealthCheck("nextgen.geo_router", func() error {
			ch := checkGeoRouterHealth(components.GeoRouter)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.FunctionRuntime != nil {
		adminServer.AddHealthCheck("nextgen.function_runtime", func() error {
			ch := checkFunctionRuntimeHealth(components.FunctionRuntime)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.GRPCWebGateway != nil {
		adminServer.AddHealthCheck("nextgen.grpcweb", func() error {
			ch := checkGRPCWebHealth(components.GRPCWebGateway)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.ProtocolDetector != nil {
		adminServer.AddHealthCheck("nextgen.protocol_detector", func() error {
			ch := checkProtocolDetectorHealth(components.ProtocolDetector)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.GitOpsController != nil {
		adminServer.AddHealthCheck("nextgen.gitops", func() error {
			ch := checkGitOpsHealth(components.GitOpsController)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}

	if components.GraphQLGateway != nil {
		adminServer.AddHealthCheck("nextgen.graphql", func() error {
			ch := checkGraphQLHealth(components.GraphQLGateway)
			if !ch.Healthy {
				return fmt.Errorf("%s: %s", ch.Status, ch.Message)
			}
			return nil
		})
	}
}
