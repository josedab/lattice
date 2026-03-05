package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/internal/filter"
	"github.com/lattice-proxy/lattice/internal/health"
	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/lattice-proxy/lattice/internal/router"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// Server is the main proxy server coordinator.
type Server struct {
	config          *config.Config
	listenerManager *ListenerManager
	clusterManager  *cluster.Manager
	router          *router.RouteTable
	filterManager   *filter.Manager
	healthChecker   *health.Checker
	metrics         *observability.Metrics
	tracer          *observability.Tracer
	logger          *observability.Logger
	httpClients     *cluster.HTTPClientPool
	circuitBreakers *cluster.CircuitBreakerManager

	// Components
	handler    *RequestHandler
	forwarder  *Forwarder
	dispatcher *Dispatcher

	// Next-gen component handlers (set via SetNextGenComponents)
	edgeCacheHandler  http.Handler // edge cache middleware wrapping proxy
	graphqlHandler    http.Handler // GraphQL gateway handler
	grpcWebHandler    http.Handler // gRPC-Web gateway handler
	graphqlPathPrefix string       // path prefix for GraphQL requests

	mu              sync.RWMutex
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	activeConns     int64 // atomic: number of active connections
	shutdownTimeout time.Duration
	draining        int32         // atomic: 1 if draining connections
	maxConcurrent   chan struct{} // semaphore for backpressure (nil = unlimited)
}

// NewServer creates a new proxy server.
func NewServer(cfg *config.Config) (*Server, error) {
	logger := observability.NewLogger(observability.LevelInfo)
	metrics := observability.NewMetrics("lattice")

	// Use configured shutdown timeout or default to 30 seconds
	shutdownTimeout := cfg.Server.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 30 * time.Second
	}

	s := &Server{
		config:          cfg,
		clusterManager:  cluster.NewManager(),
		router:          router.NewRouteTable(),
		filterManager:   filter.NewManager(),
		metrics:         metrics,
		logger:          logger,
		httpClients:     cluster.NewHTTPClientPool(),
		shutdownTimeout: shutdownTimeout,
	}

	// Initialize tracer if tracing is configured
	if cfg.Tracing.Endpoint != "" {
		tracer, err := observability.NewTracer(&observability.TracerConfig{
			ServiceName:    cfg.Tracing.ServiceName,
			ServiceVersion: "0.1.0",
			Endpoint:       cfg.Tracing.Endpoint,
			SampleRate:     cfg.Tracing.SampleRate,
		})
		if err != nil {
			logger.Error("failed to initialize tracer, continuing without tracing", map[string]any{
				"error": err.Error(),
			})
		} else {
			s.tracer = tracer
			logger.Info("tracing initialized", map[string]any{
				"endpoint":    cfg.Tracing.Endpoint,
				"sample_rate": cfg.Tracing.SampleRate,
			})
		}
	}

	// Initialize backpressure semaphore if configured
	if cfg.Server.MaxConcurrentRequests > 0 {
		s.maxConcurrent = make(chan struct{}, cfg.Server.MaxConcurrentRequests)
	}

	// Create components
	s.circuitBreakers = cluster.NewCircuitBreakerManager(nil)
	s.forwarder = NewForwarder(s.httpClients, s.circuitBreakers, s.logger, s.tracer)
	s.forwarder.maxResponseBodySize = cfg.Server.MaxResponseBodySize
	if cfg.Server.ViaPseudonym != "" {
		s.forwarder.SetViaPseudonym(cfg.Server.ViaPseudonym)
	}
	s.handler = NewRequestHandler(s)
	s.dispatcher = NewDispatcher(s.handler)

	// Create listener manager
	s.listenerManager = NewListenerManager(s)

	// Create health checker
	s.healthChecker = health.NewChecker(nil, s.clusterManager)

	return s, nil
}

// Start starts the proxy server.
func (s *Server) Start(ctx context.Context) error {
	s.ctx, s.cancel = context.WithCancel(ctx)

	s.logger.Info("starting Lattice proxy server")

	// Load static configuration
	if err := s.loadStaticConfig(); err != nil {
		return fmt.Errorf("loading static config: %w", err)
	}

	// Start health checker
	s.healthChecker.Start(s.ctx)

	// Start listeners
	if err := s.listenerManager.Start(s.ctx); err != nil {
		return fmt.Errorf("starting listeners: %w", err)
	}

	s.logger.Info("Lattice proxy server started")
	return nil
}

// Stop stops the proxy server gracefully with connection draining.
func (s *Server) Stop() error {
	s.logger.Info("stopping Lattice proxy server")

	// Mark as draining - new connections will be rejected
	atomic.StoreInt32(&s.draining, 1)

	if s.cancel != nil {
		s.cancel()
	}

	// Stop accepting new connections on listeners
	if err := s.listenerManager.Stop(); err != nil {
		s.logger.Error("error stopping listeners", map[string]any{"error": err.Error()})
	}

	// Wait for active connections to drain with timeout
	drainDone := make(chan struct{})
	go func() {
		deadline := time.Now().Add(s.shutdownTimeout)
		for time.Now().Before(deadline) {
			active := atomic.LoadInt64(&s.activeConns)
			if active == 0 {
				break
			}
			s.logger.Info("waiting for connections to drain", map[string]any{
				"active_connections": active,
				"remaining_seconds":  time.Until(deadline).Seconds(),
			})
			time.Sleep(500 * time.Millisecond)
		}
		close(drainDone)
	}()

	select {
	case <-drainDone:
		s.logger.Info("all connections drained successfully")
	case <-time.After(s.shutdownTimeout):
		active := atomic.LoadInt64(&s.activeConns)
		s.logger.Warn("shutdown timeout reached, forcing close", map[string]any{
			"remaining_connections": active,
		})
	}

	// Stop health checker
	s.healthChecker.Stop()

	// Close cluster manager
	if err := s.clusterManager.Close(); err != nil {
		s.logger.Error("error closing cluster manager", map[string]any{"error": err.Error()})
	}

	// Close HTTP client pool to release idle connections
	if s.httpClients != nil {
		s.httpClients.Close()
	}

	// Shutdown tracer with bounded timeout to prevent hanging
	if s.tracer != nil {
		tracerCtx, tracerCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer tracerCancel()
		if err := s.tracer.Shutdown(tracerCtx); err != nil {
			s.logger.Error("error shutting down tracer", map[string]any{"error": err.Error()})
		}
	}

	s.wg.Wait()
	s.logger.Info("Lattice proxy server stopped")
	return nil
}

// IsDraining returns true if the server is draining connections.
func (s *Server) IsDraining() bool {
	return atomic.LoadInt32(&s.draining) == 1
}

// ActiveConnections returns the number of active connections.
func (s *Server) ActiveConnections() int64 {
	return atomic.LoadInt64(&s.activeConns)
}

// loadStaticConfig loads the static configuration.
func (s *Server) loadStaticConfig() error {
	// Load listeners
	for _, lc := range s.config.ToListenerConfigs() {
		if err := s.listenerManager.AddListener(lc); err != nil {
			return fmt.Errorf("adding listener %s: %w", lc.Name, err)
		}
		s.logger.Info("added listener", map[string]any{
			"name": lc.Name,
			"port": lc.Port,
		})
	}

	// Load clusters
	for _, cc := range s.config.ToClusterConfigs() {
		if err := s.clusterManager.AddCluster(cc); err != nil {
			return fmt.Errorf("adding cluster %s: %w", cc.Name, err)
		}
		s.logger.Info("added cluster", map[string]any{
			"name":      cc.Name,
			"endpoints": len(cc.Endpoints),
		})
	}

	// Load routes from virtual hosts
	vhosts := s.config.ToRouteConfigs()
	if len(vhosts) > 0 {
		if err := s.router.Update(vhosts); err != nil {
			return fmt.Errorf("loading routes: %w", err)
		}
		s.logger.Info("loaded routes", map[string]any{
			"virtual_hosts": len(vhosts),
		})
	}

	// Load filter chains from listener configuration
	s.loadFilterChains()

	return nil
}

// loadFilterChains creates filter chains from listener filter configuration
// and named filter chain configuration.
func (s *Server) loadFilterChains() {
	// Load listener-defined filter chains
	for _, listener := range s.config.StaticResources.Listeners {
		for _, fc := range listener.FilterChains {
			if len(fc.Filters) == 0 {
				continue
			}
			filterConfigs := make([]filter.FilterConfig, 0, len(fc.Filters))
			for _, f := range fc.Filters {
				// Skip the "router" pseudo-filter — it's not a real filter
				if f.Type == "router" {
					continue
				}
				filterConfigs = append(filterConfigs, filter.FilterConfig{
					Type:   f.Type,
					Name:   f.Name,
					Config: f.Config,
				})
			}
			if len(filterConfigs) > 0 {
				chainName := "default"
				if fc.Name != "" {
					chainName = fc.Name
				}
				if _, err := s.filterManager.CreateChain(chainName, filterConfigs); err != nil {
					s.logger.Error("failed to create filter chain", map[string]any{
						"chain":    chainName,
						"listener": listener.Name,
						"error":    err.Error(),
					})
				} else {
					s.logger.Info("created filter chain", map[string]any{
						"chain":    chainName,
						"listener": listener.Name,
						"filters":  len(filterConfigs),
					})
				}
			}
		}
	}

	// Load named filter chains from static_resources.filter_chains
	for _, nfc := range s.config.StaticResources.FilterChains {
		if nfc.Name == "" || len(nfc.Filters) == 0 {
			continue
		}
		filterConfigs := make([]filter.FilterConfig, 0, len(nfc.Filters))
		for _, f := range nfc.Filters {
			if f.Type == "router" {
				continue
			}
			filterConfigs = append(filterConfigs, filter.FilterConfig{
				Type:   f.Type,
				Name:   f.Name,
				Config: f.Config,
			})
		}
		if len(filterConfigs) > 0 {
			if _, err := s.filterManager.CreateChain(nfc.Name, filterConfigs); err != nil {
				s.logger.Error("failed to create named filter chain", map[string]any{
					"chain": nfc.Name,
					"error": err.Error(),
				})
			} else {
				s.logger.Info("created named filter chain", map[string]any{
					"chain":   nfc.Name,
					"filters": len(filterConfigs),
				})
			}
		}
	}
}

// ReloadConfig reloads clusters from a new configuration.
// Listeners are not reloaded to avoid disrupting active connections.
func (s *Server) ReloadConfig(newCfg *config.Config) error {
	s.logger.Info("reloading configuration")
	start := time.Now()

	// Update clusters: add new, update existing
	newClusters := newCfg.ToClusterConfigs()
	existingNames := make(map[string]bool)

	for _, cc := range newClusters {
		existingNames[cc.Name] = true
		existing := s.clusterManager.GetCluster(cc.Name)
		if existing != nil {
			if err := s.clusterManager.UpdateCluster(cc); err != nil {
				s.logger.Error("failed to update cluster", map[string]any{
					"cluster": cc.Name,
					"error":   err.Error(),
				})
				continue
			}
			s.logger.Info("updated cluster", map[string]any{
				"name":      cc.Name,
				"endpoints": len(cc.Endpoints),
			})
		} else {
			if err := s.clusterManager.AddCluster(cc); err != nil {
				s.logger.Error("failed to add cluster", map[string]any{
					"cluster": cc.Name,
					"error":   err.Error(),
				})
				continue
			}
			s.logger.Info("added cluster", map[string]any{
				"name":      cc.Name,
				"endpoints": len(cc.Endpoints),
			})
		}
	}

	// Remove clusters that are no longer in config
	for _, name := range s.clusterManager.ListClusters() {
		if !existingNames[name] {
			if err := s.clusterManager.RemoveCluster(name); err != nil {
				s.logger.Error("failed to remove cluster", map[string]any{
					"cluster": name,
					"error":   err.Error(),
				})
			} else {
				s.logger.Info("removed cluster", map[string]any{"name": name})
			}
		}
	}

	// Update stored config reference
	s.mu.Lock()
	s.config = newCfg
	s.mu.Unlock()

	// Reload routes from new config
	vhosts := newCfg.ToRouteConfigs()
	if len(vhosts) > 0 {
		if err := s.router.Update(vhosts); err != nil {
			s.logger.Error("failed to reload routes", map[string]any{"error": err.Error()})
		} else {
			s.logger.Info("reloaded routes", map[string]any{"virtual_hosts": len(vhosts)})
		}
	}

	// Reload filter chains from new config
	s.loadFilterChains()

	s.metrics.RecordConfigReload(true, time.Since(start))
	s.logger.Info("configuration reloaded successfully")
	return nil
}

// This delegates to the dispatcher for protocol-specific handling.
func (s *Server) HandleConnection(ctx context.Context, conn net.Conn, protocol types.Protocol) error {
	return s.dispatcher.HandleConnection(ctx, conn, protocol)
}

// ServeHTTP implements http.Handler for direct HTTP server usage.
// If an edge cache middleware is configured, it wraps the handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if s.edgeCacheHandler != nil {
		s.edgeCacheHandler.ServeHTTP(w, req)
		return
	}
	s.handler.ServeHTTP(w, req)
}

// GetMetrics returns the metrics.
func (s *Server) GetMetrics() *observability.Metrics {
	return s.metrics
}

// GetLogger returns the logger.
func (s *Server) GetLogger() *observability.Logger {
	return s.logger
}

// GetClusterManager returns the cluster manager.
func (s *Server) GetClusterManager() *cluster.Manager {
	return s.clusterManager
}

// GetRouter returns the route table.
func (s *Server) GetRouter() *router.RouteTable {
	return s.router
}

// GetFilterManager returns the filter manager.
func (s *Server) GetFilterManager() *filter.Manager {
	return s.filterManager
}

// SetEdgeCacheMiddleware sets the edge cache middleware handler.
// The middleware wraps the request handler for both ServeHTTP and dispatcher paths.
func (s *Server) SetEdgeCacheMiddleware(middleware func(http.Handler) http.Handler) {
	s.edgeCacheHandler = middleware(s.handler)
	s.dispatcher.SetHTTPHandler(s.edgeCacheHandler)
}

// SetGraphQLHandler sets the GraphQL gateway handler and path prefix.
func (s *Server) SetGraphQLHandler(handler http.Handler, pathPrefix string) {
	s.graphqlHandler = handler
	s.graphqlPathPrefix = pathPrefix
	if s.graphqlPathPrefix == "" {
		s.graphqlPathPrefix = "/graphql"
	}
}

// SetGRPCWebHandler sets the gRPC-Web gateway handler.
func (s *Server) SetGRPCWebHandler(handler http.Handler) {
	s.grpcWebHandler = handler
}
