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

	// Components
	handler    *RequestHandler
	forwarder  *Forwarder
	dispatcher *Dispatcher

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

	// Initialize backpressure semaphore if configured
	if cfg.Server.MaxConcurrentRequests > 0 {
		s.maxConcurrent = make(chan struct{}, cfg.Server.MaxConcurrentRequests)
	}

	// Create components
	s.forwarder = NewForwarder(s.httpClients, s.logger)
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

	// Shutdown tracer
	if s.tracer != nil {
		if err := s.tracer.Shutdown(context.Background()); err != nil {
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

	return nil
}

// HandleConnection handles an incoming connection (implements ConnectionHandler).
// This delegates to the dispatcher for protocol-specific handling.
func (s *Server) HandleConnection(ctx context.Context, conn net.Conn, protocol types.Protocol) error {
	return s.dispatcher.HandleConnection(ctx, conn, protocol)
}

// ServeHTTP implements http.Handler for direct HTTP server usage.
func (s *Server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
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
