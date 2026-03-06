package quic

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Transport provides HTTP/3 transport capabilities for the proxy.
// It handles both incoming HTTP/3 connections and outgoing upstream requests.
type Transport struct {
	config   *TransportConfig
	server   *Server
	pool     *ConnectionPool
	fallback http.RoundTripper
	mu       sync.RWMutex
	running  atomic.Bool
	stats    *TransportStats
}

// TransportConfig configures the HTTP/3 transport.
type TransportConfig struct {
	// ServerConfig for incoming connections
	ServerConfig *ServerConfig

	// PoolConfig for outgoing connections
	PoolConfig *PoolConfig

	// FallbackEnabled enables HTTP/2 fallback when HTTP/3 fails
	FallbackEnabled bool

	// FallbackTimeout is how long to wait before falling back
	FallbackTimeout time.Duration

	// HealthCheckInterval is how often to check upstream HTTP/3 support
	HealthCheckInterval time.Duration

	// PreferHTTP3 always attempts HTTP/3 first
	PreferHTTP3 bool
}

// DefaultTransportConfig returns default transport configuration.
func DefaultTransportConfig() *TransportConfig {
	return &TransportConfig{
		ServerConfig:        DefaultServerConfig(),
		PoolConfig:          DefaultPoolConfig(),
		FallbackEnabled:     true,
		FallbackTimeout:     5 * time.Second,
		HealthCheckInterval: 30 * time.Second,
		PreferHTTP3:         true,
	}
}

// TransportStats tracks transport statistics.
type TransportStats struct {
	HTTP3Requests      atomic.Int64
	FallbackRequests   atomic.Int64
	UpgradeAttempts    atomic.Int64
	SuccessfulUpgrades atomic.Int64
	FailedUpgrades     atomic.Int64
}

// NewTransport creates a new HTTP/3 transport.
func NewTransport(config *TransportConfig, handler http.Handler) (*Transport, error) {
	if config == nil {
		config = DefaultTransportConfig()
	}

	var server *Server
	var err error

	if config.ServerConfig != nil && config.ServerConfig.TLSConfig != nil {
		server, err = NewServer(config.ServerConfig, handler)
		if err != nil {
			return nil, fmt.Errorf("creating HTTP/3 server: %w", err)
		}
	}

	pool := NewConnectionPool(config.PoolConfig)

	// Create HTTP/2 fallback transport
	fallback := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		ForceAttemptHTTP2:   true,
	}

	return &Transport{
		config:   config,
		server:   server,
		pool:     pool,
		fallback: fallback,
		stats:    &TransportStats{},
	}, nil
}

// Start starts the HTTP/3 transport.
func (t *Transport) Start(ctx context.Context) error {
	if t.running.Load() {
		return fmt.Errorf("transport already running")
	}

	t.running.Store(true)

	// Start connection pool cleanup goroutine
	go t.cleanupLoop(ctx)

	// Start HTTP/3 server if configured
	if t.server != nil {
		go func() {
			if err := t.server.Start(ctx); err != nil {
				// Log error but don't fail - fallback to HTTP/2
			}
		}()
	}

	return nil
}

// cleanupLoop periodically cleans up idle connections.
func (t *Transport) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.pool.CleanupIdle()
		}
	}
}

// RoundTrip implements http.RoundTripper for HTTP/3 transport.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !t.config.PreferHTTP3 {
		return t.fallback.RoundTrip(req)
	}

	// Attempt HTTP/3 first
	t.stats.HTTP3Requests.Add(1)
	t.stats.UpgradeAttempts.Add(1)

	client, err := t.pool.GetClient(req.Host)
	if err != nil {
		return t.tryFallback(req, err)
	}
	defer t.pool.ReleaseClient(req.Host)

	resp, err := client.Do(req)
	if err != nil {
		t.stats.FailedUpgrades.Add(1)
		t.pool.EvictClient(req.Host)
		return t.tryFallback(req, err)
	}

	t.stats.SuccessfulUpgrades.Add(1)
	return resp, nil
}

// tryFallback attempts HTTP/2 fallback if enabled.
func (t *Transport) tryFallback(req *http.Request, originalErr error) (*http.Response, error) {
	if !t.config.FallbackEnabled {
		return nil, fmt.Errorf("HTTP/3 failed and fallback disabled: %w", originalErr)
	}

	t.stats.FallbackRequests.Add(1)
	return t.fallback.RoundTrip(req)
}

// GetStats returns transport statistics.
func (t *Transport) GetStats() TransportStatsSnapshot {
	return TransportStatsSnapshot{
		HTTP3Requests:      t.stats.HTTP3Requests.Load(),
		FallbackRequests:   t.stats.FallbackRequests.Load(),
		UpgradeAttempts:    t.stats.UpgradeAttempts.Load(),
		SuccessfulUpgrades: t.stats.SuccessfulUpgrades.Load(),
		FailedUpgrades:     t.stats.FailedUpgrades.Load(),
	}
}

// TransportStatsSnapshot is a point-in-time snapshot of transport statistics.
type TransportStatsSnapshot struct {
	HTTP3Requests      int64
	FallbackRequests   int64
	UpgradeAttempts    int64
	SuccessfulUpgrades int64
	FailedUpgrades     int64
}

// GetServerStats returns HTTP/3 server statistics if server is running.
func (t *Transport) GetServerStats() *ServerStatsSnapshot {
	if t.server == nil {
		return nil
	}
	stats := t.server.GetStats()
	return &stats
}

// GetPoolStats returns connection pool statistics.
func (t *Transport) GetPoolStats() PoolStatsSnapshot {
	return t.pool.GetStats()
}

// Close shuts down the transport.
func (t *Transport) Close() error {
	t.running.Store(false)

	var errs []error

	if t.server != nil {
		if err := t.server.Shutdown(context.Background()); err != nil {
			errs = append(errs, err)
		}
	}

	if err := t.pool.Close(); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing transport: %v", errs)
	}
	return nil
}

// UpstreamChecker checks if upstreams support HTTP/3.
type UpstreamChecker struct {
	supported map[string]bool
	lastCheck map[string]time.Time
	mu        sync.RWMutex
	interval  time.Duration
}

// NewUpstreamChecker creates a new upstream checker.
func NewUpstreamChecker(checkInterval time.Duration) *UpstreamChecker {
	return &UpstreamChecker{
		supported: make(map[string]bool),
		lastCheck: make(map[string]time.Time),
		interval:  checkInterval,
	}
}

// SupportsHTTP3 checks if a host supports HTTP/3.
func (c *UpstreamChecker) SupportsHTTP3(host string) bool {
	c.mu.RLock()
	supported, ok := c.supported[host]
	lastCheck := c.lastCheck[host]
	c.mu.RUnlock()

	// Return cached result if recent enough
	if ok && time.Since(lastCheck) < c.interval {
		return supported
	}

	// Need to check
	return c.checkHost(host)
}

// checkHost performs an HTTP/3 check on a host.
func (c *UpstreamChecker) checkHost(host string) bool {
	// Create a test client
	client := NewClient(DefaultClientConfig())
	defer client.Close()

	// Try a simple request
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+host, nil)
	if err != nil {
		c.recordResult(host, false)
		return false
	}

	resp, err := client.Do(req)
	if err != nil {
		c.recordResult(host, false)
		return false
	}
	resp.Body.Close()

	c.recordResult(host, true)
	return true
}

// recordResult records the check result.
func (c *UpstreamChecker) recordResult(host string, supported bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.supported[host] = supported
	c.lastCheck[host] = time.Now()
}

// Listener wraps both HTTP/3 and HTTP/2 listeners for gradual migration.
type Listener struct {
	http3Server *Server
	http2Server *http.Server
	tlsConfig   *tls.Config
	addr        string
	mu          sync.RWMutex
}

// ListenerConfig configures the dual-protocol listener.
type ListenerConfig struct {
	Address   string
	TLSConfig *tls.Config
	Handler   http.Handler

	// HTTP/3 specific settings
	HTTP3Config *ServerConfig

	// Enable Alt-Svc header to advertise HTTP/3 support
	AltSvcEnabled bool
}

// NewListener creates a listener that supports both HTTP/2 and HTTP/3.
func NewListener(config *ListenerConfig) (*Listener, error) {
	if config.TLSConfig == nil {
		return nil, fmt.Errorf("TLS configuration required")
	}

	// Wrap handler to add Alt-Svc header
	handler := config.Handler
	if config.AltSvcEnabled {
		handler = &altSvcHandler{
			next:   config.Handler,
			altSvc: fmt.Sprintf(`h3="%s"; ma=86400`, config.Address),
		}
	}

	// Create HTTP/3 server
	h3Config := config.HTTP3Config
	if h3Config == nil {
		h3Config = DefaultServerConfig()
	}
	h3Config.Address = config.Address
	h3Config.TLSConfig = config.TLSConfig

	h3Server, err := NewServer(h3Config, handler)
	if err != nil {
		return nil, fmt.Errorf("creating HTTP/3 server: %w", err)
	}

	// Create HTTP/2 server
	h2Server := &http.Server{
		Addr:      config.Address,
		Handler:   handler,
		TLSConfig: config.TLSConfig,
	}

	return &Listener{
		http3Server: h3Server,
		http2Server: h2Server,
		tlsConfig:   config.TLSConfig,
		addr:        config.Address,
	}, nil
}

// altSvcHandler adds Alt-Svc header to responses.
type altSvcHandler struct {
	next   http.Handler
	altSvc string
}

func (h *altSvcHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Alt-Svc", h.altSvc)
	h.next.ServeHTTP(w, r)
}

// Start starts both HTTP/2 and HTTP/3 listeners.
func (l *Listener) Start(ctx context.Context) error {
	errChan := make(chan error, 2)

	// Start HTTP/3 server
	go func() {
		if err := l.http3Server.Start(ctx); err != nil {
			errChan <- fmt.Errorf("HTTP/3 server: %w", err)
		}
	}()

	// Start HTTP/2 server
	go func() {
		if err := l.http2Server.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			errChan <- fmt.Errorf("HTTP/2 server: %w", err)
		}
	}()

	select {
	case err := <-errChan:
		return err
	case <-ctx.Done():
		return l.Shutdown(context.Background())
	}
}

// Shutdown gracefully shuts down both servers.
func (l *Listener) Shutdown(ctx context.Context) error {
	var errs []error

	if err := l.http3Server.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}

	if err := l.http2Server.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("shutdown errors: %v", errs)
	}
	return nil
}
