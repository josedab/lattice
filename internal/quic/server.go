package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// ServerConfig configures the HTTP/3 server.
type ServerConfig struct {
	// Address to listen on (e.g., ":443")
	Address string

	// TLS configuration (required for QUIC)
	TLSConfig *tls.Config

	// MaxIdleTimeout is the maximum time a connection can be idle
	MaxIdleTimeout time.Duration

	// MaxIncomingStreams is the maximum number of concurrent streams per connection
	MaxIncomingStreams int64

	// MaxIncomingUniStreams is the maximum number of unidirectional streams
	MaxIncomingUniStreams int64

	// InitialStreamReceiveWindow is the initial receive window for streams
	InitialStreamReceiveWindow uint64

	// InitialConnectionReceiveWindow is the initial receive window for the connection
	InitialConnectionReceiveWindow uint64

	// Enable0RTT allows 0-RTT connection resumption (faster handshakes)
	Enable0RTT bool

	// AltSvcHeader is the Alt-Svc header value for HTTP/2->HTTP/3 upgrade hints
	AltSvcHeader string
}

// DefaultServerConfig returns a server configuration with sensible defaults.
func DefaultServerConfig() *ServerConfig {
	return &ServerConfig{
		Address:                        ":443",
		MaxIdleTimeout:                 30 * time.Second,
		MaxIncomingStreams:             100,
		MaxIncomingUniStreams:          100,
		InitialStreamReceiveWindow:     512 * 1024,  // 512 KB
		InitialConnectionReceiveWindow: 1024 * 1024, // 1 MB
		Enable0RTT:                     true,
		AltSvcHeader:                   `h3=":443"; ma=86400`,
	}
}

// Server is an HTTP/3 server using QUIC transport.
type Server struct {
	config    *ServerConfig
	handler   http.Handler
	h3Server  *http3.Server
	listener  *quic.EarlyListener
	mu        sync.RWMutex
	running   atomic.Bool
	stats     *ServerStats
	connTrack *connectionTracker
}

// ServerStats tracks HTTP/3 server statistics.
type ServerStats struct {
	ActiveConnections  atomic.Int64
	TotalConnections   atomic.Int64
	TotalRequests      atomic.Int64
	TotalBytes         atomic.Int64
	ZeroRTTConnections atomic.Int64
	HandshakeErrors    atomic.Int64
	StreamErrors       atomic.Int64
	StartTime          time.Time
	mu                 sync.RWMutex
	latencyHistogram   []int64 // buckets: <1ms, <5ms, <10ms, <50ms, <100ms, <500ms, <1s, >1s
}

// NewServerStats creates a new stats tracker.
func NewServerStats() *ServerStats {
	return &ServerStats{
		StartTime:        time.Now(),
		latencyHistogram: make([]int64, 8),
	}
}

// connectionTracker manages active QUIC connections.
type connectionTracker struct {
	connections map[string]*connectionInfo
	mu          sync.RWMutex
}

type connectionInfo struct {
	RemoteAddr string
	StartTime  time.Time
	Streams    int64
	BytesIn    int64
	BytesOut   int64
	Is0RTT     bool
}

func newConnectionTracker() *connectionTracker {
	return &connectionTracker{
		connections: make(map[string]*connectionInfo),
	}
}

// NewServer creates a new HTTP/3 server.
func NewServer(config *ServerConfig, handler http.Handler) (*Server, error) {
	if config == nil {
		config = DefaultServerConfig()
	}

	if config.TLSConfig == nil {
		return nil, errors.New("TLS configuration is required for HTTP/3")
	}

	// Ensure TLS config supports HTTP/3
	tlsConfig := config.TLSConfig.Clone()
	tlsConfig.NextProtos = append([]string{"h3"}, tlsConfig.NextProtos...)

	return &Server{
		config:    config,
		handler:   handler,
		stats:     NewServerStats(),
		connTrack: newConnectionTracker(),
	}, nil
}

// Start starts the HTTP/3 server.
func (s *Server) Start(ctx context.Context) error {
	if s.running.Load() {
		return errors.New("server already running")
	}

	quicConf := &quic.Config{
		MaxIdleTimeout:                 s.config.MaxIdleTimeout,
		MaxIncomingStreams:             s.config.MaxIncomingStreams,
		MaxIncomingUniStreams:          s.config.MaxIncomingUniStreams,
		InitialStreamReceiveWindow:     s.config.InitialStreamReceiveWindow,
		InitialConnectionReceiveWindow: s.config.InitialConnectionReceiveWindow,
		Allow0RTT:                      s.config.Enable0RTT,
		EnableDatagrams:                true,
	}

	// Create wrapped handler with stats tracking
	wrappedHandler := s.wrapHandler(s.handler)

	s.h3Server = &http3.Server{
		Addr:       s.config.Address,
		TLSConfig:  s.config.TLSConfig,
		QuicConfig: quicConf,
		Handler:    wrappedHandler,
	}

	s.running.Store(true)
	s.stats.StartTime = time.Now()

	// Start server in goroutine
	errChan := make(chan error, 1)
	go func() {
		if err := s.h3Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errChan <- err
		}
		close(errChan)
	}()

	// Wait for context cancellation or error
	select {
	case err := <-errChan:
		s.running.Store(false)
		return fmt.Errorf("HTTP/3 server error: %w", err)
	case <-ctx.Done():
		return s.Shutdown(context.Background())
	}
}

// wrapHandler wraps the HTTP handler to track stats.
func (s *Server) wrapHandler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.stats.TotalRequests.Add(1)

		// Track response size
		sw := &statsResponseWriter{ResponseWriter: w, stats: s.stats}

		// Add Alt-Svc header for HTTP/3 discovery
		if s.config.AltSvcHeader != "" {
			w.Header().Set("Alt-Svc", s.config.AltSvcHeader)
		}

		// Call the actual handler
		h.ServeHTTP(sw, r)

		// Record latency
		latency := time.Since(start)
		s.recordLatency(latency)
	})
}

// statsResponseWriter wraps http.ResponseWriter to track bytes written.
type statsResponseWriter struct {
	http.ResponseWriter
	stats       *ServerStats
	wroteHeader bool
	statusCode  int
}

func (w *statsResponseWriter) WriteHeader(statusCode int) {
	if !w.wroteHeader {
		w.statusCode = statusCode
		w.wroteHeader = true
		w.ResponseWriter.WriteHeader(statusCode)
	}
}

func (w *statsResponseWriter) Write(b []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(b)
	w.stats.TotalBytes.Add(int64(n))
	return n, err
}

// recordLatency records latency in the appropriate histogram bucket.
func (s *Server) recordLatency(d time.Duration) {
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()

	bucket := 7 // >1s
	switch {
	case d < time.Millisecond:
		bucket = 0
	case d < 5*time.Millisecond:
		bucket = 1
	case d < 10*time.Millisecond:
		bucket = 2
	case d < 50*time.Millisecond:
		bucket = 3
	case d < 100*time.Millisecond:
		bucket = 4
	case d < 500*time.Millisecond:
		bucket = 5
	case d < time.Second:
		bucket = 6
	}
	s.stats.latencyHistogram[bucket]++
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	if !s.running.Load() {
		return nil
	}

	s.running.Store(false)

	if s.h3Server != nil {
		return s.h3Server.Close()
	}
	return nil
}

// GetStats returns the current server statistics.
func (s *Server) GetStats() ServerStatsSnapshot {
	s.stats.mu.RLock()
	histogram := make([]int64, len(s.stats.latencyHistogram))
	copy(histogram, s.stats.latencyHistogram)
	s.stats.mu.RUnlock()

	return ServerStatsSnapshot{
		ActiveConnections:  s.stats.ActiveConnections.Load(),
		TotalConnections:   s.stats.TotalConnections.Load(),
		TotalRequests:      s.stats.TotalRequests.Load(),
		TotalBytes:         s.stats.TotalBytes.Load(),
		ZeroRTTConnections: s.stats.ZeroRTTConnections.Load(),
		HandshakeErrors:    s.stats.HandshakeErrors.Load(),
		StreamErrors:       s.stats.StreamErrors.Load(),
		Uptime:             time.Since(s.stats.StartTime),
		LatencyHistogram:   histogram,
	}
}

// ServerStatsSnapshot is a point-in-time snapshot of server statistics.
type ServerStatsSnapshot struct {
	ActiveConnections  int64
	TotalConnections   int64
	TotalRequests      int64
	TotalBytes         int64
	ZeroRTTConnections int64
	HandshakeErrors    int64
	StreamErrors       int64
	Uptime             time.Duration
	LatencyHistogram   []int64
}

// Client is an HTTP/3 client using QUIC transport.
type Client struct {
	config     *ClientConfig
	transport  *http3.RoundTripper
	httpClient *http.Client
	mu         sync.RWMutex
	stats      *ClientStats
}

// ClientConfig configures the HTTP/3 client.
type ClientConfig struct {
	// TLS configuration
	TLSConfig *tls.Config

	// MaxIdleTimeout is the maximum time a connection can be idle
	MaxIdleTimeout time.Duration

	// Enable0RTT allows 0-RTT connection resumption
	Enable0RTT bool

	// MaxResponseHeaderBytes limits the size of response headers
	MaxResponseHeaderBytes int64

	// DisableCompression disables automatic decompression
	DisableCompression bool
}

// DefaultClientConfig returns a client configuration with sensible defaults.
func DefaultClientConfig() *ClientConfig {
	return &ClientConfig{
		TLSConfig: &tls.Config{
			NextProtos: []string{"h3"},
		},
		MaxIdleTimeout:         30 * time.Second,
		Enable0RTT:             true,
		MaxResponseHeaderBytes: 10 * 1024 * 1024, // 10 MB
	}
}

// ClientStats tracks HTTP/3 client statistics.
type ClientStats struct {
	TotalRequests      atomic.Int64
	SuccessfulRequests atomic.Int64
	FailedRequests     atomic.Int64
	TotalBytes         atomic.Int64
	ZeroRTTRequests    atomic.Int64
}

// NewClient creates a new HTTP/3 client.
func NewClient(config *ClientConfig) *Client {
	if config == nil {
		config = DefaultClientConfig()
	}

	quicConf := &quic.Config{
		MaxIdleTimeout: config.MaxIdleTimeout,
		Allow0RTT:      config.Enable0RTT,
	}

	transport := &http3.RoundTripper{
		TLSClientConfig: config.TLSConfig,
		QuicConfig:      quicConf,
	}

	return &Client{
		config:    config,
		transport: transport,
		httpClient: &http.Client{
			Transport: transport,
		},
		stats: &ClientStats{},
	}
}

// Do executes an HTTP request using HTTP/3.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	c.stats.TotalRequests.Add(1)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.stats.FailedRequests.Add(1)
		return nil, fmt.Errorf("HTTP/3 request failed: %w", err)
	}

	c.stats.SuccessfulRequests.Add(1)
	return resp, nil
}

// Get performs an HTTP GET request.
func (c *Client) Get(url string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}

// Post performs an HTTP POST request.
func (c *Client) Post(url, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	return c.Do(req)
}

// GetStats returns client statistics.
func (c *Client) GetStats() ClientStatsSnapshot {
	return ClientStatsSnapshot{
		TotalRequests:      c.stats.TotalRequests.Load(),
		SuccessfulRequests: c.stats.SuccessfulRequests.Load(),
		FailedRequests:     c.stats.FailedRequests.Load(),
		TotalBytes:         c.stats.TotalBytes.Load(),
		ZeroRTTRequests:    c.stats.ZeroRTTRequests.Load(),
	}
}

// ClientStatsSnapshot is a point-in-time snapshot of client statistics.
type ClientStatsSnapshot struct {
	TotalRequests      int64
	SuccessfulRequests int64
	FailedRequests     int64
	TotalBytes         int64
	ZeroRTTRequests    int64
}

// Close closes the client and releases resources.
func (c *Client) Close() error {
	return c.transport.Close()
}

// ConnectionPool manages a pool of HTTP/3 connections for upstream requests.
type ConnectionPool struct {
	config  *PoolConfig
	clients map[string]*pooledClient
	mu      sync.RWMutex
	stats   *PoolStats
}

// PoolConfig configures the connection pool.
type PoolConfig struct {
	// MaxConnectionsPerHost limits connections to each upstream host
	MaxConnectionsPerHost int

	// ConnectionTimeout is the timeout for establishing connections
	ConnectionTimeout time.Duration

	// IdleTimeout is how long idle connections are kept alive
	IdleTimeout time.Duration

	// TLS configuration for upstream connections
	TLSConfig *tls.Config
}

// DefaultPoolConfig returns default pool configuration.
func DefaultPoolConfig() *PoolConfig {
	return &PoolConfig{
		MaxConnectionsPerHost: 10,
		ConnectionTimeout:     10 * time.Second,
		IdleTimeout:           60 * time.Second,
	}
}

// PoolStats tracks connection pool statistics.
type PoolStats struct {
	ActiveConnections atomic.Int64
	IdleConnections   atomic.Int64
	TotalCreated      atomic.Int64
	TotalClosed       atomic.Int64
	ConnectionReuse   atomic.Int64
}

type pooledClient struct {
	client   *Client
	host     string
	lastUsed time.Time
	inUse    atomic.Bool
}

// NewConnectionPool creates a new HTTP/3 connection pool.
func NewConnectionPool(config *PoolConfig) *ConnectionPool {
	if config == nil {
		config = DefaultPoolConfig()
	}

	return &ConnectionPool{
		config:  config,
		clients: make(map[string]*pooledClient),
		stats:   &PoolStats{},
	}
}

// GetClient gets or creates a client for the specified host.
func (p *ConnectionPool) GetClient(host string) (*Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Check for existing idle client
	if pc, ok := p.clients[host]; ok && !pc.inUse.Load() {
		pc.inUse.Store(true)
		pc.lastUsed = time.Now()
		p.stats.ConnectionReuse.Add(1)
		return pc.client, nil
	}

	// Create new client
	clientConfig := DefaultClientConfig()
	if p.config.TLSConfig != nil {
		clientConfig.TLSConfig = p.config.TLSConfig.Clone()
	}
	clientConfig.MaxIdleTimeout = p.config.IdleTimeout

	client := NewClient(clientConfig)
	p.clients[host] = &pooledClient{
		client:   client,
		host:     host,
		lastUsed: time.Now(),
	}
	p.clients[host].inUse.Store(true)
	p.stats.TotalCreated.Add(1)
	p.stats.ActiveConnections.Add(1)

	return client, nil
}

// ReleaseClient returns a client to the pool.
func (p *ConnectionPool) ReleaseClient(host string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pc, ok := p.clients[host]; ok {
		pc.inUse.Store(false)
		pc.lastUsed = time.Now()
		p.stats.IdleConnections.Add(1)
	}
}

// CleanupIdle removes idle connections that have exceeded the idle timeout.
func (p *ConnectionPool) CleanupIdle() {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	for host, pc := range p.clients {
		if !pc.inUse.Load() && now.Sub(pc.lastUsed) > p.config.IdleTimeout {
			pc.client.Close()
			delete(p.clients, host)
			p.stats.TotalClosed.Add(1)
			p.stats.ActiveConnections.Add(-1)
			p.stats.IdleConnections.Add(-1)
		}
	}
}

// EvictClient removes a client from the pool due to connection error.
func (p *ConnectionPool) EvictClient(host string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if pc, ok := p.clients[host]; ok {
		pc.client.Close()
		delete(p.clients, host)
		p.stats.TotalClosed.Add(1)
		p.stats.ActiveConnections.Add(-1)
		if !pc.inUse.Load() {
			p.stats.IdleConnections.Add(-1)
		}
	}
}

// GetStats returns pool statistics.
func (p *ConnectionPool) GetStats() PoolStatsSnapshot {
	return PoolStatsSnapshot{
		ActiveConnections: p.stats.ActiveConnections.Load(),
		IdleConnections:   p.stats.IdleConnections.Load(),
		TotalCreated:      p.stats.TotalCreated.Load(),
		TotalClosed:       p.stats.TotalClosed.Load(),
		ConnectionReuse:   p.stats.ConnectionReuse.Load(),
	}
}

// PoolStatsSnapshot is a point-in-time snapshot of pool statistics.
type PoolStatsSnapshot struct {
	ActiveConnections int64
	IdleConnections   int64
	TotalCreated      int64
	TotalClosed       int64
	ConnectionReuse   int64
}

// Close closes all connections in the pool, waiting briefly for in-use connections.
func (p *ConnectionPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Wait briefly for in-use connections to be released
	deadline := time.Now().Add(5 * time.Second)
	for {
		allIdle := true
		for _, pc := range p.clients {
			if pc.inUse.Load() {
				allIdle = false
				break
			}
		}
		if allIdle || time.Now().After(deadline) {
			break
		}
		p.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		p.mu.Lock()
	}

	var errs []error
	for host, pc := range p.clients {
		if err := pc.client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("closing connection to %s: %w", host, err))
		}
	}
	p.clients = make(map[string]*pooledClient)

	if len(errs) > 0 {
		return fmt.Errorf("errors closing connections: %v", errs)
	}
	return nil
}
