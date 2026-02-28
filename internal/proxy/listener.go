package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// HTTP/2 client preface magic bytes.
const http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

// ListenerManager manages all listeners.
type ListenerManager struct {
	listeners map[string]*Listener
	mu        sync.RWMutex
	handler   ConnectionHandler
}

// ConnectionHandler processes incoming connections.
type ConnectionHandler interface {
	HandleConnection(ctx context.Context, conn net.Conn, protocol types.Protocol) error
}

// NewListenerManager creates a new ListenerManager.
func NewListenerManager(handler ConnectionHandler) *ListenerManager {
	return &ListenerManager{
		listeners: make(map[string]*Listener),
		handler:   handler,
	}
}

// AddListener adds a new listener.
func (lm *ListenerManager) AddListener(cfg types.ListenerConfig) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	if _, exists := lm.listeners[cfg.Name]; exists {
		return fmt.Errorf("%w: listener %s", ErrAlreadyExists, cfg.Name)
	}

	listener, err := NewListener(cfg, lm.handler)
	if err != nil {
		return err
	}

	lm.listeners[cfg.Name] = listener
	return nil
}

// RemoveListener removes a listener by name.
func (lm *ListenerManager) RemoveListener(name string) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	listener, exists := lm.listeners[name]
	if !exists {
		return fmt.Errorf("%w: listener %s", ErrNotFound, name)
	}

	if err := listener.Stop(); err != nil {
		return err
	}

	delete(lm.listeners, name)
	return nil
}

// Start starts all listeners.
func (lm *ListenerManager) Start(ctx context.Context) error {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	for _, listener := range lm.listeners {
		if err := listener.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Stop stops all listeners.
func (lm *ListenerManager) Stop() error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	var lastErr error
	for _, listener := range lm.listeners {
		if err := listener.Stop(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

// Listener manages a single network listener.
type Listener struct {
	config    types.ListenerConfig
	listener  net.Listener
	tlsConfig *tls.Config
	handler   ConnectionHandler
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// NewListener creates a new Listener.
func NewListener(cfg types.ListenerConfig, handler ConnectionHandler) (*Listener, error) {
	l := &Listener{
		config:  cfg,
		handler: handler,
	}

	if cfg.TLS != nil {
		tlsConfig, err := l.buildTLSConfig(cfg.TLS)
		if err != nil {
			return nil, fmt.Errorf("building TLS config: %w", err)
		}
		l.tlsConfig = tlsConfig
	}

	return l, nil
}

// buildTLSConfig creates a tls.Config from TLSConfig.
func (l *Listener) buildTLSConfig(cfg *types.TLSConfig) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("loading certificate: %w", err)
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
		NextProtos:   cfg.ALPNProtocols,
	}

	if cfg.MinVersion != 0 {
		tlsConfig.MinVersion = cfg.MinVersion
	}
	if cfg.MaxVersion != 0 {
		tlsConfig.MaxVersion = cfg.MaxVersion
	}

	if cfg.RequireClientCert && cfg.CAFile != "" {
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		// CA pool would be loaded here from CAFile
	}

	return tlsConfig, nil
}

// Start starts the listener.
func (l *Listener) Start(ctx context.Context) error {
	addr := fmt.Sprintf("%s:%d", l.config.Address, l.config.Port)

	var err error
	l.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", addr, err)
	}

	if l.tlsConfig != nil {
		l.listener = tls.NewListener(l.listener, l.tlsConfig)
	}

	l.ctx, l.cancel = context.WithCancel(ctx)

	l.wg.Add(1)
	go l.acceptLoop()

	return nil
}

// Stop stops the listener.
func (l *Listener) Stop() error {
	if l.cancel != nil {
		l.cancel()
	}
	if l.listener != nil {
		if err := l.listener.Close(); err != nil {
			return err
		}
	}
	l.wg.Wait()
	return nil
}

// acceptLoop accepts incoming connections.
func (l *Listener) acceptLoop() {
	defer l.wg.Done()

	var consecutiveErrors int
	const maxBackoff = 5 * time.Second
	const baseBackoff = 100 * time.Millisecond

	for {
		conn, err := l.listener.Accept()
		if err != nil {
			select {
			case <-l.ctx.Done():
				return
			default:
				consecutiveErrors++
				slog.Warn("listener accept error", "listener", l.config.Name, "error", err, "consecutive_errors", consecutiveErrors)
				backoff := baseBackoff * (1 << uint(min(consecutiveErrors-1, 15)))
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				time.Sleep(backoff)
				continue
			}
		}

		consecutiveErrors = 0
		l.wg.Add(1)
		go l.handleConnection(conn)
	}
}

// handleConnection handles a single connection.
func (l *Listener) handleConnection(conn net.Conn) {
	defer l.wg.Done()
	defer conn.Close()

	// Wrap connection for protocol detection
	pConn := &peekConn{Conn: conn, reader: bufio.NewReader(conn)}

	// Detect protocol
	protocol, err := l.detectProtocol(pConn)
	if err != nil {
		slog.Debug("protocol detection failed", "listener", l.config.Name, "remote", conn.RemoteAddr(), "error", err)
		return
	}

	// Handle the connection based on detected protocol
	if err := l.handler.HandleConnection(l.ctx, pConn, protocol); err != nil {
		slog.Debug("connection handling error", "listener", l.config.Name, "remote", conn.RemoteAddr(), "protocol", protocol, "error", err)
		return
	}
}

// detectProtocol detects the protocol from the first bytes.
func (l *Listener) detectProtocol(conn *peekConn) (types.Protocol, error) {
	// If protocol is pre-configured, use it
	if l.config.Protocol != 0 {
		return l.config.Protocol, nil
	}

	// Peek at the first bytes to detect protocol
	buf, err := conn.Peek(len(http2ClientPreface))
	if err != nil && err != io.EOF {
		return types.ProtocolTCP, err
	}

	// Check for HTTP/2 preface
	if bytes.Equal(buf, []byte(http2ClientPreface)) {
		return types.ProtocolHTTP2, nil
	}

	// Check for HTTP/1.x methods
	bufStr := string(buf)
	httpMethods := []string{"GET ", "POST ", "PUT ", "DELETE ", "PATCH ", "HEAD ", "OPTIONS ", "CONNECT "}
	for _, method := range httpMethods {
		if strings.HasPrefix(bufStr, method) {
			return types.ProtocolHTTP1, nil
		}
	}

	// Default to TCP
	return types.ProtocolTCP, nil
}

// peekConn wraps a net.Conn to allow peeking at data.
type peekConn struct {
	net.Conn
	reader *bufio.Reader
}

// Peek returns the next n bytes without advancing the reader.
func (c *peekConn) Peek(n int) ([]byte, error) {
	return c.reader.Peek(n)
}

// Read reads data from the connection.
func (c *peekConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}

// HTTPListener wraps a Listener for HTTP handling.
type HTTPListener struct {
	*Listener
	server *http.Server
}

// NewHTTPListener creates a new HTTP listener.
func NewHTTPListener(cfg types.ListenerConfig, handler http.Handler) (*HTTPListener, error) {
	l := &HTTPListener{
		Listener: &Listener{
			config: cfg,
		},
		server: &http.Server{
			Handler:      handler,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  120 * time.Second,
		},
	}

	if cfg.TLS != nil {
		tlsConfig, err := l.Listener.buildTLSConfig(cfg.TLS)
		if err != nil {
			return nil, err
		}
		l.server.TLSConfig = tlsConfig
	}

	return l, nil
}

// Start starts the HTTP listener.
func (l *HTTPListener) Start(ctx context.Context) error {
	addr := fmt.Sprintf("%s:%d", l.config.Address, l.config.Port)
	l.server.Addr = addr

	var err error
	l.Listener.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	l.ctx, l.cancel = context.WithCancel(ctx)

	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		if l.server.TLSConfig != nil {
			l.server.ServeTLS(l.Listener.listener, "", "")
		} else {
			l.server.Serve(l.Listener.listener)
		}
	}()

	return nil
}

// Stop stops the HTTP listener.
func (l *HTTPListener) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return l.server.Shutdown(ctx)
}
