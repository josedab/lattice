package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Dispatcher handles connection dispatching based on protocol.
type Dispatcher struct {
	handler *RequestHandler
}

// NewDispatcher creates a new connection dispatcher.
func NewDispatcher(handler *RequestHandler) *Dispatcher {
	return &Dispatcher{handler: handler}
}

// HandleConnection handles an incoming connection based on protocol.
func (d *Dispatcher) HandleConnection(ctx context.Context, conn net.Conn, protocol types.Protocol) error {
	switch protocol {
	case types.ProtocolHTTP1, types.ProtocolHTTP2:
		return d.handleHTTPConnection(ctx, conn)
	case types.ProtocolGRPC:
		return d.handleGRPCConnection(ctx, conn)
	case types.ProtocolTCP:
		return d.handleTCPConnection(ctx, conn)
	default:
		return fmt.Errorf("%w: %s", ErrInvalidProtocol, protocol)
	}
}

// handleHTTPConnection handles HTTP connections.
func (d *Dispatcher) handleHTTPConnection(ctx context.Context, conn net.Conn) error {
	// Create HTTP server for this connection
	server := &http.Server{
		Handler:      d.handler,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	// Serve on this connection
	return server.Serve(&singleConnListener{conn: conn})
}

// handleGRPCConnection handles gRPC connections.
func (d *Dispatcher) handleGRPCConnection(ctx context.Context, conn net.Conn) error {
	// gRPC is just HTTP/2, use the same handler
	return d.handleHTTPConnection(ctx, conn)
}

// handleTCPConnection handles raw TCP connections.
func (d *Dispatcher) handleTCPConnection(ctx context.Context, conn net.Conn) error {
	// For TCP, we need to determine the upstream and proxy
	// This is simplified; real implementation would use routing rules
	return nil
}

// singleConnListener wraps a single connection as a net.Listener.
type singleConnListener struct {
	conn   net.Conn
	closed bool
	mu     sync.Mutex
}

// Accept returns the single wrapped connection on the first call
// and returns an error on subsequent calls.
func (l *singleConnListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return nil, fmt.Errorf("listener closed")
	}

	conn := l.conn
	l.closed = true
	return conn, nil
}

// Close marks the listener as closed.
func (l *singleConnListener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	return nil
}

// Addr returns the local address of the wrapped connection.
func (l *singleConnListener) Addr() net.Addr {
	return l.conn.LocalAddr()
}
