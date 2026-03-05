package proxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Dispatcher handles connection dispatching based on protocol.
type Dispatcher struct {
	handler     *RequestHandler
	httpHandler http.Handler // may wrap handler with edge cache middleware
}

// NewDispatcher creates a new connection dispatcher.
func NewDispatcher(handler *RequestHandler) *Dispatcher {
	return &Dispatcher{handler: handler, httpHandler: handler}
}

// SetHTTPHandler overrides the HTTP handler used for HTTP/gRPC connections.
// This allows middleware (e.g., edge cache) to wrap the base handler.
func (d *Dispatcher) SetHTTPHandler(h http.Handler) {
	d.httpHandler = h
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
		Handler:      d.httpHandler,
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

// handleTCPConnection handles raw TCP connections by proxying to an upstream.
func (d *Dispatcher) handleTCPConnection(ctx context.Context, conn net.Conn) error {
	defer conn.Close()

	// Select upstream cluster and endpoint
	clusterMgr := d.handler.server.clusterManager
	clusterNames := clusterMgr.ListClusters()
	if len(clusterNames) == 0 {
		// No clusters configured for TCP — pass through silently
		return nil
	}

	// Use the first available cluster for TCP passthrough
	cl := clusterMgr.GetCluster(clusterNames[0])
	if cl == nil {
		return nil
	}

	endpoint, err := cl.SelectEndpoint()
	if err != nil {
		return fmt.Errorf("selecting TCP upstream: %w", err)
	}

	// Connect to upstream
	upstreamConn, err := net.DialTimeout("tcp", endpoint.Addr(), 10*time.Second)
	if err != nil {
		endpoint.RecordFailure()
		return fmt.Errorf("connecting to TCP upstream %s: %w", endpoint.Addr(), err)
	}
	defer upstreamConn.Close()

	endpoint.IncrementActive()
	defer endpoint.DecrementActive()

	// Bidirectional copy
	return proxyTCP(ctx, conn, upstreamConn)
}

// proxyTCP performs bidirectional byte forwarding between two connections.
// It waits for both directions to complete, closing the write side of each
// connection when its corresponding read completes to signal EOF.
func proxyTCP(ctx context.Context, client, upstream net.Conn) error {
	errCh := make(chan error, 2)

	// client → upstream
	go func() {
		defer func() {
			if r := recover(); r != nil {
				errCh <- fmt.Errorf("panic in client→upstream copy: %v", r)
			}
		}()
		_, err := io.Copy(upstream, client)
		// Signal upstream that no more data is coming
		if tc, ok := upstream.(interface{ CloseWrite() error }); ok {
			tc.CloseWrite()
		}
		errCh <- err
	}()

	// upstream → client
	go func() {
		defer func() {
			if r := recover(); r != nil {
				errCh <- fmt.Errorf("panic in upstream→client copy: %v", r)
			}
		}()
		_, err := io.Copy(client, upstream)
		if tc, ok := client.(interface{ CloseWrite() error }); ok {
			tc.CloseWrite()
		}
		errCh <- err
	}()

	// Wait for BOTH directions to complete or context to cancel
	var firstErr error
	for i := 0; i < 2; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errCh:
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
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
