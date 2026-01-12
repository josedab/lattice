package proxy

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNewDispatcher(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	if dispatcher == nil {
		t.Fatal("expected dispatcher to be created")
	}

	if dispatcher.handler != handler {
		t.Error("expected dispatcher to reference the handler")
	}
}

func TestDispatcher_HandleConnection_HTTP1(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	// Create a test connection pair
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	// Set a short deadline to prevent hanging
	serverConn.SetDeadline(time.Now().Add(100 * time.Millisecond))
	clientConn.SetDeadline(time.Now().Add(100 * time.Millisecond))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Start dispatcher in goroutine (it will block serving)
	go func() {
		dispatcher.HandleConnection(ctx, serverConn, types.ProtocolHTTP1)
	}()

	// Send a simple HTTP request
	_, err = clientConn.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"))
	if err != nil {
		// Connection may timeout, which is expected
		return
	}
}

func TestDispatcher_HandleConnection_HTTP2(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	serverConn.SetDeadline(time.Now().Add(100 * time.Millisecond))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	go func() {
		// HTTP2 should be handled the same as HTTP1 in this implementation
		dispatcher.HandleConnection(ctx, serverConn, types.ProtocolHTTP2)
	}()

	// Just close the connection to trigger error/completion
	clientConn.Close()
}

func TestDispatcher_HandleConnection_GRPC(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	serverConn.SetDeadline(time.Now().Add(100 * time.Millisecond))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	go func() {
		// gRPC should be handled the same as HTTP (HTTP/2)
		dispatcher.HandleConnection(ctx, serverConn, types.ProtocolGRPC)
	}()

	clientConn.Close()
}

func TestDispatcher_HandleConnection_TCP(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	ctx := context.Background()

	// TCP handling is currently a no-op
	err = dispatcher.HandleConnection(ctx, serverConn, types.ProtocolTCP)
	if err != nil {
		t.Errorf("TCP connection handling failed: %v", err)
	}
}

func TestDispatcher_HandleConnection_InvalidProtocol(t *testing.T) {
	cfg := &config.Config{
		Node: config.NodeConfig{
			ID: "test-node",
		},
	}

	server, err := NewServer(cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	handler := NewRequestHandler(server)
	dispatcher := NewDispatcher(handler)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	ctx := context.Background()

	// Use an invalid protocol (99 is not a defined protocol)
	err = dispatcher.HandleConnection(ctx, serverConn, types.Protocol(99))
	if err == nil {
		t.Error("expected error for invalid protocol")
	}

	if !errors.Is(err, ErrInvalidProtocol) {
		t.Errorf("expected ErrInvalidProtocol, got: %v", err)
	}
}

func TestSingleConnListener_Accept(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	listener := &singleConnListener{conn: serverConn}

	// First accept should succeed
	conn, err := listener.Accept()
	if err != nil {
		t.Fatalf("first accept failed: %v", err)
	}
	if conn != serverConn {
		t.Error("expected to get the original connection")
	}

	// Second accept should fail
	_, err = listener.Accept()
	if err == nil {
		t.Error("expected second accept to fail")
	}
}

func TestSingleConnListener_Close(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	listener := &singleConnListener{conn: serverConn}

	// Close should succeed
	err := listener.Close()
	if err != nil {
		t.Errorf("close failed: %v", err)
	}

	// Accept after close should fail
	_, err = listener.Accept()
	if err == nil {
		t.Error("expected accept after close to fail")
	}
}

func TestSingleConnListener_Addr(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	listener := &singleConnListener{conn: serverConn}

	addr := listener.Addr()
	if addr == nil {
		t.Error("expected non-nil address")
	}
}

func TestSingleConnListener_ConcurrentAccess(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	listener := &singleConnListener{conn: serverConn}

	// Try multiple concurrent accepts
	results := make(chan error, 10)
	for i := 0; i < 10; i++ {
		go func() {
			_, err := listener.Accept()
			results <- err
		}()
	}

	successCount := 0
	failCount := 0

	for i := 0; i < 10; i++ {
		err := <-results
		if err == nil {
			successCount++
		} else {
			failCount++
		}
	}

	// Only one accept should succeed
	if successCount != 1 {
		t.Errorf("expected exactly 1 successful accept, got %d", successCount)
	}

	if failCount != 9 {
		t.Errorf("expected 9 failed accepts, got %d", failCount)
	}
}
