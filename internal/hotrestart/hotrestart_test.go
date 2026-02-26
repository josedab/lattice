package hotrestart

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.SocketPath != "/tmp/lattice-hotrestart.sock" {
		t.Errorf("unexpected socket path: %s", cfg.SocketPath)
	}
	if cfg.DrainTimeout != 30*time.Second {
		t.Errorf("unexpected drain timeout: %v", cfg.DrainTimeout)
	}
	if cfg.ShutdownTimeout != 60*time.Second {
		t.Errorf("unexpected shutdown timeout: %v", cfg.ShutdownTimeout)
	}
	if cfg.ParentTerminationGrace != 5*time.Second {
		t.Errorf("unexpected parent termination grace: %v", cfg.ParentTerminationGrace)
	}
}

func TestNewManager(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{"nil config", nil},
		{"custom config", &Config{SocketPath: "/tmp/test.sock"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewManager(tt.config)
			if m == nil {
				t.Fatal("expected non-nil manager")
			}
			if m.config == nil {
				t.Error("expected non-nil config")
			}
			if m.state != StateRunning {
				t.Errorf("expected StateRunning, got %v", m.state)
			}
			if m.listeners == nil {
				t.Error("expected non-nil listeners map")
			}
		})
	}
}

func TestState_String(t *testing.T) {
	tests := []struct {
		state    State
		expected string
	}{
		{StateRunning, "running"},
		{StateDraining, "draining"},
		{StateShuttingDown, "shutting_down"},
		{State(99), "unknown"},
	}

	for _, tt := range tests {
		if tt.state.String() != tt.expected {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, tt.state.String(), tt.expected)
		}
	}
}

func TestManager_RegisterListener(t *testing.T) {
	m := NewManager(nil)

	// Create a test listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer ln.Close()

	m.RegisterListener("test", ln)

	got := m.GetListener("test")
	if got != ln {
		t.Error("expected registered listener")
	}

	got = m.GetListener("nonexistent")
	if got != nil {
		t.Error("expected nil for nonexistent listener")
	}
}

func TestManager_State(t *testing.T) {
	m := NewManager(nil)

	if m.State() != StateRunning {
		t.Errorf("expected StateRunning, got %v", m.State())
	}

	if m.Generation() < 0 {
		t.Error("generation should be non-negative")
	}
}

func TestManager_Stats(t *testing.T) {
	m := NewManager(nil)

	stats := m.Stats()
	if stats.State != "running" {
		t.Errorf("expected state 'running', got %s", stats.State)
	}
	if stats.CurrentGeneration != m.generation {
		t.Errorf("generation mismatch")
	}
}

func TestManager_Callbacks(t *testing.T) {
	m := NewManager(nil)

	m.OnDrain(func() {})
	m.OnShutdown(func() {})
	m.OnRestarted(func(gen int) { _ = gen })

	// Verify callbacks are set (they're private, so we can only verify non-nil)
	if m.onDrain == nil {
		t.Error("expected onDrain to be set")
	}
	if m.onShutdown == nil {
		t.Error("expected onShutdown to be set")
	}
	if m.onRestarted == nil {
		t.Error("expected onRestarted to be set")
	}
}

func TestManager_Start(t *testing.T) {
	// Use a unique socket path for the test
	socketPath := "/tmp/lattice-test-" + time.Now().Format("20060102150405") + ".sock"
	defer os.Remove(socketPath)

	m := NewManager(&Config{
		SocketPath:      socketPath,
		DrainTimeout:    100 * time.Millisecond,
		ShutdownTimeout: 200 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Start as parent
	err := m.Start(ctx)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Verify socket was created
	time.Sleep(10 * time.Millisecond) // Give it time to create socket
	if m.serverSock == nil {
		t.Error("expected server socket to be created")
	}

	// Cleanup
	if m.serverSock != nil {
		m.serverSock.Close()
	}
}

func TestDrainHelper(t *testing.T) {
	d := NewDrainHelper()

	// Initially no connections
	if d.ActiveConnections() != 0 {
		t.Errorf("expected 0 connections, got %d", d.ActiveConnections())
	}

	// Add connections
	d.AddConnection()
	d.AddConnection()
	d.AddConnection()

	if d.ActiveConnections() != 3 {
		t.Errorf("expected 3 connections, got %d", d.ActiveConnections())
	}

	// Remove connections
	d.RemoveConnection()
	if d.ActiveConnections() != 2 {
		t.Errorf("expected 2 connections, got %d", d.ActiveConnections())
	}

	// Not draining yet
	if d.IsDraining() {
		t.Error("should not be draining yet")
	}
}

func TestDrainHelper_StartDraining(t *testing.T) {
	d := NewDrainHelper()

	d.StartDraining()
	if !d.IsDraining() {
		t.Error("should be draining")
	}
}

func TestDrainHelper_WaitForDrain_NoConnections(t *testing.T) {
	d := NewDrainHelper()

	d.StartDraining()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := d.WaitForDrain(ctx)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDrainHelper_WaitForDrain_WithConnections(t *testing.T) {
	d := NewDrainHelper()

	d.AddConnection()
	d.AddConnection()

	d.StartDraining()

	// Start waiting in background
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		done <- d.WaitForDrain(ctx)
	}()

	// Simulate connections closing
	time.Sleep(50 * time.Millisecond)
	d.RemoveConnection()
	d.RemoveConnection()

	// Wait should complete
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Error("timeout waiting for drain")
	}
}

func TestDrainHelper_WaitForDrain_Timeout(t *testing.T) {
	d := NewDrainHelper()

	d.AddConnection()
	d.StartDraining()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := d.WaitForDrain(ctx)
	if err == nil {
		t.Error("expected timeout error")
	}
}

func TestGracefulListener(t *testing.T) {
	drain := NewDrainHelper()

	// Create underlying listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer ln.Close()

	graceful := NewGracefulListener(ln, drain)

	// Accept connection in background
	done := make(chan net.Conn, 1)
	go func() {
		conn, err := graceful.Accept()
		if err != nil {
			return
		}
		done <- conn
	}()

	// Connect to listener
	addr := ln.Addr().String()
	clientConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer clientConn.Close()

	// Wait for accept
	select {
	case serverConn := <-done:
		if drain.ActiveConnections() != 1 {
			t.Error("expected 1 active connection")
		}

		// Close connection
		serverConn.Close()

		// Small delay for goroutine to process
		time.Sleep(10 * time.Millisecond)

		if drain.ActiveConnections() != 0 {
			t.Error("expected 0 active connections after close")
		}
	case <-time.After(1 * time.Second):
		t.Error("timeout waiting for connection")
	}
}

func TestGracefulListener_Close(t *testing.T) {
	drain := NewDrainHelper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}

	graceful := NewGracefulListener(ln, drain)

	// Close the listener
	err = graceful.Close()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	// Accept should fail
	_, err = graceful.Accept()
	if err == nil {
		t.Error("expected error after close")
	}
}

func TestGracefulConn_DoubleClose(t *testing.T) {
	drain := NewDrainHelper()

	// Create a pipe for testing
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	drain.AddConnection()

	conn := &gracefulConn{
		Conn:  server,
		drain: drain,
	}

	// First close should work
	err := conn.Close()
	if err != nil {
		t.Errorf("first close error: %v", err)
	}

	// Second close should be no-op
	err = conn.Close()
	if err != nil {
		t.Errorf("second close error: %v", err)
	}
}

func TestHealthChecker(t *testing.T) {
	m := NewManager(nil)
	hc := NewHealthChecker(m)

	// Initially should be healthy and ready
	if !hc.IsHealthy() {
		t.Error("expected healthy in running state")
	}
	if !hc.IsReady() {
		t.Error("expected ready in running state")
	}

	// Simulate draining
	m.stateMu.Lock()
	m.state = StateDraining
	m.stateMu.Unlock()

	if hc.IsHealthy() {
		t.Error("should not be healthy while draining")
	}
	if !hc.IsReady() {
		t.Error("should still be ready while draining")
	}

	// Simulate shutdown
	m.stateMu.Lock()
	m.state = StateShuttingDown
	m.stateMu.Unlock()

	if hc.IsHealthy() {
		t.Error("should not be healthy during shutdown")
	}
	if hc.IsReady() {
		t.Error("should not be ready during shutdown")
	}
}

func TestMessage(t *testing.T) {
	msg := Message{
		Type:       MsgHandshake,
		Generation: 5,
		Listeners: []ListenerInfo{
			{Name: "http", Address: ":8080", Network: "tcp"},
		},
	}

	if msg.Type != MsgHandshake {
		t.Error("type mismatch")
	}
	if msg.Generation != 5 {
		t.Error("generation mismatch")
	}
	if len(msg.Listeners) != 1 {
		t.Error("listeners mismatch")
	}
}

func TestListenerInfo(t *testing.T) {
	info := ListenerInfo{
		Name:    "https",
		Address: ":443",
		Network: "tcp",
	}

	if info.Name != "https" {
		t.Error("name mismatch")
	}
	if info.Address != ":443" {
		t.Error("address mismatch")
	}
	if info.Network != "tcp" {
		t.Error("network mismatch")
	}
}

func TestDrainHelper_Concurrent(t *testing.T) {
	d := NewDrainHelper()

	var wg sync.WaitGroup
	const numGoroutines = 100

	// Concurrently add and remove connections
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.AddConnection()
			time.Sleep(time.Millisecond)
			d.RemoveConnection()
		}()
	}

	wg.Wait()

	if d.ActiveConnections() != 0 {
		t.Errorf("expected 0 connections, got %d", d.ActiveConnections())
	}
}

func TestGetGeneration(t *testing.T) {
	// Clear environment
	os.Unsetenv("LATTICE_GENERATION")

	gen := getGeneration()
	if gen != 0 {
		t.Errorf("expected 0 without env, got %d", gen)
	}

	// Set environment
	os.Setenv("LATTICE_GENERATION", "5")
	defer os.Unsetenv("LATTICE_GENERATION")

	gen = getGeneration()
	if gen != 5 {
		t.Errorf("expected 5, got %d", gen)
	}
}

func TestManager_StartDraining(t *testing.T) {
	m := NewManager(&Config{
		DrainTimeout:    50 * time.Millisecond,
		ShutdownTimeout: 100 * time.Millisecond,
	})

	var drainCalled atomic.Bool
	m.OnDrain(func() {
		drainCalled.Store(true)
	})

	var shutdownCalled atomic.Bool
	m.OnShutdown(func() {
		shutdownCalled.Store(true)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Start draining in a goroutine since it blocks
	go m.startDraining(ctx)

	// Wait for callbacks
	time.Sleep(150 * time.Millisecond)

	if !drainCalled.Load() {
		t.Error("drain callback should have been called")
	}
	if !shutdownCalled.Load() {
		t.Error("shutdown callback should have been called after drain")
	}
	if m.State() != StateShuttingDown {
		t.Errorf("expected StateShuttingDown, got %v", m.State())
	}
}

func TestManager_StartShutdown(t *testing.T) {
	socketPath := "/tmp/lattice-test-shutdown-" + time.Now().Format("20060102150405.000") + ".sock"
	defer os.Remove(socketPath)

	m := NewManager(&Config{
		SocketPath: socketPath,
	})

	// Create a test listener and register it
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	m.RegisterListener("test", ln)

	// Create a server socket
	serverSock, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("failed to create server socket: %v", err)
	}
	m.serverSock = serverSock

	var shutdownCalled bool
	m.OnShutdown(func() {
		shutdownCalled = true
	})

	ctx := context.Background()
	m.startShutdown(ctx)

	if !shutdownCalled {
		t.Error("shutdown callback should have been called")
	}
	if m.State() != StateShuttingDown {
		t.Errorf("expected StateShuttingDown, got %v", m.State())
	}
}

func TestManager_Shutdown(t *testing.T) {
	m := NewManager(&Config{
		DrainTimeout:    10 * time.Millisecond,
		ShutdownTimeout: 50 * time.Millisecond,
	})

	ctx := context.Background()
	err := m.Shutdown(ctx)

	// Shutdown should complete without error within timeout
	if err != nil && err != ErrShutdownTimeout {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestManager_Shutdown_Timeout(t *testing.T) {
	m := NewManager(&Config{
		DrainTimeout:    1 * time.Second, // Long drain
		ShutdownTimeout: 50 * time.Millisecond,
	})

	ctx := context.Background()

	// Start shutdown in background and let it time out
	done := make(chan error, 1)
	go func() {
		done <- m.Shutdown(ctx)
	}()

	select {
	case err := <-done:
		// The error could be ErrShutdownTimeout or context.DeadlineExceeded
		if err != nil && err != ErrShutdownTimeout && err != context.DeadlineExceeded {
			t.Errorf("expected timeout error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("shutdown should have timed out")
	}
}

func TestManager_SendListenerInfo(t *testing.T) {
	m := NewManager(nil)

	// Register some listeners
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer ln1.Close()

	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	defer ln2.Close()

	m.RegisterListener("http", ln1)
	m.RegisterListener("https", ln2)

	// Create a pipe to capture output
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	// Send listener info
	go func() {
		encoder := json.NewEncoder(server)
		m.sendListenerInfo(server, encoder)
	}()

	// Read the message
	var msg Message
	decoder := json.NewDecoder(client)
	err = decoder.Decode(&msg)
	if err != nil {
		t.Fatalf("failed to decode message: %v", err)
	}

	if msg.Type != MsgListenerInfo {
		t.Errorf("expected MsgListenerInfo, got %v", msg.Type)
	}
	if len(msg.Listeners) != 2 {
		t.Errorf("expected 2 listeners, got %d", len(msg.Listeners))
	}
}

func TestManager_PerformHandshake(t *testing.T) {
	m := NewManager(nil)

	// Create a pipe for testing
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	m.parentConn = client

	// Start handshake in background
	done := make(chan error, 1)
	go func() {
		done <- m.performHandshake()
	}()

	// Simulate parent response
	decoder := json.NewDecoder(server)
	encoder := json.NewEncoder(server)

	// Read handshake request
	var msg Message
	err := decoder.Decode(&msg)
	if err != nil {
		t.Fatalf("failed to decode: %v", err)
	}
	if msg.Type != MsgHandshake {
		t.Errorf("expected MsgHandshake, got %v", msg.Type)
	}

	// Send ack
	response := Message{Type: MsgHandshakeAck, Generation: 0}
	err = encoder.Encode(response)
	if err != nil {
		t.Fatalf("failed to encode: %v", err)
	}

	// Wait for handshake to complete
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("handshake failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("handshake timeout")
	}
}

func TestManager_PerformHandshake_Failed(t *testing.T) {
	m := NewManager(nil)

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	m.parentConn = client

	done := make(chan error, 1)
	go func() {
		done <- m.performHandshake()
	}()

	// Simulate wrong response
	decoder := json.NewDecoder(server)
	encoder := json.NewEncoder(server)

	var msg Message
	_ = decoder.Decode(&msg)

	// Send wrong type
	response := Message{Type: MsgDrain}
	_ = encoder.Encode(response)

	select {
	case err := <-done:
		if err != ErrHandshakeFailed {
			t.Errorf("expected ErrHandshakeFailed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Error("timeout")
	}
}

func TestManager_TakeoverListeners(t *testing.T) {
	m := NewManager(nil)

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	m.parentConn = client

	done := make(chan error, 1)
	go func() {
		done <- m.takeoverListeners()
	}()

	decoder := json.NewDecoder(server)
	encoder := json.NewEncoder(server)

	// Read takeover request
	var msg Message
	err := decoder.Decode(&msg)
	if err != nil {
		t.Fatalf("failed to decode: %v", err)
	}
	if msg.Type != MsgTakeoverRequest {
		t.Errorf("expected MsgTakeoverRequest, got %v", msg.Type)
	}

	// Send listener info
	response := Message{
		Type: MsgListenerInfo,
		Listeners: []ListenerInfo{
			{Name: "http", Address: ":8080", Network: "tcp"},
		},
	}
	err = encoder.Encode(response)
	if err != nil {
		t.Fatalf("failed to encode: %v", err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("takeover failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("timeout")
	}
}

func TestManager_TakeoverListeners_WrongMessage(t *testing.T) {
	m := NewManager(nil)

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	m.parentConn = client

	done := make(chan error, 1)
	go func() {
		done <- m.takeoverListeners()
	}()

	decoder := json.NewDecoder(server)
	encoder := json.NewEncoder(server)

	var msg Message
	_ = decoder.Decode(&msg)

	// Send wrong type
	response := Message{Type: MsgDrain}
	_ = encoder.Encode(response)

	select {
	case err := <-done:
		if err == nil {
			t.Error("expected error for wrong message type")
		}
	case <-time.After(time.Second):
		t.Error("timeout")
	}
}

func TestManager_SignalParentToDrain(t *testing.T) {
	m := NewManager(nil)

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	m.parentConn = client

	done := make(chan error, 1)
	go func() {
		done <- m.signalParentToDrain()
	}()

	// Read drain signal
	var msg Message
	decoder := json.NewDecoder(server)
	err := decoder.Decode(&msg)
	if err != nil {
		t.Fatalf("failed to decode: %v", err)
	}

	if msg.Type != MsgDrain {
		t.Errorf("expected MsgDrain, got %v", msg.Type)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("signal failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Error("timeout")
	}
}

func TestDrainHelper_WaitForDrain_AlreadyDrained(t *testing.T) {
	d := NewDrainHelper()

	// Start draining with no connections
	d.StartDraining()

	// Should return immediately since already drained
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := d.WaitForDrain(ctx)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestGracefulListener_AcceptAfterClose(t *testing.T) {
	drain := NewDrainHelper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}

	graceful := NewGracefulListener(ln, drain)

	// Close the listener
	_ = graceful.Close()

	// Accept should return ErrClosed
	_, err = graceful.Accept()
	if err != net.ErrClosed {
		t.Errorf("expected net.ErrClosed, got %v", err)
	}
}

func TestMessageTypes(t *testing.T) {
	tests := []struct {
		msgType MessageType
		str     string
	}{
		{MsgHandshake, "handshake"},
		{MsgHandshakeAck, "handshake_ack"},
		{MsgTakeoverRequest, "takeover_request"},
		{MsgListenerInfo, "listener_info"},
		{MsgDrain, "drain"},
		{MsgShutdownAck, "shutdown_ack"},
	}

	for _, tt := range tests {
		if string(tt.msgType) != tt.str {
			t.Errorf("MessageType %v != %q", tt.msgType, tt.str)
		}
	}
}

func TestErrors(t *testing.T) {
	if ErrShutdownTimeout.Error() != "shutdown timeout exceeded" {
		t.Error("ErrShutdownTimeout message mismatch")
	}
	if ErrNoParent.Error() != "no parent process available" {
		t.Error("ErrNoParent message mismatch")
	}
	if ErrHandshakeFailed.Error() != "handshake with parent failed" {
		t.Error("ErrHandshakeFailed message mismatch")
	}
}

// Benchmark tests
func BenchmarkDrainHelper_AddRemove(b *testing.B) {
	d := NewDrainHelper()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.AddConnection()
		d.RemoveConnection()
	}
}

func BenchmarkDrainHelper_ActiveConnections(b *testing.B) {
	d := NewDrainHelper()
	d.AddConnection()
	d.AddConnection()
	d.AddConnection()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.ActiveConnections()
	}
}
