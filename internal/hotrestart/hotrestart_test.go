package hotrestart

import (
	"context"
	"net"
	"os"
	"sync"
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
