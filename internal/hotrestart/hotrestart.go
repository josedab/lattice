package hotrestart

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Logger defines the structured logging interface for hot restart.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

// noopLogger discards all log messages.
type noopLogger struct{}

func (noopLogger) Info(_ string, _ ...map[string]any)  {}
func (noopLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopLogger) Error(_ string, _ ...map[string]any) {}

// ErrShutdownTimeout is returned when graceful shutdown times out.
var ErrShutdownTimeout = errors.New("shutdown timeout exceeded")

// ErrNoParent is returned when no parent process is available.
var ErrNoParent = errors.New("no parent process available")

// ErrHandshakeFailed is returned when the handshake with the parent fails.
var ErrHandshakeFailed = errors.New("handshake with parent failed")

// State represents the current restart state.
type State int

const (
	// StateRunning is the normal running state.
	StateRunning State = iota
	// StateDraining indicates the process is draining connections.
	StateDraining
	// StateShuttingDown indicates the process is shutting down.
	StateShuttingDown
)

// String returns the string representation of the state.
func (s State) String() string {
	switch s {
	case StateRunning:
		return "running"
	case StateDraining:
		return "draining"
	case StateShuttingDown:
		return "shutting_down"
	default:
		return "unknown"
	}
}

// Config configures the hot restart mechanism.
type Config struct {
	// SocketPath is the Unix socket path for IPC.
	SocketPath string

	// DrainTimeout is how long to wait for connections to drain.
	DrainTimeout time.Duration

	// ShutdownTimeout is the maximum time for graceful shutdown.
	ShutdownTimeout time.Duration

	// ParentTerminationGrace is how long to wait after parent shutdown signal.
	ParentTerminationGrace time.Duration
}

// DefaultConfig returns the default hot restart configuration.
func DefaultConfig() *Config {
	return &Config{
		SocketPath:             "/tmp/lattice-hotrestart.sock",
		DrainTimeout:           30 * time.Second,
		ShutdownTimeout:        60 * time.Second,
		ParentTerminationGrace: 5 * time.Second,
	}
}

// Manager manages hot restart functionality.
type Manager struct {
	config     *Config
	state      State
	generation int
	listeners  map[string]net.Listener
	stateMu    sync.RWMutex
	listenerMu sync.RWMutex
	logger     Logger

	// Callbacks
	onDrain     func()
	onShutdown  func()
	onRestarted func(generation int)

	// IPC
	parentConn net.Conn
	serverSock net.Listener

	// Stats
	stats Stats
}

// Stats contains hot restart statistics.
type Stats struct {
	Restarts          int       `json:"restarts"`
	LastRestartTime   time.Time `json:"last_restart_time"`
	CurrentGeneration int       `json:"current_generation"`
	State             string    `json:"state"`
	DrainedConns      int64     `json:"drained_connections"`
}

// NewManager creates a new hot restart manager.
func NewManager(config *Config) *Manager {
	if config == nil {
		config = DefaultConfig()
	}

	return &Manager{
		config:     config,
		state:      StateRunning,
		generation: getGeneration(),
		listeners:  make(map[string]net.Listener),
		logger:     noopLogger{},
	}
}

// SetLogger sets the structured logger for the manager.
func (m *Manager) SetLogger(l Logger) {
	if l != nil {
		m.logger = l
	}
}

// getGeneration returns the current process generation from environment.
func getGeneration() int {
	gen := os.Getenv("LATTICE_GENERATION")
	if gen == "" {
		return 0
	}
	var g int
	fmt.Sscanf(gen, "%d", &g)
	return g
}

// OnDrain sets the callback for when draining starts.
func (m *Manager) OnDrain(fn func()) {
	m.onDrain = fn
}

// OnShutdown sets the callback for when shutdown starts.
func (m *Manager) OnShutdown(fn func()) {
	m.onShutdown = fn
}

// OnRestarted sets the callback for when a restart completes.
func (m *Manager) OnRestarted(fn func(generation int)) {
	m.onRestarted = fn
}

// State returns the current state.
func (m *Manager) State() State {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.state
}

// Generation returns the current generation number.
func (m *Manager) Generation() int {
	return m.generation
}

// Stats returns current statistics.
func (m *Manager) Stats() Stats {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	m.stats.CurrentGeneration = m.generation
	m.stats.State = m.state.String()
	return m.stats
}

// RegisterListener registers a listener for hot restart.
func (m *Manager) RegisterListener(name string, ln net.Listener) {
	m.listenerMu.Lock()
	defer m.listenerMu.Unlock()
	m.listeners[name] = ln
}

// GetListener returns a registered listener.
func (m *Manager) GetListener(name string) net.Listener {
	m.listenerMu.RLock()
	defer m.listenerMu.RUnlock()
	return m.listeners[name]
}

// Start starts the hot restart manager.
//
// WARNING: Hot restart is EXPERIMENTAL. Listener file descriptor passing
// (SCM_RIGHTS) is not yet implemented — active connections may be dropped
// during a hot restart. Use in production at your own risk.
func (m *Manager) Start(ctx context.Context) error {
	m.logger.Warn("hot restart is experimental — listener FD passing not yet implemented, connections may drop during restart")

	// Check if we're a child process
	if os.Getenv("LATTICE_HOT_RESTART") == "1" {
		return m.startAsChild(ctx)
	}

	return m.startAsParent(ctx)
}

// startAsParent starts as the parent/original process.
func (m *Manager) startAsParent(ctx context.Context) error {
	// Remove old socket if exists
	os.Remove(m.config.SocketPath)

	// Create Unix socket for IPC
	ln, err := net.Listen("unix", m.config.SocketPath)
	if err != nil {
		return fmt.Errorf("creating IPC socket: %w", err)
	}
	m.serverSock = ln

	// Handle incoming connections from child processes
	go m.acceptConnections(ctx)

	// Handle shutdown signals
	go m.handleSignals(ctx)

	return nil
}

// startAsChild starts as a child process during hot restart.
func (m *Manager) startAsChild(ctx context.Context) error {
	// Connect to parent
	conn, err := net.Dial("unix", m.config.SocketPath)
	if err != nil {
		return fmt.Errorf("connecting to parent: %w", err)
	}
	m.parentConn = conn

	// Perform handshake
	if err := m.performHandshake(); err != nil {
		conn.Close()
		return fmt.Errorf("handshake failed: %w", err)
	}

	// Take over listeners
	if err := m.takeoverListeners(); err != nil {
		conn.Close()
		return fmt.Errorf("listener takeover failed: %w", err)
	}

	// Signal parent to drain
	if err := m.signalParentToDrain(); err != nil {
		return fmt.Errorf("signaling parent: %w", err)
	}

	// Start our own IPC server for future restarts
	return m.startAsParent(ctx)
}

// acceptConnections accepts IPC connections from child processes.
func (m *Manager) acceptConnections(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		conn, err := m.serverSock.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}

		go m.handleChildConnection(ctx, conn)
	}
}

// handleChildConnection handles a connection from a child process.
func (m *Manager) handleChildConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	// Read handshake request
	var msg Message
	decoder := json.NewDecoder(conn)
	if err := decoder.Decode(&msg); err != nil {
		return
	}

	if msg.Type != MsgHandshake {
		return
	}

	// Send handshake response
	response := Message{
		Type:       MsgHandshakeAck,
		Generation: m.generation,
	}
	encoder := json.NewEncoder(conn)
	if err := encoder.Encode(response); err != nil {
		return
	}

	// Wait for takeover request
	if err := decoder.Decode(&msg); err != nil {
		return
	}

	if msg.Type == MsgTakeoverRequest {
		// Send listener info
		m.sendListenerInfo(conn, encoder)

		// Wait for drain signal
		if err := decoder.Decode(&msg); err != nil {
			return
		}

		if msg.Type == MsgDrain {
			m.startDraining(ctx)
		}
	}
}

// performHandshake performs the handshake with the parent process.
func (m *Manager) performHandshake() error {
	encoder := json.NewEncoder(m.parentConn)
	decoder := json.NewDecoder(m.parentConn)

	// Send handshake
	msg := Message{
		Type:       MsgHandshake,
		Generation: m.generation,
	}
	if err := encoder.Encode(msg); err != nil {
		return err
	}

	// Wait for ack
	var response Message
	if err := decoder.Decode(&response); err != nil {
		return err
	}

	if response.Type != MsgHandshakeAck {
		return ErrHandshakeFailed
	}

	return nil
}

// takeoverListeners takes over listeners from the parent process via FD passing.
func (m *Manager) takeoverListeners() error {
	encoder := json.NewEncoder(m.parentConn)
	decoder := json.NewDecoder(m.parentConn)

	// Request takeover
	msg := Message{Type: MsgTakeoverRequest}
	if err := encoder.Encode(msg); err != nil {
		return err
	}

	// Receive listener info (JSON metadata)
	var response Message
	if err := decoder.Decode(&response); err != nil {
		return err
	}

	if response.Type != MsgListenerInfo {
		return errors.New("expected listener info")
	}

	// Receive file descriptors via SCM_RIGHTS
	unixConn, ok := m.parentConn.(*net.UnixConn)
	if !ok {
		m.logger.Warn("IPC connection is not a Unix socket — FD passing unavailable, listeners will re-bind")
		return m.rebindListeners(response.Listeners)
	}

	for _, info := range response.Listeners {
		// Read FD from ancillary data
		buf := make([]byte, 1)
		oob := make([]byte, 24) // space for 1 FD
		_, oobn, _, _, err := unixConn.ReadMsgUnix(buf, oob)
		if err != nil {
			m.logger.Error("failed to receive FD for listener", map[string]any{"listener": info.Name, "error": err.Error()})
			continue
		}

		fds, err := syscall.ParseUnixRights(&syscall.SocketControlMessage{
			Header: syscall.Cmsghdr{},
			Data:   oob[:oobn],
		})
		if err != nil || len(fds) == 0 {
			// Fallback: try to parse raw SCM data
			scms, parseErr := syscall.ParseSocketControlMessage(oob[:oobn])
			if parseErr != nil || len(scms) == 0 {
				m.logger.Warn("no FDs received for listener, re-binding", map[string]any{"listener": info.Name})
				continue
			}
			fds, err = syscall.ParseUnixRights(&scms[0])
			if err != nil || len(fds) == 0 {
				m.logger.Error("failed to parse FDs for listener", map[string]any{"listener": info.Name, "error": err.Error()})
				continue
			}
		}

		// Reconstruct net.Listener from FD
		file := os.NewFile(uintptr(fds[0]), info.Name)
		ln, err := net.FileListener(file)
		file.Close() // FileListener dups the fd
		if err != nil {
			m.logger.Error("failed to create listener from FD", map[string]any{"listener": info.Name, "error": err.Error()})
			continue
		}

		m.listenerMu.Lock()
		m.listeners[info.Name] = ln
		m.listenerMu.Unlock()
		m.logger.Info("took over listener", map[string]any{"listener": info.Name, "address": ln.Addr().String()})
	}

	return nil
}

// rebindListeners creates new listeners when FD passing is not available.
func (m *Manager) rebindListeners(infos []ListenerInfo) error {
	for _, info := range infos {
		ln, err := net.Listen(info.Network, info.Address)
		if err != nil {
			m.logger.Error("failed to re-bind listener", map[string]any{"listener": info.Name, "address": info.Address, "error": err.Error()})
			continue
		}
		m.listenerMu.Lock()
		m.listeners[info.Name] = ln
		m.listenerMu.Unlock()
	}
	return nil
}

// signalParentToDrain signals the parent to start draining.
func (m *Manager) signalParentToDrain() error {
	encoder := json.NewEncoder(m.parentConn)
	msg := Message{Type: MsgDrain}
	return encoder.Encode(msg)
}

// sendListenerInfo sends listener information and file descriptors to the child.
func (m *Manager) sendListenerInfo(conn net.Conn, encoder *json.Encoder) {
	m.listenerMu.RLock()
	defer m.listenerMu.RUnlock()

	info := make([]ListenerInfo, 0, len(m.listeners))
	for name, ln := range m.listeners {
		info = append(info, ListenerInfo{
			Name:    name,
			Address: ln.Addr().String(),
			Network: ln.Addr().Network(),
		})
	}

	// Send JSON metadata
	msg := Message{
		Type:      MsgListenerInfo,
		Listeners: info,
	}
	encoder.Encode(msg)

	// Send file descriptors via SCM_RIGHTS if Unix socket
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		m.logger.Warn("IPC connection is not a Unix socket — FD passing skipped")
		return
	}

	for name, ln := range m.listeners {
		// Try to extract file descriptor from listener
		file, err := listenerToFile(ln)
		if err != nil {
			m.logger.Error("cannot extract FD for listener", map[string]any{"listener": name, "error": err.Error()})
			continue
		}

		// Send FD via ancillary data
		rights := syscall.UnixRights(int(file.Fd()))
		_, _, err = unixConn.WriteMsgUnix([]byte{0}, rights, nil)
		file.Close()
		if err != nil {
			m.logger.Error("failed to send FD for listener", map[string]any{"listener": name, "error": err.Error()})
		}
	}
}

// listenerToFile extracts the underlying file from a net.Listener.
func listenerToFile(ln net.Listener) (*os.File, error) {
	type filer interface {
		File() (*os.File, error)
	}
	if f, ok := ln.(filer); ok {
		return f.File()
	}
	return nil, fmt.Errorf("listener type %T does not support File()", ln)
}

// startDraining initiates the draining process.
func (m *Manager) startDraining(ctx context.Context) {
	m.stateMu.Lock()
	m.state = StateDraining
	m.stateMu.Unlock()

	if m.onDrain != nil {
		m.onDrain()
	}

	// Wait for drain timeout or context cancellation
	drainCtx, cancel := context.WithTimeout(ctx, m.config.DrainTimeout)
	defer cancel()

	<-drainCtx.Done()

	m.startShutdown(ctx)
}

// startShutdown initiates shutdown.
func (m *Manager) startShutdown(ctx context.Context) {
	m.stateMu.Lock()
	m.state = StateShuttingDown
	m.stateMu.Unlock()

	if m.onShutdown != nil {
		m.onShutdown()
	}

	// Close all listeners
	m.listenerMu.Lock()
	for _, ln := range m.listeners {
		ln.Close()
	}
	m.listenerMu.Unlock()

	// Close IPC socket
	if m.serverSock != nil {
		m.serverSock.Close()
	}
}

// handleSignals handles shutdown signals.
func (m *Manager) handleSignals(ctx context.Context) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGINT)

	for {
		select {
		case <-ctx.Done():
			return
		case sig := <-sigChan:
			switch sig {
			case syscall.SIGHUP:
				// Trigger hot restart
				m.triggerRestart()
			case syscall.SIGTERM, syscall.SIGINT:
				// Graceful shutdown
				m.startDraining(ctx)
				return
			}
		}
	}
}

// triggerRestart triggers a hot restart by spawning a new process.
func (m *Manager) triggerRestart() error {
	// Get current executable
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("getting executable: %w", err)
	}

	// Prepare environment
	env := os.Environ()
	env = append(env, "LATTICE_HOT_RESTART=1")
	env = append(env, fmt.Sprintf("LATTICE_GENERATION=%d", m.generation+1))

	// Spawn new process
	attr := &os.ProcAttr{
		Env:   env,
		Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
	}

	process, err := os.StartProcess(executable, os.Args, attr)
	if err != nil {
		return fmt.Errorf("starting new process: %w", err)
	}

	// Update stats
	m.stateMu.Lock()
	m.stats.Restarts++
	m.stats.LastRestartTime = time.Now()
	m.stateMu.Unlock()

	// Detach new process
	process.Release()

	return nil
}

// Shutdown performs a graceful shutdown.
func (m *Manager) Shutdown(ctx context.Context) error {
	shutdownCtx, cancel := context.WithTimeout(ctx, m.config.ShutdownTimeout)
	defer cancel()

	m.startDraining(shutdownCtx)

	select {
	case <-shutdownCtx.Done():
		if errors.Is(shutdownCtx.Err(), context.DeadlineExceeded) {
			return ErrShutdownTimeout
		}
		return shutdownCtx.Err()
	default:
		return nil
	}
}

// Message represents an IPC message.
type Message struct {
	Type       MessageType    `json:"type"`
	Generation int            `json:"generation,omitempty"`
	Listeners  []ListenerInfo `json:"listeners,omitempty"`
	Error      string         `json:"error,omitempty"`
}

// MessageType represents the type of IPC message.
type MessageType string

const (
	MsgHandshake       MessageType = "handshake"
	MsgHandshakeAck    MessageType = "handshake_ack"
	MsgTakeoverRequest MessageType = "takeover_request"
	MsgListenerInfo    MessageType = "listener_info"
	MsgDrain           MessageType = "drain"
	MsgShutdownAck     MessageType = "shutdown_ack"
)

// ListenerInfo contains information about a listener.
type ListenerInfo struct {
	Name    string `json:"name"`
	Address string `json:"address"`
	Network string `json:"network"`
}

// DrainHelper helps manage connection draining.
type DrainHelper struct {
	activeConns int64
	mu          sync.RWMutex
	draining    bool
	drained     bool
	drainCh     chan struct{}
}

// NewDrainHelper creates a new drain helper.
func NewDrainHelper() *DrainHelper {
	return &DrainHelper{
		drainCh: make(chan struct{}, 1),
	}
}

// AddConnection increments the active connection count.
func (d *DrainHelper) AddConnection() {
	d.mu.Lock()
	d.activeConns++
	d.mu.Unlock()
}

// RemoveConnection decrements the active connection count.
func (d *DrainHelper) RemoveConnection() {
	d.mu.Lock()
	d.activeConns--
	if d.draining && d.activeConns == 0 && !d.drained {
		d.drained = true
		select {
		case d.drainCh <- struct{}{}:
		default:
		}
	}
	d.mu.Unlock()
}

// ActiveConnections returns the number of active connections.
func (d *DrainHelper) ActiveConnections() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.activeConns
}

// StartDraining starts the draining process.
func (d *DrainHelper) StartDraining() {
	d.mu.Lock()
	d.draining = true
	if d.activeConns == 0 && !d.drained {
		d.drained = true
		select {
		case d.drainCh <- struct{}{}:
		default:
		}
	}
	d.mu.Unlock()
}

// WaitForDrain waits for all connections to drain.
func (d *DrainHelper) WaitForDrain(ctx context.Context) error {
	d.mu.RLock()
	if d.drained {
		d.mu.RUnlock()
		return nil
	}
	d.mu.RUnlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.drainCh:
		return nil
	}
}

// IsDraining returns whether draining is in progress.
func (d *DrainHelper) IsDraining() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.draining
}

// GracefulListener wraps a net.Listener with graceful shutdown support.
type GracefulListener struct {
	net.Listener
	drain   *DrainHelper
	closing bool
	mu      sync.Mutex
}

// NewGracefulListener creates a new graceful listener.
func NewGracefulListener(ln net.Listener, drain *DrainHelper) *GracefulListener {
	return &GracefulListener{
		Listener: ln,
		drain:    drain,
	}
}

// Accept wraps the underlying Accept with connection tracking.
func (l *GracefulListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		return nil, net.ErrClosed
	}
	l.mu.Unlock()

	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	l.drain.AddConnection()
	return &gracefulConn{
		Conn:  conn,
		drain: l.drain,
	}, nil
}

// Close closes the listener.
func (l *GracefulListener) Close() error {
	l.mu.Lock()
	l.closing = true
	l.mu.Unlock()
	return l.Listener.Close()
}

// gracefulConn wraps a net.Conn with connection tracking.
type gracefulConn struct {
	net.Conn
	drain  *DrainHelper
	closed bool
	mu     sync.Mutex
}

// Close closes the connection and updates tracking.
func (c *gracefulConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	c.drain.RemoveConnection()
	return c.Conn.Close()
}

// HealthChecker checks hot restart health.
type HealthChecker struct {
	manager *Manager
}

// NewHealthChecker creates a new health checker.
func NewHealthChecker(manager *Manager) *HealthChecker {
	return &HealthChecker{manager: manager}
}

// IsHealthy returns whether the service is healthy.
func (h *HealthChecker) IsHealthy() bool {
	state := h.manager.State()
	return state == StateRunning
}

// IsReady returns whether the service is ready.
func (h *HealthChecker) IsReady() bool {
	state := h.manager.State()
	return state == StateRunning || state == StateDraining
}
