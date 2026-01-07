// Package ebpf provides eBPF-based acceleration for the Lattice proxy.
// It enables kernel-level load balancing, packet filtering, and metrics collection.
// Note: This package requires Linux with eBPF support (kernel 4.15+).
package ebpf

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ErrNotSupported is returned when eBPF is not available.
var ErrNotSupported = errors.New("eBPF not supported on this platform")

// Accelerator provides eBPF-based acceleration.
type Accelerator struct {
	config     *AcceleratorConfig
	programs   map[string]*Program
	maps       map[string]*Map
	stats      *AcceleratorStats
	mu         sync.RWMutex
	running    atomic.Bool
	supported  bool
}

// AcceleratorConfig configures the eBPF accelerator.
type AcceleratorConfig struct {
	// EnableSocketLB enables socket-level load balancing
	EnableSocketLB bool

	// EnableXDP enables XDP for fast packet processing
	EnableXDP bool

	// EnableTracing enables eBPF-based tracing
	EnableTracing bool

	// XDPMode specifies the XDP attachment mode
	XDPMode XDPMode

	// Interfaces to attach programs to
	Interfaces []string

	// MapSize is the size of eBPF maps
	MapSize int

	// ProgramPaths are paths to compiled eBPF programs
	ProgramPaths map[string]string
}

// XDPMode specifies how XDP programs are attached.
type XDPMode string

const (
	XDPModeNative  XDPMode = "native"  // Hardware offload (fastest)
	XDPModeDriver  XDPMode = "driver"  // Driver mode
	XDPModeGeneric XDPMode = "generic" // Generic/SKB mode (slowest)
)

// DefaultAcceleratorConfig returns default configuration.
func DefaultAcceleratorConfig() *AcceleratorConfig {
	return &AcceleratorConfig{
		EnableSocketLB: true,
		EnableXDP:      false, // Requires specific hardware
		EnableTracing:  true,
		XDPMode:        XDPModeGeneric,
		Interfaces:     []string{"eth0"},
		MapSize:        65536,
	}
}

// Program represents a loaded eBPF program.
type Program struct {
	Name       string
	Type       ProgramType
	Attached   bool
	AttachPoint string
	Stats      ProgramStats
}

// ProgramType represents the type of eBPF program.
type ProgramType string

const (
	ProgramTypeSocketFilter  ProgramType = "socket_filter"
	ProgramTypeKProbe        ProgramType = "kprobe"
	ProgramTypeTracepoint    ProgramType = "tracepoint"
	ProgramTypeXDP           ProgramType = "xdp"
	ProgramTypeSchedCLS      ProgramType = "sched_cls"
	ProgramTypeCgroupSock    ProgramType = "cgroup_sock"
	ProgramTypeCgroupSockAddr ProgramType = "cgroup_sock_addr"
)

// ProgramStats contains program statistics.
type ProgramStats struct {
	RunCount   atomic.Int64
	RunTimeNs  atomic.Int64
	BytesProcessed atomic.Int64
}

// Map represents an eBPF map.
type Map struct {
	Name     string
	Type     MapType
	KeySize  int
	ValSize  int
	MaxEntries int
	entries  map[string][]byte
	mu       sync.RWMutex
}

// MapType represents the type of eBPF map.
type MapType string

const (
	MapTypeHash       MapType = "hash"
	MapTypeArray      MapType = "array"
	MapTypeLRUHash    MapType = "lru_hash"
	MapTypePerCPUHash MapType = "per_cpu_hash"
	MapTypeLPMTrie    MapType = "lpm_trie"
	MapTypeRingBuf    MapType = "ringbuf"
)

// AcceleratorStats tracks accelerator statistics.
type AcceleratorStats struct {
	PacketsProcessed  atomic.Int64
	BytesProcessed    atomic.Int64
	ConnectionsSteered atomic.Int64
	XDPDrops          atomic.Int64
	XDPPasses         atomic.Int64
	XDPRedirects      atomic.Int64
	MapUpdates        atomic.Int64
	MapLookups        atomic.Int64
	ProgramErrors     atomic.Int64
}

// NewAccelerator creates a new eBPF accelerator.
func NewAccelerator(config *AcceleratorConfig) (*Accelerator, error) {
	if config == nil {
		config = DefaultAcceleratorConfig()
	}

	a := &Accelerator{
		config:    config,
		programs:  make(map[string]*Program),
		maps:      make(map[string]*Map),
		stats:     &AcceleratorStats{},
		supported: runtime.GOOS == "linux",
	}

	return a, nil
}

// IsSupported returns true if eBPF is supported.
func (a *Accelerator) IsSupported() bool {
	return a.supported
}

// Start starts the eBPF accelerator.
func (a *Accelerator) Start(ctx context.Context) error {
	if !a.supported {
		return ErrNotSupported
	}

	if a.running.Load() {
		return errors.New("accelerator already running")
	}

	a.running.Store(true)

	// Initialize maps
	if err := a.initializeMaps(); err != nil {
		return fmt.Errorf("failed to initialize maps: %w", err)
	}

	// Load and attach programs
	if a.config.EnableSocketLB {
		if err := a.attachSocketLB(); err != nil {
			return fmt.Errorf("failed to attach socket LB: %w", err)
		}
	}

	if a.config.EnableXDP {
		if err := a.attachXDP(); err != nil {
			return fmt.Errorf("failed to attach XDP: %w", err)
		}
	}

	if a.config.EnableTracing {
		if err := a.attachTracing(); err != nil {
			return fmt.Errorf("failed to attach tracing: %w", err)
		}
	}

	// Start stats collection
	go a.collectStats(ctx)

	return nil
}

// Stop stops the eBPF accelerator.
func (a *Accelerator) Stop() error {
	if !a.running.Load() {
		return nil
	}

	a.running.Store(false)

	// Detach programs
	for name, prog := range a.programs {
		if prog.Attached {
			// In real implementation, would detach from kernel
			prog.Attached = false
			delete(a.programs, name)
		}
	}

	return nil
}

// initializeMaps initializes eBPF maps.
func (a *Accelerator) initializeMaps() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Service map for load balancing
	a.maps["services"] = &Map{
		Name:       "services",
		Type:       MapTypeHash,
		KeySize:    16, // service ID
		ValSize:    64, // service config
		MaxEntries: a.config.MapSize,
		entries:    make(map[string][]byte),
	}

	// Backend map
	a.maps["backends"] = &Map{
		Name:       "backends",
		Type:       MapTypeHash,
		KeySize:    16, // backend ID
		ValSize:    32, // backend address
		MaxEntries: a.config.MapSize,
		entries:    make(map[string][]byte),
	}

	// Connection tracking map
	a.maps["connections"] = &Map{
		Name:       "connections",
		Type:       MapTypeLRUHash,
		KeySize:    36, // 5-tuple
		ValSize:    24, // connection state
		MaxEntries: a.config.MapSize,
		entries:    make(map[string][]byte),
	}

	// Metrics map
	a.maps["metrics"] = &Map{
		Name:       "metrics",
		Type:       MapTypePerCPUHash,
		KeySize:    8,  // metric key
		ValSize:    16, // counters
		MaxEntries: 1024,
		entries:    make(map[string][]byte),
	}

	return nil
}

// attachSocketLB attaches socket-level load balancing.
func (a *Accelerator) attachSocketLB() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	prog := &Program{
		Name:        "sock_lb",
		Type:        ProgramTypeCgroupSockAddr,
		AttachPoint: "/sys/fs/cgroup/unified",
	}

	// In real implementation, would:
	// 1. Load compiled BPF program
	// 2. Attach to cgroup for connect4/connect6
	// 3. Handle socket redirects

	prog.Attached = true
	a.programs["sock_lb"] = prog

	return nil
}

// attachXDP attaches XDP programs for fast packet processing.
func (a *Accelerator) attachXDP() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	for _, iface := range a.config.Interfaces {
		prog := &Program{
			Name:        fmt.Sprintf("xdp_%s", iface),
			Type:        ProgramTypeXDP,
			AttachPoint: iface,
		}

		// In real implementation, would:
		// 1. Load XDP program
		// 2. Attach to interface with specified mode
		// 3. Handle packet steering

		prog.Attached = true
		a.programs[prog.Name] = prog
	}

	return nil
}

// attachTracing attaches tracing programs.
func (a *Accelerator) attachTracing() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	// TCP connect tracing
	tcpConnect := &Program{
		Name:        "trace_tcp_connect",
		Type:        ProgramTypeKProbe,
		AttachPoint: "tcp_connect",
	}
	tcpConnect.Attached = true
	a.programs["trace_tcp_connect"] = tcpConnect

	// TCP close tracing
	tcpClose := &Program{
		Name:        "trace_tcp_close",
		Type:        ProgramTypeKProbe,
		AttachPoint: "tcp_close",
	}
	tcpClose.Attached = true
	a.programs["trace_tcp_close"] = tcpClose

	return nil
}

// collectStats collects statistics from eBPF maps.
func (a *Accelerator) collectStats(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !a.running.Load() {
				return
			}
			// In real implementation, would read from metrics map
			// and update stats
		}
	}
}

// AddService adds a service to the eBPF maps for load balancing.
func (a *Accelerator) AddService(svc *Service) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	svcMap, ok := a.maps["services"]
	if !ok {
		return errors.New("services map not initialized")
	}

	key := svc.Key()
	value := svc.Encode()

	svcMap.mu.Lock()
	svcMap.entries[string(key)] = value
	svcMap.mu.Unlock()

	a.stats.MapUpdates.Add(1)
	return nil
}

// RemoveService removes a service from the eBPF maps.
func (a *Accelerator) RemoveService(svcID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	svcMap, ok := a.maps["services"]
	if !ok {
		return errors.New("services map not initialized")
	}

	svcMap.mu.Lock()
	delete(svcMap.entries, svcID)
	svcMap.mu.Unlock()

	a.stats.MapUpdates.Add(1)
	return nil
}

// AddBackend adds a backend to the eBPF maps.
func (a *Accelerator) AddBackend(backend *Backend) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	backendMap, ok := a.maps["backends"]
	if !ok {
		return errors.New("backends map not initialized")
	}

	key := backend.Key()
	value := backend.Encode()

	backendMap.mu.Lock()
	backendMap.entries[string(key)] = value
	backendMap.mu.Unlock()

	a.stats.MapUpdates.Add(1)
	return nil
}

// RemoveBackend removes a backend from the eBPF maps.
func (a *Accelerator) RemoveBackend(backendID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	backendMap, ok := a.maps["backends"]
	if !ok {
		return errors.New("backends map not initialized")
	}

	backendMap.mu.Lock()
	delete(backendMap.entries, backendID)
	backendMap.mu.Unlock()

	a.stats.MapUpdates.Add(1)
	return nil
}

// Service represents a service for eBPF load balancing.
type Service struct {
	ID       string
	VIP      net.IP
	Port     uint16
	Protocol uint8 // TCP=6, UDP=17
	Backends []string
	LBType   LBType
}

// LBType specifies the load balancing algorithm.
type LBType uint8

const (
	LBTypeRoundRobin LBType = iota
	LBTypeRandom
	LBTypeMaglev
	LBTypeSourceHash
)

// Key returns the map key for this service.
func (s *Service) Key() []byte {
	key := make([]byte, 16)
	copy(key[0:4], s.VIP.To4())
	binary.BigEndian.PutUint16(key[4:6], s.Port)
	key[6] = s.Protocol
	return key
}

// Encode encodes the service for the eBPF map.
func (s *Service) Encode() []byte {
	value := make([]byte, 64)
	copy(value[0:16], []byte(s.ID))
	value[16] = byte(s.LBType)
	value[17] = byte(len(s.Backends))
	// Additional fields would include backend indices, flags, etc.
	return value
}

// Backend represents a backend for eBPF load balancing.
type Backend struct {
	ID       string
	Address  net.IP
	Port     uint16
	Weight   uint16
	Healthy  bool
}

// Key returns the map key for this backend.
func (b *Backend) Key() []byte {
	key := make([]byte, 16)
	copy(key[0:16], []byte(b.ID))
	return key
}

// Encode encodes the backend for the eBPF map.
func (b *Backend) Encode() []byte {
	value := make([]byte, 32)
	copy(value[0:4], b.Address.To4())
	binary.BigEndian.PutUint16(value[4:6], b.Port)
	binary.BigEndian.PutUint16(value[6:8], b.Weight)
	if b.Healthy {
		value[8] = 1
	}
	return value
}

// GetStats returns accelerator statistics.
func (a *Accelerator) GetStats() AcceleratorStatsSnapshot {
	return AcceleratorStatsSnapshot{
		PacketsProcessed:   a.stats.PacketsProcessed.Load(),
		BytesProcessed:     a.stats.BytesProcessed.Load(),
		ConnectionsSteered: a.stats.ConnectionsSteered.Load(),
		XDPDrops:           a.stats.XDPDrops.Load(),
		XDPPasses:          a.stats.XDPPasses.Load(),
		XDPRedirects:       a.stats.XDPRedirects.Load(),
		MapUpdates:         a.stats.MapUpdates.Load(),
		MapLookups:         a.stats.MapLookups.Load(),
		ProgramErrors:      a.stats.ProgramErrors.Load(),
	}
}

// AcceleratorStatsSnapshot is a point-in-time snapshot.
type AcceleratorStatsSnapshot struct {
	PacketsProcessed   int64
	BytesProcessed     int64
	ConnectionsSteered int64
	XDPDrops           int64
	XDPPasses          int64
	XDPRedirects       int64
	MapUpdates         int64
	MapLookups         int64
	ProgramErrors      int64
}

// GetPrograms returns information about loaded programs.
func (a *Accelerator) GetPrograms() []*ProgramInfo {
	a.mu.RLock()
	defer a.mu.RUnlock()

	infos := make([]*ProgramInfo, 0, len(a.programs))
	for _, prog := range a.programs {
		infos = append(infos, &ProgramInfo{
			Name:        prog.Name,
			Type:        string(prog.Type),
			Attached:    prog.Attached,
			AttachPoint: prog.AttachPoint,
			RunCount:    prog.Stats.RunCount.Load(),
			RunTimeNs:   prog.Stats.RunTimeNs.Load(),
		})
	}
	return infos
}

// ProgramInfo contains information about a loaded program.
type ProgramInfo struct {
	Name        string
	Type        string
	Attached    bool
	AttachPoint string
	RunCount    int64
	RunTimeNs   int64
}

// GetMaps returns information about eBPF maps.
func (a *Accelerator) GetMaps() []*MapInfo {
	a.mu.RLock()
	defer a.mu.RUnlock()

	infos := make([]*MapInfo, 0, len(a.maps))
	for _, m := range a.maps {
		m.mu.RLock()
		entryCount := len(m.entries)
		m.mu.RUnlock()

		infos = append(infos, &MapInfo{
			Name:       m.Name,
			Type:       string(m.Type),
			KeySize:    m.KeySize,
			ValSize:    m.ValSize,
			MaxEntries: m.MaxEntries,
			CurEntries: entryCount,
		})
	}
	return infos
}

// MapInfo contains information about an eBPF map.
type MapInfo struct {
	Name       string
	Type       string
	KeySize    int
	ValSize    int
	MaxEntries int
	CurEntries int
}

// XDPAction represents an XDP action.
type XDPAction uint32

const (
	XDPAborted  XDPAction = 0
	XDPDrop     XDPAction = 1
	XDPPass     XDPAction = 2
	XDPTX       XDPAction = 3
	XDPRedirect XDPAction = 4
)

// SimulatePacket simulates processing a packet (for testing).
func (a *Accelerator) SimulatePacket(srcIP, dstIP net.IP, srcPort, dstPort uint16, protocol uint8) XDPAction {
	if !a.running.Load() {
		return XDPPass
	}

	a.stats.PacketsProcessed.Add(1)

	// Check if this matches a service
	a.mu.RLock()
	svcMap := a.maps["services"]
	a.mu.RUnlock()

	if svcMap == nil {
		return XDPPass
	}

	key := make([]byte, 16)
	copy(key[0:4], dstIP.To4())
	binary.BigEndian.PutUint16(key[4:6], dstPort)
	key[6] = protocol

	svcMap.mu.RLock()
	_, found := svcMap.entries[string(key)]
	svcMap.mu.RUnlock()

	a.stats.MapLookups.Add(1)

	if found {
		// Would redirect to a backend
		a.stats.XDPRedirects.Add(1)
		a.stats.ConnectionsSteered.Add(1)
		return XDPRedirect
	}

	a.stats.XDPPasses.Add(1)
	return XDPPass
}

// ConnectionTracker tracks connections through eBPF.
type ConnectionTracker struct {
	accelerator *Accelerator
}

// NewConnectionTracker creates a new connection tracker.
func NewConnectionTracker(acc *Accelerator) *ConnectionTracker {
	return &ConnectionTracker{accelerator: acc}
}

// TrackConnection adds a connection to the tracking map.
func (ct *ConnectionTracker) TrackConnection(conn *Connection) error {
	ct.accelerator.mu.Lock()
	defer ct.accelerator.mu.Unlock()

	connMap, ok := ct.accelerator.maps["connections"]
	if !ok {
		return errors.New("connections map not initialized")
	}

	key := conn.Key()
	value := conn.Encode()

	connMap.mu.Lock()
	connMap.entries[string(key)] = value
	connMap.mu.Unlock()

	ct.accelerator.stats.MapUpdates.Add(1)
	return nil
}

// Connection represents a tracked connection.
type Connection struct {
	SrcIP    net.IP
	DstIP    net.IP
	SrcPort  uint16
	DstPort  uint16
	Protocol uint8
	State    ConnState
}

// ConnState represents connection state.
type ConnState uint8

const (
	ConnStateNew ConnState = iota
	ConnStateEstablished
	ConnStateClosing
	ConnStateClosed
)

// Key returns the map key for this connection.
func (c *Connection) Key() []byte {
	key := make([]byte, 36)
	copy(key[0:16], c.SrcIP.To16())
	copy(key[16:32], c.DstIP.To16())
	binary.BigEndian.PutUint16(key[32:34], c.SrcPort)
	binary.BigEndian.PutUint16(key[34:36], c.DstPort)
	return key
}

// Encode encodes the connection state.
func (c *Connection) Encode() []byte {
	value := make([]byte, 24)
	value[0] = byte(c.State)
	value[1] = c.Protocol
	// Additional state: timestamps, NAT info, etc.
	return value
}

// MaglevHash implements Maglev consistent hashing for eBPF.
type MaglevHash struct {
	lookupTable []int
	backends    []string
	tableSize   int
}

// NewMaglevHash creates a new Maglev hash table.
func NewMaglevHash(backends []string, tableSize int) *MaglevHash {
	m := &MaglevHash{
		lookupTable: make([]int, tableSize),
		backends:    backends,
		tableSize:   tableSize,
	}
	m.populate()
	return m
}

// populate builds the lookup table using Maglev algorithm.
func (m *MaglevHash) populate() {
	n := len(m.backends)
	if n == 0 {
		return
	}

	// Initialize all entries as empty
	for i := range m.lookupTable {
		m.lookupTable[i] = -1
	}

	// Compute permutation for each backend
	permutations := make([][]int, n)
	for i, backend := range m.backends {
		permutations[i] = m.computePermutation(backend)
	}

	// Fill the table
	next := make([]int, n)
	filled := 0

	for filled < m.tableSize {
		for i := 0; i < n; i++ {
			for {
				idx := permutations[i][next[i]]
				next[i]++
				if m.lookupTable[idx] == -1 {
					m.lookupTable[idx] = i
					filled++
					break
				}
				if next[i] >= m.tableSize {
					break
				}
			}
		}
	}
}

// computePermutation computes the permutation sequence for a backend.
func (m *MaglevHash) computePermutation(backend string) []int {
	// Simple hash-based permutation
	h1 := hashString(backend)
	h2 := hashString(backend + "salt")

	offset := h1 % uint64(m.tableSize)
	skip := (h2 % uint64(m.tableSize-1)) + 1

	perm := make([]int, m.tableSize)
	for i := 0; i < m.tableSize; i++ {
		perm[i] = int((offset + uint64(i)*skip) % uint64(m.tableSize))
	}
	return perm
}

// hashString computes a simple hash of a string.
func hashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// Lookup finds the backend for a given key.
func (m *MaglevHash) Lookup(key uint64) int {
	if len(m.backends) == 0 {
		return -1
	}
	return m.lookupTable[key%uint64(m.tableSize)]
}

// GetBackend returns the backend name for a given key.
func (m *MaglevHash) GetBackend(key uint64) string {
	idx := m.Lookup(key)
	if idx < 0 || idx >= len(m.backends) {
		return ""
	}
	return m.backends[idx]
}
