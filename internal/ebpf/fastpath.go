package ebpf

import (
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// XDPFastPathConfig configures the XDP fast path for health checks.
type XDPFastPathConfig struct {
	// Enabled activates XDP fast path processing.
	Enabled bool
	// HealthCheckPort is the port for fast-path health checks.
	HealthCheckPort uint16
	// HealthCheckPath is the HTTP path for health checks.
	HealthCheckPath string
	// ResponseBody is the pre-built health check response.
	ResponseBody []byte
	// EnableSameNodeBypass bypasses the proxy for same-node traffic.
	EnableSameNodeBypass bool
	// LocalAddresses are the node's local addresses.
	LocalAddresses []net.IP
}

// DefaultXDPFastPathConfig returns default XDP fast path config.
func DefaultXDPFastPathConfig() *XDPFastPathConfig {
	return &XDPFastPathConfig{
		Enabled:              true,
		HealthCheckPort:      15021,
		HealthCheckPath:      "/healthz/ready",
		ResponseBody:         []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK"),
		EnableSameNodeBypass: true,
	}
}

// XDPFastPath implements XDP-accelerated fast path for health checks
// and same-node traffic optimization.
type XDPFastPath struct {
	config      *XDPFastPathConfig
	accelerator *Accelerator
	localIPs    map[string]bool
	stats       *FastPathStats
	mu          sync.RWMutex
}

// FastPathStats tracks fast path statistics.
type FastPathStats struct {
	HealthChecksFastPath atomic.Int64
	SameNodeBypasses     atomic.Int64
	PacketsInspected     atomic.Int64
	PacketsFastPathed    atomic.Int64
	BytesSaved           atomic.Int64
	AvgLatencyNs         atomic.Int64
}

// NewXDPFastPath creates a new XDP fast path handler.
func NewXDPFastPath(config *XDPFastPathConfig, accelerator *Accelerator) *XDPFastPath {
	if config == nil {
		config = DefaultXDPFastPathConfig()
	}
	localIPs := make(map[string]bool)
	for _, ip := range config.LocalAddresses {
		localIPs[ip.String()] = true
	}
	return &XDPFastPath{
		config:      config,
		accelerator: accelerator,
		localIPs:    localIPs,
		stats:       &FastPathStats{},
	}
}

// ProcessPacket processes a packet through the XDP fast path.
// Returns true if the packet was handled (fast-pathed), false otherwise.
func (fp *XDPFastPath) ProcessPacket(srcIP, dstIP net.IP, srcPort, dstPort uint16, protocol uint8, payload []byte) (XDPAction, bool) {
	fp.stats.PacketsInspected.Add(1)

	// Fast-path health checks
	if fp.config.Enabled && dstPort == fp.config.HealthCheckPort && protocol == 6 {
		fp.stats.HealthChecksFastPath.Add(1)
		fp.stats.PacketsFastPathed.Add(1)
		fp.stats.BytesSaved.Add(int64(len(fp.config.ResponseBody)))
		return XDPTX, true
	}

	// Same-node bypass: if source and dest are on the same node, redirect directly
	if fp.config.EnableSameNodeBypass {
		if fp.isLocalAddress(srcIP) && fp.isLocalAddress(dstIP) {
			fp.stats.SameNodeBypasses.Add(1)
			fp.stats.PacketsFastPathed.Add(1)
			return XDPRedirect, true
		}
	}

	return XDPPass, false
}

func (fp *XDPFastPath) isLocalAddress(ip net.IP) bool {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	return fp.localIPs[ip.String()]
}

// AddLocalAddress adds a local address for same-node detection.
func (fp *XDPFastPath) AddLocalAddress(ip net.IP) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.localIPs[ip.String()] = true
}

// RemoveLocalAddress removes a local address.
func (fp *XDPFastPath) RemoveLocalAddress(ip net.IP) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	delete(fp.localIPs, ip.String())
}

// GetStats returns fast path statistics.
func (fp *XDPFastPath) GetStats() map[string]int64 {
	return map[string]int64{
		"health_checks_fast_path": fp.stats.HealthChecksFastPath.Load(),
		"same_node_bypasses":      fp.stats.SameNodeBypasses.Load(),
		"packets_inspected":       fp.stats.PacketsInspected.Load(),
		"packets_fast_pathed":     fp.stats.PacketsFastPathed.Load(),
		"bytes_saved":             fp.stats.BytesSaved.Load(),
	}
}

// KernelConnectionTracker provides kernel-level connection tracking
// with enhanced visibility into TCP state.
type KernelConnectionTracker struct {
	accelerator *Accelerator
	connections sync.Map // connKey -> *TrackedConnection
	stats       *KernelConnStats
}

// TrackedConnection represents a connection tracked at the kernel level.
type TrackedConnection struct {
	SrcIP       net.IP       `json:"src_ip"`
	DstIP       net.IP       `json:"dst_ip"`
	SrcPort     uint16       `json:"src_port"`
	DstPort     uint16       `json:"dst_port"`
	Protocol    uint8        `json:"protocol"`
	State       ConnState    `json:"state"`
	BytesSent   atomic.Int64 `json:"bytes_sent"`
	BytesRecv   atomic.Int64 `json:"bytes_recv"`
	PacketsSent atomic.Int64 `json:"packets_sent"`
	PacketsRecv atomic.Int64 `json:"packets_recv"`
	StartTime   time.Time    `json:"start_time"`
	LastSeen    atomic.Int64 `json:"last_seen"` // unix nano
	RTTNs       atomic.Int64 `json:"rtt_ns"`
	Retransmits atomic.Int64 `json:"retransmits"`
	ServiceName string       `json:"service_name,omitempty"`
}

// KernelConnStats tracks kernel connection tracking stats.
type KernelConnStats struct {
	ActiveConnections atomic.Int64
	TotalConnections  atomic.Int64
	ClosedConnections atomic.Int64
	RetransmitEvents  atomic.Int64
	BytesTracked      atomic.Int64
}

// NewKernelConnectionTracker creates a new kernel connection tracker.
func NewKernelConnectionTracker(accelerator *Accelerator) *KernelConnectionTracker {
	return &KernelConnectionTracker{
		accelerator: accelerator,
		stats:       &KernelConnStats{},
	}
}

// TrackNewConnection starts tracking a new connection.
func (kct *KernelConnectionTracker) TrackNewConnection(srcIP, dstIP net.IP, srcPort, dstPort uint16, protocol uint8) *TrackedConnection {
	conn := &TrackedConnection{
		SrcIP:     srcIP,
		DstIP:     dstIP,
		SrcPort:   srcPort,
		DstPort:   dstPort,
		Protocol:  protocol,
		State:     ConnStateNew,
		StartTime: time.Now(),
	}
	conn.LastSeen.Store(time.Now().UnixNano())

	key := connKey(srcIP, dstIP, srcPort, dstPort)
	kct.connections.Store(key, conn)
	kct.stats.ActiveConnections.Add(1)
	kct.stats.TotalConnections.Add(1)

	// Also track in eBPF accelerator
	if kct.accelerator != nil {
		_ = kct.accelerator.AddBackend(&Backend{
			ID:      key,
			Address: dstIP,
			Port:    dstPort,
			Healthy: true,
		})
	}

	return conn
}

// UpdateConnection updates connection state and metrics.
func (kct *KernelConnectionTracker) UpdateConnection(srcIP, dstIP net.IP, srcPort, dstPort uint16, state ConnState, bytesSent, bytesRecv int64) {
	key := connKey(srcIP, dstIP, srcPort, dstPort)
	v, ok := kct.connections.Load(key)
	if !ok {
		return
	}

	conn := v.(*TrackedConnection)
	conn.State = state
	conn.BytesSent.Add(bytesSent)
	conn.BytesRecv.Add(bytesRecv)
	conn.LastSeen.Store(time.Now().UnixNano())
	kct.stats.BytesTracked.Add(bytesSent + bytesRecv)

	if state == ConnStateClosed {
		kct.stats.ActiveConnections.Add(-1)
		kct.stats.ClosedConnections.Add(1)
	}
}

// RecordRetransmit records a TCP retransmit event.
func (kct *KernelConnectionTracker) RecordRetransmit(srcIP, dstIP net.IP, srcPort, dstPort uint16) {
	key := connKey(srcIP, dstIP, srcPort, dstPort)
	v, ok := kct.connections.Load(key)
	if !ok {
		return
	}

	conn := v.(*TrackedConnection)
	conn.Retransmits.Add(1)
	kct.stats.RetransmitEvents.Add(1)
}

// UpdateRTT updates the measured RTT for a connection.
func (kct *KernelConnectionTracker) UpdateRTT(srcIP, dstIP net.IP, srcPort, dstPort uint16, rttNs int64) {
	key := connKey(srcIP, dstIP, srcPort, dstPort)
	v, ok := kct.connections.Load(key)
	if !ok {
		return
	}

	conn := v.(*TrackedConnection)
	conn.RTTNs.Store(rttNs)
}

// GetConnection returns a tracked connection.
func (kct *KernelConnectionTracker) GetConnection(srcIP, dstIP net.IP, srcPort, dstPort uint16) (*TrackedConnection, bool) {
	key := connKey(srcIP, dstIP, srcPort, dstPort)
	v, ok := kct.connections.Load(key)
	if !ok {
		return nil, false
	}
	return v.(*TrackedConnection), true
}

// GetActiveConnections returns all active connections.
func (kct *KernelConnectionTracker) GetActiveConnections() []*TrackedConnection {
	var result []*TrackedConnection
	kct.connections.Range(func(_, value any) bool {
		conn := value.(*TrackedConnection)
		if conn.State != ConnStateClosed {
			result = append(result, conn)
		}
		return true
	})
	return result
}

// CleanupStale removes connections not seen since the cutoff.
func (kct *KernelConnectionTracker) CleanupStale(maxAge time.Duration) int {
	cutoff := time.Now().Add(-maxAge).UnixNano()
	removed := 0

	kct.connections.Range(func(key, value any) bool {
		conn := value.(*TrackedConnection)
		if conn.LastSeen.Load() < cutoff {
			kct.connections.Delete(key)
			if conn.State != ConnStateClosed {
				kct.stats.ActiveConnections.Add(-1)
			}
			removed++
		}
		return true
	})

	return removed
}

// GetStats returns kernel connection tracking stats.
func (kct *KernelConnectionTracker) GetStats() map[string]int64 {
	return map[string]int64{
		"active_connections": kct.stats.ActiveConnections.Load(),
		"total_connections":  kct.stats.TotalConnections.Load(),
		"closed_connections": kct.stats.ClosedConnections.Load(),
		"retransmit_events":  kct.stats.RetransmitEvents.Load(),
		"bytes_tracked":      kct.stats.BytesTracked.Load(),
	}
}

// PerformanceMetricsPipeline aggregates eBPF performance metrics.
type PerformanceMetricsPipeline struct {
	accelerator  *Accelerator
	fastPath     *XDPFastPath
	connTracker  *KernelConnectionTracker
	snapshots    []MetricsSnapshot
	mu           sync.Mutex
	maxSnapshots int
}

// MetricsSnapshot is a point-in-time snapshot of eBPF metrics.
type MetricsSnapshot struct {
	Timestamp         time.Time `json:"timestamp"`
	PacketsProcessed  int64     `json:"packets_processed"`
	BytesProcessed    int64     `json:"bytes_processed"`
	ActiveConnections int64     `json:"active_connections"`
	FastPathHits      int64     `json:"fast_path_hits"`
	SameNodeBypasses  int64     `json:"same_node_bypasses"`
	XDPDrops          int64     `json:"xdp_drops"`
	XDPPasses         int64     `json:"xdp_passes"`
	XDPRedirects      int64     `json:"xdp_redirects"`
	MapUpdates        int64     `json:"map_updates"`
	CPUSavingsPct     float64   `json:"cpu_savings_pct"`
}

// NewPerformanceMetricsPipeline creates a new metrics pipeline.
func NewPerformanceMetricsPipeline(acc *Accelerator, fp *XDPFastPath, ct *KernelConnectionTracker) *PerformanceMetricsPipeline {
	return &PerformanceMetricsPipeline{
		accelerator:  acc,
		fastPath:     fp,
		connTracker:  ct,
		snapshots:    make([]MetricsSnapshot, 0, 3600),
		maxSnapshots: 3600, // 1 hour at 1/s
	}
}

// Capture captures a metrics snapshot.
func (pmp *PerformanceMetricsPipeline) Capture() MetricsSnapshot {
	accStats := pmp.accelerator.GetStats()
	fpStats := pmp.fastPath.GetStats()
	ctStats := pmp.connTracker.GetStats()

	totalPackets := accStats.PacketsProcessed
	fastPathed := fpStats["packets_fast_pathed"]
	bypassed := fpStats["same_node_bypasses"]

	// Estimate CPU savings from fast-pathing
	cpuSavings := 0.0
	if totalPackets > 0 {
		cpuSavings = float64(fastPathed+bypassed) / float64(totalPackets+fastPathed+bypassed) * 100.0
	}

	snapshot := MetricsSnapshot{
		Timestamp:         time.Now(),
		PacketsProcessed:  totalPackets,
		BytesProcessed:    accStats.BytesProcessed,
		ActiveConnections: ctStats["active_connections"],
		FastPathHits:      fpStats["health_checks_fast_path"],
		SameNodeBypasses:  bypassed,
		XDPDrops:          accStats.XDPDrops,
		XDPPasses:         accStats.XDPPasses,
		XDPRedirects:      accStats.XDPRedirects,
		MapUpdates:        accStats.MapUpdates,
		CPUSavingsPct:     cpuSavings,
	}

	pmp.mu.Lock()
	pmp.snapshots = append(pmp.snapshots, snapshot)
	if len(pmp.snapshots) > pmp.maxSnapshots {
		pmp.snapshots = pmp.snapshots[len(pmp.snapshots)-pmp.maxSnapshots:]
	}
	pmp.mu.Unlock()

	return snapshot
}

// GetSnapshots returns captured snapshots within a time range.
func (pmp *PerformanceMetricsPipeline) GetSnapshots(since time.Time) []MetricsSnapshot {
	pmp.mu.Lock()
	defer pmp.mu.Unlock()

	var result []MetricsSnapshot
	for _, s := range pmp.snapshots {
		if s.Timestamp.After(since) {
			result = append(result, s)
		}
	}
	return result
}

func connKey(srcIP, dstIP net.IP, srcPort, dstPort uint16) string {
	key := make([]byte, 36)
	copy(key[0:16], srcIP.To16())
	copy(key[16:32], dstIP.To16())
	binary.BigEndian.PutUint16(key[32:34], srcPort)
	binary.BigEndian.PutUint16(key[34:36], dstPort)
	return fmt.Sprintf("%x", key)
}
