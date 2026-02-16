package ebpf

import (
	"context"
	"net"
	"runtime"
	"testing"
	"time"
)

func TestNewAccelerator(t *testing.T) {
	acc, err := NewAccelerator(nil)
	if err != nil {
		t.Fatalf("failed to create accelerator: %v", err)
	}

	if acc == nil {
		t.Fatal("accelerator should not be nil")
	}
}

func TestAccelerator_IsSupported(t *testing.T) {
	acc, _ := NewAccelerator(nil)

	supported := acc.IsSupported()

	// Should only be supported on Linux
	if runtime.GOOS == "linux" && !supported {
		t.Error("expected eBPF to be supported on Linux")
	}
	if runtime.GOOS != "linux" && supported {
		t.Error("expected eBPF to not be supported on non-Linux")
	}
}

func TestAccelerator_StartStop(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := acc.Start(ctx)
	if err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	if !acc.running.Load() {
		t.Error("accelerator should be running")
	}

	err = acc.Stop()
	if err != nil {
		t.Fatalf("failed to stop: %v", err)
	}

	if acc.running.Load() {
		t.Error("accelerator should not be running")
	}
}

func TestAccelerator_AddRemoveService(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	svc := &Service{
		ID:       "test-svc",
		VIP:      net.ParseIP("10.0.0.1"),
		Port:     8080,
		Protocol: 6, // TCP
		LBType:   LBTypeRoundRobin,
		Backends: []string{"backend-1", "backend-2"},
	}

	err := acc.AddService(svc)
	if err != nil {
		t.Fatalf("failed to add service: %v", err)
	}

	stats := acc.GetStats()
	if stats.MapUpdates != 1 {
		t.Errorf("expected 1 map update, got %d", stats.MapUpdates)
	}

	err = acc.RemoveService("test-svc")
	if err != nil {
		t.Fatalf("failed to remove service: %v", err)
	}
}

func TestAccelerator_AddRemoveBackend(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	backend := &Backend{
		ID:      "backend-1",
		Address: net.ParseIP("10.0.1.1"),
		Port:    8080,
		Weight:  100,
		Healthy: true,
	}

	err := acc.AddBackend(backend)
	if err != nil {
		t.Fatalf("failed to add backend: %v", err)
	}

	err = acc.RemoveBackend("backend-1")
	if err != nil {
		t.Fatalf("failed to remove backend: %v", err)
	}
}

func TestAccelerator_GetPrograms(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	config := DefaultAcceleratorConfig()
	config.EnableSocketLB = true
	config.EnableTracing = true
	config.EnableXDP = false

	acc, _ := NewAccelerator(config)
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	programs := acc.GetPrograms()

	// Should have socket LB and tracing programs
	if len(programs) < 2 {
		t.Errorf("expected at least 2 programs, got %d", len(programs))
	}

	foundSockLB := false
	for _, p := range programs {
		if p.Name == "sock_lb" {
			foundSockLB = true
			if !p.Attached {
				t.Error("sock_lb should be attached")
			}
		}
	}

	if !foundSockLB {
		t.Error("sock_lb program not found")
	}
}

func TestAccelerator_GetMaps(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	maps := acc.GetMaps()

	if len(maps) < 3 {
		t.Errorf("expected at least 3 maps, got %d", len(maps))
	}

	mapNames := make(map[string]bool)
	for _, m := range maps {
		mapNames[m.Name] = true
	}

	expectedMaps := []string{"services", "backends", "connections"}
	for _, name := range expectedMaps {
		if !mapNames[name] {
			t.Errorf("expected map %s not found", name)
		}
	}
}

func TestAccelerator_SimulatePacket(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	// Add a service
	svc := &Service{
		ID:       "test-svc",
		VIP:      net.ParseIP("10.0.0.1"),
		Port:     8080,
		Protocol: 6,
		LBType:   LBTypeRoundRobin,
	}
	acc.AddService(svc)

	// Packet to the service should be redirected
	action := acc.SimulatePacket(
		net.ParseIP("192.168.1.1"),
		net.ParseIP("10.0.0.1"),
		12345,
		8080,
		6,
	)

	if action != XDPRedirect {
		t.Errorf("expected XDPRedirect, got %v", action)
	}

	// Packet to unknown should pass
	action = acc.SimulatePacket(
		net.ParseIP("192.168.1.1"),
		net.ParseIP("10.0.0.2"),
		12345,
		9090,
		6,
	)

	if action != XDPPass {
		t.Errorf("expected XDPPass, got %v", action)
	}
}

func TestService_KeyEncode(t *testing.T) {
	svc := &Service{
		ID:       "test-svc",
		VIP:      net.ParseIP("10.0.0.1"),
		Port:     8080,
		Protocol: 6,
		LBType:   LBTypeRoundRobin,
		Backends: []string{"b1", "b2"},
	}

	key := svc.Key()
	if len(key) != 16 {
		t.Errorf("expected key length 16, got %d", len(key))
	}

	value := svc.Encode()
	if len(value) != 64 {
		t.Errorf("expected value length 64, got %d", len(value))
	}
}

func TestBackend_KeyEncode(t *testing.T) {
	backend := &Backend{
		ID:      "backend-1",
		Address: net.ParseIP("10.0.1.1"),
		Port:    8080,
		Weight:  100,
		Healthy: true,
	}

	key := backend.Key()
	if len(key) != 16 {
		t.Errorf("expected key length 16, got %d", len(key))
	}

	value := backend.Encode()
	if len(value) != 32 {
		t.Errorf("expected value length 32, got %d", len(value))
	}

	// Check health flag
	if value[8] != 1 {
		t.Error("healthy flag should be 1")
	}
}

func TestConnection_KeyEncode(t *testing.T) {
	conn := &Connection{
		SrcIP:    net.ParseIP("192.168.1.1"),
		DstIP:    net.ParseIP("10.0.0.1"),
		SrcPort:  12345,
		DstPort:  8080,
		Protocol: 6,
		State:    ConnStateEstablished,
	}

	key := conn.Key()
	if len(key) != 36 {
		t.Errorf("expected key length 36, got %d", len(key))
	}

	value := conn.Encode()
	if len(value) != 24 {
		t.Errorf("expected value length 24, got %d", len(value))
	}

	if value[0] != byte(ConnStateEstablished) {
		t.Error("state should be established")
	}
}

func TestConnectionTracker(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	ct := NewConnectionTracker(acc)

	conn := &Connection{
		SrcIP:    net.ParseIP("192.168.1.1"),
		DstIP:    net.ParseIP("10.0.0.1"),
		SrcPort:  12345,
		DstPort:  8080,
		Protocol: 6,
		State:    ConnStateNew,
	}

	err := ct.TrackConnection(conn)
	if err != nil {
		t.Fatalf("failed to track connection: %v", err)
	}

	stats := acc.GetStats()
	if stats.MapUpdates < 1 {
		t.Error("expected map update for connection tracking")
	}
}

func TestMaglevHash(t *testing.T) {
	backends := []string{"backend-1", "backend-2", "backend-3"}
	maglev := NewMaglevHash(backends, 65537)

	// Test consistent hashing
	results := make(map[int]int)
	for i := uint64(0); i < 10000; i++ {
		idx := maglev.Lookup(i)
		results[idx]++
	}

	// All backends should get some traffic
	for i := 0; i < len(backends); i++ {
		if results[i] == 0 {
			t.Errorf("backend %d got no traffic", i)
		}
	}

	// Distribution should be roughly even
	expected := 10000 / len(backends)
	tolerance := expected / 3 // 33% tolerance

	for i, count := range results {
		if count < expected-tolerance || count > expected+tolerance {
			t.Logf("backend %d got %d requests (expected ~%d)", i, count, expected)
		}
	}
}

func TestMaglevHash_Consistency(t *testing.T) {
	backends := []string{"backend-1", "backend-2", "backend-3"}
	maglev := NewMaglevHash(backends, 65537)

	// Same key should always map to same backend
	key := uint64(12345)
	expected := maglev.Lookup(key)

	for i := 0; i < 100; i++ {
		if maglev.Lookup(key) != expected {
			t.Error("maglev should be consistent for same key")
		}
	}
}

func TestMaglevHash_GetBackend(t *testing.T) {
	backends := []string{"backend-1", "backend-2", "backend-3"}
	maglev := NewMaglevHash(backends, 65537)

	backend := maglev.GetBackend(12345)
	if backend == "" {
		t.Error("should return a backend name")
	}

	found := false
	for _, b := range backends {
		if b == backend {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("unexpected backend: %s", backend)
	}
}

func TestMaglevHash_Empty(t *testing.T) {
	maglev := NewMaglevHash([]string{}, 65537)

	idx := maglev.Lookup(12345)
	if idx != -1 {
		t.Errorf("expected -1 for empty backends, got %d", idx)
	}

	backend := maglev.GetBackend(12345)
	if backend != "" {
		t.Errorf("expected empty backend, got %s", backend)
	}
}

// Tests that work on any platform (including non-Linux)

func TestAccelerator_Start_NotSupported(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("This test is for non-Linux platforms")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()

	err := acc.Start(ctx)
	if err != ErrNotSupported {
		t.Errorf("expected ErrNotSupported, got %v", err)
	}
}

func TestAccelerator_Stop_NotRunning(t *testing.T) {
	acc, _ := NewAccelerator(nil)

	// Stop when not running should succeed without error
	err := acc.Stop()
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestAccelerator_AddService_NoMaps(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	// Don't start - maps are not initialized

	svc := &Service{
		ID:       "test-svc",
		VIP:      net.ParseIP("10.0.0.1"),
		Port:     8080,
		Protocol: 6,
	}

	err := acc.AddService(svc)
	if err == nil {
		t.Error("expected error when maps not initialized")
	}
}

func TestAccelerator_RemoveService_NoMaps(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	// Don't start - maps are not initialized

	err := acc.RemoveService("test-svc")
	if err == nil {
		t.Error("expected error when maps not initialized")
	}
}

func TestAccelerator_AddBackend_NoMaps(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	// Don't start - maps are not initialized

	backend := &Backend{
		ID:      "backend-1",
		Address: net.ParseIP("10.0.1.1"),
		Port:    8080,
		Weight:  100,
		Healthy: true,
	}

	err := acc.AddBackend(backend)
	if err == nil {
		t.Error("expected error when maps not initialized")
	}
}

func TestAccelerator_RemoveBackend_NoMaps(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	// Don't start - maps are not initialized

	err := acc.RemoveBackend("backend-1")
	if err == nil {
		t.Error("expected error when maps not initialized")
	}
}

func TestAccelerator_SimulatePacket_NotRunning(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	// Don't start

	action := acc.SimulatePacket(
		net.ParseIP("192.168.1.1"),
		net.ParseIP("10.0.0.1"),
		12345,
		8080,
		6,
	)

	if action != XDPPass {
		t.Errorf("expected XDPPass when not running, got %v", action)
	}
}

func TestAccelerator_GetStats_Empty(t *testing.T) {
	acc, _ := NewAccelerator(nil)

	stats := acc.GetStats()

	if stats.PacketsProcessed != 0 {
		t.Errorf("expected 0 packets, got %d", stats.PacketsProcessed)
	}
	if stats.MapUpdates != 0 {
		t.Errorf("expected 0 map updates, got %d", stats.MapUpdates)
	}
}

func TestAccelerator_GetPrograms_Empty(t *testing.T) {
	acc, _ := NewAccelerator(nil)

	programs := acc.GetPrograms()

	if len(programs) != 0 {
		t.Errorf("expected 0 programs, got %d", len(programs))
	}
}

func TestAccelerator_GetMaps_Empty(t *testing.T) {
	acc, _ := NewAccelerator(nil)

	maps := acc.GetMaps()

	if len(maps) != 0 {
		t.Errorf("expected 0 maps, got %d", len(maps))
	}
}

func TestConnectionTracker_TrackConnection_NoMaps(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	ct := NewConnectionTracker(acc)

	conn := &Connection{
		SrcIP:    net.ParseIP("192.168.1.1"),
		DstIP:    net.ParseIP("10.0.0.1"),
		SrcPort:  12345,
		DstPort:  8080,
		Protocol: 6,
		State:    ConnStateNew,
	}

	err := ct.TrackConnection(conn)
	if err == nil {
		t.Error("expected error when maps not initialized")
	}
}

func TestBackend_Encode_Unhealthy(t *testing.T) {
	backend := &Backend{
		ID:      "backend-1",
		Address: net.ParseIP("10.0.1.1"),
		Port:    8080,
		Weight:  100,
		Healthy: false,
	}

	value := backend.Encode()

	// Check health flag is 0 for unhealthy
	if value[8] != 0 {
		t.Error("healthy flag should be 0 for unhealthy backend")
	}
}

func TestService_Encode_LBTypes(t *testing.T) {
	tests := []struct {
		name   string
		lbType LBType
	}{
		{"RoundRobin", LBTypeRoundRobin},
		{"Random", LBTypeRandom},
		{"Maglev", LBTypeMaglev},
		{"SourceHash", LBTypeSourceHash},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &Service{
				ID:       "test-svc",
				VIP:      net.ParseIP("10.0.0.1"),
				Port:     8080,
				Protocol: 6,
				LBType:   tt.lbType,
				Backends: []string{"b1"},
			}

			value := svc.Encode()

			if value[16] != byte(tt.lbType) {
				t.Errorf("expected LB type %d, got %d", tt.lbType, value[16])
			}
		})
	}
}

func TestConnection_States(t *testing.T) {
	states := []ConnState{
		ConnStateNew,
		ConnStateEstablished,
		ConnStateClosing,
		ConnStateClosed,
	}

	for _, state := range states {
		conn := &Connection{
			SrcIP:    net.ParseIP("192.168.1.1"),
			DstIP:    net.ParseIP("10.0.0.1"),
			SrcPort:  12345,
			DstPort:  8080,
			Protocol: 6,
			State:    state,
		}

		value := conn.Encode()

		if value[0] != byte(state) {
			t.Errorf("expected state %d, got %d", state, value[0])
		}
	}
}

func TestAccelerator_WithCustomConfig(t *testing.T) {
	config := &AcceleratorConfig{
		EnableSocketLB: false,
		EnableXDP:      true,
		EnableTracing:  false,
		XDPMode:        XDPModeNative,
		Interfaces:     []string{"eth0", "eth1"},
		MapSize:        1024,
	}

	acc, err := NewAccelerator(config)
	if err != nil {
		t.Fatalf("failed to create accelerator: %v", err)
	}

	if acc.config.EnableSocketLB != false {
		t.Error("EnableSocketLB should be false")
	}
	if acc.config.EnableXDP != true {
		t.Error("EnableXDP should be true")
	}
	if acc.config.MapSize != 1024 {
		t.Errorf("MapSize should be 1024, got %d", acc.config.MapSize)
	}
	if len(acc.config.Interfaces) != 2 {
		t.Errorf("expected 2 interfaces, got %d", len(acc.config.Interfaces))
	}
}

func TestXDPModes(t *testing.T) {
	// Test XDP mode constants
	if XDPModeNative != "native" {
		t.Errorf("XDPModeNative should be 'native', got %s", XDPModeNative)
	}
	if XDPModeDriver != "driver" {
		t.Errorf("XDPModeDriver should be 'driver', got %s", XDPModeDriver)
	}
	if XDPModeGeneric != "generic" {
		t.Errorf("XDPModeGeneric should be 'generic', got %s", XDPModeGeneric)
	}
}

func TestProgramTypes(t *testing.T) {
	// Test program type constants
	types := map[ProgramType]string{
		ProgramTypeSocketFilter:   "socket_filter",
		ProgramTypeKProbe:         "kprobe",
		ProgramTypeTracepoint:     "tracepoint",
		ProgramTypeXDP:            "xdp",
		ProgramTypeSchedCLS:       "sched_cls",
		ProgramTypeCgroupSock:     "cgroup_sock",
		ProgramTypeCgroupSockAddr: "cgroup_sock_addr",
	}

	for pt, expected := range types {
		if string(pt) != expected {
			t.Errorf("expected %s, got %s", expected, string(pt))
		}
	}
}

func TestMapTypes(t *testing.T) {
	// Test map type constants
	types := map[MapType]string{
		MapTypeHash:       "hash",
		MapTypeArray:      "array",
		MapTypeLRUHash:    "lru_hash",
		MapTypePerCPUHash: "per_cpu_hash",
		MapTypeLPMTrie:    "lpm_trie",
		MapTypeRingBuf:    "ringbuf",
	}

	for mt, expected := range types {
		if string(mt) != expected {
			t.Errorf("expected %s, got %s", expected, string(mt))
		}
	}
}

func TestXDPActions(t *testing.T) {
	// Test XDP action constants
	if XDPAborted != 0 {
		t.Errorf("XDPAborted should be 0, got %d", XDPAborted)
	}
	if XDPDrop != 1 {
		t.Errorf("XDPDrop should be 1, got %d", XDPDrop)
	}
	if XDPPass != 2 {
		t.Errorf("XDPPass should be 2, got %d", XDPPass)
	}
	if XDPTX != 3 {
		t.Errorf("XDPTX should be 3, got %d", XDPTX)
	}
	if XDPRedirect != 4 {
		t.Errorf("XDPRedirect should be 4, got %d", XDPRedirect)
	}
}

func TestLBTypes(t *testing.T) {
	// Test LB type constants
	if LBTypeRoundRobin != 0 {
		t.Errorf("LBTypeRoundRobin should be 0, got %d", LBTypeRoundRobin)
	}
	if LBTypeRandom != 1 {
		t.Errorf("LBTypeRandom should be 1, got %d", LBTypeRandom)
	}
	if LBTypeMaglev != 2 {
		t.Errorf("LBTypeMaglev should be 2, got %d", LBTypeMaglev)
	}
	if LBTypeSourceHash != 3 {
		t.Errorf("LBTypeSourceHash should be 3, got %d", LBTypeSourceHash)
	}
}

func BenchmarkMaglevHash_Lookup(b *testing.B) {
	backends := make([]string, 100)
	for i := range backends {
		backends[i] = "backend-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
	}

	maglev := NewMaglevHash(backends, 65537)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		maglev.Lookup(uint64(i))
	}
}

// --- XDPFastPath tests ---

func TestXDPFastPathProcessPacket(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	localIPs := []net.IP{net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2")}

	tests := []struct {
		name           string
		sameNodeBypass bool
		srcIP, dstIP   net.IP
		srcPort        uint16
		dstPort        uint16
		protocol       uint8
		wantAction     XDPAction
		wantHandled    bool
	}{
		{
			name:  "health check on correct port",
			srcIP: net.ParseIP("192.168.1.1"), dstIP: net.ParseIP("10.0.0.1"),
			srcPort: 12345, dstPort: 15021, protocol: 6,
			sameNodeBypass: true, wantAction: XDPTX, wantHandled: true,
		},
		{
			name:  "health check on wrong port",
			srcIP: net.ParseIP("192.168.1.1"), dstIP: net.ParseIP("10.0.0.1"),
			srcPort: 12345, dstPort: 8080, protocol: 6,
			sameNodeBypass: true, wantAction: XDPPass, wantHandled: false,
		},
		{
			name:  "non-TCP on health check port",
			srcIP: net.ParseIP("192.168.1.1"), dstIP: net.ParseIP("10.0.0.1"),
			srcPort: 12345, dstPort: 15021, protocol: 17,
			sameNodeBypass: true, wantAction: XDPPass, wantHandled: false,
		},
		{
			name:  "same-node traffic",
			srcIP: net.ParseIP("10.0.0.1"), dstIP: net.ParseIP("10.0.0.2"),
			srcPort: 12345, dstPort: 8080, protocol: 6,
			sameNodeBypass: true, wantAction: XDPRedirect, wantHandled: true,
		},
		{
			name:  "external traffic",
			srcIP: net.ParseIP("192.168.1.1"), dstIP: net.ParseIP("192.168.2.2"),
			srcPort: 12345, dstPort: 8080, protocol: 6,
			sameNodeBypass: true, wantAction: XDPPass, wantHandled: false,
		},
		{
			name:  "same-node bypass disabled",
			srcIP: net.ParseIP("10.0.0.1"), dstIP: net.ParseIP("10.0.0.2"),
			srcPort: 12345, dstPort: 8080, protocol: 6,
			sameNodeBypass: false, wantAction: XDPPass, wantHandled: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &XDPFastPathConfig{
				Enabled:              true,
				HealthCheckPort:      15021,
				HealthCheckPath:      "/healthz/ready",
				ResponseBody:         []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK"),
				EnableSameNodeBypass: tt.sameNodeBypass,
				LocalAddresses:       localIPs,
			}
			fp := NewXDPFastPath(cfg, acc)
			action, handled := fp.ProcessPacket(tt.srcIP, tt.dstIP, tt.srcPort, tt.dstPort, tt.protocol, nil)
			if action != tt.wantAction {
				t.Errorf("action = %d, want %d", action, tt.wantAction)
			}
			if handled != tt.wantHandled {
				t.Errorf("handled = %v, want %v", handled, tt.wantHandled)
			}
		})
	}
}

func TestXDPFastPathAddRemoveLocalAddress(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	cfg := &XDPFastPathConfig{
		Enabled:              true,
		HealthCheckPort:      15021,
		ResponseBody:         []byte("OK"),
		EnableSameNodeBypass: true,
		LocalAddresses:       []net.IP{net.ParseIP("10.0.0.1")},
	}
	fp := NewXDPFastPath(cfg, acc)

	// Add new local IP and verify same-node bypass works
	fp.AddLocalAddress(net.ParseIP("10.0.0.3"))
	action, handled := fp.ProcessPacket(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.3"), 1000, 8080, 6, nil)
	if action != XDPRedirect || !handled {
		t.Errorf("expected XDPRedirect/true after add, got %d/%v", action, handled)
	}

	// Remove IP and verify bypass no longer works
	fp.RemoveLocalAddress(net.ParseIP("10.0.0.3"))
	action, handled = fp.ProcessPacket(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.3"), 1000, 8080, 6, nil)
	if action != XDPPass || handled {
		t.Errorf("expected XDPPass/false after remove, got %d/%v", action, handled)
	}
}

func TestXDPFastPathStats(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	cfg := &XDPFastPathConfig{
		Enabled:              true,
		HealthCheckPort:      15021,
		ResponseBody:         []byte("OK"),
		EnableSameNodeBypass: true,
		LocalAddresses:       []net.IP{net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2")},
	}
	fp := NewXDPFastPath(cfg, acc)

	// Health check packet
	fp.ProcessPacket(net.ParseIP("192.168.1.1"), net.ParseIP("10.0.0.1"), 1000, 15021, 6, nil)
	// Same-node bypass
	fp.ProcessPacket(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 1000, 8080, 6, nil)
	// Normal pass-through
	fp.ProcessPacket(net.ParseIP("192.168.1.1"), net.ParseIP("192.168.2.2"), 1000, 8080, 6, nil)

	stats := fp.GetStats()
	if stats["health_checks_fast_path"] != 1 {
		t.Errorf("health_checks_fast_path = %d, want 1", stats["health_checks_fast_path"])
	}
	if stats["same_node_bypasses"] != 1 {
		t.Errorf("same_node_bypasses = %d, want 1", stats["same_node_bypasses"])
	}
	if stats["packets_inspected"] != 3 {
		t.Errorf("packets_inspected = %d, want 3", stats["packets_inspected"])
	}
	if stats["packets_fast_pathed"] != 2 {
		t.Errorf("packets_fast_pathed = %d, want 2", stats["packets_fast_pathed"])
	}
}

// --- KernelConnectionTracker tests ---

func TestKernelConnectionTrackerNewConnection(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	kct := NewKernelConnectionTracker(acc)

	conn := kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 5000, 8080, 6)

	if conn.SrcIP.String() != "10.0.0.1" {
		t.Errorf("SrcIP = %s, want 10.0.0.1", conn.SrcIP)
	}
	if conn.DstIP.String() != "10.0.0.2" {
		t.Errorf("DstIP = %s, want 10.0.0.2", conn.DstIP)
	}
	if conn.SrcPort != 5000 || conn.DstPort != 8080 {
		t.Errorf("ports = %d/%d, want 5000/8080", conn.SrcPort, conn.DstPort)
	}
	if conn.State != ConnStateNew {
		t.Errorf("State = %d, want ConnStateNew(%d)", conn.State, ConnStateNew)
	}

	stats := kct.GetStats()
	if stats["active_connections"] != 1 {
		t.Errorf("active_connections = %d, want 1", stats["active_connections"])
	}
	if stats["total_connections"] != 1 {
		t.Errorf("total_connections = %d, want 1", stats["total_connections"])
	}
}

func TestKernelConnectionTrackerUpdateConnection(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	kct := NewKernelConnectionTracker(acc)

	srcIP := net.ParseIP("10.0.0.1")
	dstIP := net.ParseIP("10.0.0.2")
	kct.TrackNewConnection(srcIP, dstIP, 5000, 8080, 6)

	// Update to established with bytes
	kct.UpdateConnection(srcIP, dstIP, 5000, 8080, ConnStateEstablished, 100, 200)

	conn, ok := kct.GetConnection(srcIP, dstIP, 5000, 8080)
	if !ok {
		t.Fatal("connection not found")
	}
	if conn.BytesSent.Load() != 100 {
		t.Errorf("BytesSent = %d, want 100", conn.BytesSent.Load())
	}
	if conn.BytesRecv.Load() != 200 {
		t.Errorf("BytesRecv = %d, want 200", conn.BytesRecv.Load())
	}

	// Close connection
	kct.UpdateConnection(srcIP, dstIP, 5000, 8080, ConnStateClosed, 0, 0)
	stats := kct.GetStats()
	if stats["active_connections"] != 0 {
		t.Errorf("active_connections = %d, want 0 after close", stats["active_connections"])
	}
}

func TestKernelConnectionTrackerRetransmitAndRTT(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	kct := NewKernelConnectionTracker(acc)

	srcIP := net.ParseIP("10.0.0.1")
	dstIP := net.ParseIP("10.0.0.2")
	kct.TrackNewConnection(srcIP, dstIP, 5000, 8080, 6)

	kct.RecordRetransmit(srcIP, dstIP, 5000, 8080)
	conn, _ := kct.GetConnection(srcIP, dstIP, 5000, 8080)
	if conn.Retransmits.Load() != 1 {
		t.Errorf("Retransmits = %d, want 1", conn.Retransmits.Load())
	}

	kct.UpdateRTT(srcIP, dstIP, 5000, 8080, 5000)
	if conn.RTTNs.Load() != 5000 {
		t.Errorf("RTTNs = %d, want 5000", conn.RTTNs.Load())
	}

	// RecordRetransmit on nonexistent connection should not panic
	kct.RecordRetransmit(net.ParseIP("1.2.3.4"), net.ParseIP("5.6.7.8"), 9999, 9999)
}

func TestKernelConnectionTrackerGetActiveConnections(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	kct := NewKernelConnectionTracker(acc)

	kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 5000, 8080, 6)
	kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.3"), 5001, 8080, 6)
	kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.4"), 5002, 8080, 6)

	// Close one
	kct.UpdateConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.3"), 5001, 8080, ConnStateClosed, 0, 0)

	active := kct.GetActiveConnections()
	if len(active) != 2 {
		t.Errorf("GetActiveConnections returned %d, want 2", len(active))
	}
}

func TestKernelConnectionTrackerCleanupStale(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	kct := NewKernelConnectionTracker(acc)

	kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 5000, 8080, 6)
	kct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.3"), 5001, 8080, 6)

	// Sleep briefly so connections become stale with a tiny maxAge
	time.Sleep(10 * time.Millisecond)

	removed := kct.CleanupStale(1 * time.Millisecond)
	if removed != 2 {
		t.Errorf("removed = %d, want 2", removed)
	}

	stats := kct.GetStats()
	if stats["active_connections"] != 0 {
		t.Errorf("active_connections = %d, want 0 after cleanup", stats["active_connections"])
	}
}

// --- PerformanceMetricsPipeline tests ---

func TestPerformanceMetricsPipelineCapture(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	fpCfg := &XDPFastPathConfig{
		Enabled:              true,
		HealthCheckPort:      15021,
		ResponseBody:         []byte("OK"),
		EnableSameNodeBypass: true,
		LocalAddresses:       []net.IP{net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2")},
	}
	fp := NewXDPFastPath(fpCfg, acc)
	ct := NewKernelConnectionTracker(acc)

	// Generate some activity
	fp.ProcessPacket(net.ParseIP("192.168.1.1"), net.ParseIP("10.0.0.1"), 1000, 15021, 6, nil)
	fp.ProcessPacket(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 1000, 8080, 6, nil)
	ct.TrackNewConnection(net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"), 5000, 8080, 6)

	pipeline := NewPerformanceMetricsPipeline(acc, fp, ct)
	snapshot := pipeline.Capture()

	if snapshot.ActiveConnections != 1 {
		t.Errorf("ActiveConnections = %d, want 1", snapshot.ActiveConnections)
	}
	if snapshot.FastPathHits != 1 {
		t.Errorf("FastPathHits = %d, want 1", snapshot.FastPathHits)
	}
	if snapshot.SameNodeBypasses != 1 {
		t.Errorf("SameNodeBypasses = %d, want 1", snapshot.SameNodeBypasses)
	}
	// CPUSavingsPct is > 0 only when accelerator has processed packets;
	// on non-Linux with nil config, PacketsProcessed is 0 so savings stays 0.
	if snapshot.Timestamp.IsZero() {
		t.Error("Timestamp should be set")
	}
}

func TestPerformanceMetricsPipelineGetSnapshots(t *testing.T) {
	acc, _ := NewAccelerator(nil)
	fp := NewXDPFastPath(nil, acc)
	ct := NewKernelConnectionTracker(acc)
	pipeline := NewPerformanceMetricsPipeline(acc, fp, ct)

	before := time.Now().Add(-time.Second)
	pipeline.Capture()
	pipeline.Capture()

	// Recent time should return all snapshots
	snaps := pipeline.GetSnapshots(before)
	if len(snaps) != 2 {
		t.Errorf("GetSnapshots(recent) = %d, want 2", len(snaps))
	}

	// Future time should return none
	future := time.Now().Add(time.Hour)
	snaps = pipeline.GetSnapshots(future)
	if len(snaps) != 0 {
		t.Errorf("GetSnapshots(future) = %d, want 0", len(snaps))
	}
}

func BenchmarkAccelerator_SimulatePacket(b *testing.B) {
	if runtime.GOOS != "linux" {
		b.Skip("eBPF only supported on Linux")
	}

	acc, _ := NewAccelerator(DefaultAcceleratorConfig())
	ctx := context.Background()
	acc.Start(ctx)
	defer acc.Stop()

	// Add some services
	for i := 0; i < 100; i++ {
		svc := &Service{
			ID:       "svc-" + string(rune('0'+i)),
			VIP:      net.ParseIP("10.0.0." + string(rune('1'+i%254))),
			Port:     uint16(8080 + i),
			Protocol: 6,
		}
		acc.AddService(svc)
	}

	srcIP := net.ParseIP("192.168.1.1")
	dstIP := net.ParseIP("10.0.0.50")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		acc.SimulatePacket(srcIP, dstIP, 12345, 8130, 6)
	}
}
