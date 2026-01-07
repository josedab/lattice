package ebpf

import (
	"context"
	"net"
	"runtime"
	"testing"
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
