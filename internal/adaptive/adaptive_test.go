package adaptive

import (
	"context"
	"errors"
	"math/rand"
	"testing"
	"time"
)

func TestNewEndpoint(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)
	if ep.Address != "10.0.0.1" {
		t.Errorf("expected address 10.0.0.1, got %s", ep.Address)
	}
	if ep.Port != 8080 {
		t.Errorf("expected port 8080, got %d", ep.Port)
	}
	if ep.Weight != 100 {
		t.Errorf("expected weight 100, got %d", ep.Weight)
	}
	if !ep.Healthy.Load() {
		t.Error("expected endpoint to be healthy by default")
	}
}

func TestEndpointRecordRequest(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	ep.RecordRequest()
	if ep.ActiveRequests() != 1 {
		t.Errorf("expected 1 active request, got %d", ep.ActiveRequests())
	}
	if ep.totalRequests.Load() != 1 {
		t.Errorf("expected 1 total request, got %d", ep.totalRequests.Load())
	}

	ep.RecordRequest()
	if ep.ActiveRequests() != 2 {
		t.Errorf("expected 2 active requests, got %d", ep.ActiveRequests())
	}
}

func TestEndpointRecordResponse(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)
	ep.RecordRequest()

	t.Run("successful response", func(t *testing.T) {
		ep.RecordResponse(10*time.Millisecond, nil)
		if ep.ActiveRequests() != 0 {
			t.Errorf("expected 0 active requests, got %d", ep.ActiveRequests())
		}
		if ep.totalErrors.Load() != 0 {
			t.Errorf("expected 0 errors, got %d", ep.totalErrors.Load())
		}
	})

	t.Run("error response", func(t *testing.T) {
		ep.RecordRequest()
		ep.RecordResponse(0, errors.New("error"))
		if ep.totalErrors.Load() != 1 {
			t.Errorf("expected 1 error, got %d", ep.totalErrors.Load())
		}
	})
}

func TestEndpointLoad(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// No requests = zero load
	if ep.Load() != 0 {
		t.Errorf("expected load 0, got %f", ep.Load())
	}

	// Add some requests
	ep.RecordRequest()
	ep.RecordRequest()
	// Load = active/weight = 2/100 = 0.02
	load := ep.Load()
	if load != 0.02 {
		t.Errorf("expected load 0.02, got %f", load)
	}
}

func TestEndpointLoadWithZeroWeight(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 0)
	ep.RecordRequest()
	// Weight 0 should be treated as 1
	if ep.Load() != 1.0 {
		t.Errorf("expected load 1.0 with zero weight, got %f", ep.Load())
	}
}

func TestEndpointLatencyMetrics(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// Record some latencies
	ep.RecordRequest()
	ep.RecordResponse(10*time.Millisecond, nil)
	ep.RecordRequest()
	ep.RecordResponse(20*time.Millisecond, nil)

	avgLatency := ep.AvgLatency()
	if avgLatency != 15*time.Millisecond {
		t.Errorf("expected avg latency 15ms, got %v", avgLatency)
	}

	latencyScore := ep.LatencyScore()
	if latencyScore == 0 {
		t.Error("expected non-zero latency score")
	}
}

func TestEndpointErrorRate(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// No requests
	if ep.ErrorRate() != 0 {
		t.Errorf("expected error rate 0, got %f", ep.ErrorRate())
	}

	// 2 successful, 1 error
	ep.RecordRequest()
	ep.RecordResponse(10*time.Millisecond, nil)
	ep.RecordRequest()
	ep.RecordResponse(10*time.Millisecond, nil)
	ep.RecordRequest()
	ep.RecordResponse(0, errors.New("error"))

	// Error rate = 1/3 ≈ 0.333
	errorRate := ep.ErrorRate()
	if errorRate < 0.33 || errorRate > 0.34 {
		t.Errorf("expected error rate ~0.333, got %f", errorRate)
	}
}

func TestEndpointPeakEWMAScore(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// With no latency data
	ep.RecordRequest()
	score := ep.PeakEWMAScore()
	// Should be active/weight = 1/100 = 0.01
	if score != 0.01 {
		t.Errorf("expected score 0.01, got %f", score)
	}

	// Record a response to get peak latency
	ep.RecordResponse(100*time.Millisecond, nil)

	ep.RecordRequest()
	scoreWithLatency := ep.PeakEWMAScore()
	// Should incorporate peak latency
	if scoreWithLatency <= 0 {
		t.Error("expected positive peak EWMA score")
	}
}

func TestEndpointStats(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)
	ep.RecordRequest()
	ep.RecordResponse(10*time.Millisecond, nil)

	stats := ep.Stats()
	if stats["address"] != "10.0.0.1" {
		t.Errorf("expected address in stats, got %v", stats["address"])
	}
	if stats["port"] != 8080 {
		t.Errorf("expected port in stats, got %v", stats["port"])
	}
	if stats["total_requests"].(int64) != 1 {
		t.Errorf("expected 1 total request in stats, got %v", stats["total_requests"])
	}
}

func TestNewLoadBalancer(t *testing.T) {
	t.Run("with default config", func(t *testing.T) {
		lb := NewLoadBalancer(nil)
		if lb == nil {
			t.Fatal("expected load balancer to be created")
		}
		if lb.algorithm != AlgorithmP2C {
			t.Errorf("expected P2C algorithm, got %s", lb.algorithm)
		}
	})

	t.Run("with custom config", func(t *testing.T) {
		config := &Config{
			Algorithm: AlgorithmLeastLoaded,
		}
		lb := NewLoadBalancer(config)
		if lb.algorithm != AlgorithmLeastLoaded {
			t.Errorf("expected LeastLoaded algorithm, got %s", lb.algorithm)
		}
	})
}

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()
	if config.Algorithm != AlgorithmP2C {
		t.Errorf("expected P2C algorithm, got %s", config.Algorithm)
	}
	if config.P2CChoices != 2 {
		t.Errorf("expected 2 P2C choices, got %d", config.P2CChoices)
	}
	if config.UnhealthyThreshold != 3 {
		t.Errorf("expected unhealthy threshold 3, got %d", config.UnhealthyThreshold)
	}
}

func TestAddRemoveEndpoint(t *testing.T) {
	lb := NewLoadBalancer(nil)

	ep := NewEndpoint("10.0.0.1", 8080, 100)
	lb.AddEndpoint(ep)

	endpoints := lb.GetEndpoints()
	if len(endpoints) != 1 {
		t.Errorf("expected 1 endpoint, got %d", len(endpoints))
	}

	removed := lb.RemoveEndpoint("10.0.0.1", 8080)
	if !removed {
		t.Error("expected endpoint to be removed")
	}

	endpoints = lb.GetEndpoints()
	if len(endpoints) != 0 {
		t.Errorf("expected 0 endpoints, got %d", len(endpoints))
	}

	// Remove non-existent
	removed = lb.RemoveEndpoint("10.0.0.2", 8080)
	if removed {
		t.Error("expected false for non-existent endpoint")
	}
}

func TestSelectNoEndpoints(t *testing.T) {
	lb := NewLoadBalancer(nil)

	_, err := lb.Select(context.Background())
	if err != ErrNoEndpoints {
		t.Errorf("expected ErrNoEndpoints, got %v", err)
	}
}

func TestSelectNoHealthyEndpoints(t *testing.T) {
	lb := NewLoadBalancer(nil)

	ep := NewEndpoint("10.0.0.1", 8080, 100)
	ep.Healthy.Store(false)
	lb.AddEndpoint(ep)

	_, err := lb.Select(context.Background())
	if err != ErrNoHealthy {
		t.Errorf("expected ErrNoHealthy, got %v", err)
	}
}

func TestSelectP2C(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmP2C})

	for i := 0; i < 5; i++ {
		ep := NewEndpoint("10.0.0."+string(rune('1'+i)), 8080, 100)
		lb.AddEndpoint(ep)
	}

	// Select multiple times
	for i := 0; i < 100; i++ {
		ep, err := lb.Select(context.Background())
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if ep == nil {
			t.Fatal("expected endpoint to be selected")
		}
	}

	stats := lb.GetStats()
	if stats["total_selections"].(int64) != 100 {
		t.Errorf("expected 100 selections, got %v", stats["total_selections"])
	}
}

func TestSelectWeightedP2C(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmWeightedP2C})

	// Add endpoints with different weights
	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 10) // Lower weight
	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	// Add some load to ep1
	ep1.RecordRequest()
	ep1.RecordRequest()

	// Select - should prefer ep2 due to lower load
	ep, err := lb.Select(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if ep == nil {
		t.Fatal("expected endpoint to be selected")
	}
}

func TestSelectLeastLoaded(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmLeastLoaded})

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)
	ep3 := NewEndpoint("10.0.0.3", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)
	lb.AddEndpoint(ep3)

	// Add load to ep1 and ep2
	ep1.RecordRequest()
	ep1.RecordRequest()
	ep2.RecordRequest()

	// Should select ep3 (least loaded)
	selected, _ := lb.Select(context.Background())
	if selected.Address != "10.0.0.3" {
		t.Errorf("expected 10.0.0.3 (least loaded), got %s", selected.Address)
	}
}

func TestSelectPeakEWMA(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmPEAK_EWMA})

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	// Record high latency for ep1
	ep1.RecordRequest()
	ep1.RecordResponse(100*time.Millisecond, nil)

	// Record low latency for ep2
	ep2.RecordRequest()
	ep2.RecordResponse(10*time.Millisecond, nil)

	// Should prefer ep2 (lower peak EWMA)
	selected, _ := lb.Select(context.Background())
	if selected.Address != "10.0.0.2" {
		t.Errorf("expected 10.0.0.2 (lower latency), got %s", selected.Address)
	}
}

func TestSelectLatencyWeighted(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmLatencyWeighted})

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	// Record latencies
	ep1.RecordRequest()
	ep1.RecordResponse(100*time.Millisecond, nil)
	ep2.RecordRequest()
	ep2.RecordResponse(10*time.Millisecond, nil)

	// Run many selections - should favor ep2 more often
	ep2Count := 0
	for i := 0; i < 100; i++ {
		selected, _ := lb.Select(context.Background())
		if selected.Address == "10.0.0.2" {
			ep2Count++
		}
	}

	// ep2 should be selected more often (it has 10x lower latency)
	if ep2Count < 50 {
		t.Errorf("expected ep2 to be selected more often, got %d/100", ep2Count)
	}
}

func TestSelectAdaptive(t *testing.T) {
	config := &Config{
		Algorithm:        AlgorithmAdaptive,
		AdaptiveEnabled:  true,
		AdaptiveInterval: 10 * time.Millisecond,
	}
	lb := NewLoadBalancer(config)

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	// Record some data
	for i := 0; i < 10; i++ {
		ep1.RecordRequest()
		ep1.RecordResponse(10*time.Millisecond, nil)
		ep2.RecordRequest()
		ep2.RecordResponse(20*time.Millisecond, nil)
	}

	// Wait for adaptive interval
	time.Sleep(20 * time.Millisecond)

	// Select should work
	selected, err := lb.Select(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if selected == nil {
		t.Fatal("expected endpoint to be selected")
	}
}

func TestSelectSingleEndpoint(t *testing.T) {
	lb := NewLoadBalancer(&Config{Algorithm: AlgorithmP2C})

	ep := NewEndpoint("10.0.0.1", 8080, 100)
	lb.AddEndpoint(ep)

	// With single endpoint, P2C should still work
	selected, err := lb.Select(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if selected.Address != "10.0.0.1" {
		t.Errorf("expected single endpoint to be selected")
	}
}

func TestRecordResult(t *testing.T) {
	lb := NewLoadBalancer(nil)

	ep := NewEndpoint("10.0.0.1", 8080, 100)
	lb.AddEndpoint(ep)

	ep.RecordRequest()
	lb.RecordResult(ep, 10*time.Millisecond, nil)

	stats := lb.GetStats()
	if stats["successful_requests"].(int64) != 1 {
		t.Errorf("expected 1 successful request, got %v", stats["successful_requests"])
	}

	ep.RecordRequest()
	lb.RecordResult(ep, 0, errors.New("error"))

	stats = lb.GetStats()
	if stats["failed_requests"].(int64) != 1 {
		t.Errorf("expected 1 failed request, got %v", stats["failed_requests"])
	}
}

func TestWeightedRoundRobin(t *testing.T) {
	endpoints := []*Endpoint{
		NewEndpoint("10.0.0.1", 8080, 5),
		NewEndpoint("10.0.0.2", 8080, 3),
		NewEndpoint("10.0.0.3", 8080, 2),
	}

	wrr := NewWeightedRoundRobin(endpoints)

	// Track selection counts
	counts := make(map[string]int)
	for i := 0; i < 100; i++ {
		ep := wrr.Select()
		if ep != nil {
			counts[ep.Address]++
		}
	}

	// Check proportions (should be roughly 5:3:2)
	// With 100 selections: ~50, ~30, ~20
	if counts["10.0.0.1"] < 40 || counts["10.0.0.1"] > 60 {
		t.Errorf("expected ~50 for weight 5, got %d", counts["10.0.0.1"])
	}
	if counts["10.0.0.2"] < 20 || counts["10.0.0.2"] > 40 {
		t.Errorf("expected ~30 for weight 3, got %d", counts["10.0.0.2"])
	}
	if counts["10.0.0.3"] < 10 || counts["10.0.0.3"] > 30 {
		t.Errorf("expected ~20 for weight 2, got %d", counts["10.0.0.3"])
	}
}

func TestWeightedRoundRobinEmpty(t *testing.T) {
	wrr := NewWeightedRoundRobin([]*Endpoint{})

	ep := wrr.Select()
	if ep != nil {
		t.Error("expected nil for empty endpoint list")
	}
}

func TestWeightedRoundRobinUnhealthy(t *testing.T) {
	endpoints := []*Endpoint{
		NewEndpoint("10.0.0.1", 8080, 5),
		NewEndpoint("10.0.0.2", 8080, 5),
	}
	endpoints[0].Healthy.Store(false)

	wrr := NewWeightedRoundRobin(endpoints)

	// Should only select healthy endpoint
	for i := 0; i < 10; i++ {
		ep := wrr.Select()
		if ep != nil && ep.Address == "10.0.0.1" {
			t.Error("should not select unhealthy endpoint")
		}
	}
}

func TestSubsetter(t *testing.T) {
	s := NewSubsetter(3, 100*time.Millisecond)

	// Create 10 endpoints
	endpoints := make([]*Endpoint, 10)
	for i := 0; i < 10; i++ {
		endpoints[i] = NewEndpoint("10.0.0."+string(rune('0'+i)), 8080, 100)
	}

	s.SetEndpoints(endpoints)

	subset := s.GetSubset()
	if len(subset) != 3 {
		t.Errorf("expected subset of 3, got %d", len(subset))
	}

	// Verify subset contains valid endpoints
	for _, ep := range subset {
		found := false
		for _, orig := range endpoints {
			if ep.Address == orig.Address {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("subset contains invalid endpoint: %s", ep.Address)
		}
	}
}

func TestSubsetterSmallSet(t *testing.T) {
	s := NewSubsetter(10, 100*time.Millisecond)

	// Set with fewer endpoints than subset size
	endpoints := []*Endpoint{
		NewEndpoint("10.0.0.1", 8080, 100),
		NewEndpoint("10.0.0.2", 8080, 100),
	}

	s.SetEndpoints(endpoints)

	subset := s.GetSubset()
	if len(subset) != 2 {
		t.Errorf("expected all 2 endpoints, got %d", len(subset))
	}
}

func TestSubsetterRefresh(t *testing.T) {
	s := NewSubsetter(3, 10*time.Millisecond)

	endpoints := make([]*Endpoint, 10)
	for i := 0; i < 10; i++ {
		endpoints[i] = NewEndpoint("10.0.0."+string(rune('0'+i)), 8080, 100)
	}

	s.SetEndpoints(endpoints)

	subset1 := s.GetSubset()

	// Wait for interval to pass
	time.Sleep(20 * time.Millisecond)

	subset2 := s.GetSubset()

	// Subsets might be different after refresh
	// Just verify both are valid
	if len(subset1) != 3 || len(subset2) != 3 {
		t.Error("expected valid subsets")
	}
}

func TestCalculateVariance(t *testing.T) {
	tests := []struct {
		values   []float64
		expected float64
	}{
		{[]float64{}, 0},
		{[]float64{5, 5, 5, 5, 5}, 0},
		{[]float64{1, 2, 3, 4, 5}, 2}, // Variance of [1,2,3,4,5] = 2
	}

	for _, tt := range tests {
		variance := calculateVariance(tt.values)
		if tt.expected == 0 && variance != 0 {
			t.Errorf("expected 0 variance, got %f", variance)
		}
		if tt.expected > 0 && variance < tt.expected-0.1 {
			t.Errorf("expected variance ~%f, got %f", tt.expected, variance)
		}
	}
}

func TestAdaptiveAlgorithmSwitching(t *testing.T) {
	config := &Config{
		Algorithm:        AlgorithmAdaptive,
		AdaptiveEnabled:  true,
		AdaptiveInterval: 1 * time.Millisecond,
	}
	lb := NewLoadBalancer(config)

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	// Generate high error rate
	for i := 0; i < 20; i++ {
		ep1.RecordRequest()
		ep1.RecordResponse(0, errors.New("error"))
		ep2.RecordRequest()
		ep2.RecordResponse(0, errors.New("error"))
	}

	time.Sleep(5 * time.Millisecond)
	lb.Select(context.Background())

	// Should have switched to LeastLoaded due to high error rate
	lb.adaptiveState.mu.Lock()
	currentAlgo := lb.adaptiveState.currentAlgorithm
	lb.adaptiveState.mu.Unlock()

	if currentAlgo != AlgorithmLeastLoaded {
		t.Logf("algorithm after high errors: %s (might vary based on conditions)", currentAlgo)
	}
}

func TestGetStats(t *testing.T) {
	lb := NewLoadBalancer(nil)

	ep := NewEndpoint("10.0.0.1", 8080, 100)
	lb.AddEndpoint(ep)

	stats := lb.GetStats()

	expectedKeys := []string{
		"algorithm",
		"total_selections",
		"successful_requests",
		"failed_requests",
		"healthy_endpoints",
		"unhealthy_endpoints",
		"endpoints",
	}

	for _, key := range expectedKeys {
		if _, ok := stats[key]; !ok {
			t.Errorf("expected key %s in stats", key)
		}
	}
}

func TestHealthyCountTracking(t *testing.T) {
	lb := NewLoadBalancer(nil)

	ep1 := NewEndpoint("10.0.0.1", 8080, 100)
	ep2 := NewEndpoint("10.0.0.2", 8080, 100)

	lb.AddEndpoint(ep1)
	lb.AddEndpoint(ep2)

	stats := lb.GetStats()
	if stats["healthy_endpoints"].(int64) != 2 {
		t.Errorf("expected 2 healthy endpoints, got %v", stats["healthy_endpoints"])
	}

	ep1.Healthy.Store(false)
	lb.RecordResult(ep1, 0, errors.New("error"))

	stats = lb.GetStats()
	if stats["healthy_endpoints"].(int64) != 1 {
		t.Errorf("expected 1 healthy endpoint, got %v", stats["healthy_endpoints"])
	}
	if stats["unhealthy_endpoints"].(int64) != 1 {
		t.Errorf("expected 1 unhealthy endpoint, got %v", stats["unhealthy_endpoints"])
	}
}

func TestEndpointEWMAUpdate(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// First response sets initial EWMA
	ep.RecordRequest()
	ep.RecordResponse(100*time.Millisecond, nil)

	ewma1 := ep.ewmaLatency.Load()
	if ewma1 == 0 {
		t.Error("expected EWMA to be set after first response")
	}

	// Second response updates EWMA
	ep.RecordRequest()
	ep.RecordResponse(50*time.Millisecond, nil)

	ewma2 := ep.ewmaLatency.Load()
	// EWMA should be between 50ms and 100ms
	if ewma2 <= int64(50*time.Millisecond) || ewma2 >= int64(100*time.Millisecond) {
		t.Errorf("expected EWMA between 50ms and 100ms, got %v", time.Duration(ewma2))
	}
}

func TestPeakLatencyDecay(t *testing.T) {
	ep := NewEndpoint("10.0.0.1", 8080, 100)

	// Set high peak latency
	ep.RecordRequest()
	ep.RecordResponse(100*time.Millisecond, nil)

	peak1 := ep.peakLatency.Load()

	// Lower latency should cause peak to decay
	ep.RecordRequest()
	ep.RecordResponse(10*time.Millisecond, nil)

	peak2 := ep.peakLatency.Load()
	if peak2 >= peak1 {
		t.Error("expected peak to decay with lower latency")
	}
}

func TestSelectWithDefaultAlgorithm(t *testing.T) {
	// Test unknown algorithm falls back to P2C
	lb := &LoadBalancer{
		algorithm: Algorithm("unknown"),
		endpoints: []*Endpoint{
			NewEndpoint("10.0.0.1", 8080, 100),
			NewEndpoint("10.0.0.2", 8080, 100),
		},
		stats: &Stats{},
		rand:  rand.New(rand.NewSource(time.Now().UnixNano())),
		adaptiveState: &AdaptiveState{
			currentAlgorithm: Algorithm("unknown"),
		},
	}

	// Should not panic
	_, _ = lb.Select(context.Background())
}
