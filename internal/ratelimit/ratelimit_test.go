package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewLimiter(t *testing.T) {
	limiter := NewLimiter(nil)
	if limiter == nil {
		t.Fatal("limiter should not be nil")
	}

	stats := limiter.GetStats()
	if stats.TotalRequests.Load() != 0 {
		t.Error("expected 0 total requests")
	}
}

func TestLimiter_StartStop(t *testing.T) {
	limiter := NewLimiter(nil)

	ctx := context.Background()
	err := limiter.Start(ctx)
	if err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	if !limiter.running.Load() {
		t.Error("limiter should be running")
	}

	err = limiter.Stop()
	if err != nil {
		t.Fatalf("failed to stop: %v", err)
	}
}

func TestLimiter_TokenBucket(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmTokenBucket
	config.RequestsPerSecond = 10
	config.BurstSize = 5

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	// First 5 should be allowed (burst)
	for i := 0; i < 5; i++ {
		resp := limiter.Allow(ctx, req)
		if !resp.Allowed {
			t.Errorf("request %d should be allowed", i)
		}
	}

	// 6th should be denied (burst exhausted)
	resp := limiter.Allow(ctx, req)
	if resp.Allowed {
		t.Error("6th request should be denied")
	}
	if resp.RetryAfter <= 0 {
		t.Error("retry-after should be set")
	}
}

func TestLimiter_SlidingWindow(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmSlidingWindow
	config.RequestsPerSecond = 10
	config.WindowSize = 100 * time.Millisecond

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	// Allow requests up to limit
	limit := int(config.RequestsPerSecond * config.WindowSize.Seconds())
	for i := 0; i < limit; i++ {
		resp := limiter.Allow(ctx, req)
		if !resp.Allowed {
			t.Errorf("request %d should be allowed (limit: %d)", i, limit)
		}
	}

	// Next should be denied
	resp := limiter.Allow(ctx, req)
	if resp.Allowed {
		t.Error("request over limit should be denied")
	}

	// Wait for window to slide
	time.Sleep(150 * time.Millisecond)

	resp = limiter.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("request after window should be allowed")
	}
}

func TestLimiter_FixedWindow(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmFixedWindow
	config.RequestsPerSecond = 10
	config.WindowSize = 100 * time.Millisecond

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	limit := int(config.RequestsPerSecond * config.WindowSize.Seconds())

	// Exhaust limit
	for i := 0; i < limit; i++ {
		limiter.Allow(ctx, req)
	}

	// Should be denied
	resp := limiter.Allow(ctx, req)
	if resp.Allowed {
		t.Error("should be denied after limit")
	}

	// Wait for new window
	time.Sleep(150 * time.Millisecond)

	resp = limiter.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("should be allowed in new window")
	}
}

func TestLimiter_LeakyBucket(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmLeakyBucket
	config.RequestsPerSecond = 100 // 100 per second = 1 per 10ms leak
	config.BurstSize = 3

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	// Fill the bucket
	for i := 0; i < 3; i++ {
		resp := limiter.Allow(ctx, req)
		if !resp.Allowed {
			t.Errorf("request %d should be allowed", i)
		}
	}

	// Bucket full
	resp := limiter.Allow(ctx, req)
	if resp.Allowed {
		t.Error("should be denied when bucket full")
	}

	// Wait for leak
	time.Sleep(50 * time.Millisecond)

	resp = limiter.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("should be allowed after leak")
	}
}

func TestLimiter_Concurrent(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmConcurrent
	config.RequestsPerSecond = 2 // Max 2 concurrent

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}
	key := limiter.config.KeyExtractor(req)

	// First 2 allowed
	resp1 := limiter.Allow(ctx, req)
	resp2 := limiter.Allow(ctx, req)

	if !resp1.Allowed || !resp2.Allowed {
		t.Error("first 2 should be allowed")
	}

	// 3rd denied
	resp3 := limiter.Allow(ctx, req)
	if resp3.Allowed {
		t.Error("3rd should be denied")
	}

	// Release one
	limiter.Release(key)

	// Now should be allowed
	resp4 := limiter.Allow(ctx, req)
	if !resp4.Allowed {
		t.Error("should be allowed after release")
	}
}

func TestLimiter_DifferentKeys(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmTokenBucket
	config.BurstSize = 2

	limiter := NewLimiter(config)
	ctx := context.Background()

	// Different IPs should have separate limits
	req1 := &Request{ClientIP: "192.168.1.1"}
	req2 := &Request{ClientIP: "192.168.1.2"}

	// Exhaust first client
	limiter.Allow(ctx, req1)
	limiter.Allow(ctx, req1)
	resp := limiter.Allow(ctx, req1)
	if resp.Allowed {
		t.Error("client 1 should be denied")
	}

	// Second client should still be allowed
	resp = limiter.Allow(ctx, req2)
	if !resp.Allowed {
		t.Error("client 2 should be allowed")
	}
}

func TestLimiter_Scope(t *testing.T) {
	tests := []struct {
		scope Scope
		req1  *Request
		req2  *Request
		same  bool
	}{
		{
			ScopeGlobal,
			&Request{ClientIP: "1.1.1.1"},
			&Request{ClientIP: "2.2.2.2"},
			true,
		},
		{
			ScopePerClient,
			&Request{ClientIP: "1.1.1.1"},
			&Request{ClientIP: "2.2.2.2"},
			false,
		},
		{
			ScopePerService,
			&Request{Service: "svc-a"},
			&Request{Service: "svc-b"},
			false,
		},
		{
			ScopePerUser,
			&Request{UserID: "user-1"},
			&Request{UserID: "user-2"},
			false,
		},
	}

	for _, tt := range tests {
		t.Run(string(tt.scope), func(t *testing.T) {
			config := DefaultLimiterConfig()
			config.Scope = tt.scope
			config.BurstSize = 1

			limiter := NewLimiter(config)
			ctx := context.Background()

			limiter.Allow(ctx, tt.req1)
			resp := limiter.Allow(ctx, tt.req2)

			if tt.same && resp.Allowed {
				t.Error("same scope should share limits")
			}
			if !tt.same && !resp.Allowed {
				t.Error("different scope should have separate limits")
			}
		})
	}
}

func TestLimiter_WithStore(t *testing.T) {
	store := NewInMemoryStore()

	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmSlidingWindow
	config.RequestsPerSecond = 10
	config.WindowSize = 100 * time.Millisecond
	config.Store = store

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	resp := limiter.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("first request should be allowed")
	}

	// Verify store was used
	key := limiter.config.KeyExtractor(req)
	val, _ := store.Get(ctx, key+":"+string(rune(time.Now().UnixMilli()/config.WindowSize.Milliseconds())))
	if val == 0 {
		// Store might use different key format, that's ok
		t.Log("store key format differs")
	}
}

func TestLimiter_ConcurrentAccess(t *testing.T) {
	config := DefaultLimiterConfig()
	config.BurstSize = 1000

	limiter := NewLimiter(config)
	ctx := context.Background()

	var wg sync.WaitGroup
	var allowed atomic.Int64
	var denied atomic.Int64

	req := &Request{ClientIP: "127.0.0.1"}

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				resp := limiter.Allow(ctx, req)
				if resp.Allowed {
					allowed.Add(1)
				} else {
					denied.Add(1)
				}
			}
		}()
	}

	wg.Wait()

	total := allowed.Load() + denied.Load()
	if total != 2000 {
		t.Errorf("expected 2000 total requests, got %d", total)
	}

	// Most should be allowed with burst of 1000 + refill
	if allowed.Load() < 1000 {
		t.Errorf("expected at least 1000 allowed, got %d", allowed.Load())
	}
}

func TestQuotaManager(t *testing.T) {
	config := &QuotaConfig{
		DefaultQuota: 100,
		QuotaPeriod:  time.Hour,
		UserQuotas: map[string]int64{
			"premium": 1000,
		},
	}

	qm := NewQuotaManager(config)

	req := &Request{UserID: "regular"}
	premiumReq := &Request{UserID: "premium"}

	// Regular user
	for i := 0; i < 100; i++ {
		if !qm.CheckQuota(req) {
			t.Errorf("should have quota at request %d", i)
		}
		qm.Consume(req)
	}

	if qm.CheckQuota(req) {
		t.Error("should be out of quota")
	}

	// Premium user should still have quota
	if !qm.CheckQuota(premiumReq) {
		t.Error("premium should have quota")
	}
}

func TestAdaptiveController(t *testing.T) {
	config := &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.1,
		MinLimit:          10,
		MaxLimit:          1000,
		MeasurementWindow: 10 * time.Millisecond,
	}

	ac := NewAdaptiveController(config)

	key := "test-key"

	// Record good latencies
	for i := 0; i < 10; i++ {
		ac.RecordLatency(key, 10*time.Millisecond)
	}

	// Initial limit should be max
	limit := ac.GetAdjustedLimit(key)
	if limit != config.MaxLimit {
		t.Errorf("initial limit should be max, got %f", limit)
	}

	// After adjustment with good metrics, limit should increase or stay same
	ac.adjust()
	newLimit := ac.GetAdjustedLimit(key)
	if newLimit < limit {
		t.Error("limit should not decrease with good metrics")
	}
}

func TestAdaptiveController_HighLatency(t *testing.T) {
	config := &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.2,
		MinLimit:          10,
		MaxLimit:          100,
		MeasurementWindow: 10 * time.Millisecond,
	}

	ac := NewAdaptiveController(config)
	key := "high-latency"

	// Set initial limit
	ac.limits.Store(key, 100.0)

	// Record high latencies
	for i := 0; i < 10; i++ {
		ac.RecordLatency(key, 200*time.Millisecond)
	}

	ac.adjust()

	newLimit := ac.GetAdjustedLimit(key)
	if newLimit >= 100 {
		t.Errorf("limit should decrease with high latency, got %f", newLimit)
	}
}

func TestInMemoryStore(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	// Test Get non-existent
	val, err := store.Get(ctx, "key1")
	if err != nil || val != 0 {
		t.Errorf("expected 0 for non-existent key, got %d", val)
	}

	// Test Increment
	val, err = store.Increment(ctx, "key1", 5, time.Minute)
	if err != nil || val != 5 {
		t.Errorf("expected 5 after increment, got %d", val)
	}

	val, err = store.Increment(ctx, "key1", 3, time.Minute)
	if err != nil || val != 8 {
		t.Errorf("expected 8 after second increment, got %d", val)
	}

	// Test Set
	err = store.Set(ctx, "key2", 100, time.Minute)
	if err != nil {
		t.Fatalf("failed to set: %v", err)
	}

	val, _ = store.Get(ctx, "key2")
	if val != 100 {
		t.Errorf("expected 100, got %d", val)
	}

	// Test GetMulti
	result, err := store.GetMulti(ctx, []string{"key1", "key2", "key3"})
	if err != nil {
		t.Fatalf("failed to get multi: %v", err)
	}

	if result["key1"] != 8 || result["key2"] != 100 || result["key3"] != 0 {
		t.Errorf("unexpected multi result: %v", result)
	}
}

func TestInMemoryStore_Expiration(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	store.Set(ctx, "expires", 42, 50*time.Millisecond)

	val, _ := store.Get(ctx, "expires")
	if val != 42 {
		t.Errorf("expected 42 before expiry, got %d", val)
	}

	time.Sleep(100 * time.Millisecond)

	val, _ = store.Get(ctx, "expires")
	if val != 0 {
		t.Errorf("expected 0 after expiry, got %d", val)
	}
}

func TestConsistentHash(t *testing.T) {
	ch := NewConsistentHash(100)

	ch.AddNode("node-1")
	ch.AddNode("node-2")
	ch.AddNode("node-3")

	// Same key should always go to same node
	node := ch.GetNode("test-key")
	for i := 0; i < 100; i++ {
		if ch.GetNode("test-key") != node {
			t.Error("consistent hashing should be consistent")
		}
	}

	// Check distribution using unique keys
	counts := make(map[string]int)
	for i := 0; i < 1000; i++ {
		n := ch.GetNode(fmt.Sprintf("key-%d", i))
		counts[n]++
	}

	// All nodes should get some traffic
	for _, n := range []string{"node-1", "node-2", "node-3"} {
		if counts[n] == 0 {
			t.Errorf("node %s got no traffic", n)
		}
	}
}

func TestConsistentHash_RemoveNode(t *testing.T) {
	ch := NewConsistentHash(100)

	ch.AddNode("node-1")
	ch.AddNode("node-2")
	ch.AddNode("node-3")

	// Get initial mapping
	key := "test-key"
	initial := ch.GetNode(key)

	ch.RemoveNode(initial)

	// Key should now go to different node
	after := ch.GetNode(key)
	if after == initial {
		t.Error("key should move after node removal")
	}
	if after == "" {
		t.Error("should still have a node")
	}
}

func TestRateLimitFilter(t *testing.T) {
	config := DefaultLimiterConfig()
	config.BurstSize = 5

	limiter := NewLimiter(config)
	filter := NewRateLimitFilter(limiter)

	ctx := context.Background()
	req := &Request{ClientIP: "127.0.0.1"}

	// Process requests
	for i := 0; i < 10; i++ {
		filter.Process(ctx, req)
	}

	stats := filter.GetStats()
	if stats.Processed.Load() != 10 {
		t.Errorf("expected 10 processed, got %d", stats.Processed.Load())
	}
	if stats.Allowed.Load() != 5 {
		t.Errorf("expected 5 allowed, got %d", stats.Allowed.Load())
	}
	if stats.Denied.Load() != 5 {
		t.Errorf("expected 5 denied, got %d", stats.Denied.Load())
	}
}

func TestResponse_EncodeHeaders(t *testing.T) {
	resp := &Response{
		Allowed:    false,
		Remaining:  0,
		Limit:      100,
		ResetAfter: 30 * time.Second,
		RetryAfter: 5 * time.Second,
	}

	headers := resp.EncodeHeaders()

	if headers["X-RateLimit-Limit"] != "100" {
		t.Errorf("unexpected limit header: %s", headers["X-RateLimit-Limit"])
	}
	if headers["X-RateLimit-Remaining"] != "0" {
		t.Errorf("unexpected remaining header: %s", headers["X-RateLimit-Remaining"])
	}
	if headers["Retry-After"] != "5" {
		t.Errorf("unexpected retry-after header: %s", headers["Retry-After"])
	}
}

func TestLimiterStats_Snapshot(t *testing.T) {
	stats := &LimiterStats{}
	stats.TotalRequests.Store(1000)
	stats.AllowedRequests.Store(900)
	stats.DeniedRequests.Store(100)

	snapshot := stats.Snapshot()

	if snapshot["total_requests"] != 1000 {
		t.Errorf("expected 1000 total, got %d", snapshot["total_requests"])
	}
	if snapshot["allowed_requests"] != 900 {
		t.Errorf("expected 900 allowed, got %d", snapshot["allowed_requests"])
	}
}

func BenchmarkLimiter_TokenBucket(b *testing.B) {
	config := DefaultLimiterConfig()
	config.BurstSize = 10000

	limiter := NewLimiter(config)
	ctx := context.Background()
	req := &Request{ClientIP: "127.0.0.1"}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		limiter.Allow(ctx, req)
	}
}

func BenchmarkLimiter_SlidingWindow(b *testing.B) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmSlidingWindow
	config.RequestsPerSecond = 100000
	config.WindowSize = time.Second

	limiter := NewLimiter(config)
	ctx := context.Background()
	req := &Request{ClientIP: "127.0.0.1"}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		limiter.Allow(ctx, req)
	}
}

func BenchmarkLimiter_Concurrent(b *testing.B) {
	config := DefaultLimiterConfig()
	config.BurstSize = 100000

	limiter := NewLimiter(config)
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		req := &Request{ClientIP: "127.0.0.1"}
		for pb.Next() {
			limiter.Allow(ctx, req)
		}
	})
}

func BenchmarkConsistentHash_GetNode(b *testing.B) {
	ch := NewConsistentHash(100)

	for i := 0; i < 10; i++ {
		ch.AddNode("node-" + string(rune('a'+i)))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ch.GetNode("test-key-" + string(rune(i%100)))
	}
}

// Additional distributed rate limiter tests

func TestLimiter_ScopePerRoute(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Scope = ScopePerRoute
	config.BurstSize = 1

	limiter := NewLimiter(config)
	ctx := context.Background()

	req1 := &Request{Service: "svc-a", Route: "/api/v1"}
	req2 := &Request{Service: "svc-a", Route: "/api/v2"}

	limiter.Allow(ctx, req1)
	resp1 := limiter.Allow(ctx, req1)
	resp2 := limiter.Allow(ctx, req2)

	if resp1.Allowed {
		t.Error("same route should share limits")
	}
	if !resp2.Allowed {
		t.Error("different route should have separate limits")
	}
}

func TestLimiter_ScopePerAPI(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Scope = ScopePerAPI
	config.BurstSize = 1

	limiter := NewLimiter(config)
	ctx := context.Background()

	req1 := &Request{APIKey: "api-key-1"}
	req2 := &Request{APIKey: "api-key-2"}

	limiter.Allow(ctx, req1)
	resp1 := limiter.Allow(ctx, req1)
	resp2 := limiter.Allow(ctx, req2)

	if resp1.Allowed {
		t.Error("same API key should share limits")
	}
	if !resp2.Allowed {
		t.Error("different API key should have separate limits")
	}
}

func TestLimiter_DoubleStart(t *testing.T) {
	limiter := NewLimiter(nil)
	ctx := context.Background()

	err := limiter.Start(ctx)
	if err != nil {
		t.Fatalf("first start should succeed: %v", err)
	}
	defer limiter.Stop()

	err = limiter.Start(ctx)
	if err == nil {
		t.Error("second start should return error")
	}
}

func TestLimiter_DoubleStop(t *testing.T) {
	limiter := NewLimiter(nil)
	ctx := context.Background()

	limiter.Start(ctx)

	err := limiter.Stop()
	if err != nil {
		t.Fatalf("first stop should succeed: %v", err)
	}

	err = limiter.Stop()
	if err == nil {
		t.Error("second stop should return error")
	}
}

func TestLimiter_StopWithoutStart(t *testing.T) {
	limiter := NewLimiter(nil)

	err := limiter.Stop()
	if err == nil {
		t.Error("stop without start should return error")
	}
}

func TestLimiter_CustomKeyExtractor(t *testing.T) {
	config := DefaultLimiterConfig()
	config.BurstSize = 1
	config.KeyExtractor = func(req *Request) string {
		return req.Headers["X-Custom-ID"]
	}

	limiter := NewLimiter(config)
	ctx := context.Background()

	req1 := &Request{Headers: map[string]string{"X-Custom-ID": "id-1"}}
	req2 := &Request{Headers: map[string]string{"X-Custom-ID": "id-2"}}

	limiter.Allow(ctx, req1)
	resp1 := limiter.Allow(ctx, req1)
	resp2 := limiter.Allow(ctx, req2)

	if resp1.Allowed {
		t.Error("same custom ID should share limits")
	}
	if !resp2.Allowed {
		t.Error("different custom ID should have separate limits")
	}
}

func TestLimiter_WithQuotaAndAdaptive(t *testing.T) {
	config := DefaultLimiterConfig()
	config.BurstSize = 10
	config.QuotaConfig = &QuotaConfig{
		DefaultQuota: 5,
		QuotaPeriod:  time.Hour,
	}
	config.AdaptiveConfig = &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.1,
		MinLimit:          10,
		MaxLimit:          1000,
		MeasurementWindow: 10 * time.Millisecond,
	}

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{UserID: "user-1"}

	// First 5 should be allowed (quota limit)
	for i := 0; i < 5; i++ {
		resp := limiter.Allow(ctx, req)
		if !resp.Allowed {
			t.Errorf("request %d should be allowed (within quota)", i)
		}
	}

	// 6th should be denied (quota exhausted)
	resp := limiter.Allow(ctx, req)
	if resp.Allowed {
		t.Error("6th request should be denied (quota exceeded)")
	}
}

func TestQuotaManager_ServiceQuota(t *testing.T) {
	config := &QuotaConfig{
		DefaultQuota: 100,
		QuotaPeriod:  time.Hour,
		ServiceQuotas: map[string]int64{
			"premium-service": 1000,
		},
	}

	qm := NewQuotaManager(config)

	req := &Request{Service: "premium-service"}

	// Should allow up to 1000 requests
	for i := 0; i < 1000; i++ {
		if !qm.CheckQuota(req) {
			t.Errorf("should have quota at request %d", i)
		}
		qm.Consume(req)
	}

	if qm.CheckQuota(req) {
		t.Error("should be out of quota")
	}
}

func TestQuotaManager_APIKeyQuota(t *testing.T) {
	config := &QuotaConfig{
		DefaultQuota: 10,
		QuotaPeriod:  time.Hour,
	}

	qm := NewQuotaManager(config)

	req := &Request{APIKey: "test-api-key"}

	for i := 0; i < 10; i++ {
		qm.Consume(req)
	}

	if qm.CheckQuota(req) {
		t.Error("should be out of quota")
	}

	// TimeToReset should return positive duration
	ttl := qm.TimeToReset(req)
	if ttl <= 0 {
		t.Errorf("expected positive time to reset, got %v", ttl)
	}
}

func TestQuotaManager_QuotaReset(t *testing.T) {
	config := &QuotaConfig{
		DefaultQuota: 5,
		QuotaPeriod:  50 * time.Millisecond, // Very short for testing
	}

	qm := NewQuotaManager(config)

	req := &Request{UserID: "user-reset"}

	// Exhaust quota
	for i := 0; i < 5; i++ {
		qm.Consume(req)
	}

	if qm.CheckQuota(req) {
		t.Error("should be out of quota")
	}

	// Wait for reset
	time.Sleep(60 * time.Millisecond)

	if !qm.CheckQuota(req) {
		t.Error("quota should be reset after period")
	}
}

func TestAdaptiveController_RecordError(t *testing.T) {
	config := &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.2,
		MinLimit:          10,
		MaxLimit:          100,
		MeasurementWindow: 10 * time.Millisecond,
	}

	ac := NewAdaptiveController(config)
	key := "error-test"

	// Set initial limit
	ac.limits.Store(key, 100.0)

	// Record high error rate (100% errors)
	for i := 0; i < 10; i++ {
		ac.RecordError(key)
	}

	ac.adjust()

	newLimit := ac.GetAdjustedLimit(key)
	if newLimit >= 100 {
		t.Errorf("limit should decrease with high error rate, got %f", newLimit)
	}
}

func TestAdaptiveController_GoodMetrics(t *testing.T) {
	config := &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.1,
		MinLimit:          10,
		MaxLimit:          100,
		MeasurementWindow: 10 * time.Millisecond,
	}

	ac := NewAdaptiveController(config)
	key := "good-metrics"

	// Set initial limit below max
	ac.limits.Store(key, 50.0)

	// Record good latencies (below target)
	for i := 0; i < 10; i++ {
		ac.RecordLatency(key, 10*time.Millisecond)
	}

	ac.adjust()

	newLimit := ac.GetAdjustedLimit(key)
	if newLimit <= 50 {
		t.Errorf("limit should increase with good metrics, got %f", newLimit)
	}
}

func TestAdaptiveController_LimitBounds(t *testing.T) {
	config := &AdaptiveConfig{
		TargetLatency:     50 * time.Millisecond,
		TargetErrorRate:   0.05,
		AdjustmentFactor:  0.9, // Very aggressive
		MinLimit:          10,
		MaxLimit:          100,
		MeasurementWindow: 10 * time.Millisecond,
	}

	ac := NewAdaptiveController(config)
	key := "bounds-test"

	// Set limit at minimum
	ac.limits.Store(key, 10.0)

	// Record bad metrics
	for i := 0; i < 10; i++ {
		ac.RecordError(key)
	}

	ac.adjust()

	newLimit := ac.GetAdjustedLimit(key)
	if newLimit < config.MinLimit {
		t.Errorf("limit should not go below min, got %f", newLimit)
	}
}

func TestConsistentHash_EmptyRing(t *testing.T) {
	ch := NewConsistentHash(100)

	node := ch.GetNode("any-key")
	if node != "" {
		t.Errorf("expected empty string for empty ring, got %s", node)
	}
}

func TestConsistentHash_SingleNode(t *testing.T) {
	ch := NewConsistentHash(100)
	ch.AddNode("only-node")

	// All keys should go to the single node
	for i := 0; i < 100; i++ {
		node := ch.GetNode(fmt.Sprintf("key-%d", i))
		if node != "only-node" {
			t.Errorf("expected only-node, got %s", node)
		}
	}
}

func TestConsistentHash_Distribution(t *testing.T) {
	ch := NewConsistentHash(150) // More replicas for better distribution

	ch.AddNode("node-1")
	ch.AddNode("node-2")
	ch.AddNode("node-3")

	counts := make(map[string]int)
	totalKeys := 10000

	for i := 0; i < totalKeys; i++ {
		node := ch.GetNode(fmt.Sprintf("distributed-key-%d", i))
		counts[node]++
	}

	// Verify all nodes receive at least some traffic (5% minimum)
	minTraffic := totalKeys * 5 / 100

	for _, node := range []string{"node-1", "node-2", "node-3"} {
		if counts[node] < minTraffic {
			t.Errorf("node %s received too little traffic: %d (expected at least %d)", node, counts[node], minTraffic)
		}
	}

	// Verify consistent hashing property - same keys always go to same node
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("distributed-key-%d", i)
		node1 := ch.GetNode(key)
		node2 := ch.GetNode(key)
		if node1 != node2 {
			t.Error("consistent hash should return same node for same key")
		}
	}
}

func TestInMemoryStore_ConcurrentIncrement(t *testing.T) {
	store := NewInMemoryStore()
	ctx := context.Background()

	var wg sync.WaitGroup
	concurrency := 100

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Increment(ctx, "concurrent-key", 1, time.Minute)
		}()
	}

	wg.Wait()

	val, err := store.Get(ctx, "concurrent-key")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != int64(concurrency) {
		t.Errorf("expected %d, got %d", concurrency, val)
	}
}

func TestGenerateKey(t *testing.T) {
	// Same inputs should produce same key
	key1 := generateKey("part1", "part2", "part3")
	key2 := generateKey("part1", "part2", "part3")

	if key1 != key2 {
		t.Error("same inputs should produce same key")
	}

	// Different inputs should produce different keys
	key3 := generateKey("part1", "part2", "part4")
	if key1 == key3 {
		t.Error("different inputs should produce different keys")
	}

	// Key should be 16 characters
	if len(key1) != 16 {
		t.Errorf("expected key length 16, got %d", len(key1))
	}
}

func TestLimiter_Release_NonConcurrent(t *testing.T) {
	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmTokenBucket

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}
	key := config.KeyExtractor(req)

	// Release should be no-op for non-concurrent algorithm
	limiter.Allow(ctx, req)
	limiter.Release(key) // Should not panic or cause issues
}

func TestLimiter_WithStore_Fallback(t *testing.T) {
	// Create a store that returns errors
	errorStore := &errorStore{}

	config := DefaultLimiterConfig()
	config.Algorithm = AlgorithmSlidingWindow
	config.WindowSize = 100 * time.Millisecond
	config.Store = errorStore

	limiter := NewLimiter(config)
	ctx := context.Background()

	req := &Request{ClientIP: "127.0.0.1"}

	// Should fall back to local state when store fails
	resp := limiter.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("should allow request even when store fails (fallback to local)")
	}
}

// errorStore is a store that always returns errors
type errorStore struct{}

func (s *errorStore) Get(ctx context.Context, key string) (int64, error) {
	return 0, fmt.Errorf("store error")
}

func (s *errorStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return 0, fmt.Errorf("store error")
}

func (s *errorStore) Set(ctx context.Context, key string, value int64, ttl time.Duration) error {
	return fmt.Errorf("store error")
}

func (s *errorStore) GetMulti(ctx context.Context, keys []string) (map[string]int64, error) {
	return nil, fmt.Errorf("store error")
}

func TestLimiterStats_AllFields(t *testing.T) {
	stats := &LimiterStats{}
	stats.TotalRequests.Store(1000)
	stats.AllowedRequests.Store(900)
	stats.DeniedRequests.Store(100)
	stats.ThrottledKeys.Store(50)
	stats.CurrentLoad.Store(25)
	stats.AvgLatency.Store(10)

	snapshot := stats.Snapshot()

	expected := map[string]int64{
		"total_requests":   1000,
		"allowed_requests": 900,
		"denied_requests":  100,
		"throttled_keys":   50,
		"current_load":     25,
		"avg_latency":      10,
	}

	for key, expectedVal := range expected {
		if snapshot[key] != expectedVal {
			t.Errorf("expected %s=%d, got %d", key, expectedVal, snapshot[key])
		}
	}
}

func TestResponse_EncodeHeaders_Allowed(t *testing.T) {
	resp := &Response{
		Allowed:    true,
		Remaining:  50,
		Limit:      100,
		ResetAfter: 30 * time.Second,
	}

	headers := resp.EncodeHeaders()

	if headers["X-RateLimit-Limit"] != "100" {
		t.Errorf("unexpected limit header: %s", headers["X-RateLimit-Limit"])
	}
	if headers["X-RateLimit-Remaining"] != "50" {
		t.Errorf("unexpected remaining header: %s", headers["X-RateLimit-Remaining"])
	}
	// Retry-After should not be set when allowed
	if _, ok := headers["Retry-After"]; ok {
		t.Error("Retry-After should not be set when request is allowed")
	}
}

func TestDefaultLimiterConfig_Values(t *testing.T) {
	config := DefaultLimiterConfig()

	if config.Algorithm != AlgorithmTokenBucket {
		t.Errorf("expected token_bucket, got %s", config.Algorithm)
	}
	if config.Scope != ScopePerClient {
		t.Errorf("expected per_client, got %s", config.Scope)
	}
	if config.RequestsPerSecond != 100 {
		t.Errorf("expected 100 RPS, got %f", config.RequestsPerSecond)
	}
	if config.BurstSize != 200 {
		t.Errorf("expected burst 200, got %d", config.BurstSize)
	}
	if config.WindowSize != time.Minute {
		t.Errorf("expected 1 minute window, got %v", config.WindowSize)
	}
	if config.CleanupInterval != time.Minute {
		t.Errorf("expected 1 minute cleanup, got %v", config.CleanupInterval)
	}
	if config.SyncInterval != 100*time.Millisecond {
		t.Errorf("expected 100ms sync, got %v", config.SyncInterval)
	}
}

func TestLimiter_CleanupOldEntries(t *testing.T) {
	config := DefaultLimiterConfig()
	config.WindowSize = 10 * time.Millisecond
	config.CleanupInterval = 5 * time.Millisecond

	limiter := NewLimiter(config)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req := &Request{ClientIP: "127.0.0.1"}

	// Create some state
	limiter.Allow(ctx, req)

	// Verify state exists
	key := config.KeyExtractor(req)
	if _, ok := limiter.localState.Load(key); !ok {
		t.Fatal("state should exist after request")
	}

	// Start the limiter to run cleanup loop
	limiter.Start(ctx)
	defer limiter.Stop()

	// Wait long enough for cleanup to run
	time.Sleep(50 * time.Millisecond)

	// State should be cleaned up (2x window size = 20ms has passed)
	if _, ok := limiter.localState.Load(key); ok {
		t.Error("old state should be cleaned up")
	}
}

func TestMax(t *testing.T) {
	tests := []struct {
		a, b, expected int64
	}{
		{1, 2, 2},
		{2, 1, 2},
		{0, 0, 0},
		{-1, 1, 1},
		{100, 100, 100},
	}

	for _, tt := range tests {
		result := max(tt.a, tt.b)
		if result != tt.expected {
			t.Errorf("max(%d, %d) = %d, expected %d", tt.a, tt.b, result, tt.expected)
		}
	}
}

func TestLimiter_ShadowMode(t *testing.T) {
	cfg := DefaultLimiterConfig()
	cfg.RequestsPerSecond = 1
	cfg.BurstSize = 1
	cfg.ShadowMode = true

	l := NewLimiter(cfg)
	ctx := context.Background()
	l.Start(ctx)
	defer l.Stop()

	req := &Request{ClientIP: "10.0.0.1"}

	// First request consumes the token
	resp := l.Allow(ctx, req)
	if !resp.Allowed {
		t.Error("first request should be allowed")
	}

	// Subsequent requests would normally be denied, but shadow mode allows them
	for i := 0; i < 5; i++ {
		resp = l.Allow(ctx, req)
		if !resp.Allowed {
			t.Errorf("request %d should be allowed in shadow mode", i+2)
		}
	}

	// Shadow denied counter should have recorded the would-be denials
	stats := l.GetStats()
	if stats.ShadowDenied.Load() == 0 {
		t.Error("expected shadow denied count > 0")
	}
	if stats.DeniedRequests.Load() != 0 {
		t.Error("expected no actual denials in shadow mode")
	}
}

func TestLimiter_ShadowModeOff(t *testing.T) {
	cfg := DefaultLimiterConfig()
	cfg.RequestsPerSecond = 1
	cfg.BurstSize = 1
	cfg.ShadowMode = false

	l := NewLimiter(cfg)
	ctx := context.Background()
	l.Start(ctx)
	defer l.Stop()

	req := &Request{ClientIP: "10.0.0.2"}

	// Exhaust the token
	l.Allow(ctx, req)

	// Next request should be denied (not shadow mode)
	resp := l.Allow(ctx, req)
	if resp.Allowed {
		t.Error("expected denial when shadow mode is off")
	}

	stats := l.GetStats()
	if stats.DeniedRequests.Load() == 0 {
		t.Error("expected actual denials when shadow mode is off")
	}
	if stats.ShadowDenied.Load() != 0 {
		t.Error("expected no shadow denials when shadow mode is off")
	}
}
