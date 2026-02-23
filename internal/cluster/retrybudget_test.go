package cluster

import (
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestRetryBudget_AllowRetryUnderThreshold(t *testing.T) {
	budget := NewRetryBudget(&RetryBudgetConfig{
		Window:               10 * time.Second,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 5,
	})

	// Record 10 requests
	for i := 0; i < 10; i++ {
		budget.RecordRequest()
	}

	// 1 retry out of 11 total = 9% ratio, should be allowed
	budget.RecordRetry()
	if !budget.AllowRetry() {
		t.Error("expected retry to be allowed under threshold")
	}
}

func TestRetryBudget_DenyRetryOverThreshold(t *testing.T) {
	budget := NewRetryBudget(&RetryBudgetConfig{
		Window:               10 * time.Second,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 5,
	})

	// Record 10 requests
	for i := 0; i < 10; i++ {
		budget.RecordRequest()
	}

	// Record 5 retries = 5/15 = 33% ratio, should be denied
	for i := 0; i < 5; i++ {
		budget.RecordRetry()
	}

	if budget.AllowRetry() {
		t.Error("expected retry to be denied over threshold")
	}
}

func TestRetryBudget_AllowBelowMinRequests(t *testing.T) {
	budget := NewRetryBudget(&RetryBudgetConfig{
		Window:               10 * time.Second,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 20,
	})

	// Only 3 requests, well below min threshold
	for i := 0; i < 3; i++ {
		budget.RecordRequest()
	}
	// 3 retries = 50% ratio, but below min requests so should be allowed
	for i := 0; i < 3; i++ {
		budget.RecordRetry()
	}

	if !budget.AllowRetry() {
		t.Error("expected retry to be allowed below min request threshold")
	}
}

func TestRetryBudget_Stats(t *testing.T) {
	budget := NewRetryBudget(&RetryBudgetConfig{
		Window:               10 * time.Second,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 5,
	})

	for i := 0; i < 8; i++ {
		budget.RecordRequest()
	}
	for i := 0; i < 2; i++ {
		budget.RecordRetry()
	}

	stats := budget.Stats()
	if stats.Requests != 8 {
		t.Errorf("expected 8 requests, got %d", stats.Requests)
	}
	if stats.Retries != 2 {
		t.Errorf("expected 2 retries, got %d", stats.Retries)
	}
	if stats.RetryRatio != 0.2 {
		t.Errorf("expected ratio 0.2, got %f", stats.RetryRatio)
	}
}

func TestRetryBudget_DefaultConfig(t *testing.T) {
	budget := NewRetryBudget(nil)
	if budget == nil {
		t.Fatal("expected non-nil budget")
	}
	if budget.maxRetryRatio != 0.2 {
		t.Errorf("expected default ratio 0.2, got %f", budget.maxRetryRatio)
	}
	if budget.window != 10*time.Second {
		t.Errorf("expected default window 10s, got %v", budget.window)
	}
}

func TestRetryBudget_WindowExpiration(t *testing.T) {
	budget := NewRetryBudget(&RetryBudgetConfig{
		Window:               50 * time.Millisecond,
		MaxRetryRatio:        0.2,
		MinRequestsPerWindow: 5,
	})

	// Record 10 requests and 5 retries (over budget)
	for i := 0; i < 10; i++ {
		budget.RecordRequest()
	}
	for i := 0; i < 5; i++ {
		budget.RecordRetry()
	}

	if budget.AllowRetry() {
		t.Error("expected retry to be denied over threshold")
	}

	// Wait for window to expire
	time.Sleep(60 * time.Millisecond)

	// After window expires, should allow retries (low traffic mode)
	if !budget.AllowRetry() {
		t.Error("expected retry to be allowed after window expiration")
	}
}

func TestEvictBefore(t *testing.T) {
	now := time.Now()
	times := []time.Time{
		now.Add(-5 * time.Second),
		now.Add(-3 * time.Second),
		now.Add(-1 * time.Second),
		now,
	}

	result := evictBefore(times, now.Add(-2*time.Second))
	if len(result) != 2 {
		t.Errorf("expected 2 remaining after eviction, got %d", len(result))
	}
}

func TestCluster_RetryBudget(t *testing.T) {
	cfg := types.ClusterConfig{
		Name:         "test-cluster",
		LoadBalancer: types.LoadBalancerRoundRobin,
		Endpoints: []types.EndpointConfig{
			{Address: "127.0.0.1", Port: 8080},
		},
	}

	cluster, err := NewCluster(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	budget := cluster.RetryBudget()
	if budget == nil {
		t.Fatal("expected non-nil retry budget")
	}

	// Budget should allow retries initially
	if !budget.AllowRetry() {
		t.Error("expected budget to allow retries initially")
	}
}
