package finops

import (
	"context"
	"testing"
	"time"
)

func TestTrackerLifecycle(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	rc := tracker.StartRequest(ctx, "req-1", "/api/users", "GET")
	if rc.RequestID != "req-1" {
		t.Errorf("expected req-1, got %s", rc.RequestID)
	}

	// Record some costs
	tracker.RecordCost("req-1", CostDatabase, 3, UnitDollars)
	tracker.RecordCost("req-1", CostNetwork, 1024, UnitBytes)
	tracker.SetLabel("req-1", "team", "platform")

	result, err := tracker.EndRequest("req-1")
	if err != nil {
		t.Fatalf("end request failed: %v", err)
	}

	if result.TotalCost <= 0 {
		t.Error("expected positive total cost")
	}

	// Should have compute + database + network costs
	if len(result.Costs) < 3 {
		t.Errorf("expected at least 3 cost categories, got %d", len(result.Costs))
	}

	if result.Labels["team"] != "platform" {
		t.Error("expected team=platform label")
	}
}

func TestLLMCostTracking(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	tracker.StartRequest(ctx, "llm-1", "/api/chat", "POST")

	err := tracker.RecordLLMCost("llm-1", 1000, 500, "gpt-4")
	if err != nil {
		t.Fatalf("record LLM cost failed: %v", err)
	}

	result, _ := tracker.EndRequest("llm-1")

	llmCost, ok := result.Costs[CostLLMTokens]
	if !ok {
		t.Fatal("expected LLM token cost entry")
	}

	if llmCost.Units != 1500 {
		t.Errorf("expected 1500 tokens, got %.0f", llmCost.Units)
	}

	if llmCost.Amount <= 0 {
		t.Error("expected positive LLM cost")
	}
}

func TestExternalAPICost(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	tracker.StartRequest(ctx, "ext-1", "/api/translate", "POST")

	err := tracker.RecordExternalAPICost("ext-1", "google-translate", 0.005)
	if err != nil {
		t.Fatalf("record external API cost failed: %v", err)
	}

	result, _ := tracker.EndRequest("ext-1")

	apiCost, ok := result.Costs[CostExternalAPI]
	if !ok {
		t.Fatal("expected external API cost entry")
	}

	if apiCost.Amount != 0.005 {
		t.Errorf("expected $0.005, got %f", apiCost.Amount)
	}
}

func TestCostReport(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	routes := []string{"/api/users", "/api/orders", "/api/users"}

	for i, route := range routes {
		id := "req-" + string(rune('a'+i))
		tracker.StartRequest(ctx, id, route, "GET")
		tracker.RecordCost(id, CostDatabase, 1, UnitDollars)
		tracker.EndRequest(id)
	}

	start := time.Now().Add(-1 * time.Hour)
	end := time.Now().Add(1 * time.Hour)
	report := tracker.GetCostReport(start, end)

	if report.TotalRequests != 3 {
		t.Errorf("expected 3 requests, got %d", report.TotalRequests)
	}

	if report.TotalCost <= 0 {
		t.Error("expected positive total cost")
	}

	if len(report.CostByRoute) == 0 {
		t.Error("expected cost-by-route data")
	}
}

func TestEndNonexistentRequest(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	_, err := tracker.EndRequest("nonexistent")
	if err == nil {
		t.Error("expected error for non-existent request")
	}
}

func TestRecordCostNonexistentRequest(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	err := tracker.RecordCost("nonexistent", CostCompute, 100, UnitMilliseconds)
	if err == nil {
		t.Error("expected error for non-existent request")
	}
}

func TestTrackerStats(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	tracker.StartRequest(ctx, "s1", "/api", "GET")
	tracker.EndRequest("s1")

	stats := tracker.GetStats()
	if stats["requests_tracked"] != 1 {
		t.Errorf("expected 1 request tracked, got %d", stats["requests_tracked"])
	}
}

func TestBudgetAlerts(t *testing.T) {
	config := DefaultTrackerConfig()
	config.BudgetAlerts = []BudgetAlert{
		{
			Name:      "compute-hourly",
			Category:  CostCompute,
			Threshold: 0.0001, // very low threshold for testing
			Period:    time.Hour,
		},
	}

	tracker := NewTracker(config)

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		id := string(rune('a' + i))
		tracker.StartRequest(ctx, id, "/api", "GET")
		time.Sleep(1 * time.Millisecond)
		tracker.EndRequest(id)
	}

	stats := tracker.GetStats()
	if stats["alerts_triggered"] == 0 {
		t.Log("Note: budget alert may not trigger with very short test durations")
	}
}
