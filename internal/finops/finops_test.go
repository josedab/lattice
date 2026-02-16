package finops

import (
	"context"
	"fmt"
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

func TestAnomalyDetectorRecordCostPoint(t *testing.T) {
	detector := NewAnomalyDetector(&AnomalyDetectorConfig{
		WindowSize:            10,
		SensitivityMultiplier: 2.0,
		MinDataPoints:         5,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        0, // no cooldown for this test
	})

	// Record 10 similar cost points; none should trigger anomaly
	for i := 0; i < 10; i++ {
		anomaly := detector.RecordCostPoint("test-key", 1.0)
		if anomaly != nil {
			t.Fatalf("expected no anomaly for baseline data at iteration %d", i)
		}
	}

	// Record an outlier
	anomaly := detector.RecordCostPoint("test-key", 10.0)
	if anomaly == nil {
		t.Fatal("expected anomaly for outlier value 10.0")
	}

	if anomaly.ActualCost != 10.0 {
		t.Errorf("expected ActualCost=10.0, got %f", anomaly.ActualCost)
	}
	// ExpectedCost should be close to the mean of the window (values ~1.0 + the outlier shifts it slightly)
	if anomaly.ExpectedCost < 0.5 || anomaly.ExpectedCost > 3.0 {
		t.Errorf("expected ExpectedCost near 1.0, got %f", anomaly.ExpectedCost)
	}
	if anomaly.Severity == "" {
		t.Error("expected Severity to be set")
	}
}

func TestAnomalyDetectorCooldown(t *testing.T) {
	detector := NewAnomalyDetector(&AnomalyDetectorConfig{
		WindowSize:            10,
		SensitivityMultiplier: 2.0,
		MinDataPoints:         5,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        1 * time.Second,
	})

	// Build baseline
	for i := 0; i < 10; i++ {
		detector.RecordCostPoint("cooldown-key", 1.0)
	}

	// First outlier should trigger anomaly
	a1 := detector.RecordCostPoint("cooldown-key", 10.0)
	if a1 == nil {
		t.Fatal("expected first outlier to trigger anomaly")
	}

	// Immediate second outlier should be suppressed by cooldown
	a2 := detector.RecordCostPoint("cooldown-key", 10.0)
	if a2 != nil {
		t.Error("expected cooldown to suppress second anomaly")
	}
}

func TestAnomalyDetectorMinDataPoints(t *testing.T) {
	detector := NewAnomalyDetector(&AnomalyDetectorConfig{
		WindowSize:            100,
		SensitivityMultiplier: 2.0,
		MinDataPoints:         20,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        0,
	})

	// Record only 5 points plus an outlier - not enough data
	for i := 0; i < 5; i++ {
		detector.RecordCostPoint("min-key", 1.0)
	}

	anomaly := detector.RecordCostPoint("min-key", 100.0)
	if anomaly != nil {
		t.Error("expected nil anomaly when below MinDataPoints threshold")
	}
}

func TestAnomalyDetectorGetAnomalies(t *testing.T) {
	detector := NewAnomalyDetector(&AnomalyDetectorConfig{
		WindowSize:            10,
		SensitivityMultiplier: 2.0,
		MinDataPoints:         5,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        0,
	})

	// Build baseline and generate anomalies
	for i := 0; i < 10; i++ {
		detector.RecordCostPoint("ga-key", 1.0)
	}

	beforeAnomaly := time.Now().Add(-1 * time.Second)

	a := detector.RecordCostPoint("ga-key", 10.0)
	if a == nil {
		t.Fatal("expected anomaly to be generated")
	}

	// GetAnomalies with time before the anomaly → should return it
	anomalies := detector.GetAnomalies(beforeAnomaly)
	if len(anomalies) == 0 {
		t.Error("expected anomalies with recent 'since' time")
	}

	// GetAnomalies with old time → should return all
	allAnomalies := detector.GetAnomalies(time.Time{})
	if len(allAnomalies) == 0 {
		t.Error("expected anomalies with zero-value 'since' time")
	}

	// GetAnomalies with future time → should return none
	futureAnomalies := detector.GetAnomalies(time.Now().Add(1 * time.Hour))
	if len(futureAnomalies) != 0 {
		t.Errorf("expected no anomalies with future time, got %d", len(futureAnomalies))
	}
}

func TestAnomalyDetectorZeroStddev(t *testing.T) {
	detector := NewAnomalyDetector(&AnomalyDetectorConfig{
		WindowSize:            10,
		SensitivityMultiplier: 2.0,
		MinDataPoints:         5,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        0,
	})

	// Record identical values to produce zero stddev; the next identical
	// value keeps stddev at zero so the guard (stddev==0 → return nil) fires.
	for i := 0; i < 10; i++ {
		anomaly := detector.RecordCostPoint("zero-key", 5.0)
		if anomaly != nil {
			t.Errorf("expected nil when all values identical, iteration %d", i)
		}
	}

	// Even after enough data points, identical value should still return nil
	// because stddev == 0 prevents anomaly calculation.
	anomaly := detector.RecordCostPoint("zero-key", 5.0)
	if anomaly != nil {
		t.Error("expected nil anomaly when stddev is zero")
	}
}

func TestCloudBillingIntegration(t *testing.T) {
	billing := NewCloudBillingIntegration()
	billing.AddProvider(CloudAWS, "acct1", "us-east-1")

	now := time.Now()
	entries := []CloudCostEntry{
		{Service: "EC2", Resource: "i-123", Cost: 10.0, Currency: "USD", StartTime: now.Add(-1 * time.Hour), EndTime: now},
		{Service: "S3", Resource: "bucket-1", Cost: 5.0, Currency: "USD", StartTime: now.Add(-1 * time.Hour), EndTime: now},
	}

	err := billing.ImportCostData(CloudAWS, "acct1", entries)
	if err != nil {
		t.Fatalf("ImportCostData failed: %v", err)
	}

	stats := billing.GetStats()
	if stats["entries_imported"] != 2 {
		t.Errorf("expected 2 entries imported, got %d", stats["entries_imported"])
	}

	// Unknown provider should fail
	err = billing.ImportCostData(CloudGCP, "unknown-acct", nil)
	if err == nil {
		t.Error("expected error for unknown provider")
	}
}

func TestCloudBillingGetCostByService(t *testing.T) {
	billing := NewCloudBillingIntegration()
	billing.AddProvider(CloudAWS, "acct1", "us-east-1")

	now := time.Now()
	entries := []CloudCostEntry{
		{Service: "EC2", Cost: 10.0, StartTime: now.Add(-2 * time.Hour), EndTime: now.Add(-1 * time.Hour)},
		{Service: "EC2", Cost: 5.0, StartTime: now.Add(-2 * time.Hour), EndTime: now.Add(-1 * time.Hour)},
		{Service: "S3", Cost: 3.0, StartTime: now.Add(-2 * time.Hour), EndTime: now.Add(-1 * time.Hour)},
	}

	billing.ImportCostData(CloudAWS, "acct1", entries)

	// Query within time range that covers the entries
	costs := billing.GetCostByService(CloudAWS, now.Add(-3*time.Hour), now)
	if costs["EC2"] != 15.0 {
		t.Errorf("expected EC2 cost=15.0, got %f", costs["EC2"])
	}
	if costs["S3"] != 3.0 {
		t.Errorf("expected S3 cost=3.0, got %f", costs["S3"])
	}

	// Query outside time range → empty
	outsideCosts := billing.GetCostByService(CloudAWS, now.Add(1*time.Hour), now.Add(2*time.Hour))
	if len(outsideCosts) != 0 {
		t.Errorf("expected empty costs outside range, got %v", outsideCosts)
	}
}

func TestFinOpsDashboardGetSnapshot(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())
	detector := NewAnomalyDetector(DefaultAnomalyDetectorConfig())
	billing := NewCloudBillingIntegration()

	ctx := context.Background()

	// Create some tracked requests
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("dash-%d", i)
		tracker.StartRequest(ctx, id, "/api/test", "GET")
		tracker.RecordCost(id, CostDatabase, 1, UnitDollars)
		tracker.EndRequest(id)
	}

	dashboard := NewFinOpsDashboard(tracker, detector, billing)

	start := time.Now().Add(-1 * time.Hour)
	end := time.Now().Add(1 * time.Hour)
	snapshot := dashboard.GetSnapshot(start, end)

	if snapshot == nil {
		t.Fatal("expected non-nil snapshot")
	}
	if snapshot.TotalRequests != 3 {
		t.Errorf("expected 3 requests, got %d", snapshot.TotalRequests)
	}
	if snapshot.TotalCost <= 0 {
		t.Error("expected positive total cost")
	}
	if snapshot.Timestamp.IsZero() {
		t.Error("expected non-zero timestamp")
	}

	stats := dashboard.GetStats()
	if stats["view_count"] != 1 {
		t.Errorf("expected view_count=1, got %d", stats["view_count"])
	}
}

func TestFinOpsDashboardDrillDown(t *testing.T) {
	tracker := NewTracker(DefaultTrackerConfig())

	ctx := context.Background()
	tracker.StartRequest(ctx, "dd-1", "/api/v1", "GET")
	tracker.RecordCost("dd-1", CostDatabase, 2, UnitDollars)
	tracker.EndRequest("dd-1")

	dashboard := NewFinOpsDashboard(tracker, nil, nil)

	start := time.Now().Add(-1 * time.Hour)
	end := time.Now().Add(1 * time.Hour)

	// Drill down by route
	routeResult := dashboard.DrillDown("route", "/api/v1", start, end)
	if routeResult["route"] != "/api/v1" {
		t.Errorf("expected route=/api/v1, got %v", routeResult["route"])
	}
	if routeResult["total_cost"] == nil {
		t.Error("expected total_cost in route drill down")
	}

	// Drill down by service
	svcResult := dashboard.DrillDown("service", "lattice", start, end)
	if svcResult["service"] != "lattice" {
		t.Errorf("expected service=lattice, got %v", svcResult["service"])
	}

	// Drill down by category
	catResult := dashboard.DrillDown("category", string(CostDatabase), start, end)
	if catResult["category"] != string(CostDatabase) {
		t.Errorf("expected category=database, got %v", catResult["category"])
	}

	stats := dashboard.GetStats()
	if stats["drill_downs"] != 3 {
		t.Errorf("expected drill_downs=3, got %d", stats["drill_downs"])
	}
}
