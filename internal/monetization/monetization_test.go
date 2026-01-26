package monetization

import (
	"context"
	"testing"
	"time"
)

func TestPlanManagement(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	plan := &Plan{
		ID:           "pro",
		Name:         "Pro Plan",
		Tier:         PlanPro,
		RateLimit:    100,
		DailyQuota:   10000,
		MonthlyQuota: 300000,
		MonthlyPrice: 99.99,
	}

	if err := engine.CreatePlan(plan); err != nil {
		t.Fatalf("create plan failed: %v", err)
	}

	got, err := engine.GetPlan("pro")
	if err != nil {
		t.Fatalf("get plan failed: %v", err)
	}
	if got.Name != "Pro Plan" {
		t.Errorf("expected Pro Plan, got %s", got.Name)
	}

	plans := engine.ListPlans()
	if len(plans) != 1 {
		t.Errorf("expected 1 plan, got %d", len(plans))
	}
}

func TestAPIKeyLifecycle(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	engine.CreatePlan(&Plan{
		ID:        "free",
		Tier:      PlanFree,
		RateLimit: 10,
	})

	key, err := engine.CreateAPIKey("test-key", "user-123", "free", []string{"read"})
	if err != nil {
		t.Fatalf("create key failed: %v", err)
	}

	if key.Key == "" {
		t.Error("expected non-empty key")
	}
	if !key.Active {
		t.Error("expected active key")
	}

	// Validate
	validated, err := engine.ValidateKey(key.Key)
	if err != nil {
		t.Fatalf("validate key failed: %v", err)
	}
	if validated.ID != key.ID {
		t.Errorf("expected key ID %s, got %s", key.ID, validated.ID)
	}

	// Revoke
	if err := engine.RevokeKey(key.ID); err != nil {
		t.Fatalf("revoke key failed: %v", err)
	}

	_, err = engine.ValidateKey(key.Key)
	if err == nil {
		t.Error("expected error for revoked key")
	}
}

func TestInvalidKeyValidation(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	_, err := engine.ValidateKey("invalid-key")
	if err == nil {
		t.Error("expected error for invalid key")
	}
}

func TestUsageRecording(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	engine.CreatePlan(&Plan{
		ID:         "test",
		RateLimit:  100,
		DailyQuota: 1000,
	})

	key, _ := engine.CreateAPIKey("test", "user-1", "test", nil)

	record := &UsageRecord{
		APIKeyID:     key.ID,
		Endpoint:     "/api/v1/users",
		Method:       "GET",
		StatusCode:   200,
		Latency:      10 * time.Millisecond,
		RequestSize:  100,
		ResponseSize: 500,
		Timestamp:    time.Now(),
	}

	err := engine.RecordUsage(context.Background(), record)
	if err != nil {
		t.Fatalf("record usage failed: %v", err)
	}

	stats := engine.GetStats()
	if stats["total_requests"] != 1 {
		t.Errorf("expected 1 request, got %d", stats["total_requests"])
	}
}

func TestQuotaEnforcement(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	engine.CreatePlan(&Plan{
		ID:         "limited",
		RateLimit:  10,
		DailyQuota: 3,
	})

	key, _ := engine.CreateAPIKey("test", "user-1", "limited", nil)

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		engine.RecordUsage(ctx, &UsageRecord{
			APIKeyID:   key.ID,
			StatusCode: 200,
			Timestamp:  time.Now(),
		})
	}

	// Fourth request should exceed quota
	err := engine.RecordUsage(ctx, &UsageRecord{
		APIKeyID:   key.ID,
		StatusCode: 200,
		Timestamp:  time.Now(),
	})
	if err == nil {
		t.Error("expected quota exceeded error")
	}

	stats := engine.GetStats()
	if stats["quota_exceeded"] < 1 {
		t.Error("expected quota_exceeded counter > 0")
	}
}

func TestUsageSummary(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	engine.CreatePlan(&Plan{ID: "test", DailyQuota: 10000})
	key, _ := engine.CreateAPIKey("test", "user-1", "test", nil)

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		engine.RecordUsage(ctx, &UsageRecord{
			APIKeyID:     key.ID,
			StatusCode:   200,
			RequestSize:  100,
			ResponseSize: 500,
			Latency:      10 * time.Millisecond,
			Timestamp:    time.Now(),
		})
	}

	summary := engine.GetUsageSummary(key.ID, time.Now().Add(-1*time.Hour), time.Now().Add(time.Hour))
	if summary.TotalRequests != 5 {
		t.Errorf("expected 5 total requests, got %d", summary.TotalRequests)
	}
}

func TestWebhookManagement(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	wh := &BillingWebhook{
		URL:    "https://example.com/webhook",
		Events: []string{"quota_exceeded"},
		Active: true,
	}

	if err := engine.AddWebhook(wh); err != nil {
		t.Fatalf("add webhook failed: %v", err)
	}

	if err := engine.RemoveWebhook(wh.ID); err != nil {
		t.Fatalf("remove webhook failed: %v", err)
	}

	// Remove non-existent
	if err := engine.RemoveWebhook("nonexistent"); err == nil {
		t.Error("expected error for non-existent webhook")
	}
}

func TestCreateAPIKeyWithoutPlan(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig())

	key, err := engine.CreateAPIKey("test", "user-1", "", nil)
	if err != nil {
		t.Fatalf("create key failed: %v", err)
	}

	if key.PlanID != "free" {
		t.Errorf("expected default plan 'free', got '%s'", key.PlanID)
	}
}
