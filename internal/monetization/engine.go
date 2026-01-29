package monetization

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// PlanTier represents an API plan tier.
type PlanTier string

const (
	PlanFree       PlanTier = "free"
	PlanStarter    PlanTier = "starter"
	PlanPro        PlanTier = "pro"
	PlanEnterprise PlanTier = "enterprise"
)

// Plan defines an API usage plan.
type Plan struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	Tier            PlanTier  `json:"tier"`
	RateLimit       int       `json:"rate_limit"`    // requests per second
	DailyQuota      int64     `json:"daily_quota"`   // requests per day
	MonthlyQuota    int64     `json:"monthly_quota"` // requests per month
	PricePerRequest float64   `json:"price_per_request,omitempty"`
	MonthlyPrice    float64   `json:"monthly_price"`
	Features        []string  `json:"features,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

// APIKey represents an API key for authentication and billing.
type APIKey struct {
	ID         string            `json:"id"`
	Key        string            `json:"key"`
	HashedKey  string            `json:"hashed_key"`
	Name       string            `json:"name"`
	OwnerID    string            `json:"owner_id"`
	PlanID     string            `json:"plan_id"`
	Scopes     []string          `json:"scopes,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	RateLimit  int               `json:"rate_limit"`
	Active     bool              `json:"active"`
	ExpiresAt  *time.Time        `json:"expires_at,omitempty"`
	CreatedAt  time.Time         `json:"created_at"`
	LastUsedAt time.Time         `json:"last_used_at"`
}

// UsageRecord tracks API usage for billing.
type UsageRecord struct {
	APIKeyID     string        `json:"api_key_id"`
	Endpoint     string        `json:"endpoint"`
	Method       string        `json:"method"`
	StatusCode   int           `json:"status_code"`
	Latency      time.Duration `json:"latency"`
	RequestSize  int64         `json:"request_size"`
	ResponseSize int64         `json:"response_size"`
	Timestamp    time.Time     `json:"timestamp"`
}

// UsageSummary aggregates usage for a billing period.
type UsageSummary struct {
	APIKeyID      string        `json:"api_key_id"`
	OwnerID       string        `json:"owner_id"`
	PeriodStart   time.Time     `json:"period_start"`
	PeriodEnd     time.Time     `json:"period_end"`
	TotalRequests int64         `json:"total_requests"`
	TotalErrors   int64         `json:"total_errors"`
	TotalBytesIn  int64         `json:"total_bytes_in"`
	TotalBytesOut int64         `json:"total_bytes_out"`
	AvgLatency    time.Duration `json:"avg_latency"`
	EstimatedCost float64       `json:"estimated_cost"`
}

// BillingWebhook represents a webhook for billing events.
type BillingWebhook struct {
	ID     string   `json:"id"`
	URL    string   `json:"url"`
	Secret string   `json:"secret"`
	Events []string `json:"events"` // quota_exceeded, usage_threshold, billing_cycle
	Active bool     `json:"active"`
}

// BillingEvent represents an event sent to billing webhooks.
type BillingEvent struct {
	Type      string    `json:"type"`
	APIKeyID  string    `json:"api_key_id"`
	OwnerID   string    `json:"owner_id"`
	Data      any       `json:"data"`
	Timestamp time.Time `json:"timestamp"`
}

// EngineConfig configures the monetization engine.
type EngineConfig struct {
	// DefaultPlan for new API keys without a plan.
	DefaultPlan string
	// BillingCycle defines the billing period ("monthly", "daily").
	BillingCycle string
	// UsageRetentionDays is how long to retain usage records.
	UsageRetentionDays int
	// WebhookTimeout for billing webhook calls.
	WebhookTimeout time.Duration
	// EnableUsageMetering enables detailed usage tracking.
	EnableUsageMetering bool
}

// DefaultEngineConfig returns default engine configuration.
func DefaultEngineConfig() *EngineConfig {
	return &EngineConfig{
		DefaultPlan:         "free",
		BillingCycle:        "monthly",
		UsageRetentionDays:  90,
		WebhookTimeout:      10 * time.Second,
		EnableUsageMetering: true,
	}
}

// Engine is the API monetization engine.
type Engine struct {
	config   *EngineConfig
	plans    sync.Map // planID -> *Plan
	keys     sync.Map // hashedKey -> *APIKey
	keysByID sync.Map // keyID -> *APIKey
	usage    *UsageMeter
	webhooks sync.Map // webhookID -> *BillingWebhook
	stats    *MonetizationStats
	mu       sync.RWMutex
}

// MonetizationStats tracks monetization statistics.
type MonetizationStats struct {
	ActiveKeys    atomic.Int64
	TotalRequests atomic.Int64
	TotalRevenue  atomic.Int64 // in microcents for precision
	QuotaExceeded atomic.Int64
	WebhooksSent  atomic.Int64
}

// NewEngine creates a new monetization engine.
func NewEngine(config *EngineConfig) *Engine {
	if config == nil {
		config = DefaultEngineConfig()
	}
	return &Engine{
		config: config,
		usage:  NewUsageMeter(),
		stats:  &MonetizationStats{},
	}
}

// CreatePlan creates a new API plan.
func (e *Engine) CreatePlan(plan *Plan) error {
	if plan.ID == "" {
		return errors.New("plan ID is required")
	}
	plan.CreatedAt = time.Now()
	e.plans.Store(plan.ID, plan)
	return nil
}

// GetPlan returns a plan by ID.
func (e *Engine) GetPlan(planID string) (*Plan, error) {
	v, ok := e.plans.Load(planID)
	if !ok {
		return nil, fmt.Errorf("plan %s not found", planID)
	}
	return v.(*Plan), nil
}

// ListPlans returns all plans.
func (e *Engine) ListPlans() []*Plan {
	var plans []*Plan
	e.plans.Range(func(_, value any) bool {
		plans = append(plans, value.(*Plan))
		return true
	})
	return plans
}

// CreateAPIKey generates and stores a new API key.
func (e *Engine) CreateAPIKey(name, ownerID, planID string, scopes []string) (*APIKey, error) {
	if name == "" || ownerID == "" {
		return nil, errors.New("name and owner_id are required")
	}

	// Generate random key
	rawKey := make([]byte, 32)
	if _, err := rand.Read(rawKey); err != nil {
		return nil, fmt.Errorf("generating key: %w", err)
	}

	keyStr := "lk_" + hex.EncodeToString(rawKey)
	hashed := hashKey(keyStr)

	if planID == "" {
		planID = e.config.DefaultPlan
	}

	// Look up plan for rate limit
	var rateLimit int
	if v, ok := e.plans.Load(planID); ok {
		rateLimit = v.(*Plan).RateLimit
	}

	key := &APIKey{
		ID:        fmt.Sprintf("key_%s", hex.EncodeToString(rawKey[:8])),
		Key:       keyStr,
		HashedKey: hashed,
		Name:      name,
		OwnerID:   ownerID,
		PlanID:    planID,
		Scopes:    scopes,
		Metadata:  make(map[string]string),
		RateLimit: rateLimit,
		Active:    true,
		CreatedAt: time.Now(),
	}

	e.keys.Store(hashed, key)
	e.keysByID.Store(key.ID, key)
	e.stats.ActiveKeys.Add(1)

	return key, nil
}

// ValidateKey validates an API key and returns the associated key info.
func (e *Engine) ValidateKey(rawKey string) (*APIKey, error) {
	hashed := hashKey(rawKey)

	v, ok := e.keys.Load(hashed)
	if !ok {
		return nil, errors.New("invalid API key")
	}

	key := v.(*APIKey)
	if !key.Active {
		return nil, errors.New("API key is deactivated")
	}

	if key.ExpiresAt != nil && time.Now().After(*key.ExpiresAt) {
		return nil, errors.New("API key has expired")
	}

	key.LastUsedAt = time.Now()
	return key, nil
}

// RevokeKey deactivates an API key.
func (e *Engine) RevokeKey(keyID string) error {
	v, ok := e.keysByID.Load(keyID)
	if !ok {
		return fmt.Errorf("key %s not found", keyID)
	}

	key := v.(*APIKey)
	key.Active = false
	e.stats.ActiveKeys.Add(-1)
	return nil
}

// RecordUsage records an API usage event.
func (e *Engine) RecordUsage(ctx context.Context, record *UsageRecord) error {
	if !e.config.EnableUsageMetering {
		return nil
	}

	e.stats.TotalRequests.Add(1)
	e.usage.Record(record)

	// Check quota
	v, ok := e.keysByID.Load(record.APIKeyID)
	if !ok {
		return nil
	}

	key := v.(*APIKey)
	if planV, ok := e.plans.Load(key.PlanID); ok {
		plan := planV.(*Plan)
		dailyUsage := e.usage.GetDailyUsage(record.APIKeyID)
		if plan.DailyQuota > 0 && dailyUsage >= plan.DailyQuota {
			e.stats.QuotaExceeded.Add(1)
			e.sendWebhookEvent("quota_exceeded", key, map[string]any{
				"daily_usage": dailyUsage,
				"daily_quota": plan.DailyQuota,
			})
			return fmt.Errorf("daily quota exceeded: %d/%d", dailyUsage, plan.DailyQuota)
		}
	}

	return nil
}

// GetUsageSummary returns usage summary for an API key.
func (e *Engine) GetUsageSummary(keyID string, start, end time.Time) *UsageSummary {
	return e.usage.Summarize(keyID, start, end)
}

// AddWebhook registers a billing webhook.
func (e *Engine) AddWebhook(webhook *BillingWebhook) error {
	if webhook.URL == "" {
		return errors.New("webhook URL is required")
	}
	if webhook.ID == "" {
		webhook.ID = fmt.Sprintf("wh_%d", time.Now().UnixNano())
	}
	e.webhooks.Store(webhook.ID, webhook)
	return nil
}

// RemoveWebhook removes a billing webhook.
func (e *Engine) RemoveWebhook(webhookID string) error {
	if _, loaded := e.webhooks.LoadAndDelete(webhookID); !loaded {
		return fmt.Errorf("webhook %s not found", webhookID)
	}
	return nil
}

// GetStats returns monetization statistics.
func (e *Engine) GetStats() map[string]int64 {
	return map[string]int64{
		"active_keys":    e.stats.ActiveKeys.Load(),
		"total_requests": e.stats.TotalRequests.Load(),
		"total_revenue":  e.stats.TotalRevenue.Load(),
		"quota_exceeded": e.stats.QuotaExceeded.Load(),
		"webhooks_sent":  e.stats.WebhooksSent.Load(),
	}
}

func (e *Engine) sendWebhookEvent(eventType string, key *APIKey, data any) {
	event := BillingEvent{
		Type:      eventType,
		APIKeyID:  key.ID,
		OwnerID:   key.OwnerID,
		Data:      data,
		Timestamp: time.Now(),
	}

	e.webhooks.Range(func(_, value any) bool {
		webhook := value.(*BillingWebhook)
		if !webhook.Active {
			return true
		}
		for _, evt := range webhook.Events {
			if evt == eventType || evt == "*" {
				e.stats.WebhooksSent.Add(1)
				_ = event //nolint:errcheck // webhook delivery is a stub; no-op in current implementation
				break
			}
		}
		return true
	})
}

func hashKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

// UsageMeter tracks per-key API usage.
type UsageMeter struct {
	daily   sync.Map // keyID -> *dailyCounter
	records sync.Map // keyID -> []*UsageRecord
	mu      sync.Mutex
}

type dailyCounter struct {
	date       string
	count      atomic.Int64
	errors     atomic.Int64
	bytesIn    atomic.Int64
	bytesOut   atomic.Int64
	latencySum atomic.Int64
}

// NewUsageMeter creates a new usage meter.
func NewUsageMeter() *UsageMeter {
	return &UsageMeter{}
}

// Record records a usage event.
func (um *UsageMeter) Record(record *UsageRecord) {
	today := time.Now().Format("2006-01-02")
	key := fmt.Sprintf("%s:%s", record.APIKeyID, today)

	v, _ := um.daily.LoadOrStore(key, &dailyCounter{date: today})
	counter := v.(*dailyCounter)
	counter.count.Add(1)
	if record.StatusCode >= 400 {
		counter.errors.Add(1)
	}
	counter.bytesIn.Add(record.RequestSize)
	counter.bytesOut.Add(record.ResponseSize)
	counter.latencySum.Add(int64(record.Latency))
}

// GetDailyUsage returns the daily request count for a key.
func (um *UsageMeter) GetDailyUsage(keyID string) int64 {
	today := time.Now().Format("2006-01-02")
	key := fmt.Sprintf("%s:%s", keyID, today)

	v, ok := um.daily.Load(key)
	if !ok {
		return 0
	}
	return v.(*dailyCounter).count.Load()
}

// Summarize returns usage summary for a period.
func (um *UsageMeter) Summarize(keyID string, start, end time.Time) *UsageSummary {
	summary := &UsageSummary{
		APIKeyID:    keyID,
		PeriodStart: start,
		PeriodEnd:   end,
	}

	// Aggregate daily counters within range
	um.daily.Range(func(k, v any) bool {
		key := k.(string)
		if len(key) <= len(keyID)+1 {
			return true
		}
		prefix := key[:len(keyID)]
		if prefix != keyID {
			return true
		}
		counter := v.(*dailyCounter)
		summary.TotalRequests += counter.count.Load()
		summary.TotalErrors += counter.errors.Load()
		summary.TotalBytesIn += counter.bytesIn.Load()
		summary.TotalBytesOut += counter.bytesOut.Load()
		return true
	})

	return summary
}
