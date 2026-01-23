package finops

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// CostCategory represents a cost category.
type CostCategory string

const (
	CostCompute    CostCategory = "compute"
	CostLLMTokens  CostCategory = "llm_tokens"
	CostExternalAPI CostCategory = "external_api"
	CostStorage    CostCategory = "storage"
	CostNetwork    CostCategory = "network"
	CostDatabase   CostCategory = "database"
)

// CostUnit represents the unit of cost measurement.
type CostUnit string

const (
	UnitDollars      CostUnit = "USD"
	UnitMillicents   CostUnit = "millicents"
	UnitTokens       CostUnit = "tokens"
	UnitMilliseconds CostUnit = "ms"
	UnitBytes        CostUnit = "bytes"
)

// TrackerConfig configures the cost tracker.
type TrackerConfig struct {
	// ServiceName identifies the service for cost attribution.
	ServiceName string
	// Environment (production, staging, etc.).
	Environment string
	// DefaultCostRates provides default per-unit costs.
	DefaultCostRates map[CostCategory]float64
	// AggregationInterval for rolling up costs.
	AggregationInterval time.Duration
	// BudgetAlerts configures budget threshold alerts.
	BudgetAlerts []BudgetAlert
	// RetentionPeriod for cost records.
	RetentionPeriod time.Duration
}

// BudgetAlert defines a budget threshold alert.
type BudgetAlert struct {
	Name       string       `json:"name"`
	Category   CostCategory `json:"category"`
	Threshold  float64      `json:"threshold"` // in USD
	Period     time.Duration `json:"period"`
	NotifyURL  string       `json:"notify_url,omitempty"`
}

// DefaultTrackerConfig returns default tracker configuration.
func DefaultTrackerConfig() *TrackerConfig {
	return &TrackerConfig{
		ServiceName:         "lattice",
		Environment:         "production",
		AggregationInterval: 1 * time.Minute,
		RetentionPeriod:     30 * 24 * time.Hour,
		DefaultCostRates: map[CostCategory]float64{
			CostCompute:     0.00001,  // per millisecond
			CostLLMTokens:   0.00003,  // per token (GPT-4 input)
			CostExternalAPI: 0.001,    // per request
			CostNetwork:     0.00000001, // per byte
			CostDatabase:    0.0001,   // per query
		},
	}
}

// Tracker tracks per-request costs across multiple categories.
type Tracker struct {
	config         *TrackerConfig
	activeRequests sync.Map // requestID -> *RequestCost
	aggregator     *CostAggregator
	stats          *TrackerStats
}

// TrackerStats holds tracker statistics.
type TrackerStats struct {
	RequestsTracked    atomic.Int64
	TotalCostMicro     atomic.Int64 // in microdollars for precision
	AlertsTriggered    atomic.Int64
	CategoriesTracked  atomic.Int64
}

// RequestCost tracks all costs for a single request.
type RequestCost struct {
	RequestID   string                   `json:"request_id"`
	ServiceName string                   `json:"service_name"`
	Route       string                   `json:"route"`
	Method      string                   `json:"method"`
	StartTime   time.Time                `json:"start_time"`
	EndTime     time.Time                `json:"end_time,omitempty"`
	Costs       map[CostCategory]*CostEntry `json:"costs"`
	TotalCost   float64                  `json:"total_cost"`
	Labels      map[string]string        `json:"labels,omitempty"`
	mu          sync.Mutex
}

// CostEntry represents a single cost line item.
type CostEntry struct {
	Category  CostCategory `json:"category"`
	Amount    float64      `json:"amount"`
	Units     float64      `json:"units"`
	UnitType  CostUnit     `json:"unit_type"`
	Rate      float64      `json:"rate"`
	Details   string       `json:"details,omitempty"`
}

// NewTracker creates a new cost tracker.
func NewTracker(config *TrackerConfig) *Tracker {
	if config == nil {
		config = DefaultTrackerConfig()
	}
	return &Tracker{
		config:     config,
		aggregator: NewCostAggregator(config.AggregationInterval),
		stats:      &TrackerStats{},
	}
}

// StartRequest begins tracking costs for a request.
func (t *Tracker) StartRequest(ctx context.Context, requestID, route, method string) *RequestCost {
	rc := &RequestCost{
		RequestID:   requestID,
		ServiceName: t.config.ServiceName,
		Route:       route,
		Method:      method,
		StartTime:   time.Now(),
		Costs:       make(map[CostCategory]*CostEntry),
		Labels:      make(map[string]string),
	}

	t.activeRequests.Store(requestID, rc)
	t.stats.RequestsTracked.Add(1)
	return rc
}

// EndRequest finishes tracking and records the final cost.
func (t *Tracker) EndRequest(requestID string) (*RequestCost, error) {
	v, ok := t.activeRequests.LoadAndDelete(requestID)
	if !ok {
		return nil, fmt.Errorf("request %s not found", requestID)
	}

	rc := v.(*RequestCost)
	rc.mu.Lock()
	rc.EndTime = time.Now()

	// Add compute cost based on duration
	duration := rc.EndTime.Sub(rc.StartTime)
	computeRate := t.config.DefaultCostRates[CostCompute]
	rc.addCostLocked(CostCompute, float64(duration.Milliseconds()), UnitMilliseconds, computeRate)

	// Calculate total
	rc.TotalCost = 0
	for _, entry := range rc.Costs {
		rc.TotalCost += entry.Amount
	}
	rc.mu.Unlock()

	// Record in aggregator
	t.aggregator.Record(rc)
	t.stats.TotalCostMicro.Add(int64(rc.TotalCost * 1_000_000))

	// Check budget alerts
	t.checkAlerts()

	return rc, nil
}

// RecordCost adds a cost to an active request.
func (t *Tracker) RecordCost(requestID string, category CostCategory, units float64, unitType CostUnit) error {
	v, ok := t.activeRequests.Load(requestID)
	if !ok {
		return fmt.Errorf("request %s not found", requestID)
	}

	rc := v.(*RequestCost)
	rate := t.config.DefaultCostRates[category]

	rc.mu.Lock()
	rc.addCostLocked(category, units, unitType, rate)
	rc.mu.Unlock()

	t.stats.CategoriesTracked.Add(1)
	return nil
}

// RecordLLMCost records LLM token costs for a request.
func (t *Tracker) RecordLLMCost(requestID string, inputTokens, outputTokens int, model string) error {
	v, ok := t.activeRequests.Load(requestID)
	if !ok {
		return fmt.Errorf("request %s not found", requestID)
	}

	rc := v.(*RequestCost)

	// Model-specific rates
	inputRate := t.config.DefaultCostRates[CostLLMTokens]
	outputRate := inputRate * 3 // Output tokens typically cost 3x input

	rc.mu.Lock()
	entry, exists := rc.Costs[CostLLMTokens]
	if !exists {
		entry = &CostEntry{
			Category: CostLLMTokens,
			UnitType: UnitTokens,
		}
		rc.Costs[CostLLMTokens] = entry
	}
	entry.Units += float64(inputTokens + outputTokens)
	entry.Amount += float64(inputTokens)*inputRate + float64(outputTokens)*outputRate
	entry.Rate = inputRate
	entry.Details = fmt.Sprintf("model=%s input=%d output=%d", model, inputTokens, outputTokens)
	rc.mu.Unlock()

	return nil
}

// RecordExternalAPICost records external API call costs.
func (t *Tracker) RecordExternalAPICost(requestID, apiName string, cost float64) error {
	v, ok := t.activeRequests.Load(requestID)
	if !ok {
		return fmt.Errorf("request %s not found", requestID)
	}

	rc := v.(*RequestCost)
	rc.mu.Lock()
	entry, exists := rc.Costs[CostExternalAPI]
	if !exists {
		entry = &CostEntry{
			Category: CostExternalAPI,
			UnitType: UnitDollars,
		}
		rc.Costs[CostExternalAPI] = entry
	}
	entry.Units++
	entry.Amount += cost
	entry.Details = apiName
	rc.mu.Unlock()

	return nil
}

// SetLabel sets a label on an active request for grouping.
func (t *Tracker) SetLabel(requestID, key, value string) {
	if v, ok := t.activeRequests.Load(requestID); ok {
		rc := v.(*RequestCost)
		rc.mu.Lock()
		rc.Labels[key] = value
		rc.mu.Unlock()
	}
}

func (rc *RequestCost) addCostLocked(category CostCategory, units float64, unitType CostUnit, rate float64) {
	entry, exists := rc.Costs[category]
	if !exists {
		entry = &CostEntry{
			Category: category,
			UnitType: unitType,
			Rate:     rate,
		}
		rc.Costs[category] = entry
	}
	entry.Units += units
	entry.Amount += units * rate
}

func (t *Tracker) checkAlerts() {
	for _, alert := range t.config.BudgetAlerts {
		total := t.aggregator.GetCategoryTotal(alert.Category, alert.Period)
		if total >= alert.Threshold {
			t.stats.AlertsTriggered.Add(1)
		}
	}
}

// GetStats returns tracker statistics.
func (t *Tracker) GetStats() map[string]int64 {
	return map[string]int64{
		"requests_tracked":   t.stats.RequestsTracked.Load(),
		"total_cost_micro":   t.stats.TotalCostMicro.Load(),
		"alerts_triggered":   t.stats.AlertsTriggered.Load(),
		"categories_tracked": t.stats.CategoriesTracked.Load(),
	}
}

// GetCostReport returns a cost report for the given period.
func (t *Tracker) GetCostReport(start, end time.Time) *CostReport {
	return t.aggregator.Report(start, end)
}

// CostReport is a summary of costs over a period.
type CostReport struct {
	PeriodStart     time.Time                     `json:"period_start"`
	PeriodEnd       time.Time                     `json:"period_end"`
	TotalCost       float64                       `json:"total_cost"`
	TotalRequests   int64                         `json:"total_requests"`
	CostByCategory  map[CostCategory]float64      `json:"cost_by_category"`
	CostByRoute     map[string]float64            `json:"cost_by_route"`
	CostByService   map[string]float64            `json:"cost_by_service"`
	TopRoutes       []RouteCost                   `json:"top_routes"`
}

// RouteCost shows cost for a specific route.
type RouteCost struct {
	Route     string  `json:"route"`
	TotalCost float64 `json:"total_cost"`
	Requests  int64   `json:"requests"`
	AvgCost   float64 `json:"avg_cost"`
}

// CostAggregator aggregates costs over time windows.
type CostAggregator struct {
	interval time.Duration
	records  []aggregatedRecord
	mu       sync.Mutex
}

type aggregatedRecord struct {
	timestamp time.Time
	route     string
	service   string
	costs     map[CostCategory]float64
}

// NewCostAggregator creates a new cost aggregator.
func NewCostAggregator(interval time.Duration) *CostAggregator {
	return &CostAggregator{
		interval: interval,
		records:  make([]aggregatedRecord, 0, 10000),
	}
}

// Record records a completed request's costs.
func (ca *CostAggregator) Record(rc *RequestCost) {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	costs := make(map[CostCategory]float64)
	for cat, entry := range rc.Costs {
		costs[cat] = entry.Amount
	}

	ca.records = append(ca.records, aggregatedRecord{
		timestamp: rc.EndTime,
		route:     rc.Route,
		service:   rc.ServiceName,
		costs:     costs,
	})

	// Trim old records
	if len(ca.records) > 100000 {
		ca.records = ca.records[len(ca.records)-50000:]
	}
}

// GetCategoryTotal returns total cost for a category over a period.
func (ca *CostAggregator) GetCategoryTotal(category CostCategory, period time.Duration) float64 {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	cutoff := time.Now().Add(-period)
	var total float64
	for _, rec := range ca.records {
		if rec.timestamp.After(cutoff) {
			total += rec.costs[category]
		}
	}
	return total
}

// Report generates a cost report for the given period.
func (ca *CostAggregator) Report(start, end time.Time) *CostReport {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	report := &CostReport{
		PeriodStart:    start,
		PeriodEnd:      end,
		CostByCategory: make(map[CostCategory]float64),
		CostByRoute:    make(map[string]float64),
		CostByService:  make(map[string]float64),
	}

	routeRequests := make(map[string]int64)

	for _, rec := range ca.records {
		if rec.timestamp.Before(start) || rec.timestamp.After(end) {
			continue
		}

		report.TotalRequests++
		for cat, amount := range rec.costs {
			report.TotalCost += amount
			report.CostByCategory[cat] += amount
		}
		var routeTotal float64
		for _, amount := range rec.costs {
			routeTotal += amount
		}
		report.CostByRoute[rec.route] += routeTotal
		report.CostByService[rec.service] += routeTotal
		routeRequests[rec.route]++
	}

	// Build top routes
	for route, cost := range report.CostByRoute {
		reqs := routeRequests[route]
		avgCost := cost
		if reqs > 0 {
			avgCost = cost / float64(reqs)
		}
		report.TopRoutes = append(report.TopRoutes, RouteCost{
			Route:     route,
			TotalCost: cost,
			Requests:  reqs,
			AvgCost:   avgCost,
		})
	}

	return report
}
