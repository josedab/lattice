package finops

import (
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// AnomalyDetectorConfig configures cost anomaly detection.
type AnomalyDetectorConfig struct {
	// WindowSize is the number of data points for baseline.
	WindowSize int
	// SensitivityMultiplier controls anomaly threshold (stddev multiplier).
	SensitivityMultiplier float64
	// MinDataPoints is the minimum points needed before detection.
	MinDataPoints int
	// CheckInterval controls how often anomaly detection runs.
	CheckInterval time.Duration
	// CooldownPeriod prevents repeated alerts for the same anomaly.
	CooldownPeriod time.Duration
}

// DefaultAnomalyDetectorConfig returns default anomaly detection config.
func DefaultAnomalyDetectorConfig() *AnomalyDetectorConfig {
	return &AnomalyDetectorConfig{
		WindowSize:            100,
		SensitivityMultiplier: 2.5,
		MinDataPoints:         20,
		CheckInterval:         1 * time.Minute,
		CooldownPeriod:        15 * time.Minute,
	}
}

// CostAnomaly represents a detected cost anomaly.
type CostAnomaly struct {
	ID           string       `json:"id"`
	DetectedAt   time.Time    `json:"detected_at"`
	Category     CostCategory `json:"category"`
	Route        string       `json:"route,omitempty"`
	Service      string       `json:"service,omitempty"`
	ExpectedCost float64      `json:"expected_cost"`
	ActualCost   float64      `json:"actual_cost"`
	Deviation    float64      `json:"deviation"` // standard deviations
	Severity     string       `json:"severity"`  // "low", "medium", "high", "critical"
	Description  string       `json:"description"`
}

// AnomalyDetector detects cost anomalies using statistical methods.
type AnomalyDetector struct {
	config    *AnomalyDetectorConfig
	baselines sync.Map // key -> *CostBaseline
	anomalies []CostAnomaly
	stats     *AnomalyStats
	mu        sync.Mutex
}

// CostBaseline tracks baseline cost metrics.
type CostBaseline struct {
	Values    []float64
	Sum       float64
	SumSq     float64
	Count     int
	LastAlert time.Time
	mu        sync.Mutex
}

// AnomalyStats tracks anomaly detection statistics.
type AnomalyStats struct {
	AnomaliesDetected atomic.Int64
	ChecksPerformed   atomic.Int64
	AlertsSent        atomic.Int64
}

// NewAnomalyDetector creates a new cost anomaly detector.
func NewAnomalyDetector(config *AnomalyDetectorConfig) *AnomalyDetector {
	if config == nil {
		config = DefaultAnomalyDetectorConfig()
	}
	return &AnomalyDetector{
		config:    config,
		anomalies: make([]CostAnomaly, 0),
		stats:     &AnomalyStats{},
	}
}

// RecordCostPoint records a cost data point for anomaly detection.
func (ad *AnomalyDetector) RecordCostPoint(key string, value float64) *CostAnomaly {
	ad.stats.ChecksPerformed.Add(1)

	v, _ := ad.baselines.LoadOrStore(key, &CostBaseline{
		Values: make([]float64, 0, ad.config.WindowSize),
	})
	baseline := v.(*CostBaseline)

	baseline.mu.Lock()
	defer baseline.mu.Unlock()

	// Add to baseline
	baseline.Values = append(baseline.Values, value)
	baseline.Sum += value
	baseline.SumSq += value * value
	baseline.Count++

	// Trim to window
	if len(baseline.Values) > ad.config.WindowSize {
		oldest := baseline.Values[0]
		baseline.Values = baseline.Values[1:]
		baseline.Sum -= oldest
		baseline.SumSq -= oldest * oldest
		baseline.Count--
	}

	// Need enough data for detection
	if baseline.Count < ad.config.MinDataPoints {
		return nil
	}

	// Calculate mean and stddev
	mean := baseline.Sum / float64(baseline.Count)
	variance := (baseline.SumSq / float64(baseline.Count)) - mean*mean
	if variance < 0 {
		variance = 0
	}
	stddev := math.Sqrt(variance)

	// Check for anomaly
	if stddev == 0 {
		return nil
	}

	deviation := (value - mean) / stddev
	if math.Abs(deviation) < ad.config.SensitivityMultiplier {
		return nil
	}

	// Check cooldown
	if time.Since(baseline.LastAlert) < ad.config.CooldownPeriod {
		return nil
	}

	baseline.LastAlert = time.Now()

	anomaly := &CostAnomaly{
		ID:           fmt.Sprintf("anomaly-%d", time.Now().UnixNano()),
		DetectedAt:   time.Now(),
		ExpectedCost: mean,
		ActualCost:   value,
		Deviation:    deviation,
		Severity:     classifyAnomaly(math.Abs(deviation)),
		Description:  fmt.Sprintf("Cost for %s is %.1f standard deviations from mean (%.4f vs expected %.4f)", key, deviation, value, mean),
	}

	ad.mu.Lock()
	ad.anomalies = append(ad.anomalies, *anomaly)
	if len(ad.anomalies) > 1000 {
		ad.anomalies = ad.anomalies[len(ad.anomalies)-500:]
	}
	ad.mu.Unlock()

	ad.stats.AnomaliesDetected.Add(1)
	return anomaly
}

// GetAnomalies returns recent anomalies.
func (ad *AnomalyDetector) GetAnomalies(since time.Time) []CostAnomaly {
	ad.mu.Lock()
	defer ad.mu.Unlock()

	var result []CostAnomaly
	for _, a := range ad.anomalies {
		if a.DetectedAt.After(since) {
			result = append(result, a)
		}
	}
	return result
}

// GetStats returns anomaly detection statistics.
func (ad *AnomalyDetector) GetStats() map[string]int64 {
	return map[string]int64{
		"anomalies_detected": ad.stats.AnomaliesDetected.Load(),
		"checks_performed":   ad.stats.ChecksPerformed.Load(),
		"alerts_sent":        ad.stats.AlertsSent.Load(),
	}
}

func classifyAnomaly(deviation float64) string {
	switch {
	case deviation >= 5.0:
		return "critical"
	case deviation >= 3.5:
		return "high"
	case deviation >= 2.5:
		return "medium"
	default:
		return "low"
	}
}

// CloudBillingIntegration integrates with cloud provider billing APIs.
type CloudBillingIntegration struct {
	providers sync.Map // providerName -> *CloudProvider
	stats     *CloudBillingStats
}

// CloudProviderType identifies a cloud provider.
type CloudProviderType string

const (
	CloudAWS   CloudProviderType = "aws"
	CloudGCP   CloudProviderType = "gcp"
	CloudAzure CloudProviderType = "azure"
)

// CloudProvider represents a cloud billing provider integration.
type CloudProvider struct {
	Type      CloudProviderType `json:"type"`
	AccountID string            `json:"account_id"`
	Region    string            `json:"region"`
	Enabled   bool              `json:"enabled"`
	LastSync  time.Time         `json:"last_sync"`
	CostData  []CloudCostEntry  `json:"cost_data,omitempty"`
	mu        sync.Mutex
}

// CloudCostEntry represents a cost entry from cloud billing.
type CloudCostEntry struct {
	Service     string            `json:"service"`
	Resource    string            `json:"resource"`
	Cost        float64           `json:"cost"`
	Currency    string            `json:"currency"`
	UsageAmount float64           `json:"usage_amount"`
	UsageUnit   string            `json:"usage_unit"`
	StartTime   time.Time         `json:"start_time"`
	EndTime     time.Time         `json:"end_time"`
	Tags        map[string]string `json:"tags,omitempty"`
}

// CloudBillingStats tracks cloud billing integration stats.
type CloudBillingStats struct {
	SyncCount       atomic.Int64
	SyncErrors      atomic.Int64
	EntriesImported atomic.Int64
	TotalCloudCost  atomic.Int64 // microdollars
}

// NewCloudBillingIntegration creates a new cloud billing integration.
func NewCloudBillingIntegration() *CloudBillingIntegration {
	return &CloudBillingIntegration{
		stats: &CloudBillingStats{},
	}
}

// AddProvider adds a cloud provider for billing integration.
func (cbi *CloudBillingIntegration) AddProvider(providerType CloudProviderType, accountID, region string) {
	provider := &CloudProvider{
		Type:      providerType,
		AccountID: accountID,
		Region:    region,
		Enabled:   true,
	}
	cbi.providers.Store(string(providerType)+"/"+accountID, provider)
}

// ImportCostData imports cost data for a provider.
func (cbi *CloudBillingIntegration) ImportCostData(providerType CloudProviderType, accountID string, entries []CloudCostEntry) error {
	key := string(providerType) + "/" + accountID
	v, ok := cbi.providers.Load(key)
	if !ok {
		return fmt.Errorf("provider %s not found", key)
	}

	provider := v.(*CloudProvider)
	provider.mu.Lock()
	provider.CostData = append(provider.CostData, entries...)
	provider.LastSync = time.Now()
	provider.mu.Unlock()

	var totalCost float64
	for _, e := range entries {
		totalCost += e.Cost
	}

	cbi.stats.SyncCount.Add(1)
	cbi.stats.EntriesImported.Add(int64(len(entries)))
	cbi.stats.TotalCloudCost.Add(int64(totalCost * 1_000_000))

	return nil
}

// GetCostByService returns cloud costs grouped by service.
func (cbi *CloudBillingIntegration) GetCostByService(providerType CloudProviderType, start, end time.Time) map[string]float64 {
	costs := make(map[string]float64)

	cbi.providers.Range(func(_, value any) bool {
		provider := value.(*CloudProvider)
		if provider.Type != providerType {
			return true
		}

		provider.mu.Lock()
		for _, entry := range provider.CostData {
			if entry.StartTime.After(start) && entry.EndTime.Before(end) {
				costs[entry.Service] += entry.Cost
			}
		}
		provider.mu.Unlock()
		return true
	})

	return costs
}

// GetStats returns cloud billing statistics.
func (cbi *CloudBillingIntegration) GetStats() map[string]int64 {
	return map[string]int64{
		"sync_count":       cbi.stats.SyncCount.Load(),
		"sync_errors":      cbi.stats.SyncErrors.Load(),
		"entries_imported": cbi.stats.EntriesImported.Load(),
		"total_cloud_cost": cbi.stats.TotalCloudCost.Load(),
	}
}

// FinOpsDashboard aggregates all FinOps data for visualization.
type FinOpsDashboard struct {
	tracker         *Tracker
	anomalyDetector *AnomalyDetector
	cloudBilling    *CloudBillingIntegration
	stats           *DashboardStats
}

// DashboardStats tracks dashboard statistics.
type DashboardStats struct {
	ViewCount  atomic.Int64
	DrillDowns atomic.Int64
	AlertsSent atomic.Int64
}

// DashboardSnapshot is a point-in-time view of FinOps data.
type DashboardSnapshot struct {
	Timestamp       time.Time                `json:"timestamp"`
	TotalCost       float64                  `json:"total_cost"`
	CostByCategory  map[CostCategory]float64 `json:"cost_by_category"`
	CostByService   map[string]float64       `json:"cost_by_service"`
	CostByRoute     map[string]float64       `json:"cost_by_route"`
	TopRoutes       []RouteCost              `json:"top_routes"`
	RecentAnomalies []CostAnomaly            `json:"recent_anomalies"`
	BudgetStatus    []BudgetStatus           `json:"budget_status"`
	TotalRequests   int64                    `json:"total_requests"`
	AvgCostPerReq   float64                  `json:"avg_cost_per_request"`
	Attribution     float64                  `json:"attribution_pct"`
}

// BudgetStatus shows current budget consumption.
type BudgetStatus struct {
	Name       string  `json:"name"`
	Category   string  `json:"category"`
	Budget     float64 `json:"budget"`
	Spent      float64 `json:"spent"`
	Remaining  float64 `json:"remaining"`
	Percentage float64 `json:"percentage"`
	OnTrack    bool    `json:"on_track"`
}

// NewFinOpsDashboard creates a new FinOps dashboard.
func NewFinOpsDashboard(tracker *Tracker, anomalyDetector *AnomalyDetector, cloudBilling *CloudBillingIntegration) *FinOpsDashboard {
	return &FinOpsDashboard{
		tracker:         tracker,
		anomalyDetector: anomalyDetector,
		cloudBilling:    cloudBilling,
		stats:           &DashboardStats{},
	}
}

// GetSnapshot returns a dashboard snapshot for the given time range.
func (fd *FinOpsDashboard) GetSnapshot(start, end time.Time) *DashboardSnapshot {
	fd.stats.ViewCount.Add(1)

	report := fd.tracker.GetCostReport(start, end)

	snapshot := &DashboardSnapshot{
		Timestamp:      time.Now(),
		TotalCost:      report.TotalCost,
		CostByCategory: report.CostByCategory,
		CostByService:  report.CostByService,
		CostByRoute:    report.CostByRoute,
		TopRoutes:      report.TopRoutes,
		TotalRequests:  report.TotalRequests,
	}

	if report.TotalRequests > 0 {
		snapshot.AvgCostPerReq = report.TotalCost / float64(report.TotalRequests)
	}

	// Calculate attribution percentage
	trackedStats := fd.tracker.GetStats()
	trackedRequests := trackedStats["requests_tracked"]
	if trackedRequests > 0 {
		snapshot.Attribution = math.Min(float64(report.TotalRequests)/float64(trackedRequests)*100, 100)
	}

	// Add recent anomalies
	if fd.anomalyDetector != nil {
		snapshot.RecentAnomalies = fd.anomalyDetector.GetAnomalies(start)
	}

	// Add budget status
	for _, alert := range fd.tracker.config.BudgetAlerts {
		total := fd.tracker.aggregator.GetCategoryTotal(alert.Category, alert.Period)
		pct := 0.0
		if alert.Threshold > 0 {
			pct = total / alert.Threshold * 100
		}
		snapshot.BudgetStatus = append(snapshot.BudgetStatus, BudgetStatus{
			Name:       alert.Name,
			Category:   string(alert.Category),
			Budget:     alert.Threshold,
			Spent:      total,
			Remaining:  alert.Threshold - total,
			Percentage: pct,
			OnTrack:    pct < 90,
		})
	}

	return snapshot
}

// DrillDown returns detailed cost data for a specific route or service.
func (fd *FinOpsDashboard) DrillDown(dimension, value string, start, end time.Time) map[string]interface{} {
	fd.stats.DrillDowns.Add(1)

	report := fd.tracker.GetCostReport(start, end)
	result := make(map[string]interface{})

	switch dimension {
	case "route":
		result["route"] = value
		result["total_cost"] = report.CostByRoute[value]
		result["categories"] = report.CostByCategory
	case "service":
		result["service"] = value
		result["total_cost"] = report.CostByService[value]
		result["categories"] = report.CostByCategory
	case "category":
		cat := CostCategory(value)
		result["category"] = value
		result["total_cost"] = report.CostByCategory[cat]
	}

	result["period_start"] = start
	result["period_end"] = end
	result["total_requests"] = report.TotalRequests

	return result
}

// GetStats returns dashboard statistics.
func (fd *FinOpsDashboard) GetStats() map[string]int64 {
	return map[string]int64{
		"view_count":  fd.stats.ViewCount.Load(),
		"drill_downs": fd.stats.DrillDowns.Load(),
		"alerts_sent": fd.stats.AlertsSent.Load(),
	}
}

// ToJSON serializes the dashboard snapshot to JSON.
func (ds *DashboardSnapshot) ToJSON() ([]byte, error) {
	return json.MarshalIndent(ds, "", "  ")
}
