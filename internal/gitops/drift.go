package gitops

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// DriftDetector detects configuration drift between desired and actual state.
type DriftDetector struct {
	config           *DriftDetectorConfig
	desiredState     *ConfigState
	actualState      *ConfigState
	driftHistory     []*DriftReport
	alertCallbacks   []DriftAlertCallback
	reconcileHandler ReconcileHandler
	metrics          *DriftMetrics
	promMetrics      *observability.NextGenMetrics
	sourcePath       string
	mu               sync.RWMutex
	running          atomic.Bool
	stopChan         chan struct{}
}

// DriftDetectorConfig configures the drift detector.
type DriftDetectorConfig struct {
	// CheckInterval between drift checks
	CheckInterval time.Duration

	// Threshold for alerting (percentage of changes)
	AlertThreshold float64

	// IgnorePaths are config paths to ignore for drift detection
	IgnorePaths []string

	// SensitivePaths are high-priority paths to always alert on
	SensitivePaths []string

	// AutoRemediate enables automatic drift remediation
	AutoRemediate bool

	// RemediateTimeout before automatic remediation
	RemediateTimeout time.Duration

	// MaxHistorySize limits drift history retention
	MaxHistorySize int

	// CompareMode specifies how to compare configs
	CompareMode CompareMode
}

// CompareMode specifies comparison strategies.
type CompareMode string

const (
	CompareModeStrict    CompareMode = "strict"    // Exact match
	CompareModeSemantic  CompareMode = "semantic"  // Semantic equivalence
	CompareModeStructure CompareMode = "structure" // Structure only, ignore values
)

// ConfigState represents configuration state at a point in time.
type ConfigState struct {
	Config    map[string]interface{} `json:"config"`
	Hash      string                 `json:"hash"`
	Timestamp time.Time              `json:"timestamp"`
	Source    string                 `json:"source"`
}

// DriftReport contains drift detection results.
type DriftReport struct {
	ID           string                 `json:"id"`
	Timestamp    time.Time              `json:"timestamp"`
	HasDrift     bool                   `json:"has_drift"`
	DriftScore   float64                `json:"drift_score"`
	Diffs        []*ConfigDiff          `json:"diffs"`
	DesiredHash  string                 `json:"desired_hash"`
	ActualHash   string                 `json:"actual_hash"`
	Remediated   bool                   `json:"remediated,omitempty"`
	RemediatedAt *time.Time             `json:"remediated_at,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
}

// ConfigDiff represents a single configuration difference.
type ConfigDiff struct {
	Path         string       `json:"path"`
	Type         DiffType     `json:"type"`
	DesiredValue interface{}  `json:"desired_value,omitempty"`
	ActualValue  interface{}  `json:"actual_value,omitempty"`
	Severity     DiffSeverity `json:"severity"`
	Message      string       `json:"message,omitempty"`
}

// DiffType categorizes differences.
type DiffType string

const (
	DiffTypeMissing  DiffType = "missing"  // In desired but not actual
	DiffTypeExtra    DiffType = "extra"    // In actual but not desired
	DiffTypeModified DiffType = "modified" // Different values
	DiffTypeType     DiffType = "type"     // Different types
)

// DiffSeverity indicates the importance of a difference.
type DiffSeverity string

const (
	DiffSeverityCritical DiffSeverity = "critical"
	DiffSeverityHigh     DiffSeverity = "high"
	DiffSeverityMedium   DiffSeverity = "medium"
	DiffSeverityLow      DiffSeverity = "low"
	DiffSeverityInfo     DiffSeverity = "info"
)

// DriftAlertCallback is called when drift is detected.
type DriftAlertCallback func(report *DriftReport)

// ReconcileHandler handles drift reconciliation.
type ReconcileHandler func(ctx context.Context, desired, actual map[string]interface{}) error

// NewDriftDetector creates a new drift detector.
func NewDriftDetector(config *DriftDetectorConfig) *DriftDetector {
	if config == nil {
		config = DefaultDriftDetectorConfig()
	}

	return &DriftDetector{
		config:         config,
		driftHistory:   make([]*DriftReport, 0),
		alertCallbacks: make([]DriftAlertCallback, 0),
		metrics:        NewDriftMetrics(),
		stopChan:       make(chan struct{}),
	}
}

// DefaultDriftDetectorConfig returns default configuration.
func DefaultDriftDetectorConfig() *DriftDetectorConfig {
	return &DriftDetectorConfig{
		CheckInterval:    60 * time.Second,
		AlertThreshold:   0.05, // 5% change threshold
		IgnorePaths:      []string{"metadata.timestamp", "metadata.version"},
		SensitivePaths:   []string{"admin.api_key", "tls.*", "security.*"},
		AutoRemediate:    false,
		RemediateTimeout: 30 * time.Second,
		MaxHistorySize:   100,
		CompareMode:      CompareModeStrict,
	}
}

// Start starts drift detection.
func (d *DriftDetector) Start(ctx context.Context) error {
	if d.running.Load() {
		return fmt.Errorf("drift detector already running")
	}
	d.running.Store(true)

	go d.detectionLoop(ctx)
	return nil
}

// Stop stops drift detection.
func (d *DriftDetector) Stop() {
	if !d.running.Load() {
		return
	}
	d.running.Store(false)
	close(d.stopChan)
}

// SetDesiredState sets the desired configuration state.
func (d *DriftDetector) SetDesiredState(config map[string]interface{}, source string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.desiredState = &ConfigState{
		Config:    config,
		Hash:      hashConfig(config),
		Timestamp: time.Now(),
		Source:    source,
	}
}

// SetActualState sets the actual (running) configuration state.
func (d *DriftDetector) SetActualState(config map[string]interface{}, source string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.actualState = &ConfigState{
		Config:    config,
		Hash:      hashConfig(config),
		Timestamp: time.Now(),
		Source:    source,
	}
}

// SetReconcileHandler sets the reconciliation handler.
func (d *DriftDetector) SetReconcileHandler(handler ReconcileHandler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reconcileHandler = handler
}

// RegisterAlertCallback registers a drift alert callback.
func (d *DriftDetector) RegisterAlertCallback(cb DriftAlertCallback) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.alertCallbacks = append(d.alertCallbacks, cb)
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (d *DriftDetector) SetMetricsCollector(m *observability.NextGenMetrics, sourcePath string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.promMetrics = m
	if sourcePath != "" {
		d.sourcePath = sourcePath
	}
}

// CheckDrift performs a drift check and returns a report.
func (d *DriftDetector) CheckDrift(ctx context.Context) (*DriftReport, error) {
	d.mu.RLock()
	desired := d.desiredState
	actual := d.actualState
	d.mu.RUnlock()

	if desired == nil {
		return nil, fmt.Errorf("desired state not set")
	}
	if actual == nil {
		return nil, fmt.Errorf("actual state not set")
	}

	d.metrics.RecordCheck()

	// Compute diffs
	diffs := d.computeDiffs("", desired.Config, actual.Config)

	// Filter ignored paths
	filteredDiffs := d.filterDiffs(diffs)

	// Calculate drift score
	driftScore := d.calculateDriftScore(filteredDiffs)

	// Build report
	report := &DriftReport{
		ID:          generateReportID(),
		Timestamp:   time.Now(),
		HasDrift:    len(filteredDiffs) > 0,
		DriftScore:  driftScore,
		Diffs:       filteredDiffs,
		DesiredHash: desired.Hash,
		ActualHash:  actual.Hash,
		Metadata: map[string]interface{}{
			"desired_source": desired.Source,
			"actual_source":  actual.Source,
		},
	}

	// Store in history
	d.addToHistory(report)

	// Emit alerts if needed
	if report.HasDrift && driftScore >= d.config.AlertThreshold {
		d.emitAlerts(report)
		d.metrics.RecordDrift(len(filteredDiffs))

		// Record Prometheus metrics for drift
		d.mu.RLock()
		promMetrics := d.promMetrics
		sourcePath := d.sourcePath
		d.mu.RUnlock()
		if promMetrics != nil {
			severity := d.categorizeOverallSeverity(filteredDiffs)
			promMetrics.RecordGitOpsDrift(severity, driftScore, sourcePath)
		}
	}

	// Auto-remediate if enabled
	if d.config.AutoRemediate && report.HasDrift {
		if err := d.remediate(ctx, report); err == nil {
			report.Remediated = true
			now := time.Now()
			report.RemediatedAt = &now
			d.metrics.RecordRemediation()
		}
	}

	return report, nil
}

// computeDiffs recursively computes differences between configs.
func (d *DriftDetector) computeDiffs(path string, desired, actual map[string]interface{}) []*ConfigDiff {
	diffs := make([]*ConfigDiff, 0)

	// Check for missing or modified keys in desired
	for key, desiredVal := range desired {
		currentPath := key
		if path != "" {
			currentPath = path + "." + key
		}

		actualVal, exists := actual[key]
		if !exists {
			diffs = append(diffs, &ConfigDiff{
				Path:         currentPath,
				Type:         DiffTypeMissing,
				DesiredValue: desiredVal,
				Severity:     d.getSeverity(currentPath),
				Message:      fmt.Sprintf("Key %s is missing from actual config", currentPath),
			})
			continue
		}

		// Check types
		desiredType := reflect.TypeOf(desiredVal)
		actualType := reflect.TypeOf(actualVal)

		if desiredType != actualType {
			diffs = append(diffs, &ConfigDiff{
				Path:         currentPath,
				Type:         DiffTypeType,
				DesiredValue: desiredVal,
				ActualValue:  actualVal,
				Severity:     d.getSeverity(currentPath),
				Message:      fmt.Sprintf("Type mismatch: desired %v, actual %v", desiredType, actualType),
			})
			continue
		}

		// Recurse into nested maps
		desiredMap, desiredIsMap := desiredVal.(map[string]interface{})
		actualMap, actualIsMap := actualVal.(map[string]interface{})

		if desiredIsMap && actualIsMap {
			nestedDiffs := d.computeDiffs(currentPath, desiredMap, actualMap)
			diffs = append(diffs, nestedDiffs...)
		} else if !d.valuesEqual(desiredVal, actualVal) {
			diffs = append(diffs, &ConfigDiff{
				Path:         currentPath,
				Type:         DiffTypeModified,
				DesiredValue: desiredVal,
				ActualValue:  actualVal,
				Severity:     d.getSeverity(currentPath),
				Message:      fmt.Sprintf("Value changed from %v to %v", desiredVal, actualVal),
			})
		}
	}

	// Check for extra keys in actual
	for key, actualVal := range actual {
		currentPath := key
		if path != "" {
			currentPath = path + "." + key
		}

		if _, exists := desired[key]; !exists {
			diffs = append(diffs, &ConfigDiff{
				Path:        currentPath,
				Type:        DiffTypeExtra,
				ActualValue: actualVal,
				Severity:    d.getSeverity(currentPath),
				Message:     fmt.Sprintf("Key %s exists in actual but not in desired", currentPath),
			})
		}
	}

	return diffs
}

// valuesEqual compares two values for equality based on compare mode.
func (d *DriftDetector) valuesEqual(a, b interface{}) bool {
	switch d.config.CompareMode {
	case CompareModeStrict:
		aj, _ := json.Marshal(a)
		bj, _ := json.Marshal(b)
		return string(aj) == string(bj)
	case CompareModeSemantic:
		return d.semanticallyEqual(a, b)
	case CompareModeStructure:
		return reflect.TypeOf(a) == reflect.TypeOf(b)
	default:
		return reflect.DeepEqual(a, b)
	}
}

// semanticallyEqual compares values semantically.
func (d *DriftDetector) semanticallyEqual(a, b interface{}) bool {
	// Normalize numbers
	aFloat, aIsNum := toFloat64(a)
	bFloat, bIsNum := toFloat64(b)
	if aIsNum && bIsNum {
		return aFloat == bFloat
	}

	// Compare as strings
	return fmt.Sprintf("%v", a) == fmt.Sprintf("%v", b)
}

// toFloat64 attempts to convert to float64.
func toFloat64(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	default:
		return 0, false
	}
}

// filterDiffs removes diffs for ignored paths.
func (d *DriftDetector) filterDiffs(diffs []*ConfigDiff) []*ConfigDiff {
	filtered := make([]*ConfigDiff, 0, len(diffs))
	for _, diff := range diffs {
		if !d.isIgnored(diff.Path) {
			filtered = append(filtered, diff)
		}
	}
	return filtered
}

// isIgnored checks if a path should be ignored.
func (d *DriftDetector) isIgnored(path string) bool {
	for _, ignorePath := range d.config.IgnorePaths {
		if pathMatches(path, ignorePath) {
			return true
		}
	}
	return false
}

// pathMatches checks if a path matches a pattern.
func pathMatches(path, pattern string) bool {
	if strings.Contains(pattern, "*") {
		// Simple glob matching
		parts := strings.Split(pattern, "*")
		if len(parts) == 2 {
			return strings.HasPrefix(path, parts[0]) && strings.HasSuffix(path, parts[1])
		}
		return strings.HasPrefix(path, strings.TrimSuffix(pattern, "*"))
	}
	return path == pattern
}

// getSeverity determines the severity of a diff based on path.
func (d *DriftDetector) getSeverity(path string) DiffSeverity {
	for _, sensitivePath := range d.config.SensitivePaths {
		if pathMatches(path, sensitivePath) {
			return DiffSeverityCritical
		}
	}

	// Default severity based on path depth
	depth := strings.Count(path, ".")
	switch {
	case depth == 0:
		return DiffSeverityHigh
	case depth == 1:
		return DiffSeverityMedium
	default:
		return DiffSeverityLow
	}
}

// calculateDriftScore calculates an overall drift score.
func (d *DriftDetector) calculateDriftScore(diffs []*ConfigDiff) float64 {
	if len(diffs) == 0 {
		return 0.0
	}

	var score float64
	for _, diff := range diffs {
		switch diff.Severity {
		case DiffSeverityCritical:
			score += 1.0
		case DiffSeverityHigh:
			score += 0.5
		case DiffSeverityMedium:
			score += 0.25
		case DiffSeverityLow:
			score += 0.1
		default:
			score += 0.05
		}
	}

	// Normalize to 0-1 range (cap at 1.0)
	if score > 1.0 {
		score = 1.0
	}

	return score
}

// addToHistory adds a report to history.
func (d *DriftDetector) addToHistory(report *DriftReport) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.driftHistory = append(d.driftHistory, report)

	// Trim history if too large
	if len(d.driftHistory) > d.config.MaxHistorySize {
		d.driftHistory = d.driftHistory[len(d.driftHistory)-d.config.MaxHistorySize:]
	}
}

// emitAlerts sends alerts to all callbacks.
func (d *DriftDetector) emitAlerts(report *DriftReport) {
	d.mu.RLock()
	callbacks := make([]DriftAlertCallback, len(d.alertCallbacks))
	copy(callbacks, d.alertCallbacks)
	d.mu.RUnlock()

	for _, cb := range callbacks {
		go cb(report)
	}
}

// remediate attempts to fix drift.
func (d *DriftDetector) remediate(ctx context.Context, report *DriftReport) error {
	d.mu.RLock()
	handler := d.reconcileHandler
	desired := d.desiredState
	actual := d.actualState
	promMetrics := d.promMetrics
	sourcePath := d.sourcePath
	d.mu.RUnlock()

	if handler == nil {
		return fmt.Errorf("no reconcile handler set")
	}

	ctx, cancel := context.WithTimeout(ctx, d.config.RemediateTimeout)
	defer cancel()

	err := handler(ctx, desired.Config, actual.Config)

	// Record Prometheus metrics for remediation
	if promMetrics != nil {
		if err == nil {
			promMetrics.RecordGitOpsRemediation(sourcePath, "success")
		} else {
			promMetrics.RecordGitOpsRemediation(sourcePath, "failed")
		}
	}

	return err
}

// categorizeOverallSeverity determines the overall severity from diffs.
func (d *DriftDetector) categorizeOverallSeverity(diffs []*ConfigDiff) string {
	if len(diffs) == 0 {
		return "info"
	}

	// Return the highest severity found
	for _, diff := range diffs {
		if diff.Severity == DiffSeverityCritical {
			return "critical"
		}
	}
	for _, diff := range diffs {
		if diff.Severity == DiffSeverityHigh {
			return "high"
		}
	}
	for _, diff := range diffs {
		if diff.Severity == DiffSeverityMedium {
			return "medium"
		}
	}
	return "low"
}

// detectionLoop runs periodic drift detection.
func (d *DriftDetector) detectionLoop(ctx context.Context) {
	ticker := time.NewTicker(d.config.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stopChan:
			return
		case <-ticker.C:
			_, _ = d.CheckDrift(ctx) //nolint:errcheck // periodic check; errors are non-fatal and will retry on next tick
		}
	}
}

// GetHistory returns drift detection history.
func (d *DriftDetector) GetHistory() []*DriftReport {
	d.mu.RLock()
	defer d.mu.RUnlock()

	history := make([]*DriftReport, len(d.driftHistory))
	copy(history, d.driftHistory)
	return history
}

// GetLatestReport returns the most recent drift report.
func (d *DriftDetector) GetLatestReport() *DriftReport {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if len(d.driftHistory) == 0 {
		return nil
	}
	return d.driftHistory[len(d.driftHistory)-1]
}

// GetStats returns drift detection statistics.
func (d *DriftDetector) GetStats() map[string]interface{} {
	d.mu.RLock()
	defer d.mu.RUnlock()

	stats := d.metrics.GetStats()

	// Add history stats
	var driftCount, remediatedCount int
	for _, report := range d.driftHistory {
		if report.HasDrift {
			driftCount++
		}
		if report.Remediated {
			remediatedCount++
		}
	}

	stats["history_size"] = int64(len(d.driftHistory))
	stats["drift_count"] = int64(driftCount)
	stats["remediated_count"] = int64(remediatedCount)

	return stats
}

// DriftSummary provides a summary of current drift state.
type DriftSummary struct {
	HasDrift      bool          `json:"has_drift"`
	DriftScore    float64       `json:"drift_score"`
	TotalDiffs    int           `json:"total_diffs"`
	CriticalDiffs int           `json:"critical_diffs"`
	HighDiffs     int           `json:"high_diffs"`
	LastCheckTime time.Time     `json:"last_check_time"`
	LastDriftTime *time.Time    `json:"last_drift_time,omitempty"`
	TopDiffs      []*ConfigDiff `json:"top_diffs,omitempty"`
}

// GetSummary returns a summary of drift state.
func (d *DriftDetector) GetSummary() *DriftSummary {
	latest := d.GetLatestReport()
	if latest == nil {
		return &DriftSummary{}
	}

	summary := &DriftSummary{
		HasDrift:      latest.HasDrift,
		DriftScore:    latest.DriftScore,
		TotalDiffs:    len(latest.Diffs),
		LastCheckTime: latest.Timestamp,
	}

	// Count by severity
	for _, diff := range latest.Diffs {
		switch diff.Severity {
		case DiffSeverityCritical:
			summary.CriticalDiffs++
		case DiffSeverityHigh:
			summary.HighDiffs++
		}
	}

	// Get top diffs (sorted by severity)
	if len(latest.Diffs) > 0 {
		sorted := make([]*ConfigDiff, len(latest.Diffs))
		copy(sorted, latest.Diffs)
		sort.Slice(sorted, func(i, j int) bool {
			return severityOrder(sorted[i].Severity) < severityOrder(sorted[j].Severity)
		})
		limit := 5
		if len(sorted) < limit {
			limit = len(sorted)
		}
		summary.TopDiffs = sorted[:limit]
	}

	// Find last drift time
	d.mu.RLock()
	for i := len(d.driftHistory) - 1; i >= 0; i-- {
		if d.driftHistory[i].HasDrift {
			t := d.driftHistory[i].Timestamp
			summary.LastDriftTime = &t
			break
		}
	}
	d.mu.RUnlock()

	return summary
}

// severityOrder returns the sort order for severity.
func severityOrder(s DiffSeverity) int {
	switch s {
	case DiffSeverityCritical:
		return 0
	case DiffSeverityHigh:
		return 1
	case DiffSeverityMedium:
		return 2
	case DiffSeverityLow:
		return 3
	default:
		return 4
	}
}

// DriftMetrics tracks drift detection metrics.
type DriftMetrics struct {
	checks       atomic.Int64
	drifts       atomic.Int64
	totalDiffs   atomic.Int64
	remediations atomic.Int64
}

// NewDriftMetrics creates new drift metrics.
func NewDriftMetrics() *DriftMetrics {
	return &DriftMetrics{}
}

// RecordCheck records a drift check.
func (m *DriftMetrics) RecordCheck() {
	m.checks.Add(1)
}

// RecordDrift records detected drift.
func (m *DriftMetrics) RecordDrift(diffCount int) {
	m.drifts.Add(1)
	m.totalDiffs.Add(int64(diffCount))
}

// RecordRemediation records a remediation.
func (m *DriftMetrics) RecordRemediation() {
	m.remediations.Add(1)
}

// GetStats returns drift metrics.
func (m *DriftMetrics) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"checks":       m.checks.Load(),
		"drifts":       m.drifts.Load(),
		"total_diffs":  m.totalDiffs.Load(),
		"remediations": m.remediations.Load(),
	}
}

// hashConfig generates a hash of a configuration.
func hashConfig(config map[string]interface{}) string {
	data, _ := json.Marshal(config)
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// generateReportID generates a unique report ID.
func generateReportID() string {
	hash := sha256.Sum256([]byte(fmt.Sprintf("%d", time.Now().UnixNano())))
	return hex.EncodeToString(hash[:8])
}
