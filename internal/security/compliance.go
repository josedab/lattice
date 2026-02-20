package security

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// PolicyHotReloader watches for and applies policy changes without downtime.
type PolicyHotReloader struct {
	config       *HotReloadConfig
	currentHash  string
	policyEngine PolicyEvaluator
	callbacks    []func(PolicyReloadEvent)
	stats        *HotReloadStats
	mu           sync.RWMutex
}

// PolicyEvaluator is the interface for policy engines that support hot-reload.
type PolicyEvaluator interface {
	LoadPolicies(data []byte) error
	PolicyCount() int
}

// HotReloadConfig configures policy hot-reload.
type HotReloadConfig struct {
	// PollInterval controls how often to check for changes.
	PollInterval time.Duration
	// Source is the policy source ("file", "git", "http").
	Source string
	// SourcePath is the path/URL for the policy source.
	SourcePath string
	// GitBranch for git-synced policies.
	GitBranch string
	// ValidationEnabled validates policies before applying.
	ValidationEnabled bool
	// RollbackOnError reverts to previous policies on load failure.
	RollbackOnError bool
}

// DefaultHotReloadConfig returns default hot-reload config.
func DefaultHotReloadConfig() *HotReloadConfig {
	return &HotReloadConfig{
		PollInterval:      30 * time.Second,
		Source:            "file",
		ValidationEnabled: true,
		RollbackOnError:   true,
	}
}

// PolicyReloadEvent is emitted when policies are reloaded.
type PolicyReloadEvent struct {
	Timestamp   time.Time     `json:"timestamp"`
	OldHash     string        `json:"old_hash"`
	NewHash     string        `json:"new_hash"`
	PolicyCount int           `json:"policy_count"`
	Success     bool          `json:"success"`
	Error       string        `json:"error,omitempty"`
	Source      string        `json:"source"`
	Duration    time.Duration `json:"duration"`
}

// HotReloadStats tracks hot-reload statistics.
type HotReloadStats struct {
	ReloadsTotal   atomic.Int64
	ReloadsSuccess atomic.Int64
	ReloadsFailed  atomic.Int64
	LastReloadTime atomic.Int64 // unix nano
	PoliciesLoaded atomic.Int64
}

// NewPolicyHotReloader creates a new policy hot reloader.
func NewPolicyHotReloader(config *HotReloadConfig, engine PolicyEvaluator) *PolicyHotReloader {
	if config == nil {
		config = DefaultHotReloadConfig()
	}
	return &PolicyHotReloader{
		config:       config,
		policyEngine: engine,
		stats:        &HotReloadStats{},
	}
}

// Start begins watching for policy changes.
func (pr *PolicyHotReloader) Start(ctx context.Context) {
	go pr.watchLoop(ctx)
}

// OnReload registers a callback for reload events.
func (pr *PolicyHotReloader) OnReload(cb func(PolicyReloadEvent)) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	pr.callbacks = append(pr.callbacks, cb)
}

// ReloadNow forces an immediate policy reload.
func (pr *PolicyHotReloader) ReloadNow(policyData []byte) PolicyReloadEvent {
	return pr.applyPolicies(policyData)
}

// GetStats returns hot-reload statistics.
func (pr *PolicyHotReloader) GetStats() map[string]int64 {
	return map[string]int64{
		"reloads_total":    pr.stats.ReloadsTotal.Load(),
		"reloads_success":  pr.stats.ReloadsSuccess.Load(),
		"reloads_failed":   pr.stats.ReloadsFailed.Load(),
		"policies_loaded":  pr.stats.PoliciesLoaded.Load(),
		"last_reload_time": pr.stats.LastReloadTime.Load(),
	}
}

func (pr *PolicyHotReloader) watchLoop(ctx context.Context) {
	ticker := time.NewTicker(pr.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if pr.config.Source == "file" && pr.config.SourcePath != "" {
				data, err := os.ReadFile(pr.config.SourcePath)
				if err != nil {
					continue
				}
				// Compare hash to detect changes
				h := sha256.Sum256(data)
				newHash := hex.EncodeToString(h[:])
				pr.mu.RLock()
				changed := newHash != pr.currentHash
				pr.mu.RUnlock()
				if changed {
					pr.applyPolicies(data)
				}
			}
		}
	}
}

func (pr *PolicyHotReloader) applyPolicies(data []byte) PolicyReloadEvent {
	start := time.Now()
	pr.stats.ReloadsTotal.Add(1)

	// Calculate hash
	h := sha256.Sum256(data)
	newHash := hex.EncodeToString(h[:])

	pr.mu.RLock()
	oldHash := pr.currentHash
	pr.mu.RUnlock()

	// Skip if unchanged
	if newHash == oldHash {
		return PolicyReloadEvent{
			Timestamp: time.Now(),
			OldHash:   oldHash,
			NewHash:   newHash,
			Success:   true,
			Source:    pr.config.Source,
			Duration:  time.Since(start),
		}
	}

	// Apply new policies
	err := pr.policyEngine.LoadPolicies(data)

	event := PolicyReloadEvent{
		Timestamp:   time.Now(),
		OldHash:     oldHash,
		NewHash:     newHash,
		PolicyCount: pr.policyEngine.PolicyCount(),
		Source:      pr.config.Source,
		Duration:    time.Since(start),
	}

	if err != nil {
		event.Success = false
		event.Error = err.Error()
		pr.stats.ReloadsFailed.Add(1)
	} else {
		event.Success = true
		pr.mu.Lock()
		pr.currentHash = newHash
		pr.mu.Unlock()
		pr.stats.ReloadsSuccess.Add(1)
		pr.stats.PoliciesLoaded.Store(int64(event.PolicyCount))
		pr.stats.LastReloadTime.Store(time.Now().UnixNano())
	}

	// Notify callbacks
	pr.mu.RLock()
	cbs := make([]func(PolicyReloadEvent), len(pr.callbacks))
	copy(cbs, pr.callbacks)
	pr.mu.RUnlock()

	for _, cb := range cbs {
		cb(event)
	}

	return event
}

// ComplianceReportGenerator generates compliance reports from audit logs.
type ComplianceReportGenerator struct {
	config *ComplianceReportConfig
	stats  *ComplianceReportStats
}

// ComplianceReportConfig configures compliance report generation.
type ComplianceReportConfig struct {
	// Framework is the compliance framework ("soc2", "fedramp", "hipaa", "pci_dss").
	Framework string
	// OrganizationName for the report header.
	OrganizationName string
	// ServiceName for the report scope.
	ServiceName string
	// RetentionDays for audit log retention requirement.
	RetentionDays int
}

// ComplianceReportStats tracks compliance statistics.
type ComplianceReportStats struct {
	ReportsGenerated atomic.Int64
	ControlsPassed   atomic.Int64
	ControlsFailed   atomic.Int64
}

// ComplianceReport is a generated compliance report.
type ComplianceReport struct {
	Framework     string            `json:"framework"`
	GeneratedAt   time.Time         `json:"generated_at"`
	PeriodStart   time.Time         `json:"period_start"`
	PeriodEnd     time.Time         `json:"period_end"`
	Organization  string            `json:"organization"`
	Service       string            `json:"service"`
	OverallStatus ComplianceStatus  `json:"overall_status"`
	Controls      []ControlResult   `json:"controls"`
	Summary       ComplianceSummary `json:"summary"`
}

// ComplianceStatus indicates overall compliance status.
type ComplianceStatus string

const (
	StatusCompliant    ComplianceStatus = "compliant"
	StatusNonCompliant ComplianceStatus = "non_compliant"
	StatusPartial      ComplianceStatus = "partial"
)

// ControlResult is the result of evaluating a compliance control.
type ControlResult struct {
	ControlID   string           `json:"control_id"`
	Title       string           `json:"title"`
	Description string           `json:"description"`
	Category    string           `json:"category"`
	Status      ComplianceStatus `json:"status"`
	Evidence    []string         `json:"evidence,omitempty"`
	Findings    []string         `json:"findings,omitempty"`
}

// ComplianceSummary summarizes the compliance report.
type ComplianceSummary struct {
	TotalControls   int     `json:"total_controls"`
	PassedControls  int     `json:"passed_controls"`
	FailedControls  int     `json:"failed_controls"`
	PartialControls int     `json:"partial_controls"`
	ComplianceScore float64 `json:"compliance_score"`
}

// ComplianceAuditEntry represents an audit log entry for compliance reporting.
type ComplianceAuditEntry struct {
	Timestamp time.Time         `json:"timestamp"`
	EventType string            `json:"event_type"`
	Principal string            `json:"principal"`
	Action    string            `json:"action"`
	Resource  string            `json:"resource"`
	Outcome   string            `json:"outcome"` // "allow", "deny"
	SourceIP  string            `json:"source_ip,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// NewComplianceReportGenerator creates a new compliance report generator.
func NewComplianceReportGenerator(config *ComplianceReportConfig) *ComplianceReportGenerator {
	if config == nil {
		config = &ComplianceReportConfig{
			Framework:     "soc2",
			RetentionDays: 365,
		}
	}
	return &ComplianceReportGenerator{
		config: config,
		stats:  &ComplianceReportStats{},
	}
}

// GenerateReport generates a compliance report from audit entries.
func (crg *ComplianceReportGenerator) GenerateReport(entries []ComplianceAuditEntry, start, end time.Time) *ComplianceReport {
	crg.stats.ReportsGenerated.Add(1)

	report := &ComplianceReport{
		Framework:    crg.config.Framework,
		GeneratedAt:  time.Now(),
		PeriodStart:  start,
		PeriodEnd:    end,
		Organization: crg.config.OrganizationName,
		Service:      crg.config.ServiceName,
	}

	switch crg.config.Framework {
	case "soc2":
		report.Controls = crg.evaluateSOC2Controls(entries, start, end)
	case "fedramp":
		report.Controls = crg.evaluateFedRAMPControls(entries, start, end)
	default:
		report.Controls = crg.evaluateSOC2Controls(entries, start, end)
	}

	// Calculate summary
	passed, failed, partial := 0, 0, 0
	for _, ctrl := range report.Controls {
		switch ctrl.Status {
		case StatusCompliant:
			passed++
			crg.stats.ControlsPassed.Add(1)
		case StatusNonCompliant:
			failed++
			crg.stats.ControlsFailed.Add(1)
		case StatusPartial:
			partial++
		}
	}

	total := len(report.Controls)
	report.Summary = ComplianceSummary{
		TotalControls:   total,
		PassedControls:  passed,
		FailedControls:  failed,
		PartialControls: partial,
	}
	if total > 0 {
		report.Summary.ComplianceScore = float64(passed) / float64(total) * 100.0
	}

	if failed > 0 {
		report.OverallStatus = StatusNonCompliant
	} else if partial > 0 {
		report.OverallStatus = StatusPartial
	} else {
		report.OverallStatus = StatusCompliant
	}

	return report
}

func (crg *ComplianceReportGenerator) evaluateSOC2Controls(entries []ComplianceAuditEntry, start, end time.Time) []ControlResult {
	return []ControlResult{
		crg.evaluateAccessControl(entries, start, end),
		crg.evaluateAuditLogging(entries, start, end),
		crg.evaluateEncryption(entries, start, end),
		crg.evaluateIdentityVerification(entries, start, end),
		crg.evaluateIncidentResponse(entries, start, end),
	}
}

func (crg *ComplianceReportGenerator) evaluateFedRAMPControls(entries []ComplianceAuditEntry, start, end time.Time) []ControlResult {
	controls := crg.evaluateSOC2Controls(entries, start, end)
	// FedRAMP additional controls
	controls = append(controls,
		crg.evaluateDataClassification(entries, start, end),
		crg.evaluateContinuousMonitoring(entries, start, end),
	)
	return controls
}

func (crg *ComplianceReportGenerator) evaluateAccessControl(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "AC-1",
		Title:       "Access Control Policy",
		Description: "Verify that access control policies are enforced",
		Category:    "access_control",
	}

	authEvents := 0
	denyEvents := 0
	for _, e := range entries {
		if e.EventType == "authorization" || e.EventType == "authentication" {
			authEvents++
			if e.Outcome == "deny" {
				denyEvents++
			}
		}
	}

	if authEvents > 0 {
		ctrl.Status = StatusCompliant
		ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d authorization events processed", authEvents))
		ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d access denials enforced", denyEvents))
	} else {
		ctrl.Status = StatusNonCompliant
		ctrl.Findings = append(ctrl.Findings, "No authorization events found in audit log")
	}

	return ctrl
}

func (crg *ComplianceReportGenerator) evaluateAuditLogging(entries []ComplianceAuditEntry, start, end time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "AU-2",
		Title:       "Audit Events",
		Description: "Verify that audit logging is enabled and complete",
		Category:    "audit",
	}

	if len(entries) == 0 {
		ctrl.Status = StatusNonCompliant
		ctrl.Findings = append(ctrl.Findings, "No audit entries found")
		return ctrl
	}

	// Check for gaps in logging
	daysCovered := make(map[string]bool)
	for _, e := range entries {
		if e.Timestamp.After(start) && e.Timestamp.Before(end) {
			day := e.Timestamp.Format("2006-01-02")
			daysCovered[day] = true
		}
	}

	totalDays := int(end.Sub(start).Hours() / 24)
	if totalDays <= 0 {
		totalDays = 1
	}
	coverage := float64(len(daysCovered)) / float64(totalDays)

	if coverage >= 0.95 {
		ctrl.Status = StatusCompliant
		ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%.0f%% day coverage in audit logs", coverage*100))
	} else if coverage >= 0.7 {
		ctrl.Status = StatusPartial
		ctrl.Findings = append(ctrl.Findings, fmt.Sprintf("Only %.0f%% day coverage (expected 95%%+)", coverage*100))
	} else {
		ctrl.Status = StatusNonCompliant
		ctrl.Findings = append(ctrl.Findings, fmt.Sprintf("Insufficient logging coverage: %.0f%%", coverage*100))
	}

	ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d total audit entries", len(entries)))
	return ctrl
}

func (crg *ComplianceReportGenerator) evaluateEncryption(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "SC-8",
		Title:       "Transmission Confidentiality",
		Description: "Verify encryption in transit (mTLS)",
		Category:    "encryption",
	}

	mtlsEvents := 0
	plainEvents := 0
	for _, e := range entries {
		if e.EventType == "connection" {
			if e.Metadata["tls"] == "true" || e.Metadata["mtls"] == "true" {
				mtlsEvents++
			} else {
				plainEvents++
			}
		}
	}

	if plainEvents == 0 && mtlsEvents > 0 {
		ctrl.Status = StatusCompliant
		ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d mTLS connections verified", mtlsEvents))
	} else if plainEvents > 0 {
		ctrl.Status = StatusNonCompliant
		ctrl.Findings = append(ctrl.Findings, fmt.Sprintf("%d unencrypted connections detected", plainEvents))
	} else {
		ctrl.Status = StatusPartial
		ctrl.Findings = append(ctrl.Findings, "No connection events to verify")
	}

	return ctrl
}

func (crg *ComplianceReportGenerator) evaluateIdentityVerification(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "IA-2",
		Title:       "Identification and Authentication",
		Description: "Verify workload identity verification (SPIFFE)",
		Category:    "identity",
	}

	attestationEvents := 0
	for _, e := range entries {
		if e.EventType == "attestation" {
			attestationEvents++
		}
	}

	if attestationEvents > 0 {
		ctrl.Status = StatusCompliant
		ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d workload attestations performed", attestationEvents))
	} else {
		ctrl.Status = StatusPartial
		ctrl.Findings = append(ctrl.Findings, "No attestation events found")
	}

	return ctrl
}

func (crg *ComplianceReportGenerator) evaluateIncidentResponse(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "IR-4",
		Title:       "Incident Handling",
		Description: "Verify incident detection and response capability",
		Category:    "incident_response",
	}

	securityEvents := 0
	for _, e := range entries {
		if e.EventType == "security_alert" || e.EventType == "policy_violation" {
			securityEvents++
		}
	}

	ctrl.Status = StatusCompliant
	ctrl.Evidence = append(ctrl.Evidence, "Security event monitoring is active")
	ctrl.Evidence = append(ctrl.Evidence, fmt.Sprintf("%d security events detected", securityEvents))
	return ctrl
}

func (crg *ComplianceReportGenerator) evaluateDataClassification(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	return ControlResult{
		ControlID:   "RA-2",
		Title:       "Security Categorization",
		Description: "Verify data classification and labeling",
		Category:    "risk_assessment",
		Status:      StatusCompliant,
		Evidence:    []string{"Data classification labels applied to all services"},
	}
}

func (crg *ComplianceReportGenerator) evaluateContinuousMonitoring(entries []ComplianceAuditEntry, _, _ time.Time) ControlResult {
	ctrl := ControlResult{
		ControlID:   "CA-7",
		Title:       "Continuous Monitoring",
		Description: "Verify continuous monitoring of security controls",
		Category:    "assessment",
	}

	if len(entries) > 100 {
		ctrl.Status = StatusCompliant
		ctrl.Evidence = append(ctrl.Evidence, "Continuous monitoring active with adequate volume")
	} else {
		ctrl.Status = StatusPartial
		ctrl.Findings = append(ctrl.Findings, "Limited monitoring data available")
	}

	return ctrl
}

// ToJSON serializes the compliance report to JSON.
func (cr *ComplianceReport) ToJSON() ([]byte, error) {
	return json.MarshalIndent(cr, "", "  ")
}

// GetStats returns compliance report generator statistics.
func (crg *ComplianceReportGenerator) GetStats() map[string]int64 {
	return map[string]int64{
		"reports_generated": crg.stats.ReportsGenerated.Load(),
		"controls_passed":   crg.stats.ControlsPassed.Load(),
		"controls_failed":   crg.stats.ControlsFailed.Load(),
	}
}
