package canary

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// DeploymentStrategy defines the deployment approach.
type DeploymentStrategy string

const (
	StrategyCanary    DeploymentStrategy = "canary"     // Gradual traffic shift
	StrategyBlueGreen DeploymentStrategy = "blue_green" // Instant switch
	StrategyRolling   DeploymentStrategy = "rolling"    // Rolling update
	StrategyAB        DeploymentStrategy = "a_b"        // A/B testing
)

// DeploymentPhase represents the current phase of a deployment.
type DeploymentPhase string

const (
	PhasePending     DeploymentPhase = "pending"
	PhaseProgressing DeploymentPhase = "progressing"
	PhasePaused      DeploymentPhase = "paused"
	PhasePromoting   DeploymentPhase = "promoting"
	PhaseRollingBack DeploymentPhase = "rolling_back"
	PhaseCompleted   DeploymentPhase = "completed"
	PhaseFailed      DeploymentPhase = "failed"
)

// MetricType defines the type of metric to analyze.
type MetricType string

const (
	MetricErrorRate   MetricType = "error_rate"
	MetricLatencyP50  MetricType = "latency_p50"
	MetricLatencyP95  MetricType = "latency_p95"
	MetricLatencyP99  MetricType = "latency_p99"
	MetricSuccessRate MetricType = "success_rate"
	MetricRPS         MetricType = "rps"
	MetricSaturation  MetricType = "saturation"
)

// ComparisonOperator for metric analysis.
type ComparisonOperator string

const (
	OpLessThan       ComparisonOperator = "<"
	OpLessOrEqual    ComparisonOperator = "<="
	OpGreaterThan    ComparisonOperator = ">"
	OpGreaterOrEqual ComparisonOperator = ">="
	OpEqual          ComparisonOperator = "=="
)

// ControllerConfig configures the canary controller.
type ControllerConfig struct {
	MetricsProvider     MetricsProvider
	DefaultStepWeight   int
	DefaultStepDuration time.Duration
	AnalysisInterval    time.Duration
	MaxRetries          int
	WebhookURL          string
}

// DefaultControllerConfig returns sensible defaults.
func DefaultControllerConfig() *ControllerConfig {
	return &ControllerConfig{
		DefaultStepWeight:   10,
		DefaultStepDuration: 5 * time.Minute,
		AnalysisInterval:    30 * time.Second,
		MaxRetries:          3,
	}
}

// MetricsProvider interface for fetching metrics.
type MetricsProvider interface {
	GetMetric(ctx context.Context, service, version string, metric MetricType) (float64, error)
	GetHistogram(ctx context.Context, service, version string, metric MetricType) (*Histogram, error)
}

// Histogram represents metric distribution.
type Histogram struct {
	Count   int64
	Sum     float64
	Buckets map[float64]int64
	P50     float64
	P95     float64
	P99     float64
}

// Controller manages canary deployments.
type Controller struct {
	config      *ControllerConfig
	deployments sync.Map // map[string]*Deployment
	stats       *ControllerStats
	hooks       []DeploymentHook
	mu          sync.RWMutex
	running     atomic.Bool
}

// ControllerStats tracks controller statistics.
type ControllerStats struct {
	TotalDeployments   atomic.Int64
	ActiveDeployments  atomic.Int64
	SuccessfulRollouts atomic.Int64
	FailedRollouts     atomic.Int64
	AutoRollbacks      atomic.Int64
	ManualRollbacks    atomic.Int64
}

// DeploymentHook is called during deployment lifecycle.
type DeploymentHook interface {
	OnPhaseChange(deployment *Deployment, oldPhase, newPhase DeploymentPhase)
	OnAnalysis(deployment *Deployment, result *AnalysisResult)
	OnCompletion(deployment *Deployment, success bool)
}

// Deployment represents a canary deployment.
type Deployment struct {
	ID            string             `json:"id"`
	Service       string             `json:"service"`
	Baseline      string             `json:"baseline"` // Current version
	Canary        string             `json:"canary"`   // New version
	Strategy      DeploymentStrategy `json:"strategy"`
	Phase         DeploymentPhase    `json:"phase"`
	TrafficWeight int                `json:"traffic_weight"` // 0-100
	Steps         []DeploymentStep   `json:"steps"`
	CurrentStep   int                `json:"current_step"`
	Analysis      *AnalysisConfig    `json:"analysis"`
	Metrics       *DeploymentMetrics `json:"metrics"`
	StartTime     time.Time          `json:"start_time"`
	EndTime       time.Time          `json:"end_time,omitempty"`
	LastAnalysis  time.Time          `json:"last_analysis"`
	Retries       int                `json:"retries"`
	Error         string             `json:"error,omitempty"`
	Metadata      map[string]string  `json:"metadata,omitempty"`

	mu              sync.RWMutex
	cancel          context.CancelFunc
	analysisResults []*AnalysisResult
}

// DeploymentStep defines a traffic shift step.
type DeploymentStep struct {
	Weight   int           `json:"weight"`   // Traffic weight for canary
	Duration time.Duration `json:"duration"` // How long to hold this weight
	Analysis bool          `json:"analysis"` // Whether to run analysis at this step
}

// AnalysisConfig defines how to analyze the canary.
type AnalysisConfig struct {
	Metrics            []MetricAnalysis `json:"metrics"`
	SuccessThreshold   float64          `json:"success_threshold"` // 0-1
	FailureThreshold   float64          `json:"failure_threshold"` // 0-1
	BaselineComparison bool             `json:"baseline_comparison"`
}

// MetricAnalysis defines a single metric analysis rule.
type MetricAnalysis struct {
	Name      string             `json:"name"`
	Metric    MetricType         `json:"metric"`
	Operator  ComparisonOperator `json:"operator"`
	Threshold float64            `json:"threshold"`
	Weight    float64            `json:"weight"`              // Importance weight for scoring
	Deviation float64            `json:"deviation,omitempty"` // Max allowed deviation from baseline
}

// AnalysisResult contains the result of a deployment analysis.
type AnalysisResult struct {
	Timestamp      time.Time      `json:"timestamp"`
	Score          float64        `json:"score"` // 0-1
	Pass           bool           `json:"pass"`
	MetricResults  []MetricResult `json:"metric_results"`
	Recommendation string         `json:"recommendation"`
}

// MetricResult contains the result of a single metric analysis.
type MetricResult struct {
	Name          string  `json:"name"`
	BaselineValue float64 `json:"baseline_value"`
	CanaryValue   float64 `json:"canary_value"`
	Threshold     float64 `json:"threshold"`
	Pass          bool    `json:"pass"`
	Score         float64 `json:"score"`
	Message       string  `json:"message"`
}

// DeploymentMetrics tracks deployment performance.
type DeploymentMetrics struct {
	BaselineRequests   atomic.Int64
	CanaryRequests     atomic.Int64
	BaselineErrors     atomic.Int64
	CanaryErrors       atomic.Int64
	BaselineLatencySum atomic.Int64 // microseconds
	CanaryLatencySum   atomic.Int64

	// Latency histograms
	baselineLatencies []int64
	canaryLatencies   []int64
	latencyMu         sync.Mutex
}

// NewController creates a new canary controller.
func NewController(config *ControllerConfig) *Controller {
	if config == nil {
		config = DefaultControllerConfig()
	}

	return &Controller{
		config: config,
		stats:  &ControllerStats{},
		hooks:  make([]DeploymentHook, 0),
	}
}

// Start starts the controller.
func (c *Controller) Start(ctx context.Context) error {
	if c.running.Swap(true) {
		return fmt.Errorf("controller already running")
	}

	go c.analysisLoop(ctx)

	return nil
}

// Stop stops the controller.
func (c *Controller) Stop() error {
	if !c.running.Swap(false) {
		return fmt.Errorf("controller not running")
	}

	// Cancel all active deployments
	c.deployments.Range(func(key, value interface{}) bool {
		deployment := value.(*Deployment)
		if deployment.cancel != nil {
			deployment.cancel()
		}
		return true
	})

	return nil
}

// AddHook adds a deployment hook.
func (c *Controller) AddHook(hook DeploymentHook) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hooks = append(c.hooks, hook)
}

// CreateDeployment creates a new canary deployment.
func (c *Controller) CreateDeployment(spec *DeploymentSpec) (*Deployment, error) {
	if spec.Service == "" || spec.Canary == "" {
		return nil, fmt.Errorf("service and canary version are required")
	}

	id := fmt.Sprintf("%s-%s-%d", spec.Service, spec.Canary, time.Now().UnixNano())

	deployment := &Deployment{
		ID:              id,
		Service:         spec.Service,
		Baseline:        spec.Baseline,
		Canary:          spec.Canary,
		Strategy:        spec.Strategy,
		Phase:           PhasePending,
		TrafficWeight:   0,
		Steps:           spec.Steps,
		CurrentStep:     0,
		Analysis:        spec.Analysis,
		Metrics:         &DeploymentMetrics{},
		StartTime:       time.Now(),
		Metadata:        spec.Metadata,
		analysisResults: make([]*AnalysisResult, 0),
	}

	// Use default steps if none provided
	if len(deployment.Steps) == 0 {
		deployment.Steps = c.defaultSteps()
	}

	// Use default analysis if none provided
	if deployment.Analysis == nil {
		deployment.Analysis = c.defaultAnalysis()
	}

	c.deployments.Store(id, deployment)
	c.stats.TotalDeployments.Add(1)
	c.stats.ActiveDeployments.Add(1)

	return deployment, nil
}

// DeploymentSpec defines a new deployment.
type DeploymentSpec struct {
	Service  string
	Baseline string
	Canary   string
	Strategy DeploymentStrategy
	Steps    []DeploymentStep
	Analysis *AnalysisConfig
	Metadata map[string]string
}

// StartDeployment begins the deployment process.
func (c *Controller) StartDeployment(ctx context.Context, id string) error {
	deployment, err := c.GetDeployment(id)
	if err != nil {
		return err
	}

	var oldPhase DeploymentPhase
	var deployCtx context.Context
	err = func() error {
		deployment.mu.Lock()
		defer deployment.mu.Unlock()

		if deployment.Phase != PhasePending && deployment.Phase != PhasePaused {
			return fmt.Errorf("deployment not in pending or paused state")
		}

		dCtx, cancel := context.WithCancel(ctx)
		deployCtx = dCtx
		deployment.cancel = cancel
		oldPhase = deployment.Phase
		deployment.Phase = PhaseProgressing
		return nil
	}()
	if err != nil {
		return err
	}

	c.notifyPhaseChange(deployment, oldPhase, PhaseProgressing)

	go c.runDeployment(deployCtx, deployment)

	return nil
}

// PauseDeployment pauses a running deployment.
func (c *Controller) PauseDeployment(id string) error {
	deployment, err := c.GetDeployment(id)
	if err != nil {
		return err
	}

	deployment.mu.Lock()
	defer deployment.mu.Unlock()

	if deployment.Phase != PhaseProgressing {
		return fmt.Errorf("deployment not in progressing state")
	}

	oldPhase := deployment.Phase
	deployment.Phase = PhasePaused

	c.notifyPhaseChange(deployment, oldPhase, PhasePaused)

	return nil
}

// ResumeDeployment resumes a paused deployment.
func (c *Controller) ResumeDeployment(ctx context.Context, id string) error {
	return c.StartDeployment(ctx, id)
}

// PromoteDeployment immediately promotes canary to 100%.
func (c *Controller) PromoteDeployment(id string) error {
	deployment, err := c.GetDeployment(id)
	if err != nil {
		return err
	}

	var oldPhase DeploymentPhase
	func() {
		deployment.mu.Lock()
		defer deployment.mu.Unlock()
		oldPhase = deployment.Phase
		deployment.Phase = PhasePromoting
		deployment.TrafficWeight = 100
	}()

	c.notifyPhaseChange(deployment, oldPhase, PhasePromoting)

	return c.completeDeployment(deployment, true)
}

// RollbackDeployment rolls back to baseline.
func (c *Controller) RollbackDeployment(id string, reason string) error {
	deployment, err := c.GetDeployment(id)
	if err != nil {
		return err
	}

	var oldPhase DeploymentPhase
	func() {
		deployment.mu.Lock()
		defer deployment.mu.Unlock()
		if deployment.cancel != nil {
			deployment.cancel()
		}
		oldPhase = deployment.Phase
		deployment.Phase = PhaseRollingBack
		deployment.Error = reason
	}()

	c.notifyPhaseChange(deployment, oldPhase, PhaseRollingBack)
	c.stats.ManualRollbacks.Add(1)

	return c.completeDeployment(deployment, false)
}

// GetDeployment retrieves a deployment by ID.
func (c *Controller) GetDeployment(id string) (*Deployment, error) {
	value, ok := c.deployments.Load(id)
	if !ok {
		return nil, fmt.Errorf("deployment not found: %s", id)
	}
	return value.(*Deployment), nil
}

// ListDeployments returns all deployments.
func (c *Controller) ListDeployments() []*Deployment {
	var deployments []*Deployment
	c.deployments.Range(func(key, value interface{}) bool {
		deployments = append(deployments, value.(*Deployment))
		return true
	})
	return deployments
}

// GetActiveDeployments returns active deployments.
func (c *Controller) GetActiveDeployments() []*Deployment {
	var active []*Deployment
	c.deployments.Range(func(key, value interface{}) bool {
		d := value.(*Deployment)
		phase := d.GetPhase()
		if phase == PhaseProgressing || phase == PhasePaused {
			active = append(active, d)
		}
		return true
	})
	return active
}

// GetStats returns controller statistics.
func (c *Controller) GetStats() *ControllerStats {
	return c.stats
}

// SetTrafficWeight manually sets traffic weight.
func (c *Controller) SetTrafficWeight(id string, weight int) error {
	if weight < 0 || weight > 100 {
		return fmt.Errorf("weight must be between 0 and 100")
	}

	deployment, err := c.GetDeployment(id)
	if err != nil {
		return err
	}

	deployment.mu.Lock()
	defer deployment.mu.Unlock()
	deployment.TrafficWeight = weight

	return nil
}

// runDeployment executes the deployment steps.
func (c *Controller) runDeployment(ctx context.Context, deployment *Deployment) {
	for deployment.CurrentStep < len(deployment.Steps) {
		select {
		case <-ctx.Done():
			return
		default:
		}

		deployment.mu.RLock()
		if deployment.Phase == PhasePaused {
			deployment.mu.RUnlock()
			return
		}
		deployment.mu.RUnlock()

		step := deployment.Steps[deployment.CurrentStep]

		// Update traffic weight
		deployment.mu.Lock()
		deployment.TrafficWeight = step.Weight
		deployment.mu.Unlock()

		// Wait for step duration
		select {
		case <-ctx.Done():
			return
		case <-time.After(step.Duration):
		}

		deployment.mu.Lock()
		deployment.CurrentStep++
		deployment.mu.Unlock()
	}

	// All steps completed, promote
	c.PromoteDeployment(deployment.ID)
}

// analysisLoop runs periodic analysis on active deployments.
func (c *Controller) analysisLoop(ctx context.Context) {
	ticker := time.NewTicker(c.config.AnalysisInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !c.running.Load() {
				return
			}
			c.analyzeDeployments(ctx)
		}
	}
}

// analyzeDeployments analyzes all active deployments.
func (c *Controller) analyzeDeployments(ctx context.Context) {
	c.deployments.Range(func(key, value interface{}) bool {
		deployment := value.(*Deployment)

		deployment.mu.RLock()
		phase := deployment.Phase
		deployment.mu.RUnlock()

		if phase != PhaseProgressing {
			return true
		}

		result, err := c.analyzeDeployment(ctx, deployment)
		if err != nil {
			return true
		}

		deployment.mu.Lock()
		deployment.LastAnalysis = time.Now()
		deployment.analysisResults = append(deployment.analysisResults, result)
		deployment.mu.Unlock()

		c.notifyAnalysis(deployment, result)

		// Check if we should rollback
		if !result.Pass && result.Score < deployment.Analysis.FailureThreshold {
			deployment.mu.Lock()
			deployment.Retries++
			retries := deployment.Retries
			deployment.mu.Unlock()

			if retries >= c.config.MaxRetries {
				c.stats.AutoRollbacks.Add(1)
				c.RollbackDeployment(deployment.ID, fmt.Sprintf("analysis failed: %s", result.Recommendation))
			}
		}

		return true
	})
}

// analyzeDeployment performs analysis on a single deployment.
func (c *Controller) analyzeDeployment(ctx context.Context, deployment *Deployment) (*AnalysisResult, error) {
	if c.config.MetricsProvider == nil {
		// No metrics provider, use internal metrics
		return c.analyzeInternalMetrics(deployment), nil
	}

	result := &AnalysisResult{
		Timestamp:     time.Now(),
		MetricResults: make([]MetricResult, 0, len(deployment.Analysis.Metrics)),
	}

	totalWeight := 0.0
	weightedScore := 0.0

	for _, ma := range deployment.Analysis.Metrics {
		baselineValue, err := c.config.MetricsProvider.GetMetric(ctx, deployment.Service, deployment.Baseline, ma.Metric)
		if err != nil {
			continue
		}

		canaryValue, err := c.config.MetricsProvider.GetMetric(ctx, deployment.Service, deployment.Canary, ma.Metric)
		if err != nil {
			continue
		}

		mr := MetricResult{
			Name:          ma.Name,
			BaselineValue: baselineValue,
			CanaryValue:   canaryValue,
			Threshold:     ma.Threshold,
		}

		// Check against threshold
		switch ma.Operator {
		case OpLessThan:
			mr.Pass = canaryValue < ma.Threshold
		case OpLessOrEqual:
			mr.Pass = canaryValue <= ma.Threshold
		case OpGreaterThan:
			mr.Pass = canaryValue > ma.Threshold
		case OpGreaterOrEqual:
			mr.Pass = canaryValue >= ma.Threshold
		case OpEqual:
			mr.Pass = canaryValue == ma.Threshold
		}

		// Check deviation from baseline
		if deployment.Analysis.BaselineComparison && ma.Deviation > 0 {
			deviation := math.Abs(canaryValue-baselineValue) / math.Max(baselineValue, 0.001)
			if deviation > ma.Deviation {
				mr.Pass = false
				mr.Message = fmt.Sprintf("deviation %.2f%% exceeds threshold %.2f%%", deviation*100, ma.Deviation*100)
			}
		}

		// Calculate score
		if mr.Pass {
			mr.Score = 1.0
		} else {
			mr.Score = 0.0
		}

		totalWeight += ma.Weight
		weightedScore += mr.Score * ma.Weight

		result.MetricResults = append(result.MetricResults, mr)
	}

	if totalWeight > 0 {
		result.Score = weightedScore / totalWeight
	}

	result.Pass = result.Score >= deployment.Analysis.SuccessThreshold

	if result.Pass {
		result.Recommendation = "Continue deployment"
	} else if result.Score < deployment.Analysis.FailureThreshold {
		result.Recommendation = "Rollback recommended"
	} else {
		result.Recommendation = "Monitor closely"
	}

	return result, nil
}

// analyzeInternalMetrics uses internal deployment metrics.
func (c *Controller) analyzeInternalMetrics(deployment *Deployment) *AnalysisResult {
	metrics := deployment.Metrics

	baselineReqs := metrics.BaselineRequests.Load()
	canaryReqs := metrics.CanaryRequests.Load()
	baselineErrs := metrics.BaselineErrors.Load()
	canaryErrs := metrics.CanaryErrors.Load()

	result := &AnalysisResult{
		Timestamp:     time.Now(),
		MetricResults: make([]MetricResult, 0),
	}

	// Calculate error rates
	var baselineErrorRate, canaryErrorRate float64
	if baselineReqs > 0 {
		baselineErrorRate = float64(baselineErrs) / float64(baselineReqs)
	}
	if canaryReqs > 0 {
		canaryErrorRate = float64(canaryErrs) / float64(canaryReqs)
	}

	// Error rate analysis
	errorResult := MetricResult{
		Name:          "error_rate",
		BaselineValue: baselineErrorRate,
		CanaryValue:   canaryErrorRate,
		Threshold:     0.05, // 5% threshold
		Pass:          canaryErrorRate <= 0.05,
	}
	if canaryErrorRate <= baselineErrorRate*1.1 { // Within 10% of baseline
		errorResult.Pass = true
		errorResult.Score = 1.0
	} else {
		errorResult.Score = 0.0
	}
	result.MetricResults = append(result.MetricResults, errorResult)

	// Calculate latency
	var baselineLatency, canaryLatency float64
	if baselineReqs > 0 {
		baselineLatency = float64(metrics.BaselineLatencySum.Load()) / float64(baselineReqs)
	}
	if canaryReqs > 0 {
		canaryLatency = float64(metrics.CanaryLatencySum.Load()) / float64(canaryReqs)
	}

	// Latency analysis
	latencyResult := MetricResult{
		Name:          "latency_avg",
		BaselineValue: baselineLatency,
		CanaryValue:   canaryLatency,
		Threshold:     baselineLatency * 1.2, // 20% threshold
		Pass:          canaryLatency <= baselineLatency*1.2,
	}
	if latencyResult.Pass {
		latencyResult.Score = 1.0
	} else {
		latencyResult.Score = 0.0
	}
	result.MetricResults = append(result.MetricResults, latencyResult)

	// Calculate overall score
	totalScore := 0.0
	for _, mr := range result.MetricResults {
		totalScore += mr.Score
	}
	result.Score = totalScore / float64(len(result.MetricResults))

	result.Pass = result.Score >= deployment.Analysis.SuccessThreshold

	if result.Pass {
		result.Recommendation = "Continue deployment"
	} else {
		result.Recommendation = "Rollback recommended"
	}

	return result
}

// completeDeployment finishes a deployment.
func (c *Controller) completeDeployment(deployment *Deployment, success bool) error {
	func() {
		deployment.mu.Lock()
		defer deployment.mu.Unlock()
		if success {
			deployment.Phase = PhaseCompleted
			deployment.TrafficWeight = 100
		} else {
			deployment.Phase = PhaseFailed
			deployment.TrafficWeight = 0
		}
		deployment.EndTime = time.Now()
	}()

	c.stats.ActiveDeployments.Add(-1)
	if success {
		c.stats.SuccessfulRollouts.Add(1)
	} else {
		c.stats.FailedRollouts.Add(1)
	}

	c.notifyCompletion(deployment, success)

	return nil
}

// defaultSteps returns default deployment steps.
func (c *Controller) defaultSteps() []DeploymentStep {
	return []DeploymentStep{
		{Weight: 10, Duration: c.config.DefaultStepDuration, Analysis: true},
		{Weight: 25, Duration: c.config.DefaultStepDuration, Analysis: true},
		{Weight: 50, Duration: c.config.DefaultStepDuration, Analysis: true},
		{Weight: 75, Duration: c.config.DefaultStepDuration, Analysis: true},
		{Weight: 100, Duration: time.Minute, Analysis: true},
	}
}

// defaultAnalysis returns default analysis config.
func (c *Controller) defaultAnalysis() *AnalysisConfig {
	return &AnalysisConfig{
		Metrics: []MetricAnalysis{
			{Name: "error_rate", Metric: MetricErrorRate, Operator: OpLessThan, Threshold: 0.05, Weight: 1.0, Deviation: 0.1},
			{Name: "latency_p95", Metric: MetricLatencyP95, Operator: OpLessThan, Threshold: 500, Weight: 0.8, Deviation: 0.2},
			{Name: "success_rate", Metric: MetricSuccessRate, Operator: OpGreaterThan, Threshold: 0.95, Weight: 1.0, Deviation: 0.05},
		},
		SuccessThreshold:   0.8,
		FailureThreshold:   0.4,
		BaselineComparison: true,
	}
}

// notifyPhaseChange notifies hooks of phase change.
func (c *Controller) notifyPhaseChange(deployment *Deployment, oldPhase, newPhase DeploymentPhase) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hooks := make([]DeploymentHook, len(c.hooks))
	copy(hooks, c.hooks)

	for _, hook := range hooks {
		hook.OnPhaseChange(deployment, oldPhase, newPhase)
	}
}

// notifyAnalysis notifies hooks of analysis result.
func (c *Controller) notifyAnalysis(deployment *Deployment, result *AnalysisResult) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hooks := make([]DeploymentHook, len(c.hooks))
	copy(hooks, c.hooks)

	for _, hook := range hooks {
		hook.OnAnalysis(deployment, result)
	}
}

// notifyCompletion notifies hooks of completion.
func (c *Controller) notifyCompletion(deployment *Deployment, success bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hooks := make([]DeploymentHook, len(c.hooks))
	copy(hooks, c.hooks)

	for _, hook := range hooks {
		hook.OnCompletion(deployment, success)
	}
}

// RecordRequest records a request for traffic tracking.
func (c *Controller) RecordRequest(service, version string, latencyMicros int64, isError bool) {
	c.deployments.Range(func(key, value interface{}) bool {
		deployment := value.(*Deployment)
		if deployment.Service != service {
			return true
		}

		metrics := deployment.Metrics

		if version == deployment.Baseline {
			metrics.BaselineRequests.Add(1)
			metrics.BaselineLatencySum.Add(latencyMicros)
			if isError {
				metrics.BaselineErrors.Add(1)
			}
		} else if version == deployment.Canary {
			metrics.CanaryRequests.Add(1)
			metrics.CanaryLatencySum.Add(latencyMicros)
			if isError {
				metrics.CanaryErrors.Add(1)
			}
		}

		return true
	})
}

// SelectVersion selects which version to route to based on traffic weight.
func (c *Controller) SelectVersion(service string, hash uint64) string {
	var activeDeployment *Deployment

	c.deployments.Range(func(key, value interface{}) bool {
		d := value.(*Deployment)
		if d.Service == service && d.GetPhase() == PhaseProgressing {
			activeDeployment = d
			return false
		}
		return true
	})

	if activeDeployment == nil {
		return "" // No active deployment, use default routing
	}

	activeDeployment.mu.RLock()
	defer activeDeployment.mu.RUnlock()
	weight := activeDeployment.TrafficWeight
	canary := activeDeployment.Canary
	baseline := activeDeployment.Baseline

	// Use hash for consistent routing
	if hash%100 < uint64(weight) {
		return canary
	}
	return baseline
}

// ExportJSON exports deployment data as JSON.
func (d *Deployment) ExportJSON() ([]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return json.Marshal(d)
}

// GetAnalysisHistory returns analysis results.
func (d *Deployment) GetAnalysisHistory() []*AnalysisResult {
	d.mu.RLock()
	defer d.mu.RUnlock()

	results := make([]*AnalysisResult, len(d.analysisResults))
	copy(results, d.analysisResults)
	return results
}

// Duration returns how long the deployment has been running.
func (d *Deployment) Duration() time.Duration {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if d.EndTime.IsZero() {
		return time.Since(d.StartTime)
	}
	return d.EndTime.Sub(d.StartTime)
}

// GetPhase returns the current deployment phase in a thread-safe manner.
func (d *Deployment) GetPhase() DeploymentPhase {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.Phase
}

// GetTrafficWeight returns the current traffic weight in a thread-safe manner.
func (d *Deployment) GetTrafficWeight() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.TrafficWeight
}

// GetError returns the deployment error in a thread-safe manner.
func (d *Deployment) GetError() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.Error
}

// Progress returns deployment progress as percentage.
func (d *Deployment) Progress() float64 {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if len(d.Steps) == 0 {
		return 0
	}
	return float64(d.CurrentStep) / float64(len(d.Steps)) * 100
}

// BlueGreenController provides blue-green deployment functionality.
type BlueGreenController struct {
	*Controller
}

// NewBlueGreenController creates a controller for blue-green deployments.
func NewBlueGreenController(config *ControllerConfig) *BlueGreenController {
	return &BlueGreenController{
		Controller: NewController(config),
	}
}

// Switch performs instant traffic switch.
func (bg *BlueGreenController) Switch(id string) error {
	deployment, err := bg.GetDeployment(id)
	if err != nil {
		return err
	}

	func() {
		deployment.mu.Lock()
		defer deployment.mu.Unlock()
		deployment.TrafficWeight = 100
		deployment.Phase = PhaseCompleted
	}()

	return bg.completeDeployment(deployment, true)
}

// ABTestController provides A/B testing functionality.
type ABTestController struct {
	*Controller
	experiments sync.Map
}

// NewABTestController creates a controller for A/B testing.
func NewABTestController(config *ControllerConfig) *ABTestController {
	return &ABTestController{
		Controller: NewController(config),
	}
}

// ABExperiment represents an A/B test.
type ABExperiment struct {
	ID        string
	Service   string
	Variants  []ABVariant
	StartTime time.Time
	EndTime   time.Time
	Metrics   map[string]*ABMetrics
	Winner    string
}

// ABVariant represents a variant in an A/B test.
type ABVariant struct {
	Name        string
	Version     string
	Weight      int // Traffic percentage
	Conversions atomic.Int64
	Impressions atomic.Int64
}

// ABMetrics tracks A/B test metrics.
type ABMetrics struct {
	Conversions int64
	Impressions int64
}

// CreateExperiment creates a new A/B experiment.
func (ab *ABTestController) CreateExperiment(service string, variants []ABVariant) (*ABExperiment, error) {
	totalWeight := 0
	for i := range variants {
		totalWeight += variants[i].Weight
	}
	if totalWeight != 100 {
		return nil, fmt.Errorf("variant weights must sum to 100")
	}

	exp := &ABExperiment{
		ID:        fmt.Sprintf("ab-%s-%d", service, time.Now().UnixNano()),
		Service:   service,
		Variants:  variants,
		StartTime: time.Now(),
		Metrics:   make(map[string]*ABMetrics),
	}

	ab.experiments.Store(exp.ID, exp)

	return exp, nil
}

// SelectVariant selects a variant based on user hash.
func (ab *ABTestController) SelectVariant(experimentID string, userHash uint64) string {
	value, ok := ab.experiments.Load(experimentID)
	if !ok {
		return ""
	}

	exp := value.(*ABExperiment)
	roll := userHash % 100

	cumulative := uint64(0)
	for i := range exp.Variants {
		cumulative += uint64(exp.Variants[i].Weight)
		if roll < cumulative {
			return exp.Variants[i].Version
		}
	}

	return exp.Variants[0].Version
}

// RecordConversion records a conversion for a variant.
func (ab *ABTestController) RecordConversion(experimentID, variant string) {
	value, ok := ab.experiments.Load(experimentID)
	if !ok {
		return
	}

	exp := value.(*ABExperiment)
	for i := range exp.Variants {
		if exp.Variants[i].Name == variant {
			exp.Variants[i].Conversions.Add(1)
			break
		}
	}
}

// RecordImpression records an impression for a variant.
func (ab *ABTestController) RecordImpression(experimentID, variant string) {
	value, ok := ab.experiments.Load(experimentID)
	if !ok {
		return
	}

	exp := value.(*ABExperiment)
	for i := range exp.Variants {
		if exp.Variants[i].Name == variant {
			exp.Variants[i].Impressions.Add(1)
			break
		}
	}
}

// GetConversionRates calculates conversion rates for all variants.
func (ab *ABTestController) GetConversionRates(experimentID string) map[string]float64 {
	value, ok := ab.experiments.Load(experimentID)
	if !ok {
		return nil
	}

	exp := value.(*ABExperiment)
	rates := make(map[string]float64)

	for i := range exp.Variants {
		impressions := exp.Variants[i].Impressions.Load()
		if impressions > 0 {
			rates[exp.Variants[i].Name] = float64(exp.Variants[i].Conversions.Load()) / float64(impressions)
		}
	}

	return rates
}
