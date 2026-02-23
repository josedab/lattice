package canary

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

// PipelineConfig defines a declarative deployment pipeline in YAML.
type PipelineConfig struct {
	APIVersion string           `yaml:"apiVersion" json:"apiVersion"`
	Kind       string           `yaml:"kind" json:"kind"`
	Metadata   PipelineMetadata `yaml:"metadata" json:"metadata"`
	Spec       PipelineSpec     `yaml:"spec" json:"spec"`
}

// PipelineMetadata holds pipeline metadata.
type PipelineMetadata struct {
	Name        string            `yaml:"name" json:"name"`
	Namespace   string            `yaml:"namespace,omitempty" json:"namespace,omitempty"`
	Labels      map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
	Annotations map[string]string `yaml:"annotations,omitempty" json:"annotations,omitempty"`
}

// PipelineSpec defines the pipeline behavior.
type PipelineSpec struct {
	Service   string           `yaml:"service" json:"service"`
	Strategy  PipelineStrategy `yaml:"strategy" json:"strategy"`
	Stages    []PipelineStage  `yaml:"stages" json:"stages"`
	SLOs      []SLODefinition  `yaml:"slos,omitempty" json:"slos,omitempty"`
	Rollback  RollbackPolicy   `yaml:"rollback,omitempty" json:"rollback,omitempty"`
	Promotion PromotionPolicy  `yaml:"promotion,omitempty" json:"promotion,omitempty"`
	Webhooks  []WebhookConfig  `yaml:"webhooks,omitempty" json:"webhooks,omitempty"`
}

// PipelineStrategy defines the deployment strategy type.
type PipelineStrategy string

const (
	PipelineStrategyCanary    PipelineStrategy = "canary"
	PipelineStrategyBlueGreen PipelineStrategy = "blue-green"
	PipelineStrategyRolling   PipelineStrategy = "rolling"
	PipelineStrategyCustom    PipelineStrategy = "custom"
)

// PipelineStage defines a stage in the deployment pipeline.
type PipelineStage struct {
	Name      string               `yaml:"name" json:"name"`
	Weight    int                  `yaml:"weight,omitempty" json:"weight,omitempty"`
	Duration  string               `yaml:"duration,omitempty" json:"duration,omitempty"`
	Analysis  *StageAnalysisConfig `yaml:"analysis,omitempty" json:"analysis,omitempty"`
	Pause     *PauseConfig         `yaml:"pause,omitempty" json:"pause,omitempty"`
	GateCheck *GateCheckConfig     `yaml:"gateCheck,omitempty" json:"gateCheck,omitempty"`
}

// StageAnalysisConfig configures the analysis step in a pipeline stage.
type StageAnalysisConfig struct {
	Templates    []string `yaml:"templates,omitempty" json:"templates,omitempty"`
	Interval     string   `yaml:"interval,omitempty" json:"interval,omitempty"`
	Count        int      `yaml:"count,omitempty" json:"count,omitempty"`
	FailureLimit int      `yaml:"failureLimit,omitempty" json:"failureLimit,omitempty"`
}

// PauseConfig configures a pause step.
type PauseConfig struct {
	Duration        string `yaml:"duration,omitempty" json:"duration,omitempty"`
	RequireApproval bool   `yaml:"requireApproval,omitempty" json:"requireApproval,omitempty"`
}

// GateCheckConfig configures a quality gate.
type GateCheckConfig struct {
	SLOs    []string `yaml:"slos" json:"slos"`
	MinPass int      `yaml:"minPass,omitempty" json:"minPass,omitempty"`
}

// SLODefinition defines a Service Level Objective.
type SLODefinition struct {
	Name      string  `yaml:"name" json:"name"`
	Metric    string  `yaml:"metric" json:"metric"`
	Operator  string  `yaml:"operator" json:"operator"` // "lt", "gt", "lte", "gte"
	Threshold float64 `yaml:"threshold" json:"threshold"`
	Window    string  `yaml:"window,omitempty" json:"window,omitempty"`
}

// RollbackPolicy defines automatic rollback behavior.
type RollbackPolicy struct {
	Enabled        bool   `yaml:"enabled" json:"enabled"`
	MaxRetries     int    `yaml:"maxRetries,omitempty" json:"maxRetries,omitempty"`
	OnSLOViolation bool   `yaml:"onSLOViolation" json:"onSLOViolation"`
	CooldownPeriod string `yaml:"cooldownPeriod,omitempty" json:"cooldownPeriod,omitempty"`
}

// PromotionPolicy defines promotion behavior.
type PromotionPolicy struct {
	AutoPromote      bool `yaml:"autoPromote" json:"autoPromote"`
	RequireAllSLOs   bool `yaml:"requireAllSLOs" json:"requireAllSLOs"`
	MinStagesPassed  int  `yaml:"minStagesPassed,omitempty" json:"minStagesPassed,omitempty"`
	ApprovalRequired bool `yaml:"approvalRequired,omitempty" json:"approvalRequired,omitempty"`
}

// WebhookConfig configures event webhooks.
type WebhookConfig struct {
	URL    string   `yaml:"url" json:"url"`
	Events []string `yaml:"events" json:"events"`
	Secret string   `yaml:"-" json:"-"`
}

// PipelineRunner executes declarative deployment pipelines.
type PipelineRunner struct {
	controller      *Controller
	flagManager     *FlagManager
	activePipelines sync.Map // pipelineID -> *PipelineExecution
	stats           *PipelineRunnerStats
	mu              sync.RWMutex
}

// PipelineRunnerStats tracks pipeline execution stats.
type PipelineRunnerStats struct {
	PipelinesStarted   atomic.Int64
	PipelinesCompleted atomic.Int64
	PipelinesFailed    atomic.Int64
	SLOViolations      atomic.Int64
	AutoRollbacks      atomic.Int64
}

// PipelineExecution tracks a running pipeline.
type PipelineExecution struct {
	ID            string          `json:"id"`
	Pipeline      *PipelineConfig `json:"pipeline"`
	CurrentStage  int             `json:"current_stage"`
	Status        PipelineStatus  `json:"status"`
	StartTime     time.Time       `json:"start_time"`
	EndTime       *time.Time      `json:"end_time,omitempty"`
	StageResults  []StageResult   `json:"stage_results"`
	SLOResults    []SLOResult     `json:"slo_results"`
	RollbackCount int             `json:"rollback_count"`
	mu            sync.Mutex
}

// PipelineStatus represents pipeline execution status.
type PipelineStatus string

const (
	PipelineStatusPending     PipelineStatus = "pending"
	PipelineStatusRunning     PipelineStatus = "running"
	PipelineStatusAnalyzing   PipelineStatus = "analyzing"
	PipelineStatusPaused      PipelineStatus = "paused"
	PipelineStatusPromoting   PipelineStatus = "promoting"
	PipelineStatusRollingBack PipelineStatus = "rolling_back"
	PipelineStatusCompleted   PipelineStatus = "completed"
	PipelineStatusFailed      PipelineStatus = "failed"
)

// StageResult contains the result of a pipeline stage.
type StageResult struct {
	StageName  string         `json:"stage_name"`
	Status     PipelineStatus `json:"status"`
	StartTime  time.Time      `json:"start_time"`
	EndTime    time.Time      `json:"end_time"`
	Weight     int            `json:"weight"`
	SLOsPassed int            `json:"slos_passed"`
	SLOsFailed int            `json:"slos_failed"`
	Error      string         `json:"error,omitempty"`
}

// SLOResult contains the result of an SLO evaluation.
type SLOResult struct {
	SLOName     string    `json:"slo_name"`
	Metric      string    `json:"metric"`
	Value       float64   `json:"value"`
	Threshold   float64   `json:"threshold"`
	Passed      bool      `json:"passed"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

// NewPipelineRunner creates a new pipeline runner.
func NewPipelineRunner(controller *Controller) *PipelineRunner {
	return &PipelineRunner{
		controller:  controller,
		flagManager: NewFlagManager(),
		stats:       &PipelineRunnerStats{},
	}
}

// ParsePipeline parses a YAML pipeline definition.
func ParsePipeline(data []byte) (*PipelineConfig, error) {
	var config PipelineConfig
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("parsing pipeline YAML: %w", err)
	}

	if config.Kind == "" {
		config.Kind = "DeploymentPipeline"
	}
	if config.APIVersion == "" {
		config.APIVersion = "lattice.io/v1"
	}

	if err := validatePipeline(&config); err != nil {
		return nil, err
	}

	return &config, nil
}

func validatePipeline(config *PipelineConfig) error {
	if config.Metadata.Name == "" {
		return fmt.Errorf("pipeline name is required")
	}
	if config.Spec.Service == "" {
		return fmt.Errorf("service name is required")
	}
	if len(config.Spec.Stages) == 0 {
		return fmt.Errorf("at least one stage is required")
	}
	return nil
}

// ExecutePipeline starts executing a pipeline.
func (pr *PipelineRunner) ExecutePipeline(ctx context.Context, config *PipelineConfig) (*PipelineExecution, error) {
	pr.stats.PipelinesStarted.Add(1)

	exec := &PipelineExecution{
		ID:           fmt.Sprintf("%s-%d", config.Metadata.Name, time.Now().Unix()),
		Pipeline:     config,
		CurrentStage: 0,
		Status:       PipelineStatusRunning,
		StartTime:    time.Now(),
		StageResults: make([]StageResult, 0, len(config.Spec.Stages)),
		SLOResults:   make([]SLOResult, 0),
	}

	pr.activePipelines.Store(exec.ID, exec)

	go pr.runPipeline(ctx, exec)

	return exec, nil
}

func (pr *PipelineRunner) runPipeline(ctx context.Context, exec *PipelineExecution) {
	defer func() {
		exec.mu.Lock()
		now := time.Now()
		exec.EndTime = &now
		if exec.Status == PipelineStatusRunning || exec.Status == PipelineStatusAnalyzing {
			exec.Status = PipelineStatusCompleted
			pr.stats.PipelinesCompleted.Add(1)
		}
		exec.mu.Unlock()
	}()

	for i, stage := range exec.Pipeline.Spec.Stages {
		select {
		case <-ctx.Done():
			exec.mu.Lock()
			exec.Status = PipelineStatusFailed
			exec.mu.Unlock()
			pr.stats.PipelinesFailed.Add(1)
			return
		default:
		}

		exec.mu.Lock()
		exec.CurrentStage = i
		exec.mu.Unlock()

		result := pr.executeStage(ctx, exec, stage)

		exec.mu.Lock()
		exec.StageResults = append(exec.StageResults, result)
		exec.mu.Unlock()

		if result.Status == PipelineStatusFailed {
			// Check rollback policy
			if exec.Pipeline.Spec.Rollback.Enabled && exec.Pipeline.Spec.Rollback.OnSLOViolation {
				pr.rollback(exec)
			}
			return
		}
	}

	// Final promotion check
	if exec.Pipeline.Spec.Promotion.AutoPromote {
		exec.mu.Lock()
		exec.Status = PipelineStatusPromoting
		exec.mu.Unlock()
	}
}

func (pr *PipelineRunner) executeStage(ctx context.Context, exec *PipelineExecution, stage PipelineStage) StageResult {
	result := StageResult{
		StageName: stage.Name,
		Status:    PipelineStatusRunning,
		StartTime: time.Now(),
		Weight:    stage.Weight,
	}

	// Handle pause
	if stage.Pause != nil && stage.Pause.Duration != "" {
		dur, err := time.ParseDuration(stage.Pause.Duration)
		if err == nil {
			exec.mu.Lock()
			exec.Status = PipelineStatusPaused
			exec.mu.Unlock()

			select {
			case <-time.After(dur):
			case <-ctx.Done():
				result.Status = PipelineStatusFailed
				result.Error = "cancelled during pause"
				result.EndTime = time.Now()
				return result
			}

			exec.mu.Lock()
			exec.Status = PipelineStatusRunning
			exec.mu.Unlock()
		}
	}

	// Handle duration wait
	if stage.Duration != "" {
		dur, err := time.ParseDuration(stage.Duration)
		if err == nil {
			select {
			case <-time.After(dur):
			case <-ctx.Done():
				result.Status = PipelineStatusFailed
				result.EndTime = time.Now()
				return result
			}
		}
	}

	// Evaluate SLO gates
	if stage.GateCheck != nil {
		exec.mu.Lock()
		exec.Status = PipelineStatusAnalyzing
		exec.mu.Unlock()

		passed, failed := pr.evaluateSLOGate(exec, stage.GateCheck)
		result.SLOsPassed = passed
		result.SLOsFailed = failed

		if stage.GateCheck.MinPass > 0 && passed < stage.GateCheck.MinPass {
			result.Status = PipelineStatusFailed
			result.Error = fmt.Sprintf("SLO gate failed: %d/%d passed (need %d)", passed, passed+failed, stage.GateCheck.MinPass)
			result.EndTime = time.Now()
			pr.stats.SLOViolations.Add(int64(failed))
			return result
		}
	}

	result.Status = PipelineStatusCompleted
	result.EndTime = time.Now()
	return result
}

func (pr *PipelineRunner) evaluateSLOGate(exec *PipelineExecution, gate *GateCheckConfig) (passed, failed int) {
	for _, sloName := range gate.SLOs {
		for _, slo := range exec.Pipeline.Spec.SLOs {
			if slo.Name == sloName {
				// Query metrics from controller if available
				var value float64
				metricsAvailable := false

				if pr.controller != nil {
					// Use deployment stats as metrics source
					exec.mu.Lock()
					stageResults := exec.StageResults
					exec.mu.Unlock()

					// Derive value from pipeline execution metrics
					switch slo.Metric {
					case "error_rate":
						total := len(stageResults)
						failures := 0
						for _, sr := range stageResults {
							if sr.Status == PipelineStatusFailed {
								failures++
							}
						}
						if total > 0 {
							value = float64(failures) / float64(total)
							metricsAvailable = true
						}
					case "success_rate":
						total := len(stageResults)
						successes := 0
						for _, sr := range stageResults {
							if sr.Status == PipelineStatusCompleted {
								successes++
							}
						}
						if total > 0 {
							value = float64(successes) / float64(total)
							metricsAvailable = true
						}
					}
				}

				// Evaluate against threshold using operator
				sloPass := true
				if metricsAvailable {
					switch slo.Operator {
					case "lt":
						sloPass = value < slo.Threshold
					case "lte":
						sloPass = value <= slo.Threshold
					case "gt":
						sloPass = value > slo.Threshold
					case "gte":
						sloPass = value >= slo.Threshold
					default:
						sloPass = value <= slo.Threshold
					}
				}

				result := SLOResult{
					SLOName:     slo.Name,
					Metric:      slo.Metric,
					Value:       value,
					Threshold:   slo.Threshold,
					Passed:      sloPass,
					EvaluatedAt: time.Now(),
				}

				exec.mu.Lock()
				exec.SLOResults = append(exec.SLOResults, result)
				exec.mu.Unlock()

				if result.Passed {
					passed++
				} else {
					failed++
				}
			}
		}
	}
	return
}

func (pr *PipelineRunner) rollback(exec *PipelineExecution) {
	exec.mu.Lock()
	defer exec.mu.Unlock()

	maxRetries := exec.Pipeline.Spec.Rollback.MaxRetries
	if maxRetries == 0 {
		maxRetries = 1
	}

	if exec.RollbackCount >= maxRetries {
		exec.Status = PipelineStatusFailed
		pr.stats.PipelinesFailed.Add(1)
		return
	}

	exec.Status = PipelineStatusRollingBack
	exec.RollbackCount++
	pr.stats.AutoRollbacks.Add(1)

	// Reset to initial state
	exec.Status = PipelineStatusFailed
	pr.stats.PipelinesFailed.Add(1)
}

// GetExecution returns a pipeline execution by ID.
func (pr *PipelineRunner) GetExecution(id string) (*PipelineExecution, error) {
	v, ok := pr.activePipelines.Load(id)
	if !ok {
		return nil, fmt.Errorf("pipeline execution %s not found", id)
	}
	return v.(*PipelineExecution), nil
}

// ListExecutions returns all pipeline executions.
func (pr *PipelineRunner) ListExecutions() []*PipelineExecution {
	var execs []*PipelineExecution
	pr.activePipelines.Range(func(_, value any) bool {
		execs = append(execs, value.(*PipelineExecution))
		return true
	})
	return execs
}

// GetStats returns pipeline runner statistics.
func (pr *PipelineRunner) GetStats() map[string]int64 {
	return map[string]int64{
		"pipelines_started":   pr.stats.PipelinesStarted.Load(),
		"pipelines_completed": pr.stats.PipelinesCompleted.Load(),
		"pipelines_failed":    pr.stats.PipelinesFailed.Load(),
		"slo_violations":      pr.stats.SLOViolations.Load(),
		"auto_rollbacks":      pr.stats.AutoRollbacks.Load(),
	}
}

// ToArgoRolloutFromPipeline converts a pipeline config to Argo Rollouts spec.
func ToArgoRolloutFromPipeline(pipeline *PipelineConfig) *ArgoRolloutsCompatibility {
	argo := &ArgoRolloutsCompatibility{
		APIVersion: "argoproj.io/v1alpha1",
		Kind:       "Rollout",
		Metadata: map[string]string{
			"name":      pipeline.Metadata.Name,
			"namespace": pipeline.Metadata.Namespace,
		},
		Spec: ArgoRolloutSpec{
			Replicas: 1,
			Selector: pipeline.Metadata.Labels,
		},
	}

	switch pipeline.Spec.Strategy {
	case PipelineStrategyCanary:
		canary := &ArgoCanarySpec{
			Steps: make([]ArgoCanaryStep, 0),
		}
		for _, stage := range pipeline.Spec.Stages {
			if stage.Weight > 0 {
				w := stage.Weight
				canary.Steps = append(canary.Steps, ArgoCanaryStep{SetWeight: &w})
			}
			if stage.Pause != nil && stage.Pause.Duration != "" {
				canary.Steps = append(canary.Steps, ArgoCanaryStep{
					Pause: &ArgoPause{Duration: stage.Pause.Duration},
				})
			}
			if stage.Analysis != nil && len(stage.Analysis.Templates) > 0 {
				templates := make([]ArgoAnalysisTemplate, 0, len(stage.Analysis.Templates))
				for _, t := range stage.Analysis.Templates {
					templates = append(templates, ArgoAnalysisTemplate{TemplateName: t})
				}
				canary.Steps = append(canary.Steps, ArgoCanaryStep{
					Analysis: &ArgoAnalysis{Templates: templates},
				})
			}
		}
		argo.Spec.Strategy.Canary = canary

	case PipelineStrategyBlueGreen:
		argo.Spec.Strategy.BlueGreen = &ArgoBlueGreenSpec{
			ActiveService:  pipeline.Spec.Service + "-active",
			PreviewService: pipeline.Spec.Service + "-preview",
			AutoPromotion:  pipeline.Spec.Promotion.AutoPromote,
		}
	}

	return argo
}
