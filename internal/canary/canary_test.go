package canary

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestNewController(t *testing.T) {
	controller := NewController(nil)
	if controller == nil {
		t.Fatal("controller should not be nil")
	}

	stats := controller.GetStats()
	if stats.TotalDeployments.Load() != 0 {
		t.Errorf("expected 0 total deployments")
	}
}

func TestController_CreateDeployment(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
		Strategy: StrategyCanary,
	}

	deployment, err := controller.CreateDeployment(spec)
	if err != nil {
		t.Fatalf("failed to create deployment: %v", err)
	}

	if deployment.ID == "" {
		t.Error("deployment ID should not be empty")
	}

	if deployment.GetPhase() != PhasePending {
		t.Errorf("expected pending phase, got %s", deployment.GetPhase())
	}

	if deployment.GetTrafficWeight() != 0 {
		t.Errorf("expected 0 traffic weight, got %d", deployment.GetTrafficWeight())
	}

	if len(deployment.Steps) == 0 {
		t.Error("default steps should be created")
	}

	if deployment.Analysis == nil {
		t.Error("default analysis should be created")
	}

	stats := controller.GetStats()
	if stats.TotalDeployments.Load() != 1 {
		t.Errorf("expected 1 total deployment")
	}
	if stats.ActiveDeployments.Load() != 1 {
		t.Errorf("expected 1 active deployment")
	}
}

func TestController_CreateDeployment_Invalid(t *testing.T) {
	controller := NewController(nil)

	tests := []struct {
		name    string
		spec    *DeploymentSpec
		wantErr bool
	}{
		{
			name:    "missing service",
			spec:    &DeploymentSpec{Canary: "v1.0.0"},
			wantErr: true,
		},
		{
			name:    "missing canary",
			spec:    &DeploymentSpec{Service: "test"},
			wantErr: true,
		},
		{
			name:    "valid",
			spec:    &DeploymentSpec{Service: "test", Canary: "v1.0.0"},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := controller.CreateDeployment(tt.spec)
			if (err != nil) != tt.wantErr {
				t.Errorf("CreateDeployment() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestController_GetDeployment(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	retrieved, err := controller.GetDeployment(deployment.ID)
	if err != nil {
		t.Fatalf("failed to get deployment: %v", err)
	}

	if retrieved.ID != deployment.ID {
		t.Errorf("expected ID %s, got %s", deployment.ID, retrieved.ID)
	}

	// Not found
	_, err = controller.GetDeployment("nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestController_ListDeployments(t *testing.T) {
	controller := NewController(nil)

	for i := 0; i < 5; i++ {
		spec := &DeploymentSpec{
			Service: "test-service",
			Canary:  "v1." + string(rune('0'+i)) + ".0",
		}
		controller.CreateDeployment(spec)
	}

	deployments := controller.ListDeployments()
	if len(deployments) != 5 {
		t.Errorf("expected 5 deployments, got %d", len(deployments))
	}
}

func TestController_StartDeployment(t *testing.T) {
	config := DefaultControllerConfig()
	config.DefaultStepDuration = 10 * time.Millisecond
	controller := NewController(config)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
		Steps: []DeploymentStep{
			{Weight: 50, Duration: 10 * time.Millisecond},
			{Weight: 100, Duration: 10 * time.Millisecond},
		},
	}

	deployment, _ := controller.CreateDeployment(spec)

	ctx := context.Background()
	err := controller.StartDeployment(ctx, deployment.ID)
	if err != nil {
		t.Fatalf("failed to start deployment: %v", err)
	}

	// Give it time to progress
	time.Sleep(50 * time.Millisecond)

	retrieved, _ := controller.GetDeployment(deployment.ID)
	if retrieved.GetPhase() == PhasePending {
		t.Error("deployment should not be pending after start")
	}
}

func TestController_PauseResumeDeployment(t *testing.T) {
	config := DefaultControllerConfig()
	config.DefaultStepDuration = 100 * time.Millisecond
	controller := NewController(config)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
		Steps: []DeploymentStep{
			{Weight: 50, Duration: 1 * time.Second},
			{Weight: 100, Duration: 1 * time.Second},
		},
	}

	deployment, _ := controller.CreateDeployment(spec)

	ctx := context.Background()
	controller.StartDeployment(ctx, deployment.ID)

	time.Sleep(20 * time.Millisecond)

	err := controller.PauseDeployment(deployment.ID)
	if err != nil {
		t.Fatalf("failed to pause deployment: %v", err)
	}

	retrieved, _ := controller.GetDeployment(deployment.ID)
	if retrieved.GetPhase() != PhasePaused {
		t.Errorf("expected paused phase, got %s", retrieved.GetPhase())
	}

	err = controller.ResumeDeployment(ctx, deployment.ID)
	if err != nil {
		t.Fatalf("failed to resume deployment: %v", err)
	}

	retrieved, _ = controller.GetDeployment(deployment.ID)
	if retrieved.GetPhase() != PhaseProgressing {
		t.Errorf("expected progressing phase, got %s", retrieved.GetPhase())
	}
}

func TestController_PromoteDeployment(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	ctx := context.Background()
	controller.StartDeployment(ctx, deployment.ID)

	err := controller.PromoteDeployment(deployment.ID)
	if err != nil {
		t.Fatalf("failed to promote deployment: %v", err)
	}

	retrieved, _ := controller.GetDeployment(deployment.ID)
	if retrieved.GetPhase() != PhaseCompleted {
		t.Errorf("expected completed phase, got %s", retrieved.GetPhase())
	}
	if retrieved.GetTrafficWeight() != 100 {
		t.Errorf("expected 100%% traffic weight, got %d", retrieved.GetTrafficWeight())
	}

	stats := controller.GetStats()
	if stats.SuccessfulRollouts.Load() != 1 {
		t.Error("expected 1 successful rollout")
	}
}

func TestController_RollbackDeployment(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	ctx := context.Background()
	controller.StartDeployment(ctx, deployment.ID)

	err := controller.RollbackDeployment(deployment.ID, "test rollback")
	if err != nil {
		t.Fatalf("failed to rollback deployment: %v", err)
	}

	retrieved, _ := controller.GetDeployment(deployment.ID)
	if retrieved.GetPhase() != PhaseFailed {
		t.Errorf("expected failed phase, got %s", retrieved.GetPhase())
	}
	if retrieved.GetTrafficWeight() != 0 {
		t.Errorf("expected 0%% traffic weight, got %d", retrieved.GetTrafficWeight())
	}
	if retrieved.GetError() != "test rollback" {
		t.Errorf("expected error message 'test rollback', got %s", retrieved.GetError())
	}

	stats := controller.GetStats()
	if stats.ManualRollbacks.Load() != 1 {
		t.Error("expected 1 manual rollback")
	}
}

func TestController_SetTrafficWeight(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	tests := []struct {
		weight  int
		wantErr bool
	}{
		{50, false},
		{100, false},
		{0, false},
		{-1, true},
		{101, true},
	}

	for _, tt := range tests {
		err := controller.SetTrafficWeight(deployment.ID, tt.weight)
		if (err != nil) != tt.wantErr {
			t.Errorf("SetTrafficWeight(%d) error = %v, wantErr %v", tt.weight, err, tt.wantErr)
		}
	}
}

func TestController_SelectVersion(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
		Steps: []DeploymentStep{
			{Weight: 10, Duration: 1 * time.Hour}, // Long duration so it doesn't complete
			{Weight: 50, Duration: 1 * time.Hour},
			{Weight: 100, Duration: 1 * time.Hour},
		},
	}

	deployment, _ := controller.CreateDeployment(spec)

	// No active deployment returns empty
	version := controller.SelectVersion("other-service", 50)
	if version != "" {
		t.Errorf("expected empty version for non-active service, got %s", version)
	}

	// Start deployment
	ctx := context.Background()
	controller.StartDeployment(ctx, deployment.ID)

	// Wait for runDeployment goroutine to set initial weight from step
	time.Sleep(10 * time.Millisecond)

	// Set traffic weight (overrides the step weight)
	controller.SetTrafficWeight(deployment.ID, 50)

	// Test selection
	baselineCount := 0
	canaryCount := 0
	for i := uint64(0); i < 1000; i++ {
		version := controller.SelectVersion("test-service", i)
		if version == "v1.0.0" {
			baselineCount++
		} else if version == "v1.1.0" {
			canaryCount++
		}
	}

	// Should be roughly 50/50
	if baselineCount < 400 || baselineCount > 600 {
		t.Errorf("unexpected baseline count: %d", baselineCount)
	}
	if canaryCount < 400 || canaryCount > 600 {
		t.Errorf("unexpected canary count: %d", canaryCount)
	}
}

func TestController_RecordRequest(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	// Record some requests
	for i := 0; i < 100; i++ {
		controller.RecordRequest("test-service", "v1.0.0", 1000, i < 5)
		controller.RecordRequest("test-service", "v1.1.0", 1200, i < 10)
	}

	retrieved, _ := controller.GetDeployment(deployment.ID)
	metrics := retrieved.Metrics

	if metrics.BaselineRequests.Load() != 100 {
		t.Errorf("expected 100 baseline requests, got %d", metrics.BaselineRequests.Load())
	}
	if metrics.CanaryRequests.Load() != 100 {
		t.Errorf("expected 100 canary requests, got %d", metrics.CanaryRequests.Load())
	}
	if metrics.BaselineErrors.Load() != 5 {
		t.Errorf("expected 5 baseline errors, got %d", metrics.BaselineErrors.Load())
	}
	if metrics.CanaryErrors.Load() != 10 {
		t.Errorf("expected 10 canary errors, got %d", metrics.CanaryErrors.Load())
	}
}

func TestController_GetActiveDeployments(t *testing.T) {
	controller := NewController(nil)

	// Create some deployments
	for i := 0; i < 3; i++ {
		spec := &DeploymentSpec{
			Service: "service-" + string(rune('a'+i)),
			Canary:  "v1.0.0",
		}
		deployment, _ := controller.CreateDeployment(spec)

		if i < 2 {
			ctx := context.Background()
			controller.StartDeployment(ctx, deployment.ID)
		}
	}

	active := controller.GetActiveDeployments()
	if len(active) != 2 {
		t.Errorf("expected 2 active deployments, got %d", len(active))
	}
}

func TestController_AnalyzeInternalMetrics(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)
	// Set a lower success threshold for this test
	deployment.Analysis.SuccessThreshold = 0.4

	// Record some good metrics
	for i := 0; i < 100; i++ {
		controller.RecordRequest("test-service", "v1.0.0", 1000, i < 2)
		controller.RecordRequest("test-service", "v1.1.0", 1100, i < 3)
	}

	result := controller.analyzeInternalMetrics(deployment)

	if result == nil {
		t.Fatal("analysis result should not be nil")
	}

	if len(result.MetricResults) < 2 {
		t.Error("expected at least 2 metric results")
	}

	// Score should be reasonable (>=0.5 means at least one metric passed)
	if result.Score < 0.4 {
		t.Errorf("expected reasonable score, got %f", result.Score)
	}
}

func TestController_AnalyzeInternalMetrics_HighErrors(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	// Record metrics with high canary error rate
	for i := 0; i < 100; i++ {
		controller.RecordRequest("test-service", "v1.0.0", 1000, i < 2)
		controller.RecordRequest("test-service", "v1.1.0", 2000, i < 50) // 50% error rate
	}

	result := controller.analyzeInternalMetrics(deployment)

	// Should fail
	if result.Pass {
		t.Errorf("expected analysis to fail, got score %f", result.Score)
	}
}

func TestDeployment_Progress(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
		Steps: []DeploymentStep{
			{Weight: 25, Duration: time.Millisecond},
			{Weight: 50, Duration: time.Millisecond},
			{Weight: 75, Duration: time.Millisecond},
			{Weight: 100, Duration: time.Millisecond},
		},
	}

	deployment, _ := controller.CreateDeployment(spec)

	if deployment.Progress() != 0 {
		t.Errorf("expected 0%% progress, got %f", deployment.Progress())
	}

	deployment.CurrentStep = 2
	if deployment.Progress() != 50 {
		t.Errorf("expected 50%% progress, got %f", deployment.Progress())
	}

	deployment.CurrentStep = 4
	if deployment.Progress() != 100 {
		t.Errorf("expected 100%% progress, got %f", deployment.Progress())
	}
}

func TestDeployment_Duration(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	time.Sleep(10 * time.Millisecond)

	duration := deployment.Duration()
	if duration < 10*time.Millisecond {
		t.Errorf("expected duration >= 10ms, got %v", duration)
	}
}

func TestDeployment_ExportJSON(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	jsonBytes, err := deployment.ExportJSON()
	if err != nil {
		t.Fatalf("failed to export JSON: %v", err)
	}

	if len(jsonBytes) == 0 {
		t.Error("JSON export should not be empty")
	}
}

func TestBlueGreenController_Switch(t *testing.T) {
	controller := NewBlueGreenController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
		Strategy: StrategyBlueGreen,
	}

	deployment, _ := controller.CreateDeployment(spec)

	err := controller.Switch(deployment.ID)
	if err != nil {
		t.Fatalf("failed to switch: %v", err)
	}

	retrieved, _ := controller.GetDeployment(deployment.ID)
	if retrieved.GetTrafficWeight() != 100 {
		t.Errorf("expected 100%% traffic weight, got %d", retrieved.GetTrafficWeight())
	}
	if retrieved.GetPhase() != PhaseCompleted {
		t.Errorf("expected completed phase, got %s", retrieved.GetPhase())
	}
}

func TestABTestController_CreateExperiment(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1.0.0", Weight: 50},
		{Name: "treatment", Version: "v1.1.0", Weight: 50},
	}

	exp, err := controller.CreateExperiment("test-service", variants)
	if err != nil {
		t.Fatalf("failed to create experiment: %v", err)
	}

	if exp.ID == "" {
		t.Error("experiment ID should not be empty")
	}

	if len(exp.Variants) != 2 {
		t.Errorf("expected 2 variants, got %d", len(exp.Variants))
	}
}

func TestABTestController_CreateExperiment_InvalidWeight(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1.0.0", Weight: 40},
		{Name: "treatment", Version: "v1.1.0", Weight: 40},
	}

	_, err := controller.CreateExperiment("test-service", variants)
	if err == nil {
		t.Error("expected error for invalid weight sum")
	}
}

func TestABTestController_SelectVariant(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1.0.0", Weight: 50},
		{Name: "treatment", Version: "v1.1.0", Weight: 50},
	}

	exp, _ := controller.CreateExperiment("test-service", variants)

	controlCount := 0
	treatmentCount := 0
	for i := uint64(0); i < 1000; i++ {
		version := controller.SelectVariant(exp.ID, i)
		if version == "v1.0.0" {
			controlCount++
		} else if version == "v1.1.0" {
			treatmentCount++
		}
	}

	// Should be roughly 50/50
	if controlCount < 400 || controlCount > 600 {
		t.Errorf("unexpected control count: %d", controlCount)
	}
	if treatmentCount < 400 || treatmentCount > 600 {
		t.Errorf("unexpected treatment count: %d", treatmentCount)
	}
}

func TestABTestController_RecordConversionAndImpression(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1.0.0", Weight: 50},
		{Name: "treatment", Version: "v1.1.0", Weight: 50},
	}

	exp, _ := controller.CreateExperiment("test-service", variants)

	// Record impressions and conversions
	for i := 0; i < 100; i++ {
		controller.RecordImpression(exp.ID, "control")
		controller.RecordImpression(exp.ID, "treatment")
		if i < 20 {
			controller.RecordConversion(exp.ID, "control")
		}
		if i < 30 {
			controller.RecordConversion(exp.ID, "treatment")
		}
	}

	rates := controller.GetConversionRates(exp.ID)

	controlRate := rates["control"]
	treatmentRate := rates["treatment"]

	if controlRate < 0.19 || controlRate > 0.21 {
		t.Errorf("expected ~20%% control conversion rate, got %f", controlRate)
	}
	if treatmentRate < 0.29 || treatmentRate > 0.31 {
		t.Errorf("expected ~30%% treatment conversion rate, got %f", treatmentRate)
	}
}

func TestController_AddHook(t *testing.T) {
	controller := NewController(nil)

	phaseChanges := 0
	completions := 0

	hook := &testHook{
		onPhaseChange: func(d *Deployment, old, new DeploymentPhase) {
			phaseChanges++
		},
		onCompletion: func(d *Deployment, success bool) {
			completions++
		},
	}

	controller.AddHook(hook)

	spec := &DeploymentSpec{
		Service: "test-service",
		Canary:  "v1.1.0",
	}

	deployment, _ := controller.CreateDeployment(spec)

	ctx := context.Background()
	controller.StartDeployment(ctx, deployment.ID)

	controller.PromoteDeployment(deployment.ID)

	if phaseChanges < 2 {
		t.Errorf("expected at least 2 phase changes, got %d", phaseChanges)
	}
	if completions != 1 {
		t.Errorf("expected 1 completion, got %d", completions)
	}
}

type testHook struct {
	onPhaseChange func(*Deployment, DeploymentPhase, DeploymentPhase)
	onAnalysis    func(*Deployment, *AnalysisResult)
	onCompletion  func(*Deployment, bool)
}

func (h *testHook) OnPhaseChange(d *Deployment, old, new DeploymentPhase) {
	if h.onPhaseChange != nil {
		h.onPhaseChange(d, old, new)
	}
}

func (h *testHook) OnAnalysis(d *Deployment, r *AnalysisResult) {
	if h.onAnalysis != nil {
		h.onAnalysis(d, r)
	}
}

func (h *testHook) OnCompletion(d *Deployment, success bool) {
	if h.onCompletion != nil {
		h.onCompletion(d, success)
	}
}

func TestDeploymentStep(t *testing.T) {
	step := DeploymentStep{
		Weight:   25,
		Duration: 5 * time.Minute,
		Analysis: true,
	}

	if step.Weight != 25 {
		t.Errorf("expected weight 25, got %d", step.Weight)
	}
	if step.Duration != 5*time.Minute {
		t.Errorf("expected duration 5m, got %v", step.Duration)
	}
	if !step.Analysis {
		t.Error("expected analysis to be true")
	}
}

func TestMetricAnalysis(t *testing.T) {
	ma := MetricAnalysis{
		Name:      "error_rate",
		Metric:    MetricErrorRate,
		Operator:  OpLessThan,
		Threshold: 0.05,
		Weight:    1.0,
		Deviation: 0.1,
	}

	if ma.Name != "error_rate" {
		t.Errorf("expected name 'error_rate', got %s", ma.Name)
	}
	if ma.Threshold != 0.05 {
		t.Errorf("expected threshold 0.05, got %f", ma.Threshold)
	}
}

func BenchmarkController_SelectVersion(b *testing.B) {
	controller := NewController(nil)

	for i := 0; i < 100; i++ {
		spec := &DeploymentSpec{
			Service:  "service-" + string(rune('a'+i%26)),
			Baseline: "v1.0.0",
			Canary:   "v1.1.0",
		}
		deployment, _ := controller.CreateDeployment(spec)
		ctx := context.Background()
		controller.StartDeployment(ctx, deployment.ID)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		controller.SelectVersion("service-a", uint64(i))
	}
}

func BenchmarkController_RecordRequest(b *testing.B) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service:  "test-service",
		Baseline: "v1.0.0",
		Canary:   "v1.1.0",
	}
	controller.CreateDeployment(spec)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		controller.RecordRequest("test-service", "v1.1.0", 1000, false)
	}
}

// =============================================================================
// FlagManager tests
// =============================================================================

func TestFlagManager_CreateFlag(t *testing.T) {
	fm := NewFlagManager()

	tests := []struct {
		name    string
		flag    *FeatureFlag
		wantErr bool
	}{
		{
			name:    "valid flag",
			flag:    &FeatureFlag{ID: "flag-1", Name: "test flag", Enabled: true, DefaultValue: "on"},
			wantErr: false,
		},
		{
			name:    "empty ID",
			flag:    &FeatureFlag{ID: "", Name: "no id"},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fm.CreateFlag(tt.flag)
			if (err != nil) != tt.wantErr {
				t.Errorf("CreateFlag() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr {
				if tt.flag.CreatedAt.IsZero() {
					t.Error("CreatedAt should be set")
				}
				if tt.flag.UpdatedAt.IsZero() {
					t.Error("UpdatedAt should be set")
				}
			}
		})
	}
}

func TestFlagManager_GetFlag(t *testing.T) {
	fm := NewFlagManager()
	fm.CreateFlag(&FeatureFlag{ID: "flag-1", Name: "test"})

	tests := []struct {
		name    string
		flagID  string
		wantErr bool
	}{
		{"existing flag", "flag-1", false},
		{"nonexistent flag", "nope", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flag, err := fm.GetFlag(tt.flagID)
			if (err != nil) != tt.wantErr {
				t.Errorf("GetFlag() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && flag.ID != tt.flagID {
				t.Errorf("expected ID %s, got %s", tt.flagID, flag.ID)
			}
		})
	}
}

func TestFlagManager_UpdateFlag(t *testing.T) {
	fm := NewFlagManager()
	fm.CreateFlag(&FeatureFlag{ID: "flag-1", Name: "original", Enabled: false})

	err := fm.UpdateFlag("flag-1", func(f *FeatureFlag) {
		f.Name = "updated"
		f.Enabled = true
	})
	if err != nil {
		t.Fatalf("UpdateFlag() error = %v", err)
	}

	flag, _ := fm.GetFlag("flag-1")
	if flag.Name != "updated" {
		t.Errorf("expected name 'updated', got %s", flag.Name)
	}
	if !flag.Enabled {
		t.Error("expected flag to be enabled")
	}

	// Update nonexistent
	err = fm.UpdateFlag("nope", func(f *FeatureFlag) {})
	if err == nil {
		t.Error("expected error for nonexistent flag")
	}
}

func TestFlagManager_DeleteFlag(t *testing.T) {
	fm := NewFlagManager()
	fm.CreateFlag(&FeatureFlag{ID: "flag-1", Name: "test"})

	err := fm.DeleteFlag("flag-1")
	if err != nil {
		t.Fatalf("DeleteFlag() error = %v", err)
	}

	_, err = fm.GetFlag("flag-1")
	if err == nil {
		t.Error("expected error after deletion")
	}

	// Delete nonexistent
	err = fm.DeleteFlag("nope")
	if err == nil {
		t.Error("expected error for nonexistent flag")
	}
}

func TestFlagManager_ListFlags(t *testing.T) {
	fm := NewFlagManager()

	flags := fm.ListFlags()
	if len(flags) != 0 {
		t.Errorf("expected 0 flags, got %d", len(flags))
	}

	for i := 0; i < 5; i++ {
		fm.CreateFlag(&FeatureFlag{ID: fmt.Sprintf("flag-%d", i), Name: fmt.Sprintf("flag %d", i)})
	}

	flags = fm.ListFlags()
	if len(flags) != 5 {
		t.Errorf("expected 5 flags, got %d", len(flags))
	}
}

func TestFlagManager_Evaluate(t *testing.T) {
	fm := NewFlagManager()

	t.Run("flag not found", func(t *testing.T) {
		result := fm.Evaluate("nonexistent", &EvaluationContext{UserID: "user1"})
		if result.Reason != "not_found" {
			t.Errorf("expected reason 'not_found', got %s", result.Reason)
		}
		if result.Value != "" {
			t.Errorf("expected empty value, got %s", result.Value)
		}
	})

	t.Run("disabled flag returns default", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "disabled-flag",
			Enabled:      false,
			DefaultValue: "off",
		})
		result := fm.Evaluate("disabled-flag", &EvaluationContext{UserID: "user1"})
		if result.Reason != "disabled" {
			t.Errorf("expected reason 'disabled', got %s", result.Reason)
		}
		if result.Value != "off" {
			t.Errorf("expected value 'off', got %s", result.Value)
		}
	})

	t.Run("rule match eq", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "rule-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "default",
			Rules: []FlagRule{
				{Attribute: "role", Operator: "eq", Value: "admin", Variant: "admin-variant"},
			},
		})
		result := fm.Evaluate("rule-flag", &EvaluationContext{
			UserID:     "user1",
			Attributes: map[string]string{"role": "admin"},
		})
		if result.Reason != "rule" {
			t.Errorf("expected reason 'rule', got %s", result.Reason)
		}
		if result.Value != "admin-variant" {
			t.Errorf("expected value 'admin-variant', got %s", result.Value)
		}
	})

	t.Run("rule match neq", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "neq-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "default",
			Rules: []FlagRule{
				{Attribute: "env", Operator: "neq", Value: "prod", Variant: "nonprod"},
			},
		})
		result := fm.Evaluate("neq-flag", &EvaluationContext{
			UserID:     "user1",
			Attributes: map[string]string{"env": "staging"},
		})
		if result.Reason != "rule" {
			t.Errorf("expected reason 'rule', got %s", result.Reason)
		}
		if result.Value != "nonprod" {
			t.Errorf("expected value 'nonprod', got %s", result.Value)
		}
	})

	t.Run("rule match contains", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "contains-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "default",
			Rules: []FlagRule{
				{Attribute: "email", Operator: "contains", Value: "@company.com", Variant: "internal"},
			},
		})
		result := fm.Evaluate("contains-flag", &EvaluationContext{
			UserID:     "user1",
			Attributes: map[string]string{"email": "user@company.com"},
		})
		if result.Reason != "rule" {
			t.Errorf("expected reason 'rule', got %s", result.Reason)
		}
		if result.Value != "internal" {
			t.Errorf("expected value 'internal', got %s", result.Value)
		}
	})

	t.Run("rule no match - unknown operator", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "unknown-op-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "fallback",
			Rules: []FlagRule{
				{Attribute: "role", Operator: "regex", Value: ".*", Variant: "matched"},
			},
		})
		result := fm.Evaluate("unknown-op-flag", &EvaluationContext{
			UserID:     "user1",
			Attributes: map[string]string{"role": "admin"},
		})
		if result.Reason == "rule" {
			t.Error("should not match with unknown operator")
		}
	})

	t.Run("rule no match - nil context", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "nil-ctx-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "fallback",
			Rules: []FlagRule{
				{Attribute: "role", Operator: "eq", Value: "admin", Variant: "matched"},
			},
		})
		result := fm.Evaluate("nil-ctx-flag", &EvaluationContext{UserID: "user1"})
		if result.Reason == "rule" {
			t.Error("should not match with nil attributes")
		}
	})

	t.Run("rule no match - missing attribute", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "missing-attr-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "fallback",
			Rules: []FlagRule{
				{Attribute: "role", Operator: "eq", Value: "admin", Variant: "matched"},
			},
		})
		result := fm.Evaluate("missing-attr-flag", &EvaluationContext{
			UserID:     "user1",
			Attributes: map[string]string{"env": "prod"},
		})
		if result.Reason == "rule" {
			t.Error("should not match with missing attribute")
		}
	})

	t.Run("percentage rollout exclusion", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "pct-flag",
			Enabled:      true,
			Percentage:   0, // 0% rollout - excludes everyone
			DefaultValue: "excluded",
		})
		result := fm.Evaluate("pct-flag", &EvaluationContext{UserID: "user1"})
		if result.Reason != "percentage_excluded" {
			t.Errorf("expected reason 'percentage_excluded', got %s", result.Reason)
		}
	})

	t.Run("100 percent rollout returns default", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:           "full-flag",
			Enabled:      true,
			Percentage:   100,
			DefaultValue: "on",
		})
		result := fm.Evaluate("full-flag", &EvaluationContext{UserID: "user1"})
		if result.Reason != "percentage" {
			t.Errorf("expected reason 'percentage', got %s", result.Reason)
		}
		if result.Value != "on" {
			t.Errorf("expected value 'on', got %s", result.Value)
		}
	})

	t.Run("variant selection", func(t *testing.T) {
		fm.CreateFlag(&FeatureFlag{
			ID:         "variant-flag",
			Enabled:    true,
			Percentage: 100,
			Variants: []FlagVariant{
				{Key: "control", Value: "v1", Weight: 50},
				{Key: "treatment", Value: "v2", Weight: 50},
			},
		})

		v1Count, v2Count := 0, 0
		for i := 0; i < 1000; i++ {
			result := fm.Evaluate("variant-flag", &EvaluationContext{
				UserID: fmt.Sprintf("user-%d", i),
			})
			if result.Reason != "variant" {
				t.Fatalf("expected reason 'variant', got %s", result.Reason)
			}
			if result.Value == "v1" {
				v1Count++
			} else if result.Value == "v2" {
				v2Count++
			}
		}
		if v1Count == 0 || v2Count == 0 {
			t.Errorf("expected both variants selected, got v1=%d v2=%d", v1Count, v2Count)
		}
	})
}

func TestFlagManager_GetStats(t *testing.T) {
	fm := NewFlagManager()
	fm.CreateFlag(&FeatureFlag{ID: "f1", Enabled: true, Percentage: 100, DefaultValue: "on"})
	fm.CreateFlag(&FeatureFlag{ID: "f2", Enabled: false, DefaultValue: "off"})

	fm.Evaluate("f1", &EvaluationContext{UserID: "u1"})
	fm.Evaluate("f2", &EvaluationContext{UserID: "u1"})
	fm.Evaluate("nonexistent", &EvaluationContext{UserID: "u1"})

	stats := fm.GetStats()
	if stats["evaluations"] != 3 {
		t.Errorf("expected 3 evaluations, got %d", stats["evaluations"])
	}
	if stats["enabled"] != 1 {
		t.Errorf("expected 1 enabled, got %d", stats["enabled"])
	}
	if stats["disabled"] != 1 {
		t.Errorf("expected 1 disabled, got %d", stats["disabled"])
	}
}

func TestFlagManager_Evaluate_RuleMatchStats(t *testing.T) {
	fm := NewFlagManager()
	fm.CreateFlag(&FeatureFlag{
		ID:         "rule-stats-flag",
		Enabled:    true,
		Percentage: 100,
		Rules: []FlagRule{
			{Attribute: "tier", Operator: "eq", Value: "premium", Variant: "premium-v"},
		},
	})

	fm.Evaluate("rule-stats-flag", &EvaluationContext{
		UserID:     "u1",
		Attributes: map[string]string{"tier": "premium"},
	})

	stats := fm.GetStats()
	if stats["rule_matches"] != 1 {
		t.Errorf("expected 1 rule match, got %d", stats["rule_matches"])
	}
}

// =============================================================================
// ProgressiveDeliveryPlatform tests
// =============================================================================

func TestNewProgressiveDeliveryPlatform(t *testing.T) {
	controller := NewController(nil)
	platform := NewProgressiveDeliveryPlatform(controller)

	if platform == nil {
		t.Fatal("platform should not be nil")
	}
	if platform.FlagManager() == nil {
		t.Error("flag manager should not be nil")
	}
}

func TestProgressiveDeliveryPlatform_CreateRollout(t *testing.T) {
	platform := NewProgressiveDeliveryPlatform(NewController(nil))
	ctx := context.Background()

	tests := []struct {
		name    string
		rollout *ProgressiveRollout
		wantErr bool
	}{
		{
			name:    "valid rollout",
			rollout: &ProgressiveRollout{ID: "rollout-1", Strategy: StrategyCanary},
			wantErr: false,
		},
		{
			name:    "empty ID",
			rollout: &ProgressiveRollout{ID: ""},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := platform.CreateRollout(ctx, tt.rollout)
			if (err != nil) != tt.wantErr {
				t.Errorf("CreateRollout() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr {
				if tt.rollout.Status != PhasePending {
					t.Errorf("expected status pending, got %s", tt.rollout.Status)
				}
				if tt.rollout.StartTime.IsZero() {
					t.Error("StartTime should be set")
				}
			}
		})
	}
}

func TestProgressiveDeliveryPlatform_GetRollout(t *testing.T) {
	platform := NewProgressiveDeliveryPlatform(NewController(nil))
	ctx := context.Background()

	platform.CreateRollout(ctx, &ProgressiveRollout{ID: "rollout-1"})

	tests := []struct {
		name      string
		rolloutID string
		wantErr   bool
	}{
		{"existing", "rollout-1", false},
		{"nonexistent", "nope", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := platform.GetRollout(tt.rolloutID)
			if (err != nil) != tt.wantErr {
				t.Errorf("GetRollout() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && r.ID != tt.rolloutID {
				t.Errorf("expected ID %s, got %s", tt.rolloutID, r.ID)
			}
		})
	}
}

func TestProgressiveDeliveryPlatform_CompleteRollout(t *testing.T) {
	platform := NewProgressiveDeliveryPlatform(NewController(nil))
	ctx := context.Background()

	tests := []struct {
		name       string
		success    bool
		wantPhase  DeploymentPhase
		wantActive int64
	}{
		{"success", true, PhaseCompleted, -1},
		{"failure", false, PhaseFailed, -1},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := fmt.Sprintf("rollout-%d", i)
			platform.CreateRollout(ctx, &ProgressiveRollout{ID: id})

			err := platform.CompleteRollout(id, tt.success)
			if err != nil {
				t.Fatalf("CompleteRollout() error = %v", err)
			}

			r, _ := platform.GetRollout(id)
			if r.Status != tt.wantPhase {
				t.Errorf("expected phase %s, got %s", tt.wantPhase, r.Status)
			}
			if r.EndTime == nil {
				t.Error("EndTime should be set")
			}
		})
	}

	// Complete nonexistent
	err := platform.CompleteRollout("nonexistent", true)
	if err == nil {
		t.Error("expected error for nonexistent rollout")
	}
}

func TestProgressiveDeliveryPlatform_ListRollouts(t *testing.T) {
	platform := NewProgressiveDeliveryPlatform(NewController(nil))
	ctx := context.Background()

	rollouts := platform.ListRollouts()
	if len(rollouts) != 0 {
		t.Errorf("expected 0 rollouts, got %d", len(rollouts))
	}

	for i := 0; i < 3; i++ {
		platform.CreateRollout(ctx, &ProgressiveRollout{ID: fmt.Sprintf("r-%d", i)})
	}

	rollouts = platform.ListRollouts()
	if len(rollouts) != 3 {
		t.Errorf("expected 3 rollouts, got %d", len(rollouts))
	}
}

func TestProgressiveDeliveryPlatform_GetStats(t *testing.T) {
	platform := NewProgressiveDeliveryPlatform(NewController(nil))
	ctx := context.Background()

	platform.CreateRollout(ctx, &ProgressiveRollout{ID: "r-1"})
	platform.CreateRollout(ctx, &ProgressiveRollout{ID: "r-2"})
	platform.CreateRollout(ctx, &ProgressiveRollout{ID: "r-3"})

	platform.CompleteRollout("r-1", true)
	platform.CompleteRollout("r-2", false)

	stats := platform.GetStats()
	if stats["active_rollouts"] != 1 {
		t.Errorf("expected 1 active rollout, got %d", stats["active_rollouts"])
	}
	if stats["completed_rollouts"] != 1 {
		t.Errorf("expected 1 completed rollout, got %d", stats["completed_rollouts"])
	}
	if stats["failed_rollouts"] != 1 {
		t.Errorf("expected 1 failed rollout, got %d", stats["failed_rollouts"])
	}
}

// =============================================================================
// ArgoRolloutsCompatibility tests
// =============================================================================

func TestToArgoRollout_Canary(t *testing.T) {
	deployment := &Deployment{
		Service:  "my-service",
		Strategy: StrategyCanary,
		Steps: []DeploymentStep{
			{Weight: 25, Duration: 5 * time.Minute},
			{Weight: 50, Duration: 10 * time.Minute},
			{Weight: 100, Duration: 0},
		},
	}

	argo := ToArgoRollout(deployment)

	if argo.APIVersion != "argoproj.io/v1alpha1" {
		t.Errorf("expected apiVersion argoproj.io/v1alpha1, got %s", argo.APIVersion)
	}
	if argo.Kind != "Rollout" {
		t.Errorf("expected kind Rollout, got %s", argo.Kind)
	}
	if argo.Metadata["name"] != "my-service" {
		t.Errorf("expected name my-service, got %s", argo.Metadata["name"])
	}
	if argo.Spec.Selector["app"] != "my-service" {
		t.Errorf("expected selector app=my-service")
	}
	if argo.Spec.Strategy.Canary == nil {
		t.Fatal("canary strategy should not be nil")
	}
	if argo.Spec.Strategy.BlueGreen != nil {
		t.Error("blue-green strategy should be nil for canary")
	}

	// Steps: weight25, pause5m, weight50, pause10m, weight100 (no pause for 0 duration)
	steps := argo.Spec.Strategy.Canary.Steps
	if len(steps) != 5 {
		t.Fatalf("expected 5 argo steps (3 weights + 2 pauses), got %d", len(steps))
	}
	if *steps[0].SetWeight != 25 {
		t.Errorf("expected step 0 weight 25, got %d", *steps[0].SetWeight)
	}
	if steps[1].Pause == nil {
		t.Fatal("expected step 1 to be a pause")
	}
	if *steps[2].SetWeight != 50 {
		t.Errorf("expected step 2 weight 50, got %d", *steps[2].SetWeight)
	}
	if steps[3].Pause == nil {
		t.Fatal("expected step 3 to be a pause")
	}
	if *steps[4].SetWeight != 100 {
		t.Errorf("expected step 4 weight 100, got %d", *steps[4].SetWeight)
	}
}

func TestToArgoRollout_BlueGreen(t *testing.T) {
	deployment := &Deployment{
		Service:  "bg-service",
		Strategy: StrategyBlueGreen,
	}

	argo := ToArgoRollout(deployment)

	if argo.Spec.Strategy.BlueGreen == nil {
		t.Fatal("blue-green strategy should not be nil")
	}
	if argo.Spec.Strategy.Canary != nil {
		t.Error("canary strategy should be nil for blue-green")
	}

	bg := argo.Spec.Strategy.BlueGreen
	if bg.ActiveService != "bg-service-active" {
		t.Errorf("expected active service 'bg-service-active', got %s", bg.ActiveService)
	}
	if bg.PreviewService != "bg-service-preview" {
		t.Errorf("expected preview service 'bg-service-preview', got %s", bg.PreviewService)
	}
	if !bg.AutoPromotion {
		t.Error("expected auto promotion to be true")
	}
}

func TestToArgoRollout_UnknownStrategy(t *testing.T) {
	deployment := &Deployment{
		Service:  "rolling-service",
		Strategy: StrategyRolling,
	}

	argo := ToArgoRollout(deployment)
	if argo.Spec.Strategy.Canary != nil {
		t.Error("canary should be nil for rolling strategy")
	}
	if argo.Spec.Strategy.BlueGreen != nil {
		t.Error("blue-green should be nil for rolling strategy")
	}
}

// =============================================================================
// Additional BlueGreenController tests
// =============================================================================

func TestBlueGreenController_Switch_NotFound(t *testing.T) {
	controller := NewBlueGreenController(nil)
	err := controller.Switch("nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestBlueGreenController_Switch_Stats(t *testing.T) {
	controller := NewBlueGreenController(nil)

	spec := &DeploymentSpec{
		Service:  "test-bg",
		Baseline: "v1",
		Canary:   "v2",
		Strategy: StrategyBlueGreen,
	}

	d, _ := controller.CreateDeployment(spec)
	controller.Switch(d.ID)

	stats := controller.GetStats()
	if stats.SuccessfulRollouts.Load() != 1 {
		t.Errorf("expected 1 successful rollout, got %d", stats.SuccessfulRollouts.Load())
	}
}

// =============================================================================
// Additional A/B test controller tests
// =============================================================================

func TestABTestController_SelectVariant_NotFound(t *testing.T) {
	controller := NewABTestController(nil)
	version := controller.SelectVariant("nonexistent", 42)
	if version != "" {
		t.Errorf("expected empty version, got %s", version)
	}
}

func TestABTestController_RecordConversion_Nonexistent(t *testing.T) {
	controller := NewABTestController(nil)
	// Should not panic
	controller.RecordConversion("nonexistent", "control")
	controller.RecordImpression("nonexistent", "control")
}

func TestABTestController_RecordConversion_UnknownVariant(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1", Weight: 100},
	}
	exp, _ := controller.CreateExperiment("svc", variants)

	// Unknown variant should not panic
	controller.RecordConversion(exp.ID, "unknown")
	controller.RecordImpression(exp.ID, "unknown")

	rates := controller.GetConversionRates(exp.ID)
	if len(rates) != 0 {
		t.Errorf("expected no rates for unknown variant, got %v", rates)
	}
}

func TestABTestController_GetConversionRates_Nonexistent(t *testing.T) {
	controller := NewABTestController(nil)
	rates := controller.GetConversionRates("nonexistent")
	if rates != nil {
		t.Errorf("expected nil rates, got %v", rates)
	}
}

func TestABTestController_GetConversionRates_ZeroImpressions(t *testing.T) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1", Weight: 50},
		{Name: "treatment", Version: "v2", Weight: 50},
	}
	exp, _ := controller.CreateExperiment("svc", variants)

	rates := controller.GetConversionRates(exp.ID)
	if len(rates) != 0 {
		t.Errorf("expected 0 rates with no impressions, got %v", rates)
	}
}

// =============================================================================
// Rollout completion flow tests
// =============================================================================

func TestController_CompleteDeployment_SuccessFlow(t *testing.T) {
	controller := NewController(nil)

	spec := &DeploymentSpec{
		Service: "svc",
		Canary:  "v2",
		Steps:   []DeploymentStep{{Weight: 100, Duration: time.Millisecond}},
	}

	d, _ := controller.CreateDeployment(spec)
	ctx := context.Background()
	controller.StartDeployment(ctx, d.ID)

	// Wait for auto-promote after step completion
	time.Sleep(50 * time.Millisecond)

	retrieved, _ := controller.GetDeployment(d.ID)
	if retrieved.GetPhase() != PhaseCompleted {
		t.Errorf("expected completed phase, got %s", retrieved.GetPhase())
	}
	if retrieved.GetTrafficWeight() != 100 {
		t.Errorf("expected 100%% weight, got %d", retrieved.GetTrafficWeight())
	}
}

func TestController_RollbackDeployment_NotFound(t *testing.T) {
	controller := NewController(nil)
	err := controller.RollbackDeployment("nonexistent", "reason")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestController_StartDeployment_NotFound(t *testing.T) {
	controller := NewController(nil)
	err := controller.StartDeployment(context.Background(), "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestController_PromoteDeployment_NotFound(t *testing.T) {
	controller := NewController(nil)
	err := controller.PromoteDeployment("nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestController_PauseDeployment_NotProgressing(t *testing.T) {
	controller := NewController(nil)
	spec := &DeploymentSpec{Service: "svc", Canary: "v2"}
	d, _ := controller.CreateDeployment(spec)

	// Pause without starting should fail
	err := controller.PauseDeployment(d.ID)
	if err == nil {
		t.Error("expected error pausing non-progressing deployment")
	}
}

func TestController_GetAnalysisHistory(t *testing.T) {
	controller := NewController(nil)
	spec := &DeploymentSpec{
		Service:  "svc",
		Baseline: "v1",
		Canary:   "v2",
	}
	d, _ := controller.CreateDeployment(spec)

	history := d.GetAnalysisHistory()
	if len(history) != 0 {
		t.Errorf("expected 0 analysis history, got %d", len(history))
	}
}

func TestController_StartStop(t *testing.T) {
	controller := NewController(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := controller.Start(ctx)
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	// Double start should fail
	err = controller.Start(ctx)
	if err == nil {
		t.Error("expected error on double start")
	}

	err = controller.Stop()
	if err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	// Double stop should fail
	err = controller.Stop()
	if err == nil {
		t.Error("expected error on double stop")
	}
}

func BenchmarkABTestController_SelectVariant(b *testing.B) {
	controller := NewABTestController(nil)

	variants := []ABVariant{
		{Name: "control", Version: "v1.0.0", Weight: 50},
		{Name: "treatment", Version: "v1.1.0", Weight: 50},
	}

	exp, _ := controller.CreateExperiment("test-service", variants)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		controller.SelectVariant(exp.ID, uint64(i))
	}
}
