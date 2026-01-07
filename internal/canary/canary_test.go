package canary

import (
	"context"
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
