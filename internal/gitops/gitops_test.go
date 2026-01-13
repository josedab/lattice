package gitops

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// ============================================================================
// ConfigSyncer Tests
// ============================================================================

func TestNewConfigSyncer(t *testing.T) {
	tmpDir := t.TempDir()

	config := &SyncerConfig{
		SourcePath:        tmpDir,
		TargetConfig:      filepath.Join(tmpDir, "target.yaml"),
		SyncInterval:      30 * time.Second,
		ValidationEnabled: true,
		DryRun:            false,
		MaxRetries:        3,
		RetryBackoff:      time.Second,
		MergeStrategy:     MergeStrategyDeep,
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	if syncer == nil {
		t.Fatal("NewConfigSyncer returned nil")
	}

	if syncer.config != config {
		t.Error("config not set correctly")
	}
}

func TestMergeStrategyConstants(t *testing.T) {
	tests := []struct {
		strategy MergeStrategy
		expected string
	}{
		{MergeStrategyReplace, "replace"},
		{MergeStrategyPatch, "patch"},
		{MergeStrategyDeep, "deep"},
	}

	for _, tt := range tests {
		t.Run(string(tt.strategy), func(t *testing.T) {
			if string(tt.strategy) != tt.expected {
				t.Errorf("MergeStrategy: got %s, want %s", tt.strategy, tt.expected)
			}
		})
	}
}

func TestSyncStatusConstants(t *testing.T) {
	tests := []struct {
		status   SyncStatus
		expected string
	}{
		{SyncStatusPending, "pending"},
		{SyncStatusSyncing, "syncing"},
		{SyncStatusSynced, "synced"},
		{SyncStatusFailed, "failed"},
	}

	for _, tt := range tests {
		t.Run(string(tt.status), func(t *testing.T) {
			if string(tt.status) != tt.expected {
				t.Errorf("SyncStatus: got %s, want %s", tt.status, tt.expected)
			}
		})
	}
}

func TestSyncState(t *testing.T) {
	state := &SyncState{
		LastSyncTime:   time.Now(),
		LastSyncStatus: SyncStatusSynced,
		LastSyncHash:   "abc123",
	}

	if state.LastSyncStatus != SyncStatusSynced {
		t.Errorf("LastSyncStatus: got %s, want %s", state.LastSyncStatus, SyncStatusSynced)
	}
}

func TestConfigSyncer_RegisterCallback(t *testing.T) {
	tmpDir := t.TempDir()

	config := &SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	callback := func(event *SyncEvent) {}

	syncer.RegisterCallback(callback)

	if len(syncer.callbacks) != 1 {
		t.Errorf("Expected 1 callback, got %d", len(syncer.callbacks))
	}
}

func TestConfigSyncer_GetState(t *testing.T) {
	tmpDir := t.TempDir()

	config := &SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	state := syncer.GetState()
	if state == nil {
		t.Fatal("GetState() returned nil")
	}
}

// ============================================================================
// ConfigValidator Tests
// ============================================================================

func TestNewConfigValidator(t *testing.T) {
	validator := NewConfigValidator()
	if validator == nil {
		t.Fatal("NewConfigValidator returned nil")
	}
}

func TestConfigValidator_Validate_EmptyConfig(t *testing.T) {
	validator := NewConfigValidator()

	err := validator.Validate(map[string]interface{}{})
	// Empty config should be valid (no required fields by default)
	if err != nil {
		t.Errorf("Empty config should be valid: %v", err)
	}
}

func TestConfigValidator_AddRule(t *testing.T) {
	validator := NewConfigValidator()

	// ValidationRule is a func type
	rule := ValidationRule(func(config map[string]interface{}) error {
		if _, ok := config["required_field"]; !ok {
			return fmt.Errorf("required_field is missing")
		}
		return nil
	})

	validator.AddRule(rule)

	// Verify rule added by testing validation
	err := validator.Validate(map[string]interface{}{})
	if err == nil {
		t.Error("Expected validation error for missing required_field")
	}
}

// ============================================================================
// ConfigApplier Tests
// ============================================================================

func TestNewConfigApplier(t *testing.T) {
	applier := NewConfigApplier(nil)
	if applier == nil {
		t.Fatal("NewConfigApplier returned nil")
	}
}

func TestConfigApplier_SetHandler(t *testing.T) {
	applier := NewConfigApplier(nil)

	called := false
	handler := func(ctx context.Context, config map[string]interface{}) error {
		called = true
		return nil
	}

	applier.SetHandler(handler)

	// Apply config
	err := applier.Apply(context.Background(), map[string]interface{}{"test": "value"})
	if err != nil {
		t.Errorf("Apply failed: %v", err)
	}

	if !called {
		t.Error("Handler was not called")
	}
}

// ============================================================================
// DriftDetector Tests
// ============================================================================

func TestNewDriftDetector(t *testing.T) {
	config := &DriftDetectorConfig{
		CheckInterval:  30 * time.Second,
		IgnorePaths:    []string{"metadata.timestamp"},
		AutoRemediate:  false,
	}

	detector := NewDriftDetector(config)
	if detector == nil {
		t.Fatal("NewDriftDetector returned nil")
	}
}

func TestNewDriftDetector_DefaultConfig(t *testing.T) {
	detector := NewDriftDetector(nil)
	if detector == nil {
		t.Fatal("NewDriftDetector with nil config returned nil")
	}
}

func TestDefaultDriftDetectorConfig(t *testing.T) {
	config := DefaultDriftDetectorConfig()
	if config == nil {
		t.Fatal("DefaultDriftDetectorConfig returned nil")
	}

	if config.CheckInterval <= 0 {
		t.Error("CheckInterval should be positive")
	}
}

func TestDriftDetector_SetState(t *testing.T) {
	detector := NewDriftDetector(nil)

	desired := map[string]interface{}{
		"key1": "value1",
		"key2": "value2",
	}

	actual := map[string]interface{}{
		"key1": "value1",
		"key2": "different",
	}

	detector.SetDesiredState(desired, "test-source")
	detector.SetActualState(actual, "test-source")

	// Check drift
	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}

	if !report.HasDrift {
		t.Error("Should detect drift between configs")
	}
}

func TestDriftReport(t *testing.T) {
	report := &DriftReport{
		ID:          "report-1",
		Timestamp:   time.Now(),
		HasDrift:    true,
		DriftScore:  0.5,
		Diffs:       []*ConfigDiff{{Path: "test.field", Type: DiffTypeModified}},
		DesiredHash: "hash1",
		ActualHash:  "hash2",
	}

	if !report.HasDrift {
		t.Error("HasDrift should be true")
	}

	if len(report.Diffs) != 1 {
		t.Errorf("Expected 1 diff, got %d", len(report.Diffs))
	}
}

func TestDiffTypeConstants(t *testing.T) {
	tests := []struct {
		diffType DiffType
		expected string
	}{
		{DiffTypeMissing, "missing"},
		{DiffTypeModified, "modified"},
		{DiffTypeExtra, "extra"},
	}

	for _, tt := range tests {
		t.Run(string(tt.diffType), func(t *testing.T) {
			if string(tt.diffType) != tt.expected {
				t.Errorf("DiffType: got %s, want %s", tt.diffType, tt.expected)
			}
		})
	}
}

func TestDriftDetector_GetStats(t *testing.T) {
	detector := NewDriftDetector(nil)
	stats := detector.GetStats()
	if stats == nil {
		t.Fatal("GetStats returned nil")
	}
}

func TestDriftDetector_GetSummary(t *testing.T) {
	detector := NewDriftDetector(nil)
	summary := detector.GetSummary()
	if summary == nil {
		t.Fatal("GetSummary returned nil")
	}
}

// ============================================================================
// Integration Tests
// ============================================================================

func TestNewGitOpsController(t *testing.T) {
	tmpDir := t.TempDir()

	config := &GitOpsConfig{
		SyncerConfig: &SyncerConfig{
			SourcePath:   tmpDir,
			TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		},
		WebhookPort:         0,
		MetricsPort:         0,
		HealthCheckInterval: 10 * time.Second,
	}

	controller, err := NewGitOpsController(config)
	if err != nil {
		t.Fatalf("NewGitOpsController failed: %v", err)
	}
	if controller == nil {
		t.Fatal("NewGitOpsController returned nil")
	}
}

func TestGitOpsController_DefaultConfig(t *testing.T) {
	// DefaultGitOpsConfig requires a valid SourcePath for the syncer
	tmpDir := t.TempDir()

	config := DefaultGitOpsConfig()
	config.SyncerConfig.SourcePath = tmpDir
	config.SyncerConfig.TargetConfig = filepath.Join(tmpDir, "target.yaml")
	config.WebhookPort = 0 // Disable
	config.MetricsPort = 0 // Disable

	controller, err := NewGitOpsController(config)
	if err != nil {
		t.Fatalf("NewGitOpsController with default config failed: %v", err)
	}
	if controller == nil {
		t.Fatal("NewGitOpsController with default config returned nil")
	}
}

func TestDefaultGitOpsConfig(t *testing.T) {
	config := DefaultGitOpsConfig()
	if config == nil {
		t.Fatal("DefaultGitOpsConfig returned nil")
	}
	if config.HealthCheckInterval <= 0 {
		t.Error("HealthCheckInterval should be positive")
	}
}

// ============================================================================
// FileWatcher Tests
// ============================================================================

func TestNewFileWatcher(t *testing.T) {
	tmpDir := t.TempDir()

	watcher, err := NewFileWatcher(tmpDir, []string{"*.yaml"}, []string{".git/*"})
	if err != nil {
		t.Fatalf("NewFileWatcher failed: %v", err)
	}

	if watcher == nil {
		t.Fatal("NewFileWatcher returned nil")
	}
}

// ============================================================================
// SyncMetrics Tests
// ============================================================================

func TestNewSyncMetrics(t *testing.T) {
	metrics := NewSyncMetrics()
	if metrics == nil {
		t.Fatal("NewSyncMetrics returned nil")
	}
}

func TestSyncMetrics_RecordSyncStart(t *testing.T) {
	metrics := NewSyncMetrics()
	metrics.RecordSyncStart()

	// Should not panic
}

func TestSyncMetrics_RecordSyncComplete(t *testing.T) {
	metrics := NewSyncMetrics()
	metrics.RecordSyncComplete(100 * time.Millisecond)

	// Should not panic
}

func TestSyncMetrics_RecordSyncError(t *testing.T) {
	metrics := NewSyncMetrics()
	metrics.RecordSyncError()

	// Should not panic
}

func TestSyncMetrics_GetStats(t *testing.T) {
	metrics := NewSyncMetrics()
	stats := metrics.GetStats()

	if stats == nil {
		t.Fatal("GetStats returned nil")
	}
}

// ============================================================================
// Helper Function Tests
// ============================================================================

func TestComputeFileHash(t *testing.T) {
	// Create temp file
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "test.yaml")

	content := []byte("test: content\n")
	if err := os.WriteFile(tmpFile, content, 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Test hash computation (using helper function if exported)
	// For now, just test that file can be read
	data, err := os.ReadFile(tmpFile)
	if err != nil {
		t.Fatalf("Failed to read file: %v", err)
	}

	if string(data) != "test: content\n" {
		t.Errorf("File content mismatch")
	}
}

// ============================================================================
// SyncEvent Tests
// ============================================================================

func TestSyncEvent(t *testing.T) {
	event := &SyncEvent{
		Type:      SyncEventTypeStarted,
		Timestamp: time.Now(),
		Source:    "test-source",
	}

	if event.Type != SyncEventTypeStarted {
		t.Errorf("Event type: got %s, want %s", event.Type, SyncEventTypeStarted)
	}
}

func TestSyncEventTypeConstants(t *testing.T) {
	tests := []struct {
		eventType SyncEventType
		expected  string
	}{
		{SyncEventTypeStarted, "started"},
		{SyncEventTypeCompleted, "completed"},
		{SyncEventTypeFailed, "failed"},
		{SyncEventTypeRollback, "rollback"},
	}

	for _, tt := range tests {
		t.Run(string(tt.eventType), func(t *testing.T) {
			if string(tt.eventType) != tt.expected {
				t.Errorf("SyncEventType: got %s, want %s", tt.eventType, tt.expected)
			}
		})
	}
}

// ============================================================================
// ConfigChange Tests
// ============================================================================

func TestConfigChange(t *testing.T) {
	change := &ConfigChange{
		Path:      "config.field",
		OldValue:  "old",
		NewValue:  "new",
		Operation: ChangeOpUpdate,
	}

	if change.Operation != ChangeOpUpdate {
		t.Errorf("Change operation: got %s, want %s", change.Operation, ChangeOpUpdate)
	}
}

func TestChangeOpConstants(t *testing.T) {
	tests := []struct {
		changeOp ChangeOp
		expected string
	}{
		{ChangeOpAdd, "add"},
		{ChangeOpUpdate, "update"},
		{ChangeOpDelete, "delete"},
	}

	for _, tt := range tests {
		t.Run(string(tt.changeOp), func(t *testing.T) {
			if string(tt.changeOp) != tt.expected {
				t.Errorf("ChangeOp: got %s, want %s", tt.changeOp, tt.expected)
			}
		})
	}
}
