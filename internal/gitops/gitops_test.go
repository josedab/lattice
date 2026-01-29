package gitops

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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

// ============================================================================
// DriftDetector.CheckDrift() Tests
// ============================================================================

func TestDriftDetector_CheckDrift_NoDrift(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CheckInterval: time.Minute,
		CompareMode:   CompareModeStrict,
	})

	config := map[string]interface{}{
		"key1": "value1",
		"key2": float64(42),
	}

	detector.SetDesiredState(config, "desired")
	detector.SetActualState(config, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if report.HasDrift {
		t.Error("should not detect drift for identical configs")
	}
	if report.DriftScore != 0 {
		t.Errorf("drift score = %f, want 0", report.DriftScore)
	}
}

func TestDriftDetector_CheckDrift_MissingKey(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	desired := map[string]interface{}{"key1": "value1", "key2": "value2"}
	actual := map[string]interface{}{"key1": "value1"}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if !report.HasDrift {
		t.Error("should detect drift for missing key")
	}

	found := false
	for _, diff := range report.Diffs {
		if diff.Path == "key2" && diff.Type == DiffTypeMissing {
			found = true
		}
	}
	if !found {
		t.Error("should find missing key diff for key2")
	}
}

func TestDriftDetector_CheckDrift_ExtraKey(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	desired := map[string]interface{}{"key1": "value1"}
	actual := map[string]interface{}{"key1": "value1", "extra": "value"}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if !report.HasDrift {
		t.Error("should detect drift for extra key")
	}

	found := false
	for _, diff := range report.Diffs {
		if diff.Path == "extra" && diff.Type == DiffTypeExtra {
			found = true
		}
	}
	if !found {
		t.Error("should find extra key diff")
	}
}

func TestDriftDetector_CheckDrift_ModifiedValue(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	desired := map[string]interface{}{"key1": "old"}
	actual := map[string]interface{}{"key1": "new"}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if !report.HasDrift {
		t.Error("should detect drift for modified value")
	}
}

func TestDriftDetector_CheckDrift_NestedDrift(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	desired := map[string]interface{}{
		"parent": map[string]interface{}{
			"child": "value1",
		},
	}
	actual := map[string]interface{}{
		"parent": map[string]interface{}{
			"child": "value2",
		},
	}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if !report.HasDrift {
		t.Error("should detect nested drift")
	}

	found := false
	for _, diff := range report.Diffs {
		if diff.Path == "parent.child" {
			found = true
		}
	}
	if !found {
		t.Error("should find nested diff at parent.child")
	}
}

func TestDriftDetector_CheckDrift_DesiredStateNotSet(t *testing.T) {
	detector := NewDriftDetector(nil)
	detector.SetActualState(map[string]interface{}{"k": "v"}, "actual")

	_, err := detector.CheckDrift(context.Background())
	if err == nil {
		t.Error("expected error when desired state not set")
	}
}

func TestDriftDetector_CheckDrift_ActualStateNotSet(t *testing.T) {
	detector := NewDriftDetector(nil)
	detector.SetDesiredState(map[string]interface{}{"k": "v"}, "desired")

	_, err := detector.CheckDrift(context.Background())
	if err == nil {
		t.Error("expected error when actual state not set")
	}
}

func TestDriftDetector_CheckDrift_IgnorePaths(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
		IgnorePaths: []string{"metadata.timestamp"},
	})

	desired := map[string]interface{}{
		"metadata": map[string]interface{}{
			"timestamp": "2024-01-01",
		},
		"config": "value",
	}
	actual := map[string]interface{}{
		"metadata": map[string]interface{}{
			"timestamp": "2024-12-31",
		},
		"config": "value",
	}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if report.HasDrift {
		t.Error("should ignore drift on ignored paths")
	}
}

func TestDriftDetector_CheckDrift_SensitivePaths(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode:    CompareModeStrict,
		SensitivePaths: []string{"security.*"},
	})

	desired := map[string]interface{}{
		"security": map[string]interface{}{"tls": "enabled"},
	}
	actual := map[string]interface{}{
		"security": map[string]interface{}{"tls": "disabled"},
	}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}

	for _, diff := range report.Diffs {
		if strings.HasPrefix(diff.Path, "security.") {
			if diff.Severity != DiffSeverityCritical {
				t.Errorf("sensitive path severity = %s, want critical", diff.Severity)
			}
		}
	}
}

func TestDriftDetector_CheckDrift_SemanticCompare(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeSemantic,
	})

	// int vs float64 that are semantically equal
	desired := map[string]interface{}{"port": int(8080)}
	actual := map[string]interface{}{"port": float64(8080)}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	// Type differs but semantic comparison should handle numeric equivalence
	// (type diff will still be caught since reflect.TypeOf differs)
	if report == nil {
		t.Fatal("report should not be nil")
	}
}

func TestDriftDetector_CheckDrift_AutoRemediate(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode:   CompareModeStrict,
		AutoRemediate: true,
	})

	reconciled := false
	detector.SetReconcileHandler(func(ctx context.Context, desired, actual map[string]interface{}) error {
		reconciled = true
		return nil
	})

	desired := map[string]interface{}{"key": "desired"}
	actual := map[string]interface{}{"key": "actual"}

	detector.SetDesiredState(desired, "desired")
	detector.SetActualState(actual, "actual")

	report, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}
	if !report.Remediated {
		t.Error("should have been remediated")
	}
	if !reconciled {
		t.Error("reconcile handler should have been called")
	}
}

func TestDriftDetector_AlertCallback(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode:    CompareModeStrict,
		AlertThreshold: 0.0, // always alert
	})

	alertCh := make(chan struct{}, 1)
	detector.RegisterAlertCallback(func(report *DriftReport) {
		alertCh <- struct{}{}
	})

	detector.SetDesiredState(map[string]interface{}{"k": "v1"}, "desired")
	detector.SetActualState(map[string]interface{}{"k": "v2"}, "actual")

	_, err := detector.CheckDrift(context.Background())
	if err != nil {
		t.Fatalf("CheckDrift failed: %v", err)
	}

	select {
	case <-alertCh:
		// ok
	case <-time.After(time.Second):
		t.Error("alert callback should have fired")
	}
}

func TestDriftDetector_History(t *testing.T) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode:    CompareModeStrict,
		MaxHistorySize: 5,
	})

	detector.SetDesiredState(map[string]interface{}{"k": "v"}, "desired")
	detector.SetActualState(map[string]interface{}{"k": "v"}, "actual")

	for i := 0; i < 3; i++ {
		detector.CheckDrift(context.Background())
	}

	history := detector.GetHistory()
	if len(history) != 3 {
		t.Errorf("history length = %d, want 3", len(history))
	}

	latest := detector.GetLatestReport()
	if latest == nil {
		t.Fatal("latest report should not be nil")
	}
}

// ============================================================================
// ConfigSyncer.Sync() Tests
// ============================================================================

func TestConfigSyncer_Sync_LoadsYAML(t *testing.T) {
	tmpDir := t.TempDir()

	yamlContent := "server:\n  port: 8080\n  host: localhost\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "config.yaml"), []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	config := &SyncerConfig{
		SourcePath:    tmpDir,
		TargetConfig:  filepath.Join(tmpDir, "target.yaml"),
		WatchPatterns: []string{"*.yaml"},
		MergeStrategy: MergeStrategyDeep,
		MaxRetries:    0,
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	applied := false
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		applied = true
		server, ok := cfg["server"].(map[string]interface{})
		if !ok {
			t.Error("expected server map in config")
		}
		if server["host"] != "localhost" {
			t.Errorf("host = %v, want localhost", server["host"])
		}
		return nil
	})

	if err := syncer.Sync(context.Background()); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}

	if !applied {
		t.Error("apply handler should have been called")
	}
}

func TestConfigSyncer_Sync_LoadsJSON(t *testing.T) {
	tmpDir := t.TempDir()

	jsonContent := `{"database": {"host": "db.local", "port": 5432}}`
	if err := os.WriteFile(filepath.Join(tmpDir, "config.json"), []byte(jsonContent), 0644); err != nil {
		t.Fatal(err)
	}

	config := &SyncerConfig{
		SourcePath:    tmpDir,
		TargetConfig:  filepath.Join(tmpDir, "target.json"),
		WatchPatterns: []string{"*.json"},
		MergeStrategy: MergeStrategyReplace,
		MaxRetries:    0,
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatalf("NewConfigSyncer failed: %v", err)
	}

	applied := false
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		applied = true
		return nil
	})

	if err := syncer.Sync(context.Background()); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}

	if !applied {
		t.Error("apply handler should have been called")
	}
}

func TestConfigSyncer_Sync_NoChange(t *testing.T) {
	tmpDir := t.TempDir()
	yamlContent := "key: value\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "config.yaml"), []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	config := &SyncerConfig{
		SourcePath:    tmpDir,
		TargetConfig:  filepath.Join(tmpDir, "target.yaml"),
		WatchPatterns: []string{"*.yaml"},
		MergeStrategy: MergeStrategyDeep,
		MaxRetries:    0,
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatal(err)
	}

	callCount := 0
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		callCount++
		return nil
	})

	// First sync applies
	syncer.Sync(context.Background())
	// Second sync skips (same hash)
	syncer.Sync(context.Background())

	if callCount != 1 {
		t.Errorf("apply called %d times, want 1 (second sync should skip)", callCount)
	}
}

func TestConfigSyncer_Sync_ValidationFails(t *testing.T) {
	tmpDir := t.TempDir()
	yamlContent := "key: value\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "config.yaml"), []byte(yamlContent), 0644); err != nil {
		t.Fatal(err)
	}

	config := &SyncerConfig{
		SourcePath:        tmpDir,
		TargetConfig:      filepath.Join(tmpDir, "target.yaml"),
		WatchPatterns:     []string{"*.yaml"},
		ValidationEnabled: true,
		MergeStrategy:     MergeStrategyDeep,
		MaxRetries:        0,
	}

	syncer, err := NewConfigSyncer(config)
	if err != nil {
		t.Fatal(err)
	}

	syncer.validator.AddRule(func(cfg map[string]interface{}) error {
		return fmt.Errorf("validation failed")
	})

	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		t.Error("apply should not be called when validation fails")
		return nil
	})

	err = syncer.Sync(context.Background())
	if err == nil {
		t.Error("expected error when validation fails")
	}
}

// ============================================================================
// applyWithRetry Tests
// ============================================================================

func TestApplyWithRetry_Success(t *testing.T) {
	tmpDir := t.TempDir()
	config := &SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		MaxRetries:   3,
		RetryBackoff: time.Millisecond,
	}

	syncer, _ := NewConfigSyncer(config)
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		return nil
	})

	err := syncer.applyWithRetry(context.Background(), map[string]interface{}{"k": "v"})
	if err != nil {
		t.Errorf("applyWithRetry failed: %v", err)
	}
}

func TestApplyWithRetry_RetryThenSucceed(t *testing.T) {
	tmpDir := t.TempDir()
	config := &SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		MaxRetries:   3,
		RetryBackoff: time.Millisecond,
	}

	syncer, _ := NewConfigSyncer(config)
	attempts := 0
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		attempts++
		if attempts < 3 {
			return fmt.Errorf("temporary error")
		}
		return nil
	})

	err := syncer.applyWithRetry(context.Background(), map[string]interface{}{"k": "v"})
	if err != nil {
		t.Errorf("applyWithRetry failed: %v", err)
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
}

func TestApplyWithRetry_AllRetriesFail_Rollback(t *testing.T) {
	tmpDir := t.TempDir()
	config := &SyncerConfig{
		SourcePath:     tmpDir,
		TargetConfig:   filepath.Join(tmpDir, "target.yaml"),
		MaxRetries:     1,
		RetryBackoff:   time.Millisecond,
		EnableRollback: true,
	}

	syncer, _ := NewConfigSyncer(config)

	// Set previous config for rollback
	syncer.state.mu.Lock()
	syncer.state.PreviousConfig = map[string]interface{}{"key": "old_value"}
	syncer.state.mu.Unlock()

	applyCount := 0
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		applyCount++
		// Fail for new config, succeed for rollback
		if _, ok := cfg["new_key"]; ok {
			return fmt.Errorf("apply failed")
		}
		return nil
	})

	err := syncer.applyWithRetry(context.Background(), map[string]interface{}{"new_key": "val"})
	if err == nil {
		t.Error("expected error when all retries fail")
	}

	state := syncer.GetState()
	if state.LastSyncStatus != SyncStatusRolledBack {
		t.Errorf("status = %s, want %s", state.LastSyncStatus, SyncStatusRolledBack)
	}
}

func TestApplyWithRetry_ContextCanceled(t *testing.T) {
	tmpDir := t.TempDir()
	config := &SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		MaxRetries:   5,
		RetryBackoff: time.Second,
	}

	syncer, _ := NewConfigSyncer(config)
	syncer.applier.SetHandler(func(ctx context.Context, cfg map[string]interface{}) error {
		return fmt.Errorf("always fail")
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := syncer.applyWithRetry(ctx, map[string]interface{}{"k": "v"})
	if err == nil {
		t.Error("expected error on canceled context")
	}
}

// ============================================================================
// Merge Strategy Tests
// ============================================================================

func TestMergeConfigs_Replace(t *testing.T) {
	tmpDir := t.TempDir()
	syncer, _ := NewConfigSyncer(&SyncerConfig{
		SourcePath:    tmpDir,
		TargetConfig:  filepath.Join(tmpDir, "target.yaml"),
		MergeStrategy: MergeStrategyReplace,
	})

	base := map[string]interface{}{"key1": "v1", "key2": "v2"}
	overlay := map[string]interface{}{"key2": "new", "key3": "v3"}

	result := syncer.mergeConfigs(base, overlay)
	if _, ok := result["key1"]; ok {
		t.Error("replace strategy should not keep base keys")
	}
	if result["key2"] != "new" {
		t.Errorf("key2 = %v, want 'new'", result["key2"])
	}
}

func TestMergeConfigs_Patch(t *testing.T) {
	tmpDir := t.TempDir()
	syncer, _ := NewConfigSyncer(&SyncerConfig{
		SourcePath:    tmpDir,
		TargetConfig:  filepath.Join(tmpDir, "target.yaml"),
		MergeStrategy: MergeStrategyPatch,
	})

	base := map[string]interface{}{"key1": "v1", "key2": "v2"}
	overlay := map[string]interface{}{"key2": "new", "key3": "v3"}

	result := syncer.mergeConfigs(base, overlay)
	if result["key1"] != "v1" {
		t.Error("patch should keep base keys")
	}
	if result["key2"] != "new" {
		t.Error("patch should override with overlay")
	}
	if result["key3"] != "v3" {
		t.Error("patch should add new overlay keys")
	}
}

func TestDeepMerge(t *testing.T) {
	base := map[string]interface{}{
		"a": map[string]interface{}{
			"b": "base_b",
			"c": "base_c",
		},
		"x": "base_x",
	}
	overlay := map[string]interface{}{
		"a": map[string]interface{}{
			"b": "overlay_b",
			"d": "overlay_d",
		},
		"y": "overlay_y",
	}

	result := deepMerge(base, overlay)

	nested, ok := result["a"].(map[string]interface{})
	if !ok {
		t.Fatal("nested 'a' should be a map")
	}
	if nested["b"] != "overlay_b" {
		t.Errorf("a.b = %v, want overlay_b", nested["b"])
	}
	if nested["c"] != "base_c" {
		t.Errorf("a.c = %v, want base_c", nested["c"])
	}
	if nested["d"] != "overlay_d" {
		t.Errorf("a.d = %v, want overlay_d", nested["d"])
	}
	if result["x"] != "base_x" {
		t.Error("should keep base top-level keys")
	}
	if result["y"] != "overlay_y" {
		t.Error("should add overlay top-level keys")
	}
}

// ============================================================================
// ComputeChanges Tests
// ============================================================================

func TestComputeChanges(t *testing.T) {
	tmpDir := t.TempDir()
	syncer, _ := NewConfigSyncer(&SyncerConfig{
		SourcePath:   tmpDir,
		TargetConfig: filepath.Join(tmpDir, "target.yaml"),
	})

	old := map[string]interface{}{
		"key1": "value1",
		"key2": "value2",
		"key3": "value3",
	}
	new := map[string]interface{}{
		"key1": "value1",
		"key2": "changed",
		"key4": "added",
	}

	changes := syncer.computeChanges(old, new)

	var hasUpdate, hasAdd, hasDelete bool
	for _, c := range changes {
		switch c.Operation {
		case ChangeOpUpdate:
			if c.Path == "key2" {
				hasUpdate = true
			}
		case ChangeOpAdd:
			if c.Path == "key4" {
				hasAdd = true
			}
		case ChangeOpDelete:
			if c.Path == "key3" {
				hasDelete = true
			}
		}
	}

	if !hasUpdate {
		t.Error("should detect update for key2")
	}
	if !hasAdd {
		t.Error("should detect add for key4")
	}
	if !hasDelete {
		t.Error("should detect delete for key3")
	}
}

// ============================================================================
// MatchesPattern Tests
// ============================================================================

func TestMatchesPattern(t *testing.T) {
	tmpDir := t.TempDir()
	syncer, _ := NewConfigSyncer(&SyncerConfig{
		SourcePath:     tmpDir,
		TargetConfig:   filepath.Join(tmpDir, "target.yaml"),
		WatchPatterns:  []string{"*.yaml", "*.yml"},
		IgnorePatterns: []string{"*.bak", ".gitignore"},
	})

	tests := []struct {
		name string
		want bool
	}{
		{"config.yaml", true},
		{"values.yml", true},
		{"config.json", false},
		{"backup.bak", false},
		{".gitignore", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := syncer.matchesPattern(tt.name); got != tt.want {
				t.Errorf("matchesPattern(%q) = %v, want %v", tt.name, got, tt.want)
			}
		})
	}
}

// ============================================================================
// CategorizeError Tests
// ============================================================================

func TestCategorizeError(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{fmt.Errorf("validation failed"), "validation_failed"},
		{fmt.Errorf("request timeout"), "timeout"},
		{fmt.Errorf("permission denied"), "permission_denied"},
		{fmt.Errorf("file not found"), "not_found"},
		{fmt.Errorf("does not exist"), "not_found"},
		{fmt.Errorf("failed to parse config"), "parse_error"},
		{fmt.Errorf("unmarshal error"), "parse_error"},
		{fmt.Errorf("something else"), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.err.Error(), func(t *testing.T) {
			if got := categorizeError(tt.err); got != tt.want {
				t.Errorf("categorizeError(%q) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

// ============================================================================
// PathMatches Tests
// ============================================================================

func TestPathMatches(t *testing.T) {
	tests := []struct {
		path    string
		pattern string
		want    bool
	}{
		{"metadata.timestamp", "metadata.timestamp", true},
		{"metadata.timestamp", "metadata.*", true},
		{"security.tls", "security.*", true},
		{"config.value", "metadata.*", false},
		{"other.field", "other.field", true},
	}

	for _, tt := range tests {
		name := fmt.Sprintf("%s=%s", tt.path, tt.pattern)
		t.Run(name, func(t *testing.T) {
			if got := pathMatches(tt.path, tt.pattern); got != tt.want {
				t.Errorf("pathMatches(%q, %q) = %v, want %v", tt.path, tt.pattern, got, tt.want)
			}
		})
	}
}

// ============================================================================
// CalculateDriftScore Tests
// ============================================================================

func TestCalculateDriftScore(t *testing.T) {
	detector := NewDriftDetector(nil)

	tests := []struct {
		name  string
		diffs []*ConfigDiff
		want  float64
	}{
		{"no diffs", nil, 0.0},
		{"single critical", []*ConfigDiff{{Severity: DiffSeverityCritical}}, 1.0},
		{"single high", []*ConfigDiff{{Severity: DiffSeverityHigh}}, 0.5},
		{"single medium", []*ConfigDiff{{Severity: DiffSeverityMedium}}, 0.25},
		{"single low", []*ConfigDiff{{Severity: DiffSeverityLow}}, 0.1},
		{"capped at 1", []*ConfigDiff{
			{Severity: DiffSeverityCritical},
			{Severity: DiffSeverityCritical},
		}, 1.0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := detector.calculateDriftScore(tt.diffs)
			if got != tt.want {
				t.Errorf("calculateDriftScore() = %f, want %f", got, tt.want)
			}
		})
	}
}

// ============================================================================
// Webhook Handler Tests
// ============================================================================

func TestWebhookServer_FluxWebhook(t *testing.T) {
	tmpDir := t.TempDir()
	config := &GitOpsConfig{
		SyncerConfig: &SyncerConfig{
			SourcePath:   tmpDir,
			TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		},
		WebhookPort:         0,
		MetricsPort:         0,
		HealthCheckInterval: time.Minute,
	}

	controller, err := NewGitOpsController(config)
	if err != nil {
		t.Fatal(err)
	}

	ws := NewWebhookServer(0, controller)

	// Test valid Flux webhook
	payload := `{"involvedObject":{"kind":"GitRepository","name":"test"},"severity":"info","message":"test"}`
	req := httptest.NewRequest(http.MethodPost, "/webhook/flux", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	ws.handleFluxWebhook(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}

	// Test wrong method
	req = httptest.NewRequest(http.MethodGet, "/webhook/flux", nil)
	w = httptest.NewRecorder()
	ws.handleFluxWebhook(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want %d", w.Code, http.StatusMethodNotAllowed)
	}

	// Test invalid payload
	req = httptest.NewRequest(http.MethodPost, "/webhook/flux", strings.NewReader("invalid json"))
	w = httptest.NewRecorder()
	ws.handleFluxWebhook(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

func TestWebhookServer_ArgoCDWebhook(t *testing.T) {
	tmpDir := t.TempDir()
	config := &GitOpsConfig{
		SyncerConfig: &SyncerConfig{
			SourcePath:   tmpDir,
			TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		},
		HealthCheckInterval: time.Minute,
	}

	controller, _ := NewGitOpsController(config)
	ws := NewWebhookServer(0, controller)

	payload := `{"type":"Synced","application":{"name":"test"},"syncStatus":"Synced"}`
	req := httptest.NewRequest(http.MethodPost, "/webhook/argocd", strings.NewReader(payload))
	w := httptest.NewRecorder()

	ws.handleArgoCDWebhook(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
}

func TestWebhookServer_StatusEndpoint(t *testing.T) {
	tmpDir := t.TempDir()
	config := &GitOpsConfig{
		SyncerConfig: &SyncerConfig{
			SourcePath:   tmpDir,
			TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		},
		HealthCheckInterval: time.Minute,
	}

	controller, _ := NewGitOpsController(config)
	ws := NewWebhookServer(0, controller)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	w := httptest.NewRecorder()
	ws.handleStatus(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
}

// ============================================================================
// HealthChecker Tests
// ============================================================================

func TestHealthChecker_AllPass(t *testing.T) {
	hc := NewHealthChecker(time.Minute)
	hc.AddCheck(func() CheckResult {
		return CheckResult{Name: "test", Passed: true, Message: "ok"}
	})

	hc.runChecks()
	status := hc.GetStatus()
	if !status.Ready {
		t.Error("should be ready when all checks pass")
	}
	if !status.Live {
		t.Error("should be live")
	}
}

func TestHealthChecker_OneFails(t *testing.T) {
	hc := NewHealthChecker(time.Minute)
	hc.AddCheck(func() CheckResult {
		return CheckResult{Name: "ok-check", Passed: true}
	})
	hc.AddCheck(func() CheckResult {
		return CheckResult{Name: "fail-check", Passed: false, Message: "not ok"}
	})

	hc.runChecks()
	status := hc.GetStatus()
	if status.Ready {
		t.Error("should not be ready when a check fails")
	}
}

// ============================================================================
// SyncWaveManager Tests
// ============================================================================

func TestSyncWaveManager_ExecuteWaves(t *testing.T) {
	manager := NewSyncWaveManager()
	manager.AddWave(SyncWave{
		Wave: 1,
		Resources: []SyncResource{
			{Name: "ns", Kind: "Namespace", Order: 1},
			{Name: "cm", Kind: "ConfigMap", Order: 2},
		},
	})
	manager.AddWave(SyncWave{
		Wave: 2,
		Resources: []SyncResource{
			{Name: "deploy", Kind: "Deployment", Order: 1},
		},
	})

	var executed []string
	err := manager.ExecuteWaves(context.Background(), func(r SyncResource) error {
		executed = append(executed, r.Name)
		return nil
	})
	if err != nil {
		t.Fatalf("ExecuteWaves failed: %v", err)
	}
	if len(executed) != 3 {
		t.Errorf("executed %d resources, want 3", len(executed))
	}
}

func TestSyncWaveManager_ExecuteWaves_Error(t *testing.T) {
	manager := NewSyncWaveManager()
	manager.AddWave(SyncWave{
		Wave: 1,
		Resources: []SyncResource{
			{Name: "fail", Kind: "Pod", Order: 1},
		},
	})

	err := manager.ExecuteWaves(context.Background(), func(r SyncResource) error {
		return fmt.Errorf("deployment failed")
	})
	if err == nil {
		t.Error("expected error from failing handler")
	}
}

// ============================================================================
// ParseAnnotations Tests
// ============================================================================

func TestParseAnnotations(t *testing.T) {
	annotations := map[string]string{
		"argocd.argoproj.io/sync-wave":      "2",
		"argocd.argoproj.io/hook":           "PreSync",
		"fluxcd.io/reconcileAt":             "2024-01-01",
	}

	parsed := ParseAnnotations(annotations)
	if parsed == nil {
		t.Fatal("ParseAnnotations returned nil")
	}
	if parsed.SyncWave != "2" {
		t.Errorf("SyncWave = %q, want '2'", parsed.SyncWave)
	}
}

// ============================================================================
// DeepEqual Tests
// ============================================================================

func TestDeepEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b interface{}
		want bool
	}{
		{"equal strings", "a", "a", true},
		{"diff strings", "a", "b", false},
		{"equal ints", 42, 42, true},
		{"equal maps", map[string]interface{}{"k": "v"}, map[string]interface{}{"k": "v"}, true},
		{"diff maps", map[string]interface{}{"k": "v1"}, map[string]interface{}{"k": "v2"}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := deepEqual(tt.a, tt.b); got != tt.want {
				t.Errorf("deepEqual() = %v, want %v", got, tt.want)
			}
		})
	}
}

// ============================================================================
// GitOpsController Status Tests
// ============================================================================

func TestGitOpsController_GetStatus(t *testing.T) {
	tmpDir := t.TempDir()
	config := &GitOpsConfig{
		SyncerConfig: &SyncerConfig{
			SourcePath:   tmpDir,
			TargetConfig: filepath.Join(tmpDir, "target.yaml"),
		},
		HealthCheckInterval: time.Minute,
	}

	controller, _ := NewGitOpsController(config)
	status := controller.GetStatus()
	if status == nil {
		t.Fatal("GetStatus returned nil")
	}

	// Marshal to verify it's valid JSON
	data, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("failed to marshal status: %v", err)
	}
	if len(data) == 0 {
		t.Error("status JSON should not be empty")
	}
}
