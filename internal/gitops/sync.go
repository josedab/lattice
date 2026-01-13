// Package gitops provides GitOps-native configuration synchronization for Lattice.
package gitops

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	"gopkg.in/yaml.v3"
)

// ConfigSyncer synchronizes configuration from Git repositories.
type ConfigSyncer struct {
	config         *SyncerConfig
	watcher        *FileWatcher
	validator      *ConfigValidator
	applier        *ConfigApplier
	state          *SyncState
	metrics        *SyncMetrics
	promMetrics    *observability.NextGenMetrics
	callbacks      []SyncCallback
	mu             sync.RWMutex
	running        atomic.Bool
	stopChan       chan struct{}
}

// SyncerConfig configures the config syncer.
type SyncerConfig struct {
	// SourcePath is the path to watch for configuration files
	SourcePath string

	// TargetConfig is where the merged config should be applied
	TargetConfig string

	// SyncInterval for periodic sync
	SyncInterval time.Duration

	// ValidationEnabled enables pre-apply validation
	ValidationEnabled bool

	// DryRun mode simulates changes without applying
	DryRun bool

	// MaxRetries for failed sync attempts
	MaxRetries int

	// RetryBackoff between retries
	RetryBackoff time.Duration

	// WatchPatterns are glob patterns for files to watch
	WatchPatterns []string

	// IgnorePatterns are glob patterns to ignore
	IgnorePatterns []string

	// MergeStrategy for combining multiple configs
	MergeStrategy MergeStrategy

	// EnableRollback enables automatic rollback on errors
	EnableRollback bool

	// RollbackTimeout before automatic rollback
	RollbackTimeout time.Duration
}

// MergeStrategy defines how configs are merged.
type MergeStrategy string

const (
	MergeStrategyReplace MergeStrategy = "replace"
	MergeStrategyPatch   MergeStrategy = "patch"
	MergeStrategyDeep    MergeStrategy = "deep"
)

// SyncState tracks the current sync state.
type SyncState struct {
	LastSyncTime     time.Time              `json:"last_sync_time"`
	LastSyncStatus   SyncStatus             `json:"last_sync_status"`
	LastSyncHash     string                 `json:"last_sync_hash"`
	LastError        string                 `json:"last_error,omitempty"`
	CurrentConfig    map[string]interface{} `json:"-"`
	PreviousConfig   map[string]interface{} `json:"-"`
	SyncCount        int64                  `json:"sync_count"`
	ErrorCount       int64                  `json:"error_count"`
	RollbackCount    int64                  `json:"rollback_count"`
	mu               sync.RWMutex
}

// SyncStatus represents the sync status.
type SyncStatus string

const (
	SyncStatusPending     SyncStatus = "pending"
	SyncStatusSyncing     SyncStatus = "syncing"
	SyncStatusSynced      SyncStatus = "synced"
	SyncStatusFailed      SyncStatus = "failed"
	SyncStatusRolledBack  SyncStatus = "rolled_back"
	SyncStatusDrifted     SyncStatus = "drifted"
)

// SyncCallback is called on sync events.
type SyncCallback func(event *SyncEvent)

// SyncEvent represents a sync event.
type SyncEvent struct {
	Type      SyncEventType          `json:"type"`
	Timestamp time.Time              `json:"timestamp"`
	Source    string                 `json:"source"`
	Changes   []*ConfigChange        `json:"changes,omitempty"`
	Error     string                 `json:"error,omitempty"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// SyncEventType categorizes sync events.
type SyncEventType string

const (
	SyncEventTypeStarted     SyncEventType = "started"
	SyncEventTypeCompleted   SyncEventType = "completed"
	SyncEventTypeFailed      SyncEventType = "failed"
	SyncEventTypeRollback    SyncEventType = "rollback"
	SyncEventTypeDriftDetected SyncEventType = "drift_detected"
	SyncEventTypeValidationFailed SyncEventType = "validation_failed"
)

// ConfigChange represents a configuration change.
type ConfigChange struct {
	Path      string      `json:"path"`
	Operation ChangeOp    `json:"operation"`
	OldValue  interface{} `json:"old_value,omitempty"`
	NewValue  interface{} `json:"new_value,omitempty"`
}

// ChangeOp represents the change operation type.
type ChangeOp string

const (
	ChangeOpAdd    ChangeOp = "add"
	ChangeOpUpdate ChangeOp = "update"
	ChangeOpDelete ChangeOp = "delete"
)

// NewConfigSyncer creates a new configuration syncer.
func NewConfigSyncer(config *SyncerConfig) (*ConfigSyncer, error) {
	if config == nil {
		config = DefaultSyncerConfig()
	}

	if config.SourcePath == "" {
		return nil, fmt.Errorf("source path is required")
	}

	syncer := &ConfigSyncer{
		config:    config,
		state:     &SyncState{},
		metrics:   NewSyncMetrics(),
		callbacks: make([]SyncCallback, 0),
		stopChan:  make(chan struct{}),
	}

	// Initialize validator
	if config.ValidationEnabled {
		syncer.validator = NewConfigValidator()
	}

	// Initialize applier
	syncer.applier = NewConfigApplier(config)

	// Initialize file watcher
	watcher, err := NewFileWatcher(config.SourcePath, config.WatchPatterns, config.IgnorePatterns)
	if err != nil {
		return nil, fmt.Errorf("creating file watcher: %w", err)
	}
	syncer.watcher = watcher

	return syncer, nil
}

// DefaultSyncerConfig returns default configuration.
func DefaultSyncerConfig() *SyncerConfig {
	return &SyncerConfig{
		SyncInterval:      30 * time.Second,
		ValidationEnabled: true,
		DryRun:            false,
		MaxRetries:        3,
		RetryBackoff:      5 * time.Second,
		WatchPatterns:     []string{"*.yaml", "*.yml", "*.json"},
		IgnorePatterns:    []string{".*", "_*", "test*"},
		MergeStrategy:     MergeStrategyDeep,
		EnableRollback:    true,
		RollbackTimeout:   60 * time.Second,
	}
}

// Start starts the configuration syncer.
func (s *ConfigSyncer) Start(ctx context.Context) error {
	if s.running.Load() {
		return fmt.Errorf("syncer already running")
	}
	s.running.Store(true)

	// Initial sync
	if err := s.Sync(ctx); err != nil {
		s.emitEvent(&SyncEvent{
			Type:      SyncEventTypeFailed,
			Timestamp: time.Now(),
			Error:     err.Error(),
		})
	}

	// Start file watcher
	go s.watchFiles(ctx)

	// Start periodic sync
	go s.periodicSync(ctx)

	return nil
}

// Stop stops the configuration syncer.
func (s *ConfigSyncer) Stop() error {
	if !s.running.Load() {
		return nil
	}

	s.running.Store(false)
	close(s.stopChan)

	if s.watcher != nil {
		s.watcher.Stop()
	}

	return nil
}

// Sync performs a configuration sync.
func (s *ConfigSyncer) Sync(ctx context.Context) error {
	s.state.mu.Lock()
	s.state.LastSyncStatus = SyncStatusSyncing
	s.state.mu.Unlock()

	s.emitEvent(&SyncEvent{
		Type:      SyncEventTypeStarted,
		Timestamp: time.Now(),
		Source:    s.config.SourcePath,
	})

	start := time.Now()
	s.metrics.RecordSyncStart()

	// Load configuration from source
	config, hash, err := s.loadConfig(ctx)
	if err != nil {
		s.handleSyncError(err, time.Since(start))
		return err
	}

	// Check if config has changed
	s.state.mu.RLock()
	lastHash := s.state.LastSyncHash
	s.state.mu.RUnlock()

	if hash == lastHash {
		s.metrics.RecordSyncSkipped()
		return nil
	}

	// Validate configuration
	if s.validator != nil {
		if err := s.validator.Validate(config); err != nil {
			s.emitEvent(&SyncEvent{
				Type:      SyncEventTypeValidationFailed,
				Timestamp: time.Now(),
				Error:     err.Error(),
			})
			s.handleSyncError(fmt.Errorf("validation failed: %w", err), time.Since(start))
			return fmt.Errorf("validation failed: %w", err)
		}
	}

	// Compute changes
	s.state.mu.RLock()
	currentConfig := s.state.CurrentConfig
	s.state.mu.RUnlock()

	changes := s.computeChanges(currentConfig, config)

	// Apply configuration
	if !s.config.DryRun {
		if err := s.applyWithRetry(ctx, config); err != nil {
			s.handleSyncError(err, time.Since(start))
			return err
		}
	}

	// Update state
	s.state.mu.Lock()
	s.state.PreviousConfig = s.state.CurrentConfig
	s.state.CurrentConfig = config
	s.state.LastSyncTime = time.Now()
	s.state.LastSyncStatus = SyncStatusSynced
	s.state.LastSyncHash = hash
	s.state.SyncCount++
	s.state.mu.Unlock()

	duration := time.Since(start)
	s.metrics.RecordSyncComplete(duration)

	// Record Prometheus metrics for successful sync
	s.mu.RLock()
	promMetrics := s.promMetrics
	s.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGitOpsSync(s.config.SourcePath, "success", duration)
		// Record individual config changes
		for _, change := range changes {
			promMetrics.RecordGitOpsConfigChange(s.config.SourcePath, string(change.Operation))
		}
	}

	s.emitEvent(&SyncEvent{
		Type:      SyncEventTypeCompleted,
		Timestamp: time.Now(),
		Source:    s.config.SourcePath,
		Changes:   changes,
	})

	return nil
}

// loadConfig loads configuration from the source path.
func (s *ConfigSyncer) loadConfig(ctx context.Context) (map[string]interface{}, string, error) {
	merged := make(map[string]interface{})
	hasher := sha256.New()

	err := filepath.Walk(s.config.SourcePath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if info.IsDir() {
			return nil
		}

		// Check patterns
		if !s.matchesPattern(info.Name()) {
			return nil
		}

		// Read file
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}

		hasher.Write(data)

		// Parse based on extension
		var config map[string]interface{}
		ext := filepath.Ext(path)
		switch ext {
		case ".yaml", ".yml":
			if err := yaml.Unmarshal(data, &config); err != nil {
				return fmt.Errorf("parsing YAML %s: %w", path, err)
			}
		case ".json":
			if err := json.Unmarshal(data, &config); err != nil {
				return fmt.Errorf("parsing JSON %s: %w", path, err)
			}
		default:
			return nil
		}

		// Merge config
		merged = s.mergeConfigs(merged, config)

		return nil
	})

	if err != nil {
		return nil, "", err
	}

	hash := hex.EncodeToString(hasher.Sum(nil))
	return merged, hash, nil
}

// matchesPattern checks if a filename matches watch patterns.
func (s *ConfigSyncer) matchesPattern(name string) bool {
	// Check ignore patterns first
	for _, pattern := range s.config.IgnorePatterns {
		matched, _ := filepath.Match(pattern, name)
		if matched {
			return false
		}
	}

	// Check watch patterns
	for _, pattern := range s.config.WatchPatterns {
		matched, _ := filepath.Match(pattern, name)
		if matched {
			return true
		}
	}

	return false
}

// mergeConfigs merges two configurations based on strategy.
func (s *ConfigSyncer) mergeConfigs(base, overlay map[string]interface{}) map[string]interface{} {
	switch s.config.MergeStrategy {
	case MergeStrategyReplace:
		return overlay
	case MergeStrategyPatch:
		result := make(map[string]interface{})
		for k, v := range base {
			result[k] = v
		}
		for k, v := range overlay {
			result[k] = v
		}
		return result
	case MergeStrategyDeep:
		return deepMerge(base, overlay)
	default:
		return overlay
	}
}

// deepMerge performs a deep merge of two maps.
func deepMerge(base, overlay map[string]interface{}) map[string]interface{} {
	result := make(map[string]interface{})

	// Copy base
	for k, v := range base {
		result[k] = v
	}

	// Merge overlay
	for k, v := range overlay {
		if baseVal, ok := result[k]; ok {
			// Both have the key
			baseMap, baseIsMap := baseVal.(map[string]interface{})
			overlayMap, overlayIsMap := v.(map[string]interface{})

			if baseIsMap && overlayIsMap {
				result[k] = deepMerge(baseMap, overlayMap)
			} else {
				result[k] = v
			}
		} else {
			result[k] = v
		}
	}

	return result
}

// computeChanges computes the differences between two configurations.
func (s *ConfigSyncer) computeChanges(old, new map[string]interface{}) []*ConfigChange {
	changes := make([]*ConfigChange, 0)
	computeChangesRecursive("", old, new, &changes)
	return changes
}

// computeChangesRecursive recursively computes changes.
func computeChangesRecursive(prefix string, old, new map[string]interface{}, changes *[]*ConfigChange) {
	// Find added and updated
	for k, newVal := range new {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}

		oldVal, exists := old[k]
		if !exists {
			*changes = append(*changes, &ConfigChange{
				Path:      path,
				Operation: ChangeOpAdd,
				NewValue:  newVal,
			})
			continue
		}

		// Both exist, check for changes
		oldMap, oldIsMap := oldVal.(map[string]interface{})
		newMap, newIsMap := newVal.(map[string]interface{})

		if oldIsMap && newIsMap {
			computeChangesRecursive(path, oldMap, newMap, changes)
		} else if !deepEqual(oldVal, newVal) {
			*changes = append(*changes, &ConfigChange{
				Path:      path,
				Operation: ChangeOpUpdate,
				OldValue:  oldVal,
				NewValue:  newVal,
			})
		}
	}

	// Find deleted
	for k, oldVal := range old {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}

		if _, exists := new[k]; !exists {
			*changes = append(*changes, &ConfigChange{
				Path:      path,
				Operation: ChangeOpDelete,
				OldValue:  oldVal,
			})
		}
	}
}

// deepEqual compares two values for deep equality.
func deepEqual(a, b interface{}) bool {
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}

// applyWithRetry applies configuration with retry logic.
func (s *ConfigSyncer) applyWithRetry(ctx context.Context, config map[string]interface{}) error {
	var lastErr error
	backoff := s.config.RetryBackoff

	for attempt := 0; attempt <= s.config.MaxRetries; attempt++ {
		if err := s.applier.Apply(ctx, config); err == nil {
			return nil
		} else {
			lastErr = err
		}

		if attempt < s.config.MaxRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
				backoff *= 2
			}
		}
	}

	// Rollback if enabled
	if s.config.EnableRollback {
		s.state.mu.RLock()
		prevConfig := s.state.PreviousConfig
		s.state.mu.RUnlock()

		if prevConfig != nil {
			if err := s.applier.Apply(ctx, prevConfig); err == nil {
				s.state.mu.Lock()
				s.state.LastSyncStatus = SyncStatusRolledBack
				s.state.RollbackCount++
				s.state.mu.Unlock()

				s.emitEvent(&SyncEvent{
					Type:      SyncEventTypeRollback,
					Timestamp: time.Now(),
					Error:     fmt.Sprintf("rolled back due to: %v", lastErr),
				})
			}
		}
	}

	return lastErr
}

// handleSyncError handles sync errors.
func (s *ConfigSyncer) handleSyncError(err error, duration time.Duration) {
	s.state.mu.Lock()
	s.state.LastSyncStatus = SyncStatusFailed
	s.state.LastError = err.Error()
	s.state.ErrorCount++
	s.state.mu.Unlock()

	s.metrics.RecordSyncError()

	// Record Prometheus metrics
	s.mu.RLock()
	promMetrics := s.promMetrics
	s.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGitOpsSync(s.config.SourcePath, "failed", duration)
		promMetrics.RecordGitOpsSyncError(s.config.SourcePath, categorizeError(err))
	}

	s.emitEvent(&SyncEvent{
		Type:      SyncEventTypeFailed,
		Timestamp: time.Now(),
		Error:     err.Error(),
	})
}

// categorizeError categorizes an error for metrics.
func categorizeError(err error) string {
	errStr := err.Error()
	switch {
	case contains(errStr, "validation"):
		return "validation_failed"
	case contains(errStr, "timeout"):
		return "timeout"
	case contains(errStr, "permission"):
		return "permission_denied"
	case contains(errStr, "not found"), contains(errStr, "does not exist"):
		return "not_found"
	case contains(errStr, "parse"), contains(errStr, "unmarshal"):
		return "parse_error"
	default:
		return "unknown"
	}
}

// contains checks if s contains substr (case insensitive).
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsLower(s, substr))
}

func containsLower(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if equalFoldAt(s, i, substr) {
			return true
		}
	}
	return false
}

func equalFoldAt(s string, i int, substr string) bool {
	for j := 0; j < len(substr); j++ {
		c1, c2 := s[i+j], substr[j]
		if c1 != c2 && toLower(c1) != toLower(c2) {
			return false
		}
	}
	return true
}

func toLower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 32
	}
	return c
}

// watchFiles watches for file changes.
func (s *ConfigSyncer) watchFiles(ctx context.Context) {
	events := s.watcher.Events()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopChan:
			return
		case event, ok := <-events:
			if !ok {
				return
			}

			// Debounce rapid changes
			time.Sleep(100 * time.Millisecond)

			if event.Type == FileEventModified || event.Type == FileEventCreated || event.Type == FileEventDeleted {
				if err := s.Sync(ctx); err != nil {
					// Error already handled in Sync
					continue
				}
			}
		}
	}
}

// periodicSync performs periodic synchronization.
func (s *ConfigSyncer) periodicSync(ctx context.Context) {
	ticker := time.NewTicker(s.config.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopChan:
			return
		case <-ticker.C:
			if err := s.Sync(ctx); err != nil {
				// Error already handled in Sync
				continue
			}
		}
	}
}

// RegisterCallback registers a sync callback.
func (s *ConfigSyncer) RegisterCallback(cb SyncCallback) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.callbacks = append(s.callbacks, cb)
}

// emitEvent emits a sync event to all callbacks.
func (s *ConfigSyncer) emitEvent(event *SyncEvent) {
	s.mu.RLock()
	callbacks := make([]SyncCallback, len(s.callbacks))
	copy(callbacks, s.callbacks)
	s.mu.RUnlock()

	for _, cb := range callbacks {
		go cb(event)
	}
}

// GetState returns the current sync state.
func (s *ConfigSyncer) GetState() *SyncState {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()

	return &SyncState{
		LastSyncTime:   s.state.LastSyncTime,
		LastSyncStatus: s.state.LastSyncStatus,
		LastSyncHash:   s.state.LastSyncHash,
		LastError:      s.state.LastError,
		SyncCount:      s.state.SyncCount,
		ErrorCount:     s.state.ErrorCount,
		RollbackCount:  s.state.RollbackCount,
	}
}

// ForceSync forces an immediate synchronization.
func (s *ConfigSyncer) ForceSync(ctx context.Context) error {
	return s.Sync(ctx)
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (s *ConfigSyncer) SetMetricsCollector(m *observability.NextGenMetrics) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.promMetrics = m
}

// ConfigValidator validates configuration.
type ConfigValidator struct {
	rules []ValidationRule
}

// ValidationRule defines a validation rule.
type ValidationRule func(config map[string]interface{}) error

// NewConfigValidator creates a new config validator.
func NewConfigValidator() *ConfigValidator {
	v := &ConfigValidator{
		rules: make([]ValidationRule, 0),
	}
	v.initDefaultRules()
	return v
}

// initDefaultRules initializes default validation rules.
func (v *ConfigValidator) initDefaultRules() {
	// Rule: node.id must be set
	v.rules = append(v.rules, func(config map[string]interface{}) error {
		if node, ok := config["node"].(map[string]interface{}); ok {
			if _, ok := node["id"]; !ok {
				return fmt.Errorf("node.id is required")
			}
		}
		return nil
	})

	// Rule: listeners must have valid addresses
	v.rules = append(v.rules, func(config map[string]interface{}) error {
		if static, ok := config["static_resources"].(map[string]interface{}); ok {
			if listeners, ok := static["listeners"].([]interface{}); ok {
				for i, l := range listeners {
					if listener, ok := l.(map[string]interface{}); ok {
						if _, ok := listener["address"]; !ok {
							return fmt.Errorf("listener[%d].address is required", i)
						}
					}
				}
			}
		}
		return nil
	})
}

// AddRule adds a validation rule.
func (v *ConfigValidator) AddRule(rule ValidationRule) {
	v.rules = append(v.rules, rule)
}

// Validate validates a configuration.
func (v *ConfigValidator) Validate(config map[string]interface{}) error {
	for _, rule := range v.rules {
		if err := rule(config); err != nil {
			return err
		}
	}
	return nil
}

// ConfigApplier applies configuration.
type ConfigApplier struct {
	config  *SyncerConfig
	handler ApplyHandler
}

// ApplyHandler handles configuration application.
type ApplyHandler func(ctx context.Context, config map[string]interface{}) error

// NewConfigApplier creates a new config applier.
func NewConfigApplier(config *SyncerConfig) *ConfigApplier {
	return &ConfigApplier{
		config: config,
	}
}

// SetHandler sets the apply handler.
func (a *ConfigApplier) SetHandler(handler ApplyHandler) {
	a.handler = handler
}

// Apply applies configuration.
func (a *ConfigApplier) Apply(ctx context.Context, config map[string]interface{}) error {
	if a.handler != nil {
		return a.handler(ctx, config)
	}

	// Default: write to target config file
	if a.config.TargetConfig == "" {
		return nil
	}

	data, err := yaml.Marshal(config)
	if err != nil {
		return fmt.Errorf("marshaling config: %w", err)
	}

	return os.WriteFile(a.config.TargetConfig, data, 0644)
}

// SyncMetrics tracks sync metrics.
type SyncMetrics struct {
	syncs      atomic.Int64
	errors     atomic.Int64
	skipped    atomic.Int64
	totalTime  atomic.Int64
}

// NewSyncMetrics creates new sync metrics.
func NewSyncMetrics() *SyncMetrics {
	return &SyncMetrics{}
}

// RecordSyncStart records a sync start.
func (m *SyncMetrics) RecordSyncStart() {
	m.syncs.Add(1)
}

// RecordSyncComplete records a sync completion.
func (m *SyncMetrics) RecordSyncComplete(duration time.Duration) {
	m.totalTime.Add(duration.Milliseconds())
}

// RecordSyncError records a sync error.
func (m *SyncMetrics) RecordSyncError() {
	m.errors.Add(1)
}

// RecordSyncSkipped records a skipped sync.
func (m *SyncMetrics) RecordSyncSkipped() {
	m.skipped.Add(1)
}

// GetStats returns sync statistics.
func (m *SyncMetrics) GetStats() map[string]int64 {
	syncs := m.syncs.Load()
	avgTime := int64(0)
	if syncs > 0 {
		avgTime = m.totalTime.Load() / syncs
	}

	return map[string]int64{
		"total_syncs":   syncs,
		"errors":        m.errors.Load(),
		"skipped":       m.skipped.Load(),
		"avg_time_ms":   avgTime,
	}
}

// FileWatcher watches for file changes.
type FileWatcher struct {
	path           string
	watchPatterns  []string
	ignorePatterns []string
	events         chan *FileEvent
	stopChan       chan struct{}
	running        atomic.Bool
}

// FileEvent represents a file change event.
type FileEvent struct {
	Type      FileEventType
	Path      string
	Timestamp time.Time
}

// FileEventType categorizes file events.
type FileEventType string

const (
	FileEventCreated  FileEventType = "created"
	FileEventModified FileEventType = "modified"
	FileEventDeleted  FileEventType = "deleted"
)

// NewFileWatcher creates a new file watcher.
func NewFileWatcher(path string, watchPatterns, ignorePatterns []string) (*FileWatcher, error) {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil, fmt.Errorf("path does not exist: %s", path)
	}

	return &FileWatcher{
		path:           path,
		watchPatterns:  watchPatterns,
		ignorePatterns: ignorePatterns,
		events:         make(chan *FileEvent, 100),
		stopChan:       make(chan struct{}),
	}, nil
}

// Start starts watching for file changes.
func (w *FileWatcher) Start() error {
	if w.running.Load() {
		return nil
	}
	w.running.Store(true)

	go w.watchLoop()
	return nil
}

// Stop stops watching.
func (w *FileWatcher) Stop() {
	if !w.running.Load() {
		return
	}
	w.running.Store(false)
	close(w.stopChan)
}

// Events returns the events channel.
func (w *FileWatcher) Events() <-chan *FileEvent {
	return w.events
}

// watchLoop polls for file changes.
func (w *FileWatcher) watchLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	lastModTimes := make(map[string]time.Time)

	for {
		select {
		case <-w.stopChan:
			return
		case <-ticker.C:
			currentFiles := make(map[string]bool)

			err := filepath.Walk(w.path, func(path string, info os.FileInfo, err error) error {
				if err != nil || info.IsDir() {
					return nil
				}

				name := info.Name()
				if !w.matchesPatterns(name) {
					return nil
				}

				currentFiles[path] = true

				lastMod, exists := lastModTimes[path]
				if !exists {
					lastModTimes[path] = info.ModTime()
					w.events <- &FileEvent{
						Type:      FileEventCreated,
						Path:      path,
						Timestamp: time.Now(),
					}
				} else if info.ModTime().After(lastMod) {
					lastModTimes[path] = info.ModTime()
					w.events <- &FileEvent{
						Type:      FileEventModified,
						Path:      path,
						Timestamp: time.Now(),
					}
				}

				return nil
			})

			if err != nil {
				continue
			}

			// Check for deleted files
			for path := range lastModTimes {
				if !currentFiles[path] {
					delete(lastModTimes, path)
					w.events <- &FileEvent{
						Type:      FileEventDeleted,
						Path:      path,
						Timestamp: time.Now(),
					}
				}
			}
		}
	}
}

// matchesPatterns checks if a filename matches watch patterns.
func (w *FileWatcher) matchesPatterns(name string) bool {
	for _, pattern := range w.ignorePatterns {
		if matched, _ := filepath.Match(pattern, name); matched {
			return false
		}
	}

	for _, pattern := range w.watchPatterns {
		if matched, _ := filepath.Match(pattern, name); matched {
			return true
		}
	}

	return false
}
