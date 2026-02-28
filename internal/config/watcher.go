package config

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"sync"
	"time"
)

// WatcherCallback is called when the configuration file changes.
// It receives the new config and the old config for comparison.
type WatcherCallback func(newCfg, oldCfg *Config)

// Watcher monitors a configuration file for changes and triggers
// callbacks when the file is modified.
type Watcher struct {
	path        string
	interval    time.Duration
	callbacks   []WatcherCallback
	lastHash    [sha256.Size]byte
	lastConfig  *Config
	logger      watcherLogger
	mu          sync.RWMutex
	reloadCount int64
	lastReload  time.Time
	lastError   error
	lastErrorAt time.Time
}

type watcherLogger interface {
	Info(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopWatcherLogger struct{}

func (noopWatcherLogger) Info(_ string, _ ...map[string]any)  {}
func (noopWatcherLogger) Error(_ string, _ ...map[string]any) {}

// WatcherConfig configures the config file watcher.
type WatcherConfig struct {
	// Path to the YAML configuration file
	Path string

	// PollInterval is how often to check for changes (default: 5s)
	PollInterval time.Duration
}

// NewWatcher creates a config file watcher.
func NewWatcher(cfg *WatcherConfig) (*Watcher, error) {
	if cfg == nil || cfg.Path == "" {
		return nil, fmt.Errorf("config path is required")
	}

	interval := cfg.PollInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}

	// Read initial config and hash
	data, err := os.ReadFile(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	initialConfig, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("parsing initial config: %w", err)
	}

	return &Watcher{
		path:       cfg.Path,
		interval:   interval,
		lastHash:   sha256.Sum256(data),
		lastConfig: initialConfig,
		logger:     noopWatcherLogger{},
	}, nil
}

// SetLogger sets the structured logger for the watcher.
func (w *Watcher) SetLogger(l watcherLogger) {
	if l != nil {
		w.logger = l
	}
}

// OnChange registers a callback for config changes.
func (w *Watcher) OnChange(cb WatcherCallback) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.callbacks = append(w.callbacks, cb)
}

// Start begins watching the config file. Blocks until ctx is cancelled.
func (w *Watcher) Start(ctx context.Context) error {
	w.logger.Info("starting config file watcher", map[string]any{
		"path":     w.path,
		"interval": w.interval.String(),
	})

	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			w.check()
		}
	}
}

// check reads the config file and triggers callbacks if changed.
func (w *Watcher) check() {
	data, err := os.ReadFile(w.path)
	if err != nil {
		w.mu.Lock()
		w.lastError = err
		w.lastErrorAt = time.Now()
		w.mu.Unlock()
		w.logger.Error("failed to read config file", map[string]any{"error": err.Error()})
		return
	}

	hash := sha256.Sum256(data)

	w.mu.RLock()
	changed := hash != w.lastHash
	w.mu.RUnlock()

	if !changed {
		return
	}

	newConfig, err := Parse(data)
	if err != nil {
		w.mu.Lock()
		w.lastError = err
		w.lastErrorAt = time.Now()
		w.mu.Unlock()
		w.logger.Error("config file changed but failed to parse", map[string]any{"error": err.Error()})
		return
	}

	// Validate semantically
	result := Validate(newConfig)
	if !result.IsValid() {
		w.mu.Lock()
		w.lastError = fmt.Errorf("validation failed: %s", result.String())
		w.lastErrorAt = time.Now()
		w.mu.Unlock()
		w.logger.Error("config file changed but failed validation", map[string]any{"errors": result.String()})
		return
	}

	// Update state
	w.mu.Lock()
	oldConfig := w.lastConfig
	w.lastHash = hash
	w.lastConfig = newConfig
	w.reloadCount++
	w.lastReload = time.Now()
	w.lastError = nil
	callbacks := make([]WatcherCallback, len(w.callbacks))
	copy(callbacks, w.callbacks)
	w.mu.Unlock()

	w.logger.Info("config file changed, applying new configuration", map[string]any{
		"reload_count": w.reloadCount,
	})

	// Notify callbacks
	for _, cb := range callbacks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					w.logger.Error("config watcher callback panicked", map[string]any{
						"panic": fmt.Sprintf("%v", r),
					})
				}
			}()
			cb(newConfig, oldConfig)
		}()
	}
}

// Stats returns watcher statistics.
func (w *Watcher) Stats() WatcherStats {
	w.mu.RLock()
	defer w.mu.RUnlock()

	stats := WatcherStats{
		Path:        w.path,
		Interval:    w.interval,
		ReloadCount: w.reloadCount,
		LastReload:  w.lastReload,
	}
	if w.lastError != nil {
		errStr := w.lastError.Error()
		stats.LastError = &errStr
		stats.LastErrorAt = w.lastErrorAt
	}
	return stats
}

// WatcherStats contains config watcher statistics.
type WatcherStats struct {
	Path        string        `json:"path"`
	Interval    time.Duration `json:"interval"`
	ReloadCount int64         `json:"reload_count"`
	LastReload  time.Time     `json:"last_reload,omitempty"`
	LastError   *string       `json:"last_error,omitempty"`
	LastErrorAt time.Time     `json:"last_error_at,omitempty"`
}
