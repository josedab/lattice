package wasm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// PluginManager manages Wasm plugins with hot-reload support.
type PluginManager struct {
	runtime      *Runtime
	plugins      map[string]*Plugin
	watchedPaths map[string]time.Time // path -> last modified time
	mu           sync.RWMutex
	watchStop    chan struct{}
	watchWg      sync.WaitGroup
	logger       *observability.Logger
}

// Plugin represents a loaded Wasm plugin.
type Plugin struct {
	Name        string
	Path        string
	Config      map[string]string
	LoadedAt    time.Time
	LastReload  time.Time
	HotReload   bool
	Description string
	Version     string
}

// PluginInfo provides information about a loaded plugin.
type PluginInfo struct {
	Name        string            `json:"name"`
	Path        string            `json:"path"`
	Config      map[string]string `json:"config,omitempty"`
	LoadedAt    time.Time         `json:"loaded_at"`
	LastReload  time.Time         `json:"last_reload,omitempty"`
	HotReload   bool              `json:"hot_reload"`
	Description string            `json:"description,omitempty"`
	Version     string            `json:"version,omitempty"`
}

// NewPluginManager creates a new plugin manager.
func NewPluginManager(ctx context.Context) (*PluginManager, error) {
	return NewPluginManagerWithLogger(ctx, nil)
}

// NewPluginManagerWithLogger creates a new plugin manager with a specific logger.
func NewPluginManagerWithLogger(ctx context.Context, logger *observability.Logger) (*PluginManager, error) {
	runtime, err := NewRuntime(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating wasm runtime: %w", err)
	}

	if logger == nil {
		logger = observability.NewLogger(observability.LevelInfo)
	}

	pm := &PluginManager{
		runtime:      runtime,
		plugins:      make(map[string]*Plugin),
		watchedPaths: make(map[string]time.Time),
		watchStop:    make(chan struct{}),
		logger:       logger,
	}

	return pm, nil
}

// LoadPlugin loads a Wasm plugin from file.
func (pm *PluginManager) LoadPlugin(name, path string, config map[string]string, hotReload bool) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// Check if already loaded
	if _, exists := pm.plugins[name]; exists {
		return fmt.Errorf("plugin %s already loaded", name)
	}

	// Resolve absolute path
	absPath, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolving path: %w", err)
	}

	// Get file info for modification tracking
	info, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("stat plugin file: %w", err)
	}

	// Load into runtime
	moduleConfig := &ModuleConfig{
		Name:        name,
		Path:        absPath,
		Environment: config,
	}

	if err := pm.runtime.LoadModule(moduleConfig); err != nil {
		return fmt.Errorf("loading module: %w", err)
	}

	plugin := &Plugin{
		Name:       name,
		Path:       absPath,
		Config:     config,
		LoadedAt:   time.Now(),
		HotReload:  hotReload,
	}

	pm.plugins[name] = plugin

	// Track for hot-reload if enabled
	if hotReload {
		pm.watchedPaths[absPath] = info.ModTime()
	}

	return nil
}

// UnloadPlugin unloads a plugin by name.
func (pm *PluginManager) UnloadPlugin(name string) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	plugin, exists := pm.plugins[name]
	if !exists {
		return fmt.Errorf("plugin %s not found", name)
	}

	if err := pm.runtime.UnloadModule(name); err != nil {
		return fmt.Errorf("unloading module: %w", err)
	}

	// Stop watching
	delete(pm.watchedPaths, plugin.Path)
	delete(pm.plugins, name)

	return nil
}

// ReloadPlugin reloads a plugin from its file.
func (pm *PluginManager) ReloadPlugin(name string) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	plugin, exists := pm.plugins[name]
	if !exists {
		return fmt.Errorf("plugin %s not found", name)
	}

	if err := pm.runtime.ReloadModule(name); err != nil {
		return fmt.Errorf("reloading module: %w", err)
	}

	plugin.LastReload = time.Now()

	// Update watched path modification time
	if plugin.HotReload {
		if info, err := os.Stat(plugin.Path); err == nil {
			pm.watchedPaths[plugin.Path] = info.ModTime()
		}
	}

	return nil
}

// GetPlugin returns plugin info by name.
func (pm *PluginManager) GetPlugin(name string) (*PluginInfo, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	plugin, exists := pm.plugins[name]
	if !exists {
		return nil, fmt.Errorf("plugin %s not found", name)
	}

	return &PluginInfo{
		Name:        plugin.Name,
		Path:        plugin.Path,
		Config:      plugin.Config,
		LoadedAt:    plugin.LoadedAt,
		LastReload:  plugin.LastReload,
		HotReload:   plugin.HotReload,
		Description: plugin.Description,
		Version:     plugin.Version,
	}, nil
}

// ListPlugins returns info about all loaded plugins.
func (pm *PluginManager) ListPlugins() []PluginInfo {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	plugins := make([]PluginInfo, 0, len(pm.plugins))
	for _, p := range pm.plugins {
		plugins = append(plugins, PluginInfo{
			Name:        p.Name,
			Path:        p.Path,
			Config:      p.Config,
			LoadedAt:    p.LoadedAt,
			LastReload:  p.LastReload,
			HotReload:   p.HotReload,
			Description: p.Description,
			Version:     p.Version,
		})
	}

	return plugins
}

// GetModule returns the underlying module for creating filters.
func (pm *PluginManager) GetModule(name string) (*Module, error) {
	return pm.runtime.GetModule(name)
}

// GetRuntime returns the underlying Wasm runtime.
func (pm *PluginManager) GetRuntime() *Runtime {
	return pm.runtime
}

// CreateFilter creates a WasmFilter for a loaded plugin.
func (pm *PluginManager) CreateFilter(pluginName string, config map[string]string) (*WasmFilter, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	plugin, exists := pm.plugins[pluginName]
	if !exists {
		return nil, fmt.Errorf("plugin %s not found", pluginName)
	}

	module, err := pm.runtime.GetModule(pluginName)
	if err != nil {
		return nil, fmt.Errorf("getting module: %w", err)
	}

	// Merge plugin config with filter-specific config
	mergedConfig := make(map[string]string)
	for k, v := range plugin.Config {
		mergedConfig[k] = v
	}
	for k, v := range config {
		mergedConfig[k] = v
	}

	return NewWasmFilter(pluginName, module, pm.runtime, mergedConfig), nil
}

// StartHotReload starts watching for plugin file changes.
func (pm *PluginManager) StartHotReload(interval time.Duration) {
	pm.watchWg.Add(1)
	go pm.watchLoop(interval)
}

// StopHotReload stops the hot-reload watcher.
func (pm *PluginManager) StopHotReload() {
	close(pm.watchStop)
	pm.watchWg.Wait()
}

// watchLoop periodically checks for plugin file changes.
func (pm *PluginManager) watchLoop(interval time.Duration) {
	defer pm.watchWg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-pm.watchStop:
			return
		case <-ticker.C:
			pm.checkForChanges()
		}
	}
}

// checkForChanges checks if any watched plugin files have changed.
func (pm *PluginManager) checkForChanges() {
	pm.mu.RLock()
	pathsToCheck := make(map[string]time.Time, len(pm.watchedPaths))
	pathToPlugin := make(map[string]string)
	for path, mtime := range pm.watchedPaths {
		pathsToCheck[path] = mtime
	}
	for name, plugin := range pm.plugins {
		if plugin.HotReload {
			pathToPlugin[plugin.Path] = name
		}
	}
	pm.mu.RUnlock()

	for path, lastMtime := range pathsToCheck {
		info, err := os.Stat(path)
		if err != nil {
			pm.logger.Warn("failed to stat plugin file for hot-reload", map[string]any{
				"path":  path,
				"error": err.Error(),
			})
			continue
		}

		if info.ModTime().After(lastMtime) {
			pluginName := pathToPlugin[path]
			if pluginName != "" {
				if err := pm.ReloadPlugin(pluginName); err != nil {
					pm.logger.Error("failed to hot-reload plugin", map[string]any{
						"plugin": pluginName,
						"path":   path,
						"error":  err.Error(),
					})
				} else {
					pm.logger.Info("hot-reloaded plugin", map[string]any{
						"plugin": pluginName,
						"path":   path,
					})
				}
			}
		}
	}
}

// Close shuts down the plugin manager and runtime.
func (pm *PluginManager) Close() error {
	pm.StopHotReload()
	return pm.runtime.Close()
}
