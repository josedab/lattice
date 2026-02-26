package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewWatcher_RequiresPath(t *testing.T) {
	_, err := NewWatcher(nil)
	if err == nil {
		t.Error("expected error for nil config")
	}

	_, err = NewWatcher(&WatcherConfig{})
	if err == nil {
		t.Error("expected error for empty path")
	}
}

func TestNewWatcher_RequiresValidFile(t *testing.T) {
	_, err := NewWatcher(&WatcherConfig{Path: "/nonexistent/path.yaml"})
	if err == nil {
		t.Error("expected error for nonexistent file")
	}
}

func TestNewWatcher_LoadsInitialConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	configYAML := `
node:
  id: test-node
  cluster: test-cluster
admin:
  address: ":15000"
`
	if err := os.WriteFile(cfgPath, []byte(configYAML), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if w == nil {
		t.Fatal("expected non-nil watcher")
	}
}

func TestWatcher_DetectsChanges(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	initialYAML := "node:\n  id: node-v1\n  cluster: test-cluster\nadmin:\n  address: \":15000\"\n"
	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var mu sync.Mutex
	var gotNew, gotOld *Config
	callCount := 0

	w.OnChange(func(newCfg, oldCfg *Config) {
		mu.Lock()
		gotNew = newCfg
		gotOld = oldCfg
		callCount++
		mu.Unlock()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go w.Start(ctx)

	// Wait for watcher to start
	time.Sleep(100 * time.Millisecond)

	// Modify config
	updatedYAML := "node:\n  id: node-v2\n  cluster: test-cluster\nadmin:\n  address: \":15000\"\n"
	if err := os.WriteFile(cfgPath, []byte(updatedYAML), 0644); err != nil {
		t.Fatal(err)
	}

	// Wait for detection
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if callCount == 0 {
		t.Fatal("expected callback to be called")
	}
	if gotNew == nil || gotOld == nil {
		t.Fatal("expected both new and old config")
	}
	if gotNew.Node.ID != "node-v2" {
		t.Errorf("expected new node ID 'node-v2', got %q", gotNew.Node.ID)
	}
	if gotOld.Node.ID != "node-v1" {
		t.Errorf("expected old node ID 'node-v1', got %q", gotOld.Node.ID)
	}
}

func TestWatcher_IgnoresInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	validYAML := `
node:
  id: node-v1
  cluster: test-cluster
admin:
  address: ":15000"
`
	if err := os.WriteFile(cfgPath, []byte(validYAML), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	callCount := 0
	w.OnChange(func(_, _ *Config) {
		callCount++
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	go w.Start(ctx)
	time.Sleep(100 * time.Millisecond)

	// Write invalid YAML
	if err := os.WriteFile(cfgPath, []byte("{{invalid yaml"), 0644); err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)

	if callCount != 0 {
		t.Error("callback should not be called for invalid config")
	}

	// Check error is recorded
	stats := w.Stats()
	if stats.LastError == nil {
		t.Error("expected last error to be set")
	}
}

func TestWatcher_NoCallbackOnSameContent(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	yaml := "node:\n  id: test-node\n  cluster: test-cluster\nadmin:\n  address: \":15000\"\n"
	if err := os.WriteFile(cfgPath, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	callCount := 0
	w.OnChange(func(_, _ *Config) {
		callCount++
	})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	go w.Start(ctx)

	// Don't modify the file — just let the watcher poll several times
	time.Sleep(300 * time.Millisecond)

	if callCount != 0 {
		t.Error("callback should not be called when file hasn't changed")
	}
}

func TestWatcher_Stats(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	yaml := `
node:
  id: test-node
  cluster: test-cluster
admin:
  address: ":15000"
`
	if err := os.WriteFile(cfgPath, []byte(yaml), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	stats := w.Stats()
	if stats.Path != cfgPath {
		t.Errorf("expected path %q, got %q", cfgPath, stats.Path)
	}
	if stats.ReloadCount != 0 {
		t.Errorf("expected 0 reloads, got %d", stats.ReloadCount)
	}
}

func TestWatcher_RejectsFailedValidation(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	validYAML := `
node:
  id: test-node
  cluster: test-cluster
admin:
  address: ":15000"
static_resources:
  listeners:
    - name: http
      address: "0.0.0.0"
      port: 8080
`
	if err := os.WriteFile(cfgPath, []byte(validYAML), 0644); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(&WatcherConfig{
		Path:         cfgPath,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	callCount := 0
	w.OnChange(func(_, _ *Config) {
		callCount++
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	go w.Start(ctx)
	time.Sleep(100 * time.Millisecond)

	// Write config with validation error (duplicate listener ports)
	invalidYAML := `
node:
  id: test-node
  cluster: test-cluster
admin:
  address: ":15000"
static_resources:
  listeners:
    - name: http1
      address: "0.0.0.0"
      port: 8080
    - name: http2
      address: "0.0.0.0"
      port: 8080
`
	if err := os.WriteFile(cfgPath, []byte(invalidYAML), 0644); err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)

	if callCount != 0 {
		t.Error("callback should not be called for config with validation errors")
	}

	stats := w.Stats()
	if stats.LastError == nil {
		t.Error("expected last error to be set for validation failure")
	}
	if !strings.Contains(*stats.LastError, "port") {
		t.Errorf("expected port conflict error, got: %s", *stats.LastError)
	}
}
