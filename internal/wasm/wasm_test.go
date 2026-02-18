package wasm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/lattice-proxy/lattice/pkg/types"
	"github.com/tetratelabs/wazero/api"
)

// TestPluginContext tests the plugin context functionality.
func TestPluginContext(t *testing.T) {
	pc := &PluginContext{
		RequestMethod:  "GET",
		RequestPath:    "/api/test",
		RequestHeaders: map[string]string{"Content-Type": "application/json"},
		Config:         map[string]string{"key": "value"},
	}

	ctx := WithPluginContext(context.Background(), pc)
	retrieved := GetPluginContext(ctx)

	if retrieved == nil {
		t.Fatal("expected plugin context, got nil")
	}

	if retrieved.RequestMethod != "GET" {
		t.Errorf("expected method GET, got %s", retrieved.RequestMethod)
	}

	if retrieved.RequestPath != "/api/test" {
		t.Errorf("expected path /api/test, got %s", retrieved.RequestPath)
	}
}

// TestPluginContextModification tests that plugin context can be modified.
func TestPluginContextModification(t *testing.T) {
	pc := &PluginContext{
		RequestHeaders:  map[string]string{},
		ResponseHeaders: map[string]string{},
	}

	// Simulate header modification
	pc.RequestHeaders["X-Custom"] = "test"
	pc.ResponseStatus = 200
	pc.ResponseHeaders["X-Response"] = "ok"

	if pc.RequestHeaders["X-Custom"] != "test" {
		t.Error("request header not set")
	}

	if pc.ResponseStatus != 200 {
		t.Error("response status not set")
	}
}

// TestSharedData tests the shared data store.
func TestSharedData(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	sd := runtime.SharedData()

	// Set some data
	sd.mu.Lock()
	sd.data["test-key"] = []byte("test-value")
	sd.mu.Unlock()

	// Read it back
	sd.mu.RLock()
	val, ok := sd.data["test-key"]
	sd.mu.RUnlock()

	if !ok {
		t.Fatal("expected to find test-key")
	}

	if string(val) != "test-value" {
		t.Errorf("expected test-value, got %s", string(val))
	}

	// Test clear
	runtime.ClearSharedData()
	sd.mu.RLock()
	_, ok = sd.data["test-key"]
	sd.mu.RUnlock()

	if ok {
		t.Error("expected key to be cleared after ClearSharedData")
	}
}

// TestExtractHeaders tests header extraction.
func TestExtractHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("Authorization", "Bearer token123")
	h.Add("Accept", "text/html")
	h.Add("Accept", "application/json") // Multiple values

	extracted := extractHeaders(h)

	if extracted["Content-Type"] != "application/json" {
		t.Errorf("expected application/json, got %s", extracted["Content-Type"])
	}

	if extracted["Authorization"] != "Bearer token123" {
		t.Errorf("expected Bearer token123, got %s", extracted["Authorization"])
	}

	// Should only get first Accept value
	if extracted["Accept"] != "text/html" {
		t.Errorf("expected text/html (first value), got %s", extracted["Accept"])
	}
}

// TestApplyHeadersToRequest tests applying headers back to request.
func TestApplyHeadersToRequest(t *testing.T) {
	req := httptest.NewRequest("GET", "/test", nil)

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
		"X-Another":       "another-value",
	}

	applyHeadersToRequest(headers, req)

	if req.Header.Get("X-Custom-Header") != "custom-value" {
		t.Error("header not applied to request")
	}

	if req.Header.Get("X-Another") != "another-value" {
		t.Error("header not applied to request")
	}
}

// TestApplyHeadersToResponse tests applying headers back to response.
func TestApplyHeadersToResponse(t *testing.T) {
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}

	headers := map[string]string{
		"X-Custom-Header": "custom-value",
	}

	applyHeadersToResponse(headers, resp)

	if resp.Header.Get("X-Custom-Header") != "custom-value" {
		t.Error("header not applied to response")
	}
}

// BenchmarkPluginContext benchmarks plugin context operations.
func BenchmarkPluginContext(b *testing.B) {
	pc := &PluginContext{
		RequestMethod:   "GET",
		RequestPath:     "/api/test",
		RequestHeaders:  make(map[string]string),
		ResponseHeaders: make(map[string]string),
		Config:          make(map[string]string),
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ctx := WithPluginContext(context.Background(), pc)
		_ = GetPluginContext(ctx)
	}
}

// BenchmarkExtractHeaders benchmarks header extraction.
func BenchmarkExtractHeaders(b *testing.B) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("Authorization", "Bearer token123")
	h.Set("X-Request-ID", "abc123")
	h.Set("User-Agent", "test-agent")
	h.Set("Accept", "application/json")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		extractHeaders(h)
	}
}

// MockWasmFilter is a mock filter for testing integration.
type MockWasmFilter struct {
	name             string
	onRequestCalled  bool
	onResponseCalled bool
	returnStatus     types.FilterStatus
}

func (f *MockWasmFilter) Name() string {
	return f.name
}

func (f *MockWasmFilter) OnRequest(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	f.onRequestCalled = true
	return f.returnStatus
}

func (f *MockWasmFilter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	f.onResponseCalled = true
	return f.returnStatus
}

// TestMockWasmFilterIntegration tests mock filter integration.
func TestMockWasmFilterIntegration(t *testing.T) {
	filter := &MockWasmFilter{
		name:         "test-wasm-filter",
		returnStatus: types.FilterContinue,
	}

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	if !filter.onRequestCalled {
		t.Error("OnRequest not called")
	}
}

// TestRuntime_NewRuntime tests runtime creation.
func TestRuntime_NewRuntime(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	if runtime.runtime == nil {
		t.Error("expected runtime to be initialized")
	}

	if runtime.modules == nil {
		t.Error("expected modules map to be initialized")
	}

	// Check that ListModules returns empty
	modules := runtime.ListModules()
	if len(modules) != 0 {
		t.Errorf("expected 0 modules, got %d", len(modules))
	}
}

// TestRuntime_LoadModuleFromBytes tests loading modules from bytes.
func TestRuntime_LoadModuleFromBytes(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test with invalid wasm bytes (should fail)
	err = runtime.LoadModuleFromBytes("invalid", []byte("not valid wasm"), nil)
	if err == nil {
		t.Error("expected error loading invalid wasm bytes")
	}

	// Test loading duplicate module name
	// First we need a valid minimal wasm module - use empty bytes which will fail
	err = runtime.LoadModuleFromBytes("test1", []byte{}, nil)
	if err == nil {
		// If somehow succeeded, test duplicate
		err = runtime.LoadModuleFromBytes("test1", []byte{}, nil)
		if err == nil {
			t.Error("expected error loading duplicate module name")
		}
	}
}

// TestRuntime_GetModule tests module retrieval.
func TestRuntime_GetModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test getting non-existent module
	_, err = runtime.GetModule("nonexistent")
	if err == nil {
		t.Error("expected error getting non-existent module")
	}
}

// TestRuntime_UnloadModule tests module unloading.
func TestRuntime_UnloadModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test unloading non-existent module
	err = runtime.UnloadModule("nonexistent")
	if err == nil {
		t.Error("expected error unloading non-existent module")
	}
}

// TestRuntime_LoadModule tests loading module from file.
func TestRuntime_LoadModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test with non-existent file
	config := &ModuleConfig{
		Name: "test",
		Path: "/nonexistent/path/to/module.wasm",
	}
	err = runtime.LoadModule(config)
	if err == nil {
		t.Error("expected error loading from non-existent file")
	}
}

// TestRuntime_ReloadModule tests module reloading.
func TestRuntime_ReloadModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test reloading non-existent module
	err = runtime.ReloadModule("nonexistent")
	if err == nil {
		t.Error("expected error reloading non-existent module")
	}
}

// TestPluginManager_Creation tests plugin manager creation.
func TestPluginManager_Creation(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	if pm.runtime == nil {
		t.Error("expected runtime to be initialized")
	}

	if pm.plugins == nil {
		t.Error("expected plugins map to be initialized")
	}

	// Test ListPlugins returns empty
	plugins := pm.ListPlugins()
	if len(plugins) != 0 {
		t.Errorf("expected 0 plugins, got %d", len(plugins))
	}
}

// TestPluginManager_LoadPlugin tests plugin loading.
func TestPluginManager_LoadPlugin(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Test loading non-existent file
	err = pm.LoadPlugin("test", "/nonexistent/module.wasm", nil, false)
	if err == nil {
		t.Error("expected error loading non-existent plugin")
	}
}

// TestPluginManager_UnloadPlugin tests plugin unloading.
func TestPluginManager_UnloadPlugin(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Test unloading non-existent plugin
	err = pm.UnloadPlugin("nonexistent")
	if err == nil {
		t.Error("expected error unloading non-existent plugin")
	}
}

// TestPluginManager_ReloadPlugin tests plugin reloading.
func TestPluginManager_ReloadPlugin(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Test reloading non-existent plugin
	err = pm.ReloadPlugin("nonexistent")
	if err == nil {
		t.Error("expected error reloading non-existent plugin")
	}
}

// TestPluginManager_GetPlugin tests getting plugin info.
func TestPluginManager_GetPlugin(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Test getting non-existent plugin
	_, err = pm.GetPlugin("nonexistent")
	if err == nil {
		t.Error("expected error getting non-existent plugin")
	}
}

// TestPluginManager_CreateFilter tests filter creation.
func TestPluginManager_CreateFilter(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Test creating filter for non-existent plugin
	_, err = pm.CreateFilter("nonexistent", nil)
	if err == nil {
		t.Error("expected error creating filter for non-existent plugin")
	}
}

// TestPluginManager_HotReload tests hot reload start/stop.
func TestPluginManager_HotReload(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}

	// Test starting and stopping hot reload
	pm.StartHotReload(100 * time.Millisecond)
	time.Sleep(50 * time.Millisecond)

	// Close will call StopHotReload, so we don't call it separately
	err = pm.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestInstancePool tests the instance pool operations.
func TestInstancePool(t *testing.T) {
	// Create a minimal module structure for testing pool logic
	module := &Module{
		name: "test-module",
	}

	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	pool := newInstancePool(module, runtime, 5)

	if pool.maxSize != 5 {
		t.Errorf("expected maxSize 5, got %d", pool.maxSize)
	}

	// Pool close should work even when empty
	err = pool.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestSharedDataConcurrency tests concurrent access to shared data.
func TestSharedDataConcurrency(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	sd := runtime.SharedData()

	var wg sync.WaitGroup
	numGoroutines := 100
	numOps := 100

	// Concurrent writes
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := "key"
				value := []byte("value")
				sd.mu.Lock()
				sd.data[key] = value
				sd.mu.Unlock()
			}
		}(i)
	}

	// Concurrent reads
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := "key"
				sd.mu.RLock()
				_ = sd.data[key]
				sd.mu.RUnlock()
			}
		}(i)
	}

	wg.Wait()
}

// TestPluginContextNilCheck tests nil plugin context handling.
func TestPluginContextNilCheck(t *testing.T) {
	ctx := context.Background()
	pc := GetPluginContext(ctx)
	if pc != nil {
		t.Error("expected nil plugin context from empty context")
	}
}

// TestSharedDataIsolation tests that different runtimes have isolated shared data.
func TestSharedDataIsolation(t *testing.T) {
	ctx := context.Background()

	// Create two runtimes
	runtime1, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime 1 failed: %v", err)
	}
	defer runtime1.Close()

	runtime2, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime 2 failed: %v", err)
	}
	defer runtime2.Close()

	// Set data in runtime1
	sd1 := runtime1.SharedData()
	sd1.mu.Lock()
	sd1.data["test-key"] = []byte("value-from-runtime1")
	sd1.mu.Unlock()

	// Set different data in runtime2
	sd2 := runtime2.SharedData()
	sd2.mu.Lock()
	sd2.data["test-key"] = []byte("value-from-runtime2")
	sd2.mu.Unlock()

	// Verify data is isolated
	sd1.mu.RLock()
	val1 := sd1.data["test-key"]
	sd1.mu.RUnlock()

	sd2.mu.RLock()
	val2 := sd2.data["test-key"]
	sd2.mu.RUnlock()

	if string(val1) != "value-from-runtime1" {
		t.Errorf("runtime1 should have its own value, got %s", string(val1))
	}

	if string(val2) != "value-from-runtime2" {
		t.Errorf("runtime2 should have its own value, got %s", string(val2))
	}

	// Verify clearing one runtime doesn't affect another
	runtime1.ClearSharedData()

	sd1.mu.RLock()
	_, ok := sd1.data["test-key"]
	sd1.mu.RUnlock()

	if ok {
		t.Error("runtime1 data should be cleared")
	}

	sd2.mu.RLock()
	val2After := sd2.data["test-key"]
	sd2.mu.RUnlock()

	if string(val2After) != "value-from-runtime2" {
		t.Errorf("runtime2 data should be unaffected, got %s", string(val2After))
	}
}

// TestWithSharedDataContext tests the WithSharedData context function.
func TestWithSharedDataContext(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	sd := runtime.SharedData()
	sd.mu.Lock()
	sd.data["context-key"] = []byte("context-value")
	sd.mu.Unlock()

	// Create context with shared data
	ctxWithSD := WithSharedData(ctx, sd)

	// Verify getSharedData returns the runtime's shared data
	retrievedSD := getSharedData(ctxWithSD)
	if retrievedSD != sd {
		t.Error("expected getSharedData to return runtime's shared data")
	}

	// Verify data is accessible
	retrievedSD.mu.RLock()
	val, ok := retrievedSD.data["context-key"]
	retrievedSD.mu.RUnlock()

	if !ok || string(val) != "context-value" {
		t.Errorf("expected context-value, got %s", string(val))
	}

	// Verify fallback to global when no shared data in context
	globalFallback := getSharedData(context.Background())
	if globalFallback != sharedDataStore {
		t.Error("expected fallback to global sharedDataStore")
	}
}

// TestExtractHeadersMultiValue tests extracting headers with multiple values.
func TestExtractHeadersMultiValue(t *testing.T) {
	h := http.Header{}
	h.Add("Accept-Encoding", "gzip")
	h.Add("Accept-Encoding", "deflate")
	h.Add("Accept-Encoding", "br")

	extracted := extractHeaders(h)

	// Should only get first value
	if extracted["Accept-Encoding"] != "gzip" {
		t.Errorf("expected gzip, got %s", extracted["Accept-Encoding"])
	}
}

// TestExtractHeadersEmpty tests extracting empty headers.
func TestExtractHeadersEmpty(t *testing.T) {
	h := http.Header{}
	extracted := extractHeaders(h)

	if len(extracted) != 0 {
		t.Errorf("expected 0 headers, got %d", len(extracted))
	}
}

// TestApplyHeadersToRequestEmpty tests applying empty headers.
func TestApplyHeadersToRequestEmpty(t *testing.T) {
	req := httptest.NewRequest("GET", "/test", nil)
	originalHeaders := len(req.Header)

	applyHeadersToRequest(map[string]string{}, req)

	if len(req.Header) != originalHeaders {
		t.Error("headers should not have changed")
	}
}

// TestApplyHeadersToResponseEmpty tests applying empty headers to response.
func TestApplyHeadersToResponseEmpty(t *testing.T) {
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}

	applyHeadersToResponse(map[string]string{}, resp)

	if len(resp.Header) != 0 {
		t.Error("headers should be empty")
	}
}

// TestModuleConfig tests ModuleConfig structure.
func TestModuleConfig(t *testing.T) {
	config := &ModuleConfig{
		Name:         "test-module",
		Path:         "/path/to/module.wasm",
		MemoryPages:  256,
		AllowedHosts: []string{"example.com"},
		Environment:  map[string]string{"key": "value"},
	}

	if config.Name != "test-module" {
		t.Errorf("expected name test-module, got %s", config.Name)
	}

	if config.MemoryPages != 256 {
		t.Errorf("expected 256 pages, got %d", config.MemoryPages)
	}
}

// TestPluginInfo tests PluginInfo structure.
func TestPluginInfo(t *testing.T) {
	now := time.Now()
	info := &PluginInfo{
		Name:        "test-plugin",
		Path:        "/path/to/plugin.wasm",
		Config:      map[string]string{"key": "value"},
		LoadedAt:    now,
		LastReload:  now,
		HotReload:   true,
		Description: "Test plugin",
		Version:     "1.0.0",
	}

	if info.Name != "test-plugin" {
		t.Errorf("expected name test-plugin, got %s", info.Name)
	}

	if !info.HotReload {
		t.Error("expected HotReload to be true")
	}
}

// TestWasmFilterName tests WasmFilter.Name method.
func TestWasmFilterName(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test"}
	filter := NewWasmFilter("my-filter", module, runtime, nil)

	if filter.Name() != "my-filter" {
		t.Errorf("expected name my-filter, got %s", filter.Name())
	}
}

// TestWasmFilterConfig tests WasmFilter with config.
func TestWasmFilterConfig(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test"}
	config := map[string]string{"key": "value", "another": "config"}
	filter := NewWasmFilter("my-filter", module, runtime, config)
	defer filter.Close()

	// Verify filter was created with correct config
	if filter.name != "my-filter" {
		t.Errorf("expected name my-filter, got %s", filter.name)
	}
	if filter.config["key"] != "value" {
		t.Errorf("expected config key=value, got %s", filter.config["key"])
	}
}

// TestWasmFilterPoolConfiguration tests pool configuration.
func TestWasmFilterPoolConfiguration(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test"}
	filter := NewWasmFilter("my-filter", module, runtime, nil)
	defer filter.Close()

	// Verify pool was created
	if filter.pool == nil {
		t.Error("expected pool to be initialized")
	}
	if filter.pool.maxSize != 100 {
		t.Errorf("expected pool maxSize 100, got %d", filter.pool.maxSize)
	}
}

// TestWasmFilterClose tests filter cleanup.
func TestWasmFilterClose(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test"}
	filter := NewWasmFilter("my-filter", module, runtime, nil)

	err = filter.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestWasmFilterFactory tests the filter factory.
func TestWasmFilterFactory(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	factory := NewWasmFilterFactory(runtime)

	// Test with missing module config
	_, err = factory.Create(map[string]any{})
	if err == nil {
		t.Error("expected error when module not specified")
	}

	// Test with non-existent module
	_, err = factory.Create(map[string]any{
		"module": "nonexistent",
	})
	if err == nil {
		t.Error("expected error when module not found")
	}
}

// TestLogLevels tests log level constants.
func TestLogLevels(t *testing.T) {
	tests := []struct {
		level    uint32
		expected string
	}{
		{LogLevelTrace, "TRACE"},
		{LogLevelDebug, "DEBUG"},
		{LogLevelInfo, "INFO"},
		{LogLevelWarn, "WARN"},
		{LogLevelError, "ERROR"},
	}

	for _, tt := range tests {
		levelStr := "INFO"
		switch tt.level {
		case LogLevelTrace:
			levelStr = "TRACE"
		case LogLevelDebug:
			levelStr = "DEBUG"
		case LogLevelInfo:
			levelStr = "INFO"
		case LogLevelWarn:
			levelStr = "WARN"
		case LogLevelError:
			levelStr = "ERROR"
		}

		if levelStr != tt.expected {
			t.Errorf("level %d: expected %s, got %s", tt.level, tt.expected, levelStr)
		}
	}
}

// TestPluginManagerGetRuntimeAndModule tests GetRuntime and GetModule.
func TestPluginManagerGetRuntimeAndModule(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// GetRuntime should return the runtime
	runtime := pm.GetRuntime()
	if runtime == nil {
		t.Error("expected runtime, got nil")
	}

	// GetModule for non-existent should fail
	_, err = pm.GetModule("nonexistent")
	if err == nil {
		t.Error("expected error getting non-existent module")
	}
}

// TestRuntimeClose tests runtime close.
func TestRuntimeClose(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}

	err = runtime.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestPluginManagerClose tests plugin manager close.
func TestPluginManagerClose(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}

	// Start hot reload before close
	pm.StartHotReload(100 * time.Millisecond)

	err = pm.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestPluginWithValidWasmFile tests loading a valid WASM file if available.
func TestPluginWithValidWasmFile(t *testing.T) {
	// Check if we have any test wasm files
	wasmPaths := []string{
		"../../examples/wasm-plugins/auth/plugin.wasm",
		"testdata/plugin.wasm",
	}

	var wasmPath string
	for _, p := range wasmPaths {
		absPath, _ := filepath.Abs(p)
		if _, err := os.Stat(absPath); err == nil {
			wasmPath = absPath
			break
		}
	}

	if wasmPath == "" {
		t.Skip("no test wasm file available")
	}

	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Load the plugin
	err = pm.LoadPlugin("test", wasmPath, map[string]string{"key": "value"}, false)
	if err != nil {
		t.Skipf("could not load test wasm: %v", err)
	}

	// Get plugin info
	info, err := pm.GetPlugin("test")
	if err != nil {
		t.Fatalf("GetPlugin failed: %v", err)
	}

	if info.Name != "test" {
		t.Errorf("expected name test, got %s", info.Name)
	}

	// List plugins
	plugins := pm.ListPlugins()
	if len(plugins) != 1 {
		t.Errorf("expected 1 plugin, got %d", len(plugins))
	}

	// Create filter
	filter, err := pm.CreateFilter("test", map[string]string{"extra": "config"})
	if err != nil {
		t.Fatalf("CreateFilter failed: %v", err)
	}

	if filter.Name() != "test" {
		t.Errorf("expected filter name test, got %s", filter.Name())
	}

	// Test filter with request
	req := httptest.NewRequest("GET", "/test", bytes.NewReader([]byte("body")))
	req.Header.Set("Content-Type", "application/json")
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	// Just verify it returns without panicking
	_ = status

	// Unload
	err = pm.UnloadPlugin("test")
	if err != nil {
		t.Errorf("UnloadPlugin failed: %v", err)
	}
}

// TestPluginContextRequestBody tests plugin context with request body.
func TestPluginContextRequestBody(t *testing.T) {
	body := []byte("test request body")
	pc := &PluginContext{
		RequestMethod:   "POST",
		RequestPath:     "/test",
		RequestHeaders:  map[string]string{"Content-Type": "application/json"},
		RequestBody:     body,
		ResponseHeaders: make(map[string]string),
	}

	if string(pc.RequestBody) != "test request body" {
		t.Errorf("expected body 'test request body', got '%s'", string(pc.RequestBody))
	}

	if pc.RequestMethod != "POST" {
		t.Errorf("expected method POST, got %s", pc.RequestMethod)
	}
}

// BenchmarkSharedDataAccess benchmarks shared data access.
func BenchmarkSharedDataAccess(b *testing.B) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		b.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	sd := runtime.SharedData()
	sd.mu.Lock()
	sd.data["bench-key"] = []byte("bench-value")
	sd.mu.Unlock()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sd.mu.RLock()
		_ = sd.data["bench-key"]
		sd.mu.RUnlock()
	}
}

// BenchmarkPluginContextAllocation benchmarks plugin context creation.
func BenchmarkPluginContextAllocation(b *testing.B) {
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		pc := &PluginContext{
			RequestMethod:   "GET",
			RequestPath:     "/api/test",
			RequestHeaders:  make(map[string]string, 10),
			ResponseHeaders: make(map[string]string, 10),
			Config:          make(map[string]string, 5),
		}
		_ = pc
	}
}

// TestRuntimeClearSharedData tests clearing shared data in runtime.
func TestRuntimeClearSharedData(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Get shared data and set a value
	sd := runtime.SharedData()
	if sd == nil {
		t.Fatal("expected SharedData to not be nil")
	}

	sd.mu.Lock()
	sd.data["test-key"] = []byte("test-value")
	sd.mu.Unlock()

	// Verify value exists
	sd.mu.RLock()
	val, ok := sd.data["test-key"]
	sd.mu.RUnlock()
	if !ok || string(val) != "test-value" {
		t.Errorf("expected to get test-value, got %v", val)
	}

	// Clear and verify
	runtime.ClearSharedData()
	sd.mu.RLock()
	_, ok = sd.data["test-key"]
	sd.mu.RUnlock()
	if ok {
		t.Error("expected key to be cleared")
	}
}

// TestSharedDataOperations tests shared data operations.
func TestSharedDataOperations(t *testing.T) {
	sd := newSharedData()

	// Test set and get via direct data access (same package)
	sd.mu.Lock()
	sd.data["key1"] = []byte("value1")
	sd.mu.Unlock()

	sd.mu.RLock()
	val, ok := sd.data["key1"]
	sd.mu.RUnlock()
	if !ok {
		t.Error("expected key1 to exist")
	}
	if string(val) != "value1" {
		t.Errorf("expected value1, got %s", string(val))
	}

	// Test overwrite
	sd.mu.Lock()
	sd.data["key1"] = []byte("updated")
	sd.mu.Unlock()

	sd.mu.RLock()
	val, ok = sd.data["key1"]
	sd.mu.RUnlock()
	if !ok {
		t.Error("expected key1 to exist after overwrite")
	}
	if string(val) != "updated" {
		t.Errorf("expected updated, got %s", string(val))
	}

	// Test missing key
	sd.mu.RLock()
	_, ok = sd.data["nonexistent"]
	sd.mu.RUnlock()
	if ok {
		t.Error("expected nonexistent key to not exist")
	}

	// Test clear
	sd.clear()
	sd.mu.RLock()
	_, ok = sd.data["key1"]
	sd.mu.RUnlock()
	if ok {
		t.Error("expected key1 to not exist after clear")
	}
}

// TestNewPluginManagerWithLogger tests plugin manager creation with logger.
func TestNewPluginManagerWithLogger(t *testing.T) {
	ctx := context.Background()
	logger := observability.NewLogger(observability.LevelDebug)

	pm, err := NewPluginManagerWithLogger(ctx, logger)
	if err != nil {
		t.Fatalf("NewPluginManagerWithLogger failed: %v", err)
	}
	defer pm.Close()

	// Verify plugin manager was created correctly
	plugins := pm.ListPlugins()
	if plugins == nil {
		t.Error("expected ListPlugins to return non-nil slice")
	}
}

// TestNewPluginManagerWithNilLogger tests plugin manager creation with nil logger.
func TestNewPluginManagerWithNilLogger(t *testing.T) {
	ctx := context.Background()

	pm, err := NewPluginManagerWithLogger(ctx, nil)
	if err != nil {
		t.Fatalf("NewPluginManagerWithLogger with nil logger failed: %v", err)
	}
	defer pm.Close()

	// Should have default logger
	plugins := pm.ListPlugins()
	if plugins == nil {
		t.Error("expected ListPlugins to return non-nil slice")
	}
}

// TestRuntimeListModulesAfterLoad tests ListModules returns correct info.
func TestRuntimeListModulesAfterLoad(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Initially empty
	modules := runtime.ListModules()
	if len(modules) != 0 {
		t.Errorf("expected 0 modules initially, got %d", len(modules))
	}
}

// TestPluginManagerListPluginsAfterOps tests ListPlugins returns correct info.
func TestPluginManagerListPluginsAfterOps(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Initially empty
	plugins := pm.ListPlugins()
	if len(plugins) != 0 {
		t.Errorf("expected 0 plugins initially, got %d", len(plugins))
	}
}

// TestWasmFilterFactoryWithConfig tests factory with plugin config.
func TestWasmFilterFactoryWithConfig(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	factory := NewWasmFilterFactory(runtime)

	// Test with name but missing module
	_, err = factory.Create(map[string]any{
		"name": "my-filter",
	})
	if err == nil {
		t.Error("expected error when module not specified")
	}

	// Test with config section but missing module
	_, err = factory.Create(map[string]any{
		"name": "my-filter",
		"config": map[string]any{
			"key": "value",
		},
	})
	if err == nil {
		t.Error("expected error when module not specified")
	}
}

// TestPluginContextShouldContinue tests plugin context ShouldContinue field.
func TestPluginContextShouldContinue(t *testing.T) {
	pc := &PluginContext{
		ShouldContinue: true,
	}

	if !pc.ShouldContinue {
		t.Error("expected ShouldContinue to be true")
	}

	pc.ShouldContinue = false
	if pc.ShouldContinue {
		t.Error("expected ShouldContinue to be false after setting")
	}
}

// TestPluginContextResponseStatus tests plugin context ResponseStatus field.
func TestPluginContextResponseStatus(t *testing.T) {
	pc := &PluginContext{
		ResponseStatus: 0,
	}

	if pc.ResponseStatus != 0 {
		t.Errorf("expected ResponseStatus 0, got %d", pc.ResponseStatus)
	}

	pc.ResponseStatus = 401
	if pc.ResponseStatus != 401 {
		t.Errorf("expected ResponseStatus 401, got %d", pc.ResponseStatus)
	}
}

// TestModuleFields tests Module struct fields.
func TestModuleFields(t *testing.T) {
	config := &ModuleConfig{
		Name:         "test-module",
		Path:         "/path/to/module.wasm",
		MemoryPages:  256,
		AllowedHosts: []string{"example.com"},
		Environment:  map[string]string{"KEY": "value"},
	}
	module := &Module{
		name:   "test-module",
		config: config,
	}

	if module.name != "test-module" {
		t.Errorf("expected name test-module, got %s", module.name)
	}
	if module.config.Path != "/path/to/module.wasm" {
		t.Errorf("expected path /path/to/module.wasm, got %s", module.config.Path)
	}
	if module.config.MemoryPages != 256 {
		t.Errorf("expected MemoryPages 256, got %d", module.config.MemoryPages)
	}
}

// TestPluginManagerHotReload tests plugin manager hot reload functionality.
func TestPluginManagerHotReload(t *testing.T) {
	ctx := context.Background()
	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}

	// Start and stop hot reload without any plugins
	pm.StartHotReload(10 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	// Close() will stop hot reload, so don't call StopHotReload separately
	pm.Close()
}

// TestInstancePoolPutWhenFull tests pool behavior when full.
func TestInstancePoolPutWhenFull(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test", config: &ModuleConfig{Name: "test"}}
	pool := newInstancePool(module, runtime, 1) // maxSize of 1

	// Pool should handle Put calls gracefully even with no instances
	// Since we don't have actual instances, just verify the pool is created
	if pool.maxSize != 1 {
		t.Errorf("expected maxSize 1, got %d", pool.maxSize)
	}
	if len(pool.free) != 0 {
		t.Errorf("expected 0 free instances, got %d", len(pool.free))
	}
}

// TestRuntimeWithConfig tests runtime with module config.
func TestRuntimeWithConfig(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Test LoadModule with config that has environment variables
	config := &ModuleConfig{
		Name:        "env-test",
		Path:        "/nonexistent/module.wasm",
		MemoryPages: 256,
		Environment: map[string]string{
			"ENV_VAR": "value",
		},
	}

	err = runtime.LoadModule(config)
	// Should fail because file doesn't exist, but config should be processed
	if err == nil {
		t.Error("expected error for non-existent file")
	}
}

// TestSharedDataStoreGlobal tests the global shared data store.
func TestSharedDataStoreGlobal(t *testing.T) {
	// The global sharedDataStore should exist
	if sharedDataStore == nil {
		t.Error("expected global sharedDataStore to be initialized")
	}

	// Test getSharedData with context that has no shared data
	ctx := context.Background()
	sd := getSharedData(ctx)
	if sd != sharedDataStore {
		t.Error("expected getSharedData to return global store when context has no data")
	}
}

// minimalValidWasm returns a minimal valid WebAssembly module (just the header).
// This is the simplest valid WASM module: (module)
func minimalValidWasm() []byte {
	return []byte{
		0x00, 0x61, 0x73, 0x6d, // Magic number "\0asm"
		0x01, 0x00, 0x00, 0x00, // Version 1
	}
}

// minimalWasmWithExport returns a WASM module that exports a simple function.
// Exports an "on_request" function that returns 0 (continue).
func minimalWasmWithExport() []byte {
	return []byte{
		// Magic number and version
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		// Type section (1 type: () -> i32)
		0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
		// Function section (1 function of type 0)
		0x03, 0x02, 0x01, 0x00,
		// Export section (export "on_request" as function 0)
		0x07, 0x0e, 0x01, 0x0a, 0x6f, 0x6e, 0x5f, 0x72, 0x65, 0x71, 0x75, 0x65, 0x73, 0x74, 0x00, 0x00,
		// Code section (function body: return 0)
		0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x00, 0x0b,
	}
}

// minimalWasmWithOnResponse returns a WASM module that exports on_response.
func minimalWasmWithOnResponse() []byte {
	return []byte{
		// Magic number and version
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		// Type section (1 type: () -> i32)
		0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
		// Function section (1 function of type 0)
		0x03, 0x02, 0x01, 0x00,
		// Export section (export "on_response" as function 0)
		0x07, 0x0f, 0x01, 0x0b, 0x6f, 0x6e, 0x5f, 0x72, 0x65, 0x73, 0x70, 0x6f, 0x6e, 0x73, 0x65, 0x00, 0x00,
		// Code section (function body: return 0)
		0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x00, 0x0b,
	}
}

// minimalWasmStopResponse returns a WASM module where on_request returns 1 (stop).
func minimalWasmStopResponse() []byte {
	return []byte{
		// Magic number and version
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		// Type section (1 type: () -> i32)
		0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
		// Function section (1 function of type 0)
		0x03, 0x02, 0x01, 0x00,
		// Export section (export "on_request" as function 0)
		0x07, 0x0e, 0x01, 0x0a, 0x6f, 0x6e, 0x5f, 0x72, 0x65, 0x71, 0x75, 0x65, 0x73, 0x74, 0x00, 0x00,
		// Code section (function body: return 1)
		0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x01, 0x0b,
	}
}

// TestRuntime_LoadModuleFromBytes_ValidWasm tests loading a valid minimal WASM module.
func TestRuntime_LoadModuleFromBytes_ValidWasm(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a valid minimal WASM module
	err = runtime.LoadModuleFromBytes("minimal", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed for valid wasm: %v", err)
	}

	// Verify module is listed
	modules := runtime.ListModules()
	if len(modules) != 1 {
		t.Errorf("expected 1 module, got %d", len(modules))
	}

	found := false
	for _, name := range modules {
		if name == "minimal" {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected to find 'minimal' in module list")
	}

	// Get the module
	module, err := runtime.GetModule("minimal")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}
	if module.name != "minimal" {
		t.Errorf("expected module name 'minimal', got %s", module.name)
	}
}

// TestRuntime_UnloadModule_ValidWasm tests unloading a loaded module.
func TestRuntime_UnloadModule_ValidWasm(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a valid module
	err = runtime.LoadModuleFromBytes("to-unload", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	// Verify it's loaded
	if len(runtime.ListModules()) != 1 {
		t.Error("expected 1 module after load")
	}

	// Unload it
	err = runtime.UnloadModule("to-unload")
	if err != nil {
		t.Errorf("UnloadModule failed: %v", err)
	}

	// Verify it's gone
	if len(runtime.ListModules()) != 0 {
		t.Error("expected 0 modules after unload")
	}

	// GetModule should fail now
	_, err = runtime.GetModule("to-unload")
	if err == nil {
		t.Error("expected error getting unloaded module")
	}
}

// TestRuntime_LoadDuplicateModule tests loading a module with the same name fails.
func TestRuntime_LoadDuplicateModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load first module
	err = runtime.LoadModuleFromBytes("dup-test", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("First LoadModuleFromBytes failed: %v", err)
	}

	// Try to load duplicate
	err = runtime.LoadModuleFromBytes("dup-test", minimalValidWasm(), nil)
	if err == nil {
		t.Error("expected error loading duplicate module")
	}
}

// TestWasmFilter_OnRequest_WithValidModule tests OnRequest with a valid WASM module.
func TestWasmFilter_OnRequest_WithValidModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a module with on_request export
	err = runtime.LoadModuleFromBytes("filter-test", minimalWasmWithExport(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("filter-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	// Create filter
	config := map[string]string{"key": "value"}
	filter := NewWasmFilter("test-filter", module, runtime, config)
	defer filter.Close()

	// Create request context
	req := httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("Content-Type", "application/json")
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	// Call OnRequest
	status := filter.OnRequest(ctx, reqCtx)

	// Should return Continue (module returns 0)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %v", status)
	}
}

// TestWasmFilter_OnRequest_Stop tests OnRequest when module returns 1 (stop).
func TestWasmFilter_OnRequest_Stop(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a module that returns 1 (stop)
	err = runtime.LoadModuleFromBytes("stop-test", minimalWasmStopResponse(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("stop-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	filter := NewWasmFilter("stop-filter", module, runtime, nil)
	defer filter.Close()

	req := httptest.NewRequest("GET", "/api/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(ctx, reqCtx)

	// Should return Stop (module returns 1)
	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %v", status)
	}
}

// TestWasmFilter_OnResponse_WithValidModule tests OnResponse with a valid WASM module.
func TestWasmFilter_OnResponse_WithValidModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("response-test", minimalWasmWithOnResponse(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("response-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	filter := NewWasmFilter("response-filter", module, runtime, nil)
	defer filter.Close()

	req := httptest.NewRequest("GET", "/api/test", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	reqCtx := &types.RequestContext{
		Request:  req,
		Response: resp,
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(ctx, reqCtx)

	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %v", status)
	}
}

// TestWasmFilter_OnResponse_NilResponse tests OnResponse with nil response.
func TestWasmFilter_OnResponse_NilResponse(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	module := &Module{name: "test"}
	filter := NewWasmFilter("nil-resp-filter", module, runtime, nil)
	defer filter.Close()

	req := httptest.NewRequest("GET", "/api/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Response: nil, // No response
		Metadata: make(map[string]any),
	}

	// Should return Continue early when response is nil
	status := filter.OnResponse(ctx, reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue for nil response, got %v", status)
	}
}

// TestWasmFilter_OnRequest_WithBody tests OnRequest with request body.
func TestWasmFilter_OnRequest_WithBody(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("body-test", minimalWasmWithExport(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("body-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	filter := NewWasmFilter("body-filter", module, runtime, nil)
	defer filter.Close()

	body := bytes.NewReader([]byte(`{"message": "hello"}`))
	req := httptest.NewRequest("POST", "/api/test", body)
	req.Header.Set("Content-Type", "application/json")
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(ctx, reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %v", status)
	}
}

// TestWasmFilter_NoExportedFunction tests OnRequest when module has no on_request export.
func TestWasmFilter_NoExportedFunction(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load minimal module without exports
	err = runtime.LoadModuleFromBytes("no-export", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("no-export")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	filter := NewWasmFilter("no-export-filter", module, runtime, nil)
	defer filter.Close()

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	// Should return Continue when function not found
	status := filter.OnRequest(ctx, reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue when no export, got %v", status)
	}
}

// TestInstancePool_GetPut tests instance pool get and put operations.
func TestInstancePool_GetPut(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a valid module
	err = runtime.LoadModuleFromBytes("pool-test", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("pool-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	pool := newInstancePool(module, runtime, 3)
	defer pool.Close()

	// Get an instance
	instance, err := pool.Get(ctx)
	if err != nil {
		t.Fatalf("pool.Get failed: %v", err)
	}

	// Verify we got an instance
	if instance == nil {
		t.Fatal("expected non-nil instance")
	}

	// Put it back
	pool.Put(instance)

	// Verify pool has one free instance
	pool.mu.Lock()
	freeCount := len(pool.free)
	pool.mu.Unlock()

	if freeCount != 1 {
		t.Errorf("expected 1 free instance, got %d", freeCount)
	}

	// Get it again - should reuse the pooled instance
	instance2, err := pool.Get(ctx)
	if err != nil {
		t.Fatalf("second pool.Get failed: %v", err)
	}

	// Put it back
	pool.Put(instance2)
}

// TestInstancePool_MaxSize tests pool respects max size.
func TestInstancePool_MaxSize(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("maxsize-test", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("maxsize-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	pool := newInstancePool(module, runtime, 2) // Small max size
	defer pool.Close()

	// Get 3 instances
	instances := make([]api.Module, 3)
	for i := 0; i < 3; i++ {
		inst, err := pool.Get(ctx)
		if err != nil {
			t.Fatalf("pool.Get %d failed: %v", i, err)
		}
		instances[i] = inst
	}

	// Put all back
	for _, inst := range instances {
		pool.Put(inst)
	}

	// Should only have 2 in pool (max size)
	pool.mu.Lock()
	freeCount := len(pool.free)
	pool.mu.Unlock()

	if freeCount != 2 {
		t.Errorf("expected 2 free instances (max), got %d", freeCount)
	}
}

// TestInstancePool_Concurrent tests concurrent pool access.
func TestInstancePool_Concurrent(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("concurrent-test", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("concurrent-test")
	if err != nil {
		t.Fatalf("GetModule failed: %v", err)
	}

	pool := newInstancePool(module, runtime, 10)
	defer pool.Close()

	var wg sync.WaitGroup
	numGoroutines := 20
	numOps := 10

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				inst, err := pool.Get(ctx)
				if err != nil {
					t.Errorf("pool.Get failed: %v", err)
					return
				}
				// Simulate some work
				time.Sleep(time.Microsecond)
				pool.Put(inst)
			}
		}()
	}

	wg.Wait()
}

// TestWasmFilterFactory_WithValidModule tests factory with a valid module.
func TestWasmFilterFactory_WithValidModule(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load a module first
	err = runtime.LoadModuleFromBytes("factory-module", minimalWasmWithExport(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	factory := NewWasmFilterFactory(runtime)

	// Create filter for the loaded module
	filter, err := factory.Create(map[string]any{
		"name":   "my-factory-filter",
		"module": "factory-module",
		"config": map[string]any{
			"setting1": "value1",
		},
	})
	if err != nil {
		t.Fatalf("factory.Create failed: %v", err)
	}

	if filter.Name() != "my-factory-filter" {
		t.Errorf("expected name 'my-factory-filter', got %s", filter.Name())
	}
}

// TestWasmFilterFactory_DefaultName tests factory uses default name.
func TestWasmFilterFactory_DefaultName(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("default-name-module", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	factory := NewWasmFilterFactory(runtime)

	// Create filter without name
	filter, err := factory.Create(map[string]any{
		"module": "default-name-module",
	})
	if err != nil {
		t.Fatalf("factory.Create failed: %v", err)
	}

	expectedName := "wasm_default-name-module"
	if filter.Name() != expectedName {
		t.Errorf("expected default name '%s', got %s", expectedName, filter.Name())
	}
}

// TestPluginManager_LoadAndCreateFilter tests full flow with plugin manager.
func TestPluginManager_LoadAndCreateFilter(t *testing.T) {
	ctx := context.Background()

	// Create a temporary file with valid WASM
	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "test.wasm")
	err := os.WriteFile(wasmPath, minimalWasmWithExport(), 0644)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Load the plugin
	err = pm.LoadPlugin("test-plugin", wasmPath, map[string]string{"key": "value"}, false)
	if err != nil {
		t.Fatalf("LoadPlugin failed: %v", err)
	}

	// Get plugin info
	info, err := pm.GetPlugin("test-plugin")
	if err != nil {
		t.Fatalf("GetPlugin failed: %v", err)
	}

	if info.Name != "test-plugin" {
		t.Errorf("expected name 'test-plugin', got %s", info.Name)
	}
	if info.Config["key"] != "value" {
		t.Errorf("expected config key=value, got %s", info.Config["key"])
	}

	// Create filter
	filter, err := pm.CreateFilter("test-plugin", map[string]string{"extra": "config"})
	if err != nil {
		t.Fatalf("CreateFilter failed: %v", err)
	}

	if filter.Name() != "test-plugin" {
		t.Errorf("expected filter name 'test-plugin', got %s", filter.Name())
	}

	// Verify filter works
	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(ctx, reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %v", status)
	}

	// Unload plugin
	err = pm.UnloadPlugin("test-plugin")
	if err != nil {
		t.Errorf("UnloadPlugin failed: %v", err)
	}

	// Verify plugin is gone
	plugins := pm.ListPlugins()
	if len(plugins) != 0 {
		t.Errorf("expected 0 plugins after unload, got %d", len(plugins))
	}
}

// TestPluginManager_HotReloadWithFile tests hot reload with actual file changes.
func TestPluginManager_HotReloadWithFile(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "hot-reload.wasm")
	err := os.WriteFile(wasmPath, minimalWasmWithExport(), 0644)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}

	// Load with hot reload enabled
	err = pm.LoadPlugin("hot-plugin", wasmPath, nil, true)
	if err != nil {
		pm.Close()
		t.Fatalf("LoadPlugin failed: %v", err)
	}

	// Start hot reload
	pm.StartHotReload(50 * time.Millisecond)

	// Modify the file to trigger reload
	time.Sleep(100 * time.Millisecond)
	err = os.WriteFile(wasmPath, minimalWasmWithExport(), 0644)
	if err != nil {
		t.Logf("WriteFile for reload failed: %v", err)
	}

	// Wait for hot reload to detect
	time.Sleep(150 * time.Millisecond)

	pm.Close()
}

// TestPluginManager_ReloadPlugin tests manual reload.
func TestPluginManager_ReloadPlugin_Valid(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "reload.wasm")
	err := os.WriteFile(wasmPath, minimalWasmWithExport(), 0644)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	err = pm.LoadPlugin("reload-plugin", wasmPath, nil, false)
	if err != nil {
		t.Fatalf("LoadPlugin failed: %v", err)
	}

	// Reload the plugin
	err = pm.ReloadPlugin("reload-plugin")
	if err != nil {
		t.Errorf("ReloadPlugin failed: %v", err)
	}

	// Verify plugin still works
	info, err := pm.GetPlugin("reload-plugin")
	if err != nil {
		t.Fatalf("GetPlugin after reload failed: %v", err)
	}
	if info.LastReload.IsZero() {
		t.Error("expected LastReload to be set after reload")
	}
}

// TestPluginManager_LoadDuplicatePlugin tests loading duplicate plugin.
func TestPluginManager_LoadDuplicatePlugin(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "dup.wasm")
	err := os.WriteFile(wasmPath, minimalValidWasm(), 0644)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	err = pm.LoadPlugin("dup-plugin", wasmPath, nil, false)
	if err != nil {
		t.Fatalf("First LoadPlugin failed: %v", err)
	}

	err = pm.LoadPlugin("dup-plugin", wasmPath, nil, false)
	if err == nil {
		t.Error("expected error loading duplicate plugin")
	}
}

// TestRuntime_ReloadModule_Valid tests reloading a module from file.
func TestRuntime_ReloadModule_Valid(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "reload-module.wasm")
	err := os.WriteFile(wasmPath, minimalValidWasm(), 0644)
	if err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	config := &ModuleConfig{
		Name: "reload-mod",
		Path: wasmPath,
	}
	err = runtime.LoadModule(config)
	if err != nil {
		t.Fatalf("LoadModule failed: %v", err)
	}

	// Reload the module
	err = runtime.ReloadModule("reload-mod")
	if err != nil {
		t.Errorf("ReloadModule failed: %v", err)
	}
}

// TestRuntime_ReloadModule_NoPath tests reloading a module loaded from bytes.
func TestRuntime_ReloadModule_NoPath(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load from bytes (no path)
	err = runtime.LoadModuleFromBytes("bytes-mod", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	// Reload should fail - no path
	err = runtime.ReloadModule("bytes-mod")
	if err == nil {
		t.Error("expected error reloading module with no path")
	}
}

// BenchmarkWasmFilter_OnRequest benchmarks filter request processing.
func BenchmarkWasmFilter_OnRequest(b *testing.B) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		b.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("bench-module", minimalWasmWithExport(), nil)
	if err != nil {
		b.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("bench-module")
	if err != nil {
		b.Fatalf("GetModule failed: %v", err)
	}

	filter := NewWasmFilter("bench-filter", module, runtime, nil)
	defer filter.Close()

	req := httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("Content-Type", "application/json")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request:  req,
			Metadata: make(map[string]any),
		}
		filter.OnRequest(ctx, reqCtx)
	}
}

// BenchmarkInstancePool_GetPut benchmarks pool operations.
func BenchmarkInstancePool_GetPut(b *testing.B) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		b.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	err = runtime.LoadModuleFromBytes("pool-bench", minimalValidWasm(), nil)
	if err != nil {
		b.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	module, err := runtime.GetModule("pool-bench")
	if err != nil {
		b.Fatalf("GetModule failed: %v", err)
	}

	pool := newInstancePool(module, runtime, 100)
	defer pool.Close()

	// Pre-warm the pool
	inst, _ := pool.Get(ctx)
	pool.Put(inst)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		inst, _ := pool.Get(ctx)
		pool.Put(inst)
	}
}

// =============================================================================
// Registry (marketplace.go) Tests
// =============================================================================

// TestNewRegistry tests registry creation with default and custom config.
func TestNewRegistry(t *testing.T) {
	tests := []struct {
		name           string
		config         *RegistryConfig
		wantStorage    string
		wantRegistry   string
		wantUnverified bool
	}{
		{
			name:           "nil config uses defaults",
			config:         nil,
			wantStorage:    "/var/lib/lattice/plugins",
			wantRegistry:   "registry.lattice.io",
			wantUnverified: false,
		},
		{
			name: "custom config",
			config: &RegistryConfig{
				StoragePath:     "/tmp/plugins",
				DefaultRegistry: "my-registry.io",
				AllowUnverified: true,
			},
			wantStorage:    "/tmp/plugins",
			wantRegistry:   "my-registry.io",
			wantUnverified: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewRegistry(tt.config)
			if r == nil {
				t.Fatal("expected non-nil registry")
			}
			if r.config.StoragePath != tt.wantStorage {
				t.Errorf("StoragePath = %s, want %s", r.config.StoragePath, tt.wantStorage)
			}
			if r.config.DefaultRegistry != tt.wantRegistry {
				t.Errorf("DefaultRegistry = %s, want %s", r.config.DefaultRegistry, tt.wantRegistry)
			}
			if r.config.AllowUnverified != tt.wantUnverified {
				t.Errorf("AllowUnverified = %v, want %v", r.config.AllowUnverified, tt.wantUnverified)
			}
			if r.stats == nil {
				t.Error("expected stats to be initialized")
			}
		})
	}
}

// TestDefaultRegistryConfig tests the default registry configuration.
func TestDefaultRegistryConfig(t *testing.T) {
	cfg := DefaultRegistryConfig()
	if cfg.StoragePath != "/var/lib/lattice/plugins" {
		t.Errorf("unexpected StoragePath: %s", cfg.StoragePath)
	}
	if cfg.MaxCacheSize != 512*1024*1024 {
		t.Errorf("unexpected MaxCacheSize: %d", cfg.MaxCacheSize)
	}
	if cfg.CacheTTL != 24*time.Hour {
		t.Errorf("unexpected CacheTTL: %v", cfg.CacheTTL)
	}
}

// TestRegistry_Publish tests publishing plugins to the registry.
func TestRegistry_Publish(t *testing.T) {
	r := NewRegistry(nil)

	tests := []struct {
		name    string
		entry   *RegistryEntry
		data    []byte
		wantErr bool
	}{
		{
			name:    "missing name",
			entry:   &RegistryEntry{Version: "1.0.0"},
			data:    []byte("wasm-data"),
			wantErr: true,
		},
		{
			name:    "missing version",
			entry:   &RegistryEntry{Name: "test-plugin"},
			data:    []byte("wasm-data"),
			wantErr: true,
		},
		{
			name: "valid publish",
			entry: &RegistryEntry{
				Name:     "test-plugin",
				Version:  "1.0.0",
				Author:   "test-author",
				Language: LangRust,
				Category: CategoryAuth,
				Tags:     []string{"auth", "security"},
			},
			data:    []byte("valid-wasm-binary"),
			wantErr: false,
		},
		{
			name: "second version",
			entry: &RegistryEntry{
				Name:    "test-plugin",
				Version: "2.0.0",
			},
			data:    []byte("valid-wasm-binary-v2"),
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := r.Publish(tt.entry, tt.data)
			if (err != nil) != tt.wantErr {
				t.Errorf("Publish() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr {
				if tt.entry.Digest == "" {
					t.Error("expected digest to be set")
				}
				if tt.entry.Size != int64(len(tt.data)) {
					t.Errorf("expected size %d, got %d", len(tt.data), tt.entry.Size)
				}
				if tt.entry.Reference == "" {
					t.Error("expected reference to be set")
				}
				if tt.entry.CreatedAt.IsZero() {
					t.Error("expected CreatedAt to be set")
				}
			}
		})
	}
}

// TestRegistry_Pull tests pulling plugins from the registry.
func TestRegistry_Pull(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})

	data := []byte("plugin-binary-data")
	entry := &RegistryEntry{
		Name:    "pull-plugin",
		Version: "1.0.0",
	}
	if err := r.Publish(entry, data); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	tests := []struct {
		name     string
		plugin   string
		version  string
		wantErr  bool
		wantData bool
	}{
		{
			name:     "existing plugin",
			plugin:   "pull-plugin",
			version:  "1.0.0",
			wantErr:  false,
			wantData: true,
		},
		{
			name:    "non-existent plugin",
			plugin:  "missing",
			version: "1.0.0",
			wantErr: true,
		},
		{
			name:    "non-existent version",
			plugin:  "pull-plugin",
			version: "9.9.9",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotEntry, gotData, err := r.Pull(tt.plugin, tt.version)
			if (err != nil) != tt.wantErr {
				t.Errorf("Pull() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if tt.wantData {
				if gotEntry == nil {
					t.Error("expected entry, got nil")
				}
				if !bytes.Equal(gotData, data) {
					t.Error("returned data doesn't match published data")
				}
			}
		})
	}
}

// TestRegistry_Pull_UnverifiedBlocked tests that unverified plugins are blocked.
func TestRegistry_Pull_UnverifiedBlocked(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: false,
		CacheTTL:        time.Hour,
	})

	entry := &RegistryEntry{Name: "unverified", Version: "1.0.0"}
	if err := r.Publish(entry, []byte("data")); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	_, _, err := r.Pull("unverified", "1.0.0")
	if err == nil {
		t.Error("expected error pulling unverified plugin when AllowUnverified=false")
	}

	// Verify then pull
	if err := r.Verify("unverified", "1.0.0"); err != nil {
		t.Fatalf("Verify failed: %v", err)
	}

	gotEntry, gotData, err := r.Pull("unverified", "1.0.0")
	if err != nil {
		t.Fatalf("Pull after verify failed: %v", err)
	}
	if gotEntry == nil || gotData == nil {
		t.Error("expected entry and data after verify")
	}
}

// TestRegistry_Verify tests verifying plugins.
func TestRegistry_Verify(t *testing.T) {
	r := NewRegistry(nil)

	entry := &RegistryEntry{Name: "verify-me", Version: "1.0.0"}
	if err := r.Publish(entry, []byte("data")); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	tests := []struct {
		name    string
		plugin  string
		version string
		wantErr bool
	}{
		{"existing plugin", "verify-me", "1.0.0", false},
		{"non-existent", "missing", "1.0.0", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := r.Verify(tt.plugin, tt.version)
			if (err != nil) != tt.wantErr {
				t.Errorf("Verify() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}

	// Verify the flag was set
	got, err := r.GetEntry("verify-me", "1.0.0")
	if err != nil {
		t.Fatalf("GetEntry failed: %v", err)
	}
	if !got.Verified {
		t.Error("expected Verified to be true after Verify()")
	}
}

// TestRegistry_Search tests searching the registry.
func TestRegistry_Search(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})

	// Publish several plugins
	plugins := []struct {
		entry *RegistryEntry
		data  []byte
	}{
		{
			entry: &RegistryEntry{
				Name: "auth-plugin", Version: "1.0.0",
				Description: "Authentication filter",
				Language:    LangRust, Category: CategoryAuth,
				Tags: []string{"auth", "jwt"}, Verified: true,
			},
			data: []byte("auth-data"),
		},
		{
			entry: &RegistryEntry{
				Name: "rate-limiter", Version: "1.0.0",
				Description: "Rate limiting filter",
				Language:    LangGo, Category: CategoryRateLimit,
				Tags: []string{"rate", "limit"}, Verified: true,
			},
			data: []byte("rate-data"),
		},
		{
			entry: &RegistryEntry{
				Name: "custom-transform", Version: "1.0.0",
				Description: "Custom transform plugin",
				Language:    LangRust, Category: CategoryTransform,
				Tags: []string{"transform"}, Verified: false,
			},
			data: []byte("transform-data"),
		},
	}

	for _, p := range plugins {
		if err := r.Publish(p.entry, p.data); err != nil {
			t.Fatalf("Publish %s failed: %v", p.entry.Name, err)
		}
	}

	// Bump downloads for sorting
	r.Pull("auth-plugin", "1.0.0")
	r.Pull("auth-plugin", "1.0.0")
	r.Pull("rate-limiter", "1.0.0")

	tests := []struct {
		name      string
		query     *SearchQuery
		wantCount int
	}{
		{
			name:      "all plugins",
			query:     &SearchQuery{},
			wantCount: 3,
		},
		{
			name:      "by category auth",
			query:     &SearchQuery{Category: string(CategoryAuth)},
			wantCount: 1,
		},
		{
			name:      "by language rust",
			query:     &SearchQuery{Language: string(LangRust)},
			wantCount: 2,
		},
		{
			name:      "by keyword 'auth'",
			query:     &SearchQuery{Keyword: "auth"},
			wantCount: 1,
		},
		{
			name:      "by keyword in description",
			query:     &SearchQuery{Keyword: "filter"},
			wantCount: 2,
		},
		{
			name:      "by keyword in tags",
			query:     &SearchQuery{Keyword: "jwt"},
			wantCount: 1,
		},
		{
			name:      "verified only",
			query:     &SearchQuery{VerifiedOnly: true},
			wantCount: 2,
		},
		{
			name:      "with limit",
			query:     &SearchQuery{Limit: 1},
			wantCount: 1,
		},
		{
			name:      "no match",
			query:     &SearchQuery{Keyword: "nonexistent-keyword"},
			wantCount: 0,
		},
		{
			name:      "combined category and language",
			query:     &SearchQuery{Category: string(CategoryAuth), Language: string(LangRust)},
			wantCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := r.Search(tt.query)
			if len(results) != tt.wantCount {
				t.Errorf("Search() returned %d results, want %d", len(results), tt.wantCount)
			}
		})
	}
}

// TestRegistry_Delete tests deleting plugins.
func TestRegistry_Delete(t *testing.T) {
	r := NewRegistry(nil)

	entry := &RegistryEntry{Name: "delete-me", Version: "1.0.0"}
	data := []byte("delete-data")
	if err := r.Publish(entry, data); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	initialStats := r.GetStats()
	if initialStats["total_plugins"] != 1 {
		t.Errorf("expected 1 plugin, got %d", initialStats["total_plugins"])
	}

	// Delete existing
	err := r.Delete("delete-me", "1.0.0")
	if err != nil {
		t.Errorf("Delete() error = %v", err)
	}

	// Verify deleted
	_, err = r.GetEntry("delete-me", "1.0.0")
	if err == nil {
		t.Error("expected error getting deleted plugin")
	}

	afterStats := r.GetStats()
	if afterStats["total_plugins"] != 0 {
		t.Errorf("expected 0 plugins after delete, got %d", afterStats["total_plugins"])
	}
	if afterStats["cache_size"] != 0 {
		t.Errorf("expected cache_size 0 after delete, got %d", afterStats["cache_size"])
	}

	// Delete non-existent
	err = r.Delete("missing", "1.0.0")
	if err == nil {
		t.Error("expected error deleting non-existent plugin")
	}
}

// TestRegistry_ListVersions tests listing all versions of a plugin.
func TestRegistry_ListVersions(t *testing.T) {
	r := NewRegistry(nil)

	versions := []string{"1.0.0", "1.1.0", "2.0.0"}
	for _, v := range versions {
		entry := &RegistryEntry{Name: "multi-ver", Version: v}
		if err := r.Publish(entry, []byte("data-"+v)); err != nil {
			t.Fatalf("Publish %s failed: %v", v, err)
		}
	}
	// Publish a different plugin to ensure isolation
	if err := r.Publish(&RegistryEntry{Name: "other", Version: "1.0.0"}, []byte("other")); err != nil {
		t.Fatalf("Publish other failed: %v", err)
	}

	got := r.ListVersions("multi-ver")
	if len(got) != 3 {
		t.Errorf("ListVersions() returned %d, want 3", len(got))
	}

	// Non-existent plugin
	got = r.ListVersions("nonexistent")
	if len(got) != 0 {
		t.Errorf("ListVersions() for missing plugin returned %d, want 0", len(got))
	}
}

// TestRegistry_GetStats tests getting registry statistics.
func TestRegistry_GetStats(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})

	// Initial stats should be zero
	stats := r.GetStats()
	for key, val := range stats {
		if val != 0 {
			t.Errorf("initial %s = %d, want 0", key, val)
		}
	}

	// Publish and pull to generate stats
	data := []byte("stats-data")
	entry := &RegistryEntry{Name: "stats-plugin", Version: "1.0.0"}
	r.Publish(entry, data)

	stats = r.GetStats()
	if stats["total_plugins"] != 1 {
		t.Errorf("total_plugins = %d, want 1", stats["total_plugins"])
	}
	if stats["cache_size"] != int64(len(data)) {
		t.Errorf("cache_size = %d, want %d", stats["cache_size"], len(data))
	}

	r.Pull("stats-plugin", "1.0.0")
	stats = r.GetStats()
	if stats["total_downloads"] != 1 {
		t.Errorf("total_downloads = %d, want 1", stats["total_downloads"])
	}
	if stats["cache_hits"] != 1 {
		t.Errorf("cache_hits = %d, want 1", stats["cache_hits"])
	}

	// Miss for non-existent
	r.Pull("missing", "1.0.0")
	stats = r.GetStats()
	if stats["cache_misses"] != 1 {
		t.Errorf("cache_misses = %d, want 1", stats["cache_misses"])
	}
}

// TestRegistry_GetEntry tests getting a specific registry entry.
func TestRegistry_GetEntry(t *testing.T) {
	r := NewRegistry(nil)

	entry := &RegistryEntry{Name: "get-entry", Version: "1.0.0", Author: "author"}
	r.Publish(entry, []byte("data"))

	got, err := r.GetEntry("get-entry", "1.0.0")
	if err != nil {
		t.Fatalf("GetEntry() error = %v", err)
	}
	if got.Author != "author" {
		t.Errorf("Author = %s, want 'author'", got.Author)
	}

	_, err = r.GetEntry("missing", "1.0.0")
	if err == nil {
		t.Error("expected error for missing entry")
	}
}

// TestRegistryEntry_ToJSON tests JSON serialization of registry entries.
func TestRegistryEntry_ToJSON(t *testing.T) {
	entry := &RegistryEntry{
		Name:     "json-test",
		Version:  "1.0.0",
		Language: LangRust,
		Category: CategoryAuth,
	}

	data, err := entry.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON() error = %v", err)
	}
	if len(data) == 0 {
		t.Error("expected non-empty JSON")
	}
	if !bytes.Contains(data, []byte(`"name":"json-test"`)) {
		t.Error("JSON should contain name field")
	}
}

// TestContainsIgnoreCase tests case-insensitive string matching.
func TestContainsIgnoreCase(t *testing.T) {
	tests := []struct {
		s, substr string
		want      bool
	}{
		{"Hello World", "hello", true},
		{"Hello World", "WORLD", true},
		{"Hello World", "missing", false},
		{"", "any", false},
		{"something", "", true},
		{"Auth Plugin", "auth", true},
	}

	for _, tt := range tests {
		t.Run(tt.s+"_"+tt.substr, func(t *testing.T) {
			if got := containsIgnoreCase(tt.s, tt.substr); got != tt.want {
				t.Errorf("containsIgnoreCase(%q, %q) = %v, want %v", tt.s, tt.substr, got, tt.want)
			}
		})
	}
}

// =============================================================================
// Catalog Tests
// =============================================================================

// TestCatalog_AddReview tests adding reviews to the catalog.
func TestCatalog_AddReview(t *testing.T) {
	r := NewRegistry(nil)
	// Publish a plugin so ListVersions works
	r.Publish(&RegistryEntry{Name: "reviewed-plugin", Version: "1.0.0"}, []byte("data"))

	c := NewCatalog(r)

	// Add first review
	err := c.AddReview("reviewed-plugin", PluginReview{
		Author:  "user1",
		Rating:  4.5,
		Comment: "Great plugin!",
	})
	if err != nil {
		t.Fatalf("AddReview() error = %v", err)
	}

	// Add second review
	err = c.AddReview("reviewed-plugin", PluginReview{
		Author:  "user2",
		Rating:  3.5,
		Comment: "Good but could improve",
	})
	if err != nil {
		t.Fatalf("AddReview() second error = %v", err)
	}

	// Verify catalog entry
	entry, err := c.GetCatalogEntry("reviewed-plugin")
	if err != nil {
		t.Fatalf("GetCatalogEntry() error = %v", err)
	}
	if len(entry.Reviews) != 2 {
		t.Errorf("expected 2 reviews, got %d", len(entry.Reviews))
	}

	// Verify average rating was propagated to registry
	regEntry, _ := r.GetEntry("reviewed-plugin", "1.0.0")
	expectedAvg := (4.5 + 3.5) / 2.0
	if regEntry.Rating != expectedAvg {
		t.Errorf("registry rating = %f, want %f", regEntry.Rating, expectedAvg)
	}

	// Verify review timestamps are set
	for _, rv := range entry.Reviews {
		if rv.CreatedAt.IsZero() {
			t.Error("expected review CreatedAt to be set")
		}
	}
}

// TestCatalog_AddReview_NoRegistryEntry tests adding a review when no matching registry entry exists.
func TestCatalog_AddReview_NoRegistryEntry(t *testing.T) {
	r := NewRegistry(nil)
	c := NewCatalog(r)

	// Should not error even if plugin doesn't exist in registry
	err := c.AddReview("non-existent", PluginReview{
		Author: "user", Rating: 5.0, Comment: "Great",
	})
	if err != nil {
		t.Fatalf("AddReview() should not error for missing registry entry: %v", err)
	}

	entry, err := c.GetCatalogEntry("non-existent")
	if err != nil {
		t.Fatalf("GetCatalogEntry() error = %v", err)
	}
	if len(entry.Reviews) != 1 {
		t.Errorf("expected 1 review, got %d", len(entry.Reviews))
	}
}

// TestCatalog_GetCatalogEntry tests retrieving catalog entries.
func TestCatalog_GetCatalogEntry(t *testing.T) {
	r := NewRegistry(nil)
	c := NewCatalog(r)

	// Non-existent entry
	_, err := c.GetCatalogEntry("missing")
	if err == nil {
		t.Error("expected error for missing catalog entry")
	}

	// Add review to create entry, then get it
	c.AddReview("existing", PluginReview{Author: "a", Rating: 5.0, Comment: "x"})
	entry, err := c.GetCatalogEntry("existing")
	if err != nil {
		t.Fatalf("GetCatalogEntry() error = %v", err)
	}
	if entry == nil {
		t.Fatal("expected non-nil catalog entry")
	}
}

// =============================================================================
// PluginManager Lifecycle Tests
// =============================================================================

// TestPluginManager_FullLifecycle tests load, get, list, reload, unload flow.
func TestPluginManager_FullLifecycle(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	wasmPath := filepath.Join(tmpDir, "lifecycle.wasm")
	if err := os.WriteFile(wasmPath, minimalWasmWithExport(), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	// Load
	config := map[string]string{"env": "test"}
	err = pm.LoadPlugin("lifecycle", wasmPath, config, true)
	if err != nil {
		t.Fatalf("LoadPlugin failed: %v", err)
	}

	// List
	plugins := pm.ListPlugins()
	if len(plugins) != 1 {
		t.Fatalf("expected 1 plugin, got %d", len(plugins))
	}
	if plugins[0].Name != "lifecycle" {
		t.Errorf("expected name 'lifecycle', got %s", plugins[0].Name)
	}
	if plugins[0].Config["env"] != "test" {
		t.Errorf("expected config env=test, got %s", plugins[0].Config["env"])
	}
	if !plugins[0].HotReload {
		t.Error("expected HotReload to be true")
	}

	// Get
	info, err := pm.GetPlugin("lifecycle")
	if err != nil {
		t.Fatalf("GetPlugin failed: %v", err)
	}
	if info.LoadedAt.IsZero() {
		t.Error("expected LoadedAt to be set")
	}

	// Reload
	err = pm.ReloadPlugin("lifecycle")
	if err != nil {
		t.Fatalf("ReloadPlugin failed: %v", err)
	}
	info, _ = pm.GetPlugin("lifecycle")
	if info.LastReload.IsZero() {
		t.Error("expected LastReload to be set after reload")
	}

	// Unload
	err = pm.UnloadPlugin("lifecycle")
	if err != nil {
		t.Fatalf("UnloadPlugin failed: %v", err)
	}

	plugins = pm.ListPlugins()
	if len(plugins) != 0 {
		t.Errorf("expected 0 plugins after unload, got %d", len(plugins))
	}

	_, err = pm.GetPlugin("lifecycle")
	if err == nil {
		t.Error("expected error getting unloaded plugin")
	}
}

// TestPluginManager_MultiplePlugins tests managing multiple plugins simultaneously.
func TestPluginManager_MultiplePlugins(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	pm, err := NewPluginManager(ctx)
	if err != nil {
		t.Fatalf("NewPluginManager failed: %v", err)
	}
	defer pm.Close()

	names := []string{"plugin-a", "plugin-b", "plugin-c"}
	for _, name := range names {
		path := filepath.Join(tmpDir, name+".wasm")
		if err := os.WriteFile(path, minimalValidWasm(), 0644); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		if err := pm.LoadPlugin(name, path, nil, false); err != nil {
			t.Fatalf("LoadPlugin %s failed: %v", name, err)
		}
	}

	plugins := pm.ListPlugins()
	if len(plugins) != 3 {
		t.Errorf("expected 3 plugins, got %d", len(plugins))
	}

	// Unload middle one
	if err := pm.UnloadPlugin("plugin-b"); err != nil {
		t.Fatalf("UnloadPlugin failed: %v", err)
	}
	plugins = pm.ListPlugins()
	if len(plugins) != 2 {
		t.Errorf("expected 2 plugins after unload, got %d", len(plugins))
	}
}

// =============================================================================
// Runtime Cleanup Tests
// =============================================================================

// TestRuntime_Close_WithLoadedModules tests closing runtime with loaded modules.
func TestRuntime_Close_WithLoadedModules(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}

	// Load modules
	runtime.LoadModuleFromBytes("mod1", minimalValidWasm(), nil)
	runtime.LoadModuleFromBytes("mod2", minimalWasmWithExport(), nil)

	err = runtime.Close()
	if err != nil {
		t.Errorf("Close failed: %v", err)
	}
}

// TestRuntime_ClearSharedData_Multiple tests clearing shared data multiple times.
func TestRuntime_ClearSharedData_Multiple(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	sd := runtime.SharedData()

	// Set, clear, set, clear
	for i := 0; i < 3; i++ {
		sd.mu.Lock()
		sd.data["key"] = []byte("value")
		sd.mu.Unlock()

		runtime.ClearSharedData()

		sd.mu.RLock()
		_, ok := sd.data["key"]
		sd.mu.RUnlock()
		if ok {
			t.Errorf("iteration %d: expected key to be cleared", i)
		}
	}
}

// TestRuntime_UnloadModule_ThenReload tests unload followed by reloading with same name.
func TestRuntime_UnloadModule_ThenReload(t *testing.T) {
	ctx := context.Background()
	runtime, err := NewRuntime(ctx)
	if err != nil {
		t.Fatalf("NewRuntime failed: %v", err)
	}
	defer runtime.Close()

	// Load
	err = runtime.LoadModuleFromBytes("reuse-name", minimalValidWasm(), nil)
	if err != nil {
		t.Fatalf("LoadModuleFromBytes failed: %v", err)
	}

	// Unload
	err = runtime.UnloadModule("reuse-name")
	if err != nil {
		t.Fatalf("UnloadModule failed: %v", err)
	}

	// Reload with same name should succeed
	err = runtime.LoadModuleFromBytes("reuse-name", minimalWasmWithExport(), nil)
	if err != nil {
		t.Fatalf("Reload with same name failed: %v", err)
	}

	if len(runtime.ListModules()) != 1 {
		t.Error("expected 1 module after reload")
	}
}

// =============================================================================
// Host Function Context Tests
// =============================================================================

// TestWithPluginContext_Nested tests nested plugin contexts.
func TestWithPluginContext_Nested(t *testing.T) {
	pc1 := &PluginContext{RequestMethod: "GET", RequestPath: "/first"}
	pc2 := &PluginContext{RequestMethod: "POST", RequestPath: "/second"}

	ctx := WithPluginContext(context.Background(), pc1)
	got := GetPluginContext(ctx)
	if got.RequestPath != "/first" {
		t.Errorf("expected /first, got %s", got.RequestPath)
	}

	// Override with nested context
	ctx2 := WithPluginContext(ctx, pc2)
	got2 := GetPluginContext(ctx2)
	if got2.RequestPath != "/second" {
		t.Errorf("expected /second, got %s", got2.RequestPath)
	}

	// Original context unchanged
	gotOrig := GetPluginContext(ctx)
	if gotOrig.RequestPath != "/first" {
		t.Errorf("original context should still have /first, got %s", gotOrig.RequestPath)
	}
}

// TestWithSharedData_ContextIsolation tests shared data context isolation.
func TestWithSharedData_ContextIsolation(t *testing.T) {
	sd1 := newSharedData()
	sd2 := newSharedData()

	sd1.mu.Lock()
	sd1.data["key"] = []byte("from-sd1")
	sd1.mu.Unlock()

	sd2.mu.Lock()
	sd2.data["key"] = []byte("from-sd2")
	sd2.mu.Unlock()

	ctx1 := WithSharedData(context.Background(), sd1)
	ctx2 := WithSharedData(context.Background(), sd2)

	got1 := getSharedData(ctx1)
	got2 := getSharedData(ctx2)

	got1.mu.RLock()
	v1 := string(got1.data["key"])
	got1.mu.RUnlock()

	got2.mu.RLock()
	v2 := string(got2.data["key"])
	got2.mu.RUnlock()

	if v1 != "from-sd1" {
		t.Errorf("ctx1 should have from-sd1, got %s", v1)
	}
	if v2 != "from-sd2" {
		t.Errorf("ctx2 should have from-sd2, got %s", v2)
	}
}

// TestGetPluginContext_WithAllFields tests PluginContext round-trip with all fields.
func TestGetPluginContext_WithAllFields(t *testing.T) {
	pc := &PluginContext{
		RequestMethod:   "POST",
		RequestPath:     "/api/data",
		RequestHeaders:  map[string]string{"Authorization": "Bearer xyz"},
		RequestBody:     []byte(`{"key":"val"}`),
		ResponseStatus:  201,
		ResponseHeaders: map[string]string{"X-Custom": "resp"},
		ResponseBody:    []byte(`{"ok":true}`),
		Config:          map[string]string{"cfg": "val"},
		ShouldContinue:  true,
		Logger:          observability.NewLogger(observability.LevelDebug),
	}

	ctx := WithPluginContext(context.Background(), pc)
	got := GetPluginContext(ctx)

	if got.RequestMethod != "POST" {
		t.Errorf("RequestMethod = %s, want POST", got.RequestMethod)
	}
	if got.ResponseStatus != 201 {
		t.Errorf("ResponseStatus = %d, want 201", got.ResponseStatus)
	}
	if got.Config["cfg"] != "val" {
		t.Errorf("Config[cfg] = %s, want val", got.Config["cfg"])
	}
	if !got.ShouldContinue {
		t.Error("expected ShouldContinue true")
	}
	if got.Logger == nil {
		t.Error("expected Logger to be set")
	}
	if !bytes.Equal(got.RequestBody, []byte(`{"key":"val"}`)) {
		t.Error("RequestBody mismatch")
	}
}

// =============================================================================
// Registry Concurrent Access Test
// =============================================================================

// TestRegistry_ConcurrentAccess tests concurrent publish, pull, search, delete.
func TestRegistry_ConcurrentAccess(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})

	var wg sync.WaitGroup

	// Concurrent publishes
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			entry := &RegistryEntry{
				Name:    fmt.Sprintf("plugin-%d", id),
				Version: "1.0.0",
			}
			r.Publish(entry, []byte(fmt.Sprintf("data-%d", id)))
		}(i)
	}
	wg.Wait()

	// Concurrent reads
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r.Pull(fmt.Sprintf("plugin-%d", id), "1.0.0")
			r.Search(&SearchQuery{})
			r.GetStats()
		}(i)
	}
	wg.Wait()

	stats := r.GetStats()
	if stats["total_plugins"] != 20 {
		t.Errorf("expected 20 plugins, got %d", stats["total_plugins"])
	}
}

// TestRegistry_PublishDownloadTracking tests download counter increments.
func TestRegistry_PublishDownloadTracking(t *testing.T) {
	r := NewRegistry(&RegistryConfig{
		DefaultRegistry: "test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})

	entry := &RegistryEntry{Name: "downloads-test", Version: "1.0.0"}
	r.Publish(entry, []byte("data"))

	for i := 0; i < 5; i++ {
		r.Pull("downloads-test", "1.0.0")
	}

	got, _ := r.GetEntry("downloads-test", "1.0.0")
	if got.Downloads != 5 {
		t.Errorf("expected 5 downloads, got %d", got.Downloads)
	}
}

// TestPluginLanguageAndCategory tests the type constants.
func TestPluginLanguageAndCategory(t *testing.T) {
	if LangRust != "rust" {
		t.Error("unexpected LangRust")
	}
	if LangGo != "go" {
		t.Error("unexpected LangGo")
	}
	if LangAssemblyScript != "assemblyscript" {
		t.Error("unexpected LangAssemblyScript")
	}
	if LangCpp != "cpp" {
		t.Error("unexpected LangCpp")
	}
	if LangUnknown != "unknown" {
		t.Error("unexpected LangUnknown")
	}
	if CategoryAuth != "auth" {
		t.Error("unexpected CategoryAuth")
	}
	if CategoryRateLimit != "rate_limit" {
		t.Error("unexpected CategoryRateLimit")
	}
	if CategoryTransform != "transform" {
		t.Error("unexpected CategoryTransform")
	}
	if CategoryObservability != "observability" {
		t.Error("unexpected CategoryObservability")
	}
	if CategorySecurity != "security" {
		t.Error("unexpected CategorySecurity")
	}
	if CategoryCustom != "custom" {
		t.Error("unexpected CategoryCustom")
	}
}

// ---------------------------------------------------------------------------
// SandboxedPlugin tests
// ---------------------------------------------------------------------------

func TestDefaultSandboxConfig(t *testing.T) {
	cfg := DefaultSandboxConfig()
	if cfg == nil {
		t.Fatal("DefaultSandboxConfig returned nil")
	}
	if cfg.MaxMemoryBytes != 64*1024*1024 {
		t.Errorf("MaxMemoryBytes = %d, want %d", cfg.MaxMemoryBytes, 64*1024*1024)
	}
	if cfg.MaxCPUTimeMs != 100 {
		t.Errorf("MaxCPUTimeMs = %d, want 100", cfg.MaxCPUTimeMs)
	}
	if cfg.MaxExecutionTimeMs != 500 {
		t.Errorf("MaxExecutionTimeMs = %d, want 500", cfg.MaxExecutionTimeMs)
	}
	if cfg.MaxFuelUnits != 1_000_000 {
		t.Errorf("MaxFuelUnits = %d, want 1000000", cfg.MaxFuelUnits)
	}
	if cfg.AllowNetworkAccess {
		t.Error("AllowNetworkAccess should be false by default")
	}
	if cfg.AllowFileSystemAccess {
		t.Error("AllowFileSystemAccess should be false by default")
	}
	if cfg.MaxInstances != 10 {
		t.Errorf("MaxInstances = %d, want 10", cfg.MaxInstances)
	}
	if len(cfg.AllowedHostFunctions) != 7 {
		t.Errorf("AllowedHostFunctions len = %d, want 7", len(cfg.AllowedHostFunctions))
	}
}

func TestNewSandboxedPlugin(t *testing.T) {
	tests := []struct {
		name     string
		manifest *PluginManifest
		sandbox  *SandboxConfig
		wantErr  string
	}{
		{
			name:     "nil manifest returns error",
			manifest: nil,
			sandbox:  DefaultSandboxConfig(),
			wantErr:  "manifest is required",
		},
		{
			name: "nil sandbox uses defaults",
			manifest: &PluginManifest{
				Name:         "test-plugin",
				Version:      "1.0.0",
				Capabilities: []PluginCapability{CapabilityReadHeaders},
			},
			sandbox: nil,
		},
		{
			name: "valid manifest and sandbox",
			manifest: &PluginManifest{
				Name:         "test-plugin",
				Version:      "1.0.0",
				Capabilities: []PluginCapability{CapabilityReadHeaders, CapabilityWriteHeaders},
			},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name: "network access denied",
			manifest: &PluginManifest{
				Name:         "net-plugin",
				Version:      "1.0.0",
				Capabilities: []PluginCapability{CapabilityNetworkAccess},
			},
			sandbox: &SandboxConfig{
				AllowNetworkAccess: false,
				MaxInstances:       5,
			},
			wantErr: "capability validation failed",
		},
		{
			name: "network access allowed",
			manifest: &PluginManifest{
				Name:         "net-plugin",
				Version:      "1.0.0",
				Capabilities: []PluginCapability{CapabilityNetworkAccess},
			},
			sandbox: &SandboxConfig{
				AllowNetworkAccess: true,
				MaxInstances:       5,
			},
		},
		{
			name: "unknown capability",
			manifest: &PluginManifest{
				Name:         "bad-plugin",
				Version:      "1.0.0",
				Capabilities: []PluginCapability{"teleportation"},
			},
			sandbox: DefaultSandboxConfig(),
			wantErr: "capability validation failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sp, err := NewSandboxedPlugin(tt.manifest, tt.sandbox)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %q, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if sp == nil {
				t.Fatal("expected non-nil SandboxedPlugin")
			}
		})
	}
}

func TestValidateCapabilities(t *testing.T) {
	tests := []struct {
		name    string
		caps    []PluginCapability
		sandbox *SandboxConfig
		wantErr bool
	}{
		{
			name:    "read_headers allowed",
			caps:    []PluginCapability{CapabilityReadHeaders},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "write_headers allowed",
			caps:    []PluginCapability{CapabilityWriteHeaders},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "read_body allowed",
			caps:    []PluginCapability{CapabilityReadBody},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "write_body allowed",
			caps:    []PluginCapability{CapabilityWriteBody},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "shared_state allowed",
			caps:    []PluginCapability{CapabilitySharedState},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "metrics allowed",
			caps:    []PluginCapability{CapabilityMetrics},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "logging allowed",
			caps:    []PluginCapability{CapabilityLogging},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "network_access denied by default",
			caps:    []PluginCapability{CapabilityNetworkAccess},
			sandbox: DefaultSandboxConfig(),
			wantErr: true,
		},
		{
			name: "network_access allowed when configured",
			caps: []PluginCapability{CapabilityNetworkAccess},
			sandbox: &SandboxConfig{
				AllowNetworkAccess: true,
				MaxInstances:       5,
			},
		},
		{
			name:    "unknown capability rejected",
			caps:    []PluginCapability{"fly"},
			sandbox: DefaultSandboxConfig(),
			wantErr: true,
		},
		{
			name:    "empty capabilities allowed",
			caps:    []PluginCapability{},
			sandbox: DefaultSandboxConfig(),
		},
		{
			name:    "multiple valid capabilities",
			caps:    []PluginCapability{CapabilityReadHeaders, CapabilityWriteHeaders, CapabilityLogging, CapabilityMetrics},
			sandbox: DefaultSandboxConfig(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCapabilities(tt.caps, tt.sandbox)
			if tt.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestSandboxedPlugin_Execute(t *testing.T) {
	manifest := &PluginManifest{
		Name:         "exec-plugin",
		Version:      "1.0.0",
		Capabilities: []PluginCapability{CapabilityReadHeaders},
	}
	sandbox := &SandboxConfig{
		MaxExecutionTimeMs: 1000,
		MaxInstances:       2,
	}

	sp, err := NewSandboxedPlugin(manifest, sandbox)
	if err != nil {
		t.Fatalf("NewSandboxedPlugin: %v", err)
	}

	t.Run("normal execution", func(t *testing.T) {
		data := map[string]string{"key": "value", "foo": "bar"}
		result, err := sp.Execute(context.Background(), "on_request", data)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if result["key"] != "value" {
			t.Errorf("result[key] = %q, want %q", result["key"], "value")
		}
		if result["foo"] != "bar" {
			t.Errorf("result[foo] = %q, want %q", result["foo"], "bar")
		}
		if result["plugin"] != "exec-plugin" {
			t.Errorf("result[plugin] = %q, want %q", result["plugin"], "exec-plugin")
		}
		if result["phase"] != "on_request" {
			t.Errorf("result[phase] = %q, want %q", result["phase"], "on_request")
		}
	})

	t.Run("cancelled context before acquiring slot", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // cancel immediately
		_, err := sp.Execute(ctx, "on_request", nil)
		if err == nil {
			t.Fatal("expected error from cancelled context")
		}
	})
}

func TestSandboxedPlugin_Execute_MaxInstances(t *testing.T) {
	manifest := &PluginManifest{
		Name:         "pool-plugin",
		Version:      "1.0.0",
		Capabilities: []PluginCapability{CapabilityReadHeaders},
	}
	sandbox := &SandboxConfig{
		MaxExecutionTimeMs: 2000,
		MaxInstances:       2,
	}

	sp, err := NewSandboxedPlugin(manifest, sandbox)
	if err != nil {
		t.Fatalf("NewSandboxedPlugin: %v", err)
	}

	// Run concurrent executions; all should succeed with MaxInstances=2
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			data := map[string]string{"i": fmt.Sprintf("%d", i)}
			_, err := sp.Execute(context.Background(), "on_request", data)
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("concurrent Execute error: %v", err)
	}
}

func TestSandboxedPlugin_GetStats(t *testing.T) {
	manifest := &PluginManifest{
		Name:         "stats-plugin",
		Version:      "1.0.0",
		Capabilities: []PluginCapability{CapabilityReadHeaders},
	}
	sp, err := NewSandboxedPlugin(manifest, DefaultSandboxConfig())
	if err != nil {
		t.Fatalf("NewSandboxedPlugin: %v", err)
	}

	// Execute a few times
	for i := 0; i < 3; i++ {
		_, _ = sp.Execute(context.Background(), "on_request", map[string]string{"k": "v"})
	}

	stats := sp.GetStats()
	if stats["invocations"] != 3 {
		t.Errorf("invocations = %d, want 3", stats["invocations"])
	}
	if stats["errors"] != 0 {
		t.Errorf("errors = %d, want 0", stats["errors"])
	}
	if stats["timeout_errors"] != 0 {
		t.Errorf("timeout_errors = %d, want 0", stats["timeout_errors"])
	}
	if stats["avg_duration_ns"] <= 0 {
		t.Error("avg_duration_ns should be > 0 after executions")
	}
}

// ---------------------------------------------------------------------------
// OCIDistribution tests
// ---------------------------------------------------------------------------

func TestNewOCIDistribution(t *testing.T) {
	t.Run("nil config uses defaults", func(t *testing.T) {
		reg := NewRegistry(nil)
		oci := NewOCIDistribution(nil, reg)
		if oci == nil {
			t.Fatal("expected non-nil OCIDistribution")
		}
	})

	t.Run("custom config", func(t *testing.T) {
		reg := NewRegistry(nil)
		cfg := &OCIConfig{
			RegistryURL:     "oci://custom.io",
			Namespace:       "custom-ns",
			SigningEnabled:  false,
			ScanningEnabled: false,
		}
		oci := NewOCIDistribution(cfg, reg)
		if oci == nil {
			t.Fatal("expected non-nil OCIDistribution")
		}
	})
}

func TestOCIDistribution_Push(t *testing.T) {
	tests := []struct {
		name     string
		manifest *PluginManifest
		data     []byte
		signing  bool
		scanning bool
		wantErr  string
	}{
		{
			name:     "nil manifest",
			manifest: nil,
			data:     []byte("wasm-data"),
			wantErr:  "manifest and wasm data are required",
		},
		{
			name: "empty data",
			manifest: &PluginManifest{
				Name:    "test-plugin",
				Version: "1.0.0",
			},
			data:    []byte{},
			wantErr: "manifest and wasm data are required",
		},
		{
			name: "successful push with signing and scanning",
			manifest: &PluginManifest{
				Name:    "my-plugin",
				Version: "1.0.0",
				Author:  "tester",
			},
			data:     []byte("valid-wasm-binary"),
			signing:  true,
			scanning: true,
		},
		{
			name: "push without signing or scanning",
			manifest: &PluginManifest{
				Name:    "plain-plugin",
				Version: "0.1.0",
				Author:  "dev",
			},
			data:     []byte("wasm-binary"),
			signing:  false,
			scanning: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := NewRegistry(&RegistryConfig{
				DefaultRegistry: "oci://test.io",
				AllowUnverified: true,
				CacheTTL:        time.Hour,
			})
			oci := NewOCIDistribution(&OCIConfig{
				RegistryURL:     "oci://test.io",
				Namespace:       "plugins",
				SigningEnabled:  tt.signing,
				ScanningEnabled: tt.scanning,
			}, reg)

			artifact, err := oci.Push(tt.manifest, tt.data)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %q, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if artifact == nil {
				t.Fatal("expected non-nil artifact")
			}
			if !strings.HasPrefix(artifact.Digest, "sha256:") {
				t.Errorf("digest = %q, want sha256: prefix", artifact.Digest)
			}
			if artifact.Size != int64(len(tt.data)) {
				t.Errorf("size = %d, want %d", artifact.Size, len(tt.data))
			}
			if artifact.Signed != tt.signing {
				t.Errorf("signed = %v, want %v", artifact.Signed, tt.signing)
			}
			if artifact.Scanned != tt.scanning {
				t.Errorf("scanned = %v, want %v", artifact.Scanned, tt.scanning)
			}
			if tt.scanning && artifact.ScanResult == nil {
				t.Error("expected non-nil ScanResult when scanning enabled")
			}
			if !strings.Contains(artifact.Reference, tt.manifest.Name) {
				t.Errorf("reference = %q, want to contain %q", artifact.Reference, tt.manifest.Name)
			}
		})
	}
}

func TestOCIDistribution_Pull(t *testing.T) {
	reg := NewRegistry(&RegistryConfig{
		DefaultRegistry: "oci://test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})
	oci := NewOCIDistribution(&OCIConfig{
		RegistryURL:     "oci://test.io",
		Namespace:       "plugins",
		SigningEnabled:  true,
		ScanningEnabled: false,
	}, reg)

	manifest := &PluginManifest{
		Name:    "pull-plugin",
		Version: "2.0.0",
		Author:  "tester",
	}
	wasmData := []byte("pull-test-wasm-binary")

	_, err := oci.Push(manifest, wasmData)
	if err != nil {
		t.Fatalf("Push: %v", err)
	}

	t.Run("pull existing artifact", func(t *testing.T) {
		artifact, data, err := oci.Pull("pull-plugin", "2.0.0")
		if err != nil {
			t.Fatalf("Pull: %v", err)
		}
		if artifact == nil {
			t.Fatal("expected non-nil artifact")
		}
		if data == nil {
			t.Fatal("expected non-nil data")
		}
		if artifact.Signed != true {
			t.Error("expected artifact to be signed")
		}
	})

	t.Run("pull non-existent artifact", func(t *testing.T) {
		_, _, err := oci.Pull("no-such-plugin", "9.9.9")
		if err == nil {
			t.Fatal("expected error for non-existent plugin")
		}
	})
}

func TestOCIDistribution_Scan(t *testing.T) {
	reg := NewRegistry(nil)
	oci := NewOCIDistribution(&OCIConfig{
		RegistryURL:     "oci://test.io",
		Namespace:       "plugins",
		ScanningEnabled: true,
	}, reg)

	t.Run("small data is clean", func(t *testing.T) {
		result := oci.scan([]byte("small-data"))
		if !result.Scanned {
			t.Error("expected Scanned=true")
		}
		if !result.Clean {
			t.Error("expected Clean=true for small data")
		}
		if len(result.Warnings) != 0 {
			t.Errorf("expected 0 warnings, got %d", len(result.Warnings))
		}
	})

	t.Run("large data produces warning", func(t *testing.T) {
		// Create data > 100MB
		largeData := make([]byte, 101*1024*1024)
		result := oci.scan(largeData)
		if !result.Scanned {
			t.Error("expected Scanned=true")
		}
		if len(result.Warnings) == 0 {
			t.Error("expected warning for data exceeding 100MB")
		}
	})
}

func TestOCIDistribution_GetStats(t *testing.T) {
	reg := NewRegistry(&RegistryConfig{
		DefaultRegistry: "oci://test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})
	oci := NewOCIDistribution(&OCIConfig{
		RegistryURL:     "oci://test.io",
		Namespace:       "plugins",
		SigningEnabled:  true,
		ScanningEnabled: true,
	}, reg)

	manifest := &PluginManifest{Name: "stat-plugin", Version: "1.0.0", Author: "a"}
	_, _ = oci.Push(manifest, []byte("data"))

	stats := oci.GetStats()
	if stats["push_count"] != 1 {
		t.Errorf("push_count = %d, want 1", stats["push_count"])
	}
	if stats["scan_count"] != 1 {
		t.Errorf("scan_count = %d, want 1", stats["scan_count"])
	}
	if stats["sign_count"] != 1 {
		t.Errorf("sign_count = %d, want 1", stats["sign_count"])
	}
	if stats["pull_count"] != 0 {
		t.Errorf("pull_count = %d, want 0", stats["pull_count"])
	}
}

// ---------------------------------------------------------------------------
// DeveloperPortal tests
// ---------------------------------------------------------------------------

func newTestPortal(t *testing.T) *DeveloperPortal {
	t.Helper()
	reg := NewRegistry(nil)
	cat := NewCatalog(reg)
	oci := NewOCIDistribution(nil, reg)
	return NewDeveloperPortal(reg, cat, oci)
}

func TestNewDeveloperPortal(t *testing.T) {
	portal := newTestPortal(t)
	if portal == nil {
		t.Fatal("expected non-nil DeveloperPortal")
	}
}

func TestDeveloperPortal_GenerateDocumentation(t *testing.T) {
	portal := newTestPortal(t)
	manifest := &PluginManifest{
		Name:        "doc-plugin",
		Version:     "1.0.0",
		Description: "A test plugin",
		Capabilities: []PluginCapability{
			CapabilityReadHeaders,
			CapabilityLogging,
		},
		Config: []PluginConfigDef{
			{Name: "timeout", Type: "int", Required: true, Description: "Timeout in ms"},
		},
	}

	doc := portal.GenerateDocumentation(manifest)
	if doc == nil {
		t.Fatal("expected non-nil PluginDocumentation")
	}
	if doc.PluginName != "doc-plugin" {
		t.Errorf("PluginName = %q, want %q", doc.PluginName, "doc-plugin")
	}
	if doc.Version != "1.0.0" {
		t.Errorf("Version = %q, want %q", doc.Version, "1.0.0")
	}
	if doc.Description != "A test plugin" {
		t.Errorf("Description = %q, want %q", doc.Description, "A test plugin")
	}
	if len(doc.Capabilities) != 2 {
		t.Errorf("Capabilities len = %d, want 2", len(doc.Capabilities))
	}
	if len(doc.Configuration) != 1 {
		t.Errorf("Configuration len = %d, want 1", len(doc.Configuration))
	}
	if doc.GeneratedAt.IsZero() {
		t.Error("GeneratedAt should not be zero")
	}
}

func TestDeveloperPortal_GetDocumentation(t *testing.T) {
	portal := newTestPortal(t)

	t.Run("get existing documentation", func(t *testing.T) {
		manifest := &PluginManifest{
			Name:        "get-doc-plugin",
			Version:     "1.0.0",
			Description: "Doc test",
		}
		portal.GenerateDocumentation(manifest)

		doc, err := portal.GetDocumentation("get-doc-plugin")
		if err != nil {
			t.Fatalf("GetDocumentation: %v", err)
		}
		if doc.PluginName != "get-doc-plugin" {
			t.Errorf("PluginName = %q, want %q", doc.PluginName, "get-doc-plugin")
		}
	})

	t.Run("get missing documentation", func(t *testing.T) {
		_, err := portal.GetDocumentation("nonexistent-plugin")
		if err == nil {
			t.Fatal("expected error for missing documentation")
		}
		if !strings.Contains(err.Error(), "not found") {
			t.Errorf("error = %q, want containing 'not found'", err)
		}
	})
}

func TestDeveloperPortal_SearchPlugins(t *testing.T) {
	reg := NewRegistry(&RegistryConfig{
		DefaultRegistry: "oci://test.io",
		AllowUnverified: true,
		CacheTTL:        time.Hour,
	})
	cat := NewCatalog(reg)
	oci := NewOCIDistribution(nil, reg)
	portal := NewDeveloperPortal(reg, cat, oci)

	// Publish some test entries
	for _, entry := range []*RegistryEntry{
		{Name: "auth-plugin", Version: "1.0.0", Description: "Authentication filter", Author: "dev1", Verified: true, Tags: []string{"auth", "security"}},
		{Name: "rate-limit", Version: "2.0.0", Description: "Rate limiting filter", Author: "dev2", Verified: true, Tags: []string{"rate", "limit"}},
		{Name: "logger", Version: "1.0.0", Description: "Logging filter", Author: "dev1", Verified: false, Tags: []string{"logging"}},
	} {
		_ = reg.Publish(entry, []byte("wasm-data-"+entry.Name))
	}

	t.Run("search by keyword", func(t *testing.T) {
		results := portal.SearchPlugins("auth", "", 10)
		if len(results) == 0 {
			t.Fatal("expected at least one result for keyword 'auth'")
		}
		found := false
		for _, r := range results {
			if r.Name == "auth-plugin" {
				found = true
			}
		}
		if !found {
			t.Error("expected auth-plugin in results")
		}
	})

	t.Run("search with limit", func(t *testing.T) {
		results := portal.SearchPlugins("", "", 1)
		if len(results) > 1 {
			t.Errorf("expected at most 1 result, got %d", len(results))
		}
	})

	t.Run("search no matches", func(t *testing.T) {
		results := portal.SearchPlugins("nonexistent-xyz", "", 10)
		if len(results) != 0 {
			t.Errorf("expected 0 results, got %d", len(results))
		}
	})
}

func TestDeveloperPortal_GetStats(t *testing.T) {
	portal := newTestPortal(t)

	// Generate + get doc to bump doc_views, then search
	manifest := &PluginManifest{Name: "stat-doc", Version: "1.0.0", Description: "stat test"}
	portal.GenerateDocumentation(manifest)
	_, _ = portal.GetDocumentation("stat-doc")
	_ = portal.SearchPlugins("test", "", 10)

	stats := portal.GetStats()
	if stats["doc_views"] != 1 {
		t.Errorf("doc_views = %d, want 1", stats["doc_views"])
	}
	if stats["search_count"] != 1 {
		t.Errorf("search_count = %d, want 1", stats["search_count"])
	}
	if stats["downloads"] != 0 {
		t.Errorf("downloads = %d, want 0", stats["downloads"])
	}
}

func TestPluginDocumentation_ToJSON(t *testing.T) {
	doc := &PluginDocumentation{
		PluginName:  "json-plugin",
		Version:     "1.0.0",
		Description: "JSON test",
		Capabilities: []PluginCapability{
			CapabilityReadHeaders,
		},
		Configuration: []PluginConfigDef{
			{Name: "key", Type: "string", Required: true, Description: "A key"},
		},
		GeneratedAt: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
	}

	data, err := doc.ToJSON()
	if err != nil {
		t.Fatalf("ToJSON: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected non-empty JSON")
	}

	// Verify it round-trips
	var parsed PluginDocumentation
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if parsed.PluginName != "json-plugin" {
		t.Errorf("PluginName = %q, want %q", parsed.PluginName, "json-plugin")
	}
	if parsed.Version != "1.0.0" {
		t.Errorf("Version = %q, want %q", parsed.Version, "1.0.0")
	}
	if len(parsed.Capabilities) != 1 {
		t.Errorf("Capabilities len = %d, want 1", len(parsed.Capabilities))
	}
	if len(parsed.Configuration) != 1 {
		t.Errorf("Configuration len = %d, want 1", len(parsed.Configuration))
	}
}
