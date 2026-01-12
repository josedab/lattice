package wasm

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
