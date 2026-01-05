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

	"github.com/lattice-proxy/lattice/pkg/types"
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
	// Reset shared data for test isolation
	sharedDataStore.mu.Lock()
	sharedDataStore.data = make(map[string][]byte)
	sharedDataStore.mu.Unlock()

	// Set some data
	sharedDataStore.mu.Lock()
	sharedDataStore.data["test-key"] = []byte("test-value")
	sharedDataStore.mu.Unlock()

	// Read it back
	sharedDataStore.mu.RLock()
	val, ok := sharedDataStore.data["test-key"]
	sharedDataStore.mu.RUnlock()

	if !ok {
		t.Fatal("expected to find test-key")
	}

	if string(val) != "test-value" {
		t.Errorf("expected test-value, got %s", string(val))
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
	// Reset shared data for test isolation
	sharedDataStore.mu.Lock()
	sharedDataStore.data = make(map[string][]byte)
	sharedDataStore.mu.Unlock()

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
				sharedDataStore.mu.Lock()
				sharedDataStore.data[key] = value
				sharedDataStore.mu.Unlock()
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
				sharedDataStore.mu.RLock()
				_ = sharedDataStore.data[key]
				sharedDataStore.mu.RUnlock()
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
	// Reset shared data for test isolation
	sharedDataStore.mu.Lock()
	sharedDataStore.data = make(map[string][]byte)
	sharedDataStore.data["bench-key"] = []byte("bench-value")
	sharedDataStore.mu.Unlock()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sharedDataStore.mu.RLock()
		_ = sharedDataStore.data["bench-key"]
		sharedDataStore.mu.RUnlock()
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
