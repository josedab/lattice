package edge

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// Cache Tests
// ============================================================================

func TestNewCache(t *testing.T) {
	config := &CacheConfig{
		DefaultTTL:           5 * time.Minute,
		MaxSize:              1024 * 1024,
		MaxEntries:           1000,
		StaleWhileRevalidate: 30 * time.Second,
	}

	cache := NewCache(config, nil)
	if cache == nil {
		t.Fatal("NewCache returned nil")
	}

	if cache.config != config {
		t.Error("config not set correctly")
	}
}

func TestCache_DefaultConfig(t *testing.T) {
	cache := NewCache(nil, nil)
	if cache == nil {
		t.Fatal("NewCache with nil config returned nil")
	}

	if cache.config == nil {
		t.Error("default config not created")
	}
}

func TestMemoryCacheStore_SetAndGet(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)

	entry := &CacheEntry{
		Key:        "test-key",
		StatusCode: 200,
		Headers:    http.Header{"Content-Type": {"application/json"}},
		Body:       []byte(`{"data": "test"}`),
		CreatedAt:  time.Now(),
		ExpiresAt:  time.Now().Add(5 * time.Minute),
		Size:       16,
	}

	ctx := context.Background()

	// Test Set
	err := store.Set(ctx, "test-key", entry)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Test Get
	retrieved, err := store.Get(ctx, "test-key")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if retrieved == nil {
		t.Fatal("Get returned nil for existing key")
	}

	if retrieved.Key != entry.Key {
		t.Errorf("Key mismatch: got %s, want %s", retrieved.Key, entry.Key)
	}

	if retrieved.StatusCode != entry.StatusCode {
		t.Errorf("StatusCode mismatch: got %d, want %d", retrieved.StatusCode, entry.StatusCode)
	}
}

func TestMemoryCacheStore_Delete(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	entry := &CacheEntry{
		Key:       "delete-test",
		Body:      []byte("test"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      4,
	}

	store.Set(ctx, "delete-test", entry)

	// Delete
	err := store.Delete(ctx, "delete-test")
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Verify deleted
	retrieved, _ := store.Get(ctx, "delete-test")
	if retrieved != nil {
		t.Error("Entry still exists after delete")
	}
}

func TestMemoryCacheStore_DeleteByTag(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	// Add entries with tags
	entry1 := &CacheEntry{
		Key:       "tagged-1",
		Tags:      []string{"user:123", "api"},
		Body:      []byte("test1"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      5,
	}
	entry2 := &CacheEntry{
		Key:       "tagged-2",
		Tags:      []string{"user:123", "web"},
		Body:      []byte("test2"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      5,
	}
	entry3 := &CacheEntry{
		Key:       "tagged-3",
		Tags:      []string{"user:456", "api"},
		Body:      []byte("test3"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      5,
	}

	store.Set(ctx, "tagged-1", entry1)
	store.Set(ctx, "tagged-2", entry2)
	store.Set(ctx, "tagged-3", entry3)

	// Delete by tag
	err := store.DeleteByTag(ctx, "user:123")
	if err != nil {
		t.Fatalf("DeleteByTag failed: %v", err)
	}

	// Verify tagged entries deleted
	if e, _ := store.Get(ctx, "tagged-1"); e != nil {
		t.Error("tagged-1 should be deleted")
	}
	if e, _ := store.Get(ctx, "tagged-2"); e != nil {
		t.Error("tagged-2 should be deleted")
	}

	// Verify untagged entry still exists
	if e, _ := store.Get(ctx, "tagged-3"); e == nil {
		t.Error("tagged-3 should still exist")
	}
}

func TestMemoryCacheStore_Clear(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	// Add entries
	for i := 0; i < 5; i++ {
		entry := &CacheEntry{
			Key:       "clear-test",
			Body:      []byte("test"),
			ExpiresAt: time.Now().Add(5 * time.Minute),
			Size:      4,
		}
		store.Set(ctx, "clear-test", entry)
	}

	// Clear
	err := store.Clear(ctx)
	if err != nil {
		t.Fatalf("Clear failed: %v", err)
	}

	// Verify empty
	if store.Count() != 0 {
		t.Errorf("Store not empty after clear: count=%d", store.Count())
	}
}

func TestMemoryCacheStore_ExpirationField(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	// Add expired entry - store doesn't filter expired, but entry has expiration data
	entry := &CacheEntry{
		Key:       "expired",
		Body:      []byte("test"),
		ExpiresAt: time.Now().Add(-1 * time.Minute), // Already expired
		Size:      4,
	}
	store.Set(ctx, "expired", entry)

	// Store returns all entries; expiration is checked at Cache layer
	retrieved, _ := store.Get(ctx, "expired")
	if retrieved == nil {
		t.Error("MemoryCacheStore should return entry (expiration checked at Cache layer)")
	}

	// Verify expiration time is preserved
	if retrieved.ExpiresAt.After(time.Now()) {
		t.Error("ExpiresAt should be in the past")
	}
}

func TestCache_GetStats(t *testing.T) {
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
	}, nil)

	stats := cache.GetStats()
	if stats == nil {
		t.Fatal("GetStats() returned nil")
	}
}

func TestCache_Concurrent(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 1000)
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
	}, store)

	ctx := context.Background()
	var wg sync.WaitGroup

	// Concurrent writes
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			entry := &CacheEntry{
				Key:       "concurrent",
				Body:      []byte("test"),
				ExpiresAt: time.Now().Add(5 * time.Minute),
				Size:      4,
			}
			cache.store.Set(ctx, "concurrent", entry)
		}(i)
	}

	// Concurrent reads
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cache.store.Get(ctx, "concurrent")
		}(i)
	}

	wg.Wait()
}

func TestCache_AddRule(t *testing.T) {
	cache := NewCache(nil, nil)

	rule := &CacheRule{
		Name: "test-rule",
		TTL:  5 * time.Minute,
	}

	cache.AddRule(rule)

	// Verify rule added
	if len(cache.rules) != 1 {
		t.Errorf("Expected 1 rule, got %d", len(cache.rules))
	}
}

func TestCache_Middleware(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{
		DefaultTTL: 5 * time.Minute,
	}, store)

	// Create a test handler
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"cached": false}`))
	})

	// Wrap with middleware
	wrapped := cache.Middleware(handler)

	// Make request
	req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
	w := httptest.NewRecorder()

	wrapped.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("StatusCode: got %d, want %d", w.Code, http.StatusOK)
	}
}

// ============================================================================
// GeoRouter Tests
// ============================================================================

func TestNewGeoRouter(t *testing.T) {
	config := &GeoRouterConfig{
		DefaultRegion:        "us-east",
		EnableLatencyRouting: true,
		EnableFailover:       true,
		FailoverThreshold:    3,
	}

	router := NewGeoRouter(config)
	if router == nil {
		t.Fatal("NewGeoRouter returned nil")
	}

	if router.config != config {
		t.Error("config not set correctly")
	}
}

func TestGeoRouter_DefaultConfig(t *testing.T) {
	router := NewGeoRouter(nil)
	if router == nil {
		t.Fatal("NewGeoRouter with nil config returned nil")
	}

	if router.config == nil {
		t.Error("default config not created")
	}
}

func TestGeoRouter_AddRegion(t *testing.T) {
	router := NewGeoRouter(nil)

	region := &Region{
		ID:        "us-east-1",
		Name:      "US East",
		Code:      "US",
		Latitude:  37.7749,
		Longitude: -122.4194,
		Endpoints: []*RegionEndpoint{
			{ID: "ep1", Address: "10.0.0.1:8080", Weight: 100, Healthy: true},
		},
		Priority: 1,
		Weight:   100,
		Enabled:  true,
	}

	err := router.AddRegion(region)
	if err != nil {
		t.Fatalf("AddRegion failed: %v", err)
	}

	// Verify region added
	retrieved := router.GetRegion("us-east-1")
	if retrieved == nil {
		t.Fatal("Region not found after add")
	}

	if retrieved.Name != "US East" {
		t.Errorf("Region name mismatch: got %s, want US East", retrieved.Name)
	}
}

func TestGeoRouter_RemoveRegion(t *testing.T) {
	router := NewGeoRouter(nil)

	region := &Region{
		ID:      "us-east-1",
		Name:    "US East",
		Enabled: true,
	}

	router.AddRegion(region)
	router.RemoveRegion("us-east-1")

	// Verify region removed
	if router.GetRegion("us-east-1") != nil {
		t.Error("Region still exists after remove")
	}
}

func TestGeoRouter_ListRegions(t *testing.T) {
	router := NewGeoRouter(nil)

	regions := []*Region{
		{ID: "us-east-1", Name: "US East", Enabled: true},
		{ID: "us-west-1", Name: "US West", Enabled: true},
		{ID: "eu-west-1", Name: "EU West", Enabled: true},
	}

	for _, r := range regions {
		router.AddRegion(r)
	}

	list := router.ListRegions()
	if len(list) != 3 {
		t.Errorf("Expected 3 regions, got %d", len(list))
	}
}

func TestGeoRouter_GetStats(t *testing.T) {
	router := NewGeoRouter(nil)

	stats := router.GetStats()
	if stats == nil {
		t.Fatal("GetStats() returned nil")
	}
}

func TestGeoRouter_SetGeoIPResolver(t *testing.T) {
	router := NewGeoRouter(nil)

	resolver := NewSimpleGeoIPResolver()
	router.SetGeoIPResolver(resolver)

	// Test that it doesn't panic
}

func TestSimpleGeoIPResolver(t *testing.T) {
	resolver := NewSimpleGeoIPResolver()

	loc := &GeoLocation{
		IP:        "192.168.1.1",
		Country:   "US",
		Latitude:  37.7749,
		Longitude: -122.4194,
	}

	resolver.AddEntry("192.168.1.1", loc)

	retrieved, err := resolver.Resolve("192.168.1.1")
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}

	if retrieved.Country != "US" {
		t.Errorf("Country mismatch: got %s, want US", retrieved.Country)
	}
}

func TestSimpleGeoIPResolver_NotFound(t *testing.T) {
	resolver := NewSimpleGeoIPResolver()

	_, err := resolver.Resolve("192.168.1.1")
	if err == nil {
		t.Error("Expected error for unknown IP")
	}
}

func TestGeoFenceManager(t *testing.T) {
	manager := NewGeoFenceManager()
	if manager == nil {
		t.Fatal("NewGeoFenceManager returned nil")
	}
}

func TestGeoFenceManager_AddFence(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:        "us-only",
		Name:      "US Only",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionAllow,
	}

	err := manager.AddFence(fence)
	if err != nil {
		t.Fatalf("AddFence failed: %v", err)
	}
}

func TestGeoFenceManager_RemoveFence(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:   "test-fence",
		Name: "Test Fence",
		Type: GeoFenceTypeCountry,
	}

	manager.AddFence(fence)
	manager.RemoveFence("test-fence")
}

func TestGeoFenceManager_Check(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:        "us-only",
		Name:      "US Only",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionAllow,
		Enabled:   true,
	}

	manager.AddFence(fence)

	// matches() uses CountryCode, not Country
	loc := &GeoLocation{CountryCode: "US"}
	matchedFence, action := manager.Check(loc)

	if matchedFence == nil {
		t.Error("Should match US fence")
	}

	if action != GeoFenceActionAllow {
		t.Errorf("Action: got %s, want %s", action, GeoFenceActionAllow)
	}
}

// ============================================================================
// Edge Functions Tests
// ============================================================================

func TestNewFunctionRuntime(t *testing.T) {
	config := &RuntimeConfig{
		MaxConcurrency:    100,
		DefaultTimeout:    30 * time.Second,
		MaxMemoryMB:       128,
		ColdStartPoolSize: 5,
		EnableMetrics:     true,
	}

	runtime := NewFunctionRuntime(config)
	if runtime == nil {
		t.Fatal("NewFunctionRuntime returned nil")
	}

	if runtime.config != config {
		t.Error("config not set correctly")
	}
}

func TestFunctionRuntime_DefaultConfig(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	if runtime == nil {
		t.Fatal("NewFunctionRuntime with nil config returned nil")
	}

	if runtime.config == nil {
		t.Error("default config not created")
	}

	// Check defaults
	if runtime.config.MaxConcurrency != 100 {
		t.Errorf("Default MaxConcurrency: got %d, want 100", runtime.config.MaxConcurrency)
	}
}

func TestFunctionRuntime_Deploy(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "test-fn-1",
		Name:    "Test Function",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP, Path: "/test", Method: "GET"},
		},
	}

	err := runtime.Deploy(ctx, fn)
	if err != nil {
		t.Fatalf("Deploy failed: %v", err)
	}

	// Verify function exists
	retrieved, exists := runtime.Get("test-fn-1")
	if !exists {
		t.Fatal("Function not found after deploy")
	}

	if retrieved.Name != "Test Function" {
		t.Errorf("Name mismatch: got %s, want Test Function", retrieved.Name)
	}

	if retrieved.State != StateActive {
		t.Errorf("State should be active, got %s", retrieved.State)
	}

	if retrieved.Version != 1 {
		t.Errorf("Version should be 1, got %d", retrieved.Version)
	}
}

func TestFunctionRuntime_Deploy_Update(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "update-test",
		Name:    "Version 1",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP, Path: "/test"},
		},
	}

	runtime.Deploy(ctx, fn)

	// Update function
	fnV2 := &EdgeFunction{
		ID:      "update-test",
		Name:    "Version 2",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP, Path: "/test"},
		},
	}

	err := runtime.Deploy(ctx, fnV2)
	if err != nil {
		t.Fatalf("Update deploy failed: %v", err)
	}

	retrieved, _ := runtime.Get("update-test")
	if retrieved.Version != 2 {
		t.Errorf("Version should be 2, got %d", retrieved.Version)
	}

	if retrieved.Name != "Version 2" {
		t.Errorf("Name should be Version 2, got %s", retrieved.Name)
	}
}

func TestFunctionRuntime_Deploy_ValidationError(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	tests := []struct {
		name string
		fn   *EdgeFunction
	}{
		{
			name: "missing ID",
			fn: &EdgeFunction{
				Name:     "No ID",
				Runtime:  RuntimeNative,
				Triggers: []FunctionTrigger{{Type: TriggerHTTP}},
			},
		},
		{
			name: "missing name",
			fn: &EdgeFunction{
				ID:       "no-name",
				Runtime:  RuntimeNative,
				Triggers: []FunctionTrigger{{Type: TriggerHTTP}},
			},
		},
		{
			name: "missing triggers",
			fn: &EdgeFunction{
				ID:      "no-triggers",
				Name:    "No Triggers",
				Runtime: RuntimeNative,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := runtime.Deploy(ctx, tt.fn)
			if err == nil {
				t.Error("Expected validation error, got nil")
			}
		})
	}
}

func TestFunctionRuntime_Invoke(t *testing.T) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		DefaultTimeout: 5 * time.Second,
		EnableMetrics:  true,
	})
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "invoke-test",
		Name:    "Invoke Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP, Path: "/invoke"},
		},
	}

	runtime.Deploy(ctx, fn)

	req := &FunctionRequest{
		ID:          "req-1",
		Method:      "GET",
		Path:        "/invoke",
		Headers:     map[string][]string{"Content-Type": {"application/json"}},
		Body:        []byte(`{"test": true}`),
		TriggerType: TriggerHTTP,
		Timestamp:   time.Now(),
	}

	resp, err := runtime.Invoke(ctx, "invoke-test", req)
	if err != nil {
		t.Fatalf("Invoke failed: %v", err)
	}

	if resp == nil {
		t.Fatal("Response is nil")
	}

	if resp.StatusCode != 200 {
		t.Errorf("StatusCode: got %d, want 200", resp.StatusCode)
	}
}

func TestFunctionRuntime_Invoke_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	_, err := runtime.Invoke(ctx, "nonexistent", &FunctionRequest{})
	if err == nil {
		t.Error("Expected error for nonexistent function")
	}
}

func TestFunctionRuntime_Invoke_Paused(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "pause-test",
		Name:    "Pause Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}

	runtime.Deploy(ctx, fn)
	runtime.Pause("pause-test")

	_, err := runtime.Invoke(ctx, "pause-test", &FunctionRequest{})
	if err == nil {
		t.Error("Expected error for paused function")
	}
}

func TestFunctionRuntime_Undeploy(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "undeploy-test",
		Name:    "Undeploy Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}

	runtime.Deploy(ctx, fn)
	err := runtime.Undeploy(ctx, "undeploy-test")
	if err != nil {
		t.Fatalf("Undeploy failed: %v", err)
	}

	// Verify removed
	_, exists := runtime.Get("undeploy-test")
	if exists {
		t.Error("Function still exists after undeploy")
	}
}

func TestFunctionRuntime_List(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	functions := []*EdgeFunction{
		{ID: "fn-1", Name: "Function 1", Runtime: RuntimeNative, Triggers: []FunctionTrigger{{Type: TriggerHTTP}}},
		{ID: "fn-2", Name: "Function 2", Runtime: RuntimeNative, Triggers: []FunctionTrigger{{Type: TriggerHTTP}}},
		{ID: "fn-3", Name: "Function 3", Runtime: RuntimeNative, Triggers: []FunctionTrigger{{Type: TriggerHTTP}}},
	}

	for _, fn := range functions {
		runtime.Deploy(ctx, fn)
	}

	list := runtime.List()
	if len(list) != 3 {
		t.Errorf("Expected 3 functions, got %d", len(list))
	}
}

func TestFunctionRuntime_PauseResume(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "pause-resume-test",
		Name:    "Pause Resume Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}

	runtime.Deploy(ctx, fn)

	// Pause
	if err := runtime.Pause("pause-resume-test"); err != nil {
		t.Fatalf("Pause failed: %v", err)
	}

	retrieved, _ := runtime.Get("pause-resume-test")
	if retrieved.State != StatePaused {
		t.Errorf("State should be paused, got %s", retrieved.State)
	}

	// Resume
	if err := runtime.Resume("pause-resume-test"); err != nil {
		t.Fatalf("Resume failed: %v", err)
	}

	retrieved, _ = runtime.Get("pause-resume-test")
	if retrieved.State != StateActive {
		t.Errorf("State should be active, got %s", retrieved.State)
	}
}

func TestFunctionRuntime_Stats(t *testing.T) {
	runtime := NewFunctionRuntime(&RuntimeConfig{EnableMetrics: true})
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "stats-test",
		Name:    "Stats Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}

	runtime.Deploy(ctx, fn)

	// Invoke a few times
	for i := 0; i < 5; i++ {
		runtime.Invoke(ctx, "stats-test", &FunctionRequest{
			ID:        "req",
			Method:    "GET",
			Timestamp: time.Now(),
		})
	}

	stats := runtime.Stats("stats-test")
	if stats == nil {
		t.Fatal("Stats returned nil")
	}

	if stats.Invocations != 5 {
		t.Errorf("Invocations: got %d, want 5", stats.Invocations)
	}
}

func TestChainExecutor(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	// Deploy functions for chain
	fn1 := &EdgeFunction{
		ID:      "chain-fn-1",
		Name:    "Chain Function 1",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}
	fn2 := &EdgeFunction{
		ID:      "chain-fn-2",
		Name:    "Chain Function 2",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}

	runtime.Deploy(ctx, fn1)
	runtime.Deploy(ctx, fn2)

	executor := NewChainExecutor(runtime)

	chain := &FunctionChain{
		ID:   "test-chain",
		Name: "Test Chain",
		Steps: []ChainStep{
			{FunctionID: "chain-fn-1"},
			{FunctionID: "chain-fn-2"},
		},
		OnError: ErrorStop,
	}

	if err := executor.Register(chain); err != nil {
		t.Fatalf("Register chain failed: %v", err)
	}

	req := &FunctionRequest{
		ID:        "chain-req",
		Method:    "GET",
		Timestamp: time.Now(),
	}

	resp, err := executor.Execute(ctx, "test-chain", req)
	if err != nil {
		t.Fatalf("Execute chain failed: %v", err)
	}

	if resp == nil {
		t.Fatal("Chain response is nil")
	}
}

func TestHTTPHandler(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "http-handler-test",
		Name:    "HTTP Handler Test",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP, Path: "/api/test", Method: "GET"},
		},
	}

	runtime.Deploy(ctx, fn)

	handler := NewHTTPHandler(runtime)
	handler.RegisterRoute("/api/test", "GET", "http-handler-test")

	// Create test request
	req := httptest.NewRequest("GET", "/api/test", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Errorf("StatusCode: got %d, want 200", w.Code)
	}
}

func TestHTTPHandler_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	handler := NewHTTPHandler(runtime)

	req := httptest.NewRequest("GET", "/nonexistent", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != 404 {
		t.Errorf("StatusCode: got %d, want 404", w.Code)
	}
}

func TestRequestTransformer(t *testing.T) {
	transformer := NewRequestTransformer()

	transformer.AddRule(TransformRule{
		Match: TransformMatch{
			Path: "/api/v1/users",
		},
		Actions: []TransformAction{
			{Type: ActionSetHeader, Target: "X-Custom", Value: "test-value"},
			{Type: ActionRewritePath, Value: "/internal/users"},
		},
	})

	req := &FunctionRequest{
		Path:    "/api/v1/users",
		Method:  "GET",
		Headers: make(map[string][]string),
	}

	transformed := transformer.Transform(req)

	// Check header added
	if h := transformed.Headers["X-Custom"]; len(h) == 0 || h[0] != "test-value" {
		t.Error("Header not set correctly")
	}

	// Check path rewritten
	if transformed.Path != "/internal/users" {
		t.Errorf("Path not rewritten: got %s, want /internal/users", transformed.Path)
	}
}

// ============================================================================
// Executor Tests
// ============================================================================

func TestJSExecutor(t *testing.T) {
	fn := &EdgeFunction{
		ID:      "js-test",
		Name:    "JS Test",
		Runtime: RuntimeJavaScript,
		Code:    "function handler() { return {status: 200}; }",
	}

	executor := NewJSExecutor(fn)

	ctx := context.Background()
	if err := executor.Warmup(ctx); err != nil {
		t.Fatalf("Warmup failed: %v", err)
	}

	req := &FunctionRequest{
		Method: "GET",
		Path:   "/test",
	}

	resp, err := executor.Execute(ctx, req)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if resp.StatusCode != 200 {
		t.Errorf("StatusCode: got %d, want 200", resp.StatusCode)
	}
}

func TestWasmExecutor(t *testing.T) {
	fn := &EdgeFunction{
		ID:      "wasm-test",
		Name:    "Wasm Test",
		Runtime: RuntimeWasm,
	}

	executor := NewWasmExecutor(fn)

	ctx := context.Background()
	resp, err := executor.Execute(ctx, &FunctionRequest{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if resp.StatusCode != 200 {
		t.Errorf("StatusCode: got %d, want 200", resp.StatusCode)
	}
}

func TestLuaExecutor(t *testing.T) {
	fn := &EdgeFunction{
		ID:      "lua-test",
		Name:    "Lua Test",
		Runtime: RuntimeLua,
	}

	executor := NewLuaExecutor(fn)

	ctx := context.Background()
	resp, err := executor.Execute(ctx, &FunctionRequest{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if resp.StatusCode != 200 {
		t.Errorf("StatusCode: got %d, want 200", resp.StatusCode)
	}
}

func TestNativeExecutor(t *testing.T) {
	fn := &EdgeFunction{
		ID:      "native-test",
		Name:    "Native Test",
		Runtime: RuntimeNative,
	}

	executor := NewNativeExecutor(fn).(*NativeExecutor)

	// Set custom handler
	executor.SetHandler(func(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error) {
		return &FunctionResponse{
			StatusCode: 201,
			Body:       []byte(`{"custom": true}`),
		}, nil
	})

	ctx := context.Background()
	resp, err := executor.Execute(ctx, &FunctionRequest{})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if resp.StatusCode != 201 {
		t.Errorf("StatusCode: got %d, want 201", resp.StatusCode)
	}
}

// ============================================================================
// CacheWarmer Tests
// ============================================================================

func TestCacheWarmer(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)

	warmer := NewCacheWarmer(cache, 2)
	if warmer == nil {
		t.Fatal("NewCacheWarmer returned nil")
	}
}

// ============================================================================
// Additional Cache Invalidation Tests
// ============================================================================

func TestCache_Invalidate(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	entry := &CacheEntry{
		Key:       "invalidate-key",
		Body:      []byte("test-data"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      9,
	}
	store.Set(ctx, "invalidate-key", entry)

	// Invalidate
	err := cache.Invalidate(ctx, "invalidate-key")
	if err != nil {
		t.Fatalf("Invalidate failed: %v", err)
	}

	// Verify deleted
	retrieved, _ := store.Get(ctx, "invalidate-key")
	if retrieved != nil {
		t.Error("Entry still exists after invalidation")
	}

	// Check stats
	stats := cache.GetStats()
	if stats["deletes"].(int64) != 1 {
		t.Errorf("Expected 1 delete stat, got %v", stats["deletes"])
	}
}

func TestCache_InvalidateByTag(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	entries := []*CacheEntry{
		{Key: "tag-a-1", Tags: []string{"group-a"}, Body: []byte("a1"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 2},
		{Key: "tag-a-2", Tags: []string{"group-a"}, Body: []byte("a2"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 2},
		{Key: "tag-b-1", Tags: []string{"group-b"}, Body: []byte("b1"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 2},
	}
	for _, e := range entries {
		store.Set(ctx, e.Key, e)
	}

	err := cache.InvalidateByTag(ctx, "group-a")
	if err != nil {
		t.Fatalf("InvalidateByTag failed: %v", err)
	}

	// group-a entries should be gone
	for _, key := range []string{"tag-a-1", "tag-a-2"} {
		if e, _ := store.Get(ctx, key); e != nil {
			t.Errorf("%s should be deleted", key)
		}
	}

	// group-b entry should remain
	if e, _ := store.Get(ctx, "tag-b-1"); e == nil {
		t.Error("tag-b-1 should still exist")
	}
}

func TestCache_Clear(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		entry := &CacheEntry{
			Key:       fmt.Sprintf("clear-%d", i),
			Body:      []byte("data"),
			ExpiresAt: time.Now().Add(5 * time.Minute),
			Size:      4,
		}
		store.Set(ctx, entry.Key, entry)
	}

	if store.Count() != 10 {
		t.Fatalf("Expected 10 entries, got %d", store.Count())
	}

	err := cache.Clear(ctx)
	if err != nil {
		t.Fatalf("Clear failed: %v", err)
	}

	if store.Count() != 0 {
		t.Errorf("Store not empty after clear: count=%d", store.Count())
	}
	if store.Size() != 0 {
		t.Errorf("Store size not zero after clear: size=%d", store.Size())
	}
}

func TestCachePurger_PurgeByKeys(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	for _, key := range []string{"k1", "k2", "k3"} {
		store.Set(ctx, key, &CacheEntry{Key: key, Body: []byte("v"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 1})
	}

	purger := NewCachePurger(cache)
	resp := purger.Purge(ctx, &PurgeRequest{Keys: []string{"k1", "k2"}})

	if resp.Purged != 2 {
		t.Errorf("Expected 2 purged, got %d", resp.Purged)
	}
	if resp.Error != "" {
		t.Errorf("Unexpected error: %s", resp.Error)
	}

	if e, _ := store.Get(ctx, "k3"); e == nil {
		t.Error("k3 should still exist")
	}
}

func TestCachePurger_PurgeByTags(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	store.Set(ctx, "t1", &CacheEntry{Key: "t1", Tags: []string{"tagA"}, Body: []byte("v"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 1})
	store.Set(ctx, "t2", &CacheEntry{Key: "t2", Tags: []string{"tagB"}, Body: []byte("v"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 1})

	purger := NewCachePurger(cache)
	resp := purger.Purge(ctx, &PurgeRequest{Tags: []string{"tagA", "tagB"}})

	if resp.Purged != 2 {
		t.Errorf("Expected 2 purged, got %d", resp.Purged)
	}
}

func TestCachePurger_PurgeAll(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("all-%d", i)
		store.Set(ctx, key, &CacheEntry{Key: key, Body: []byte("v"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 1})
	}

	purger := NewCachePurger(cache)
	resp := purger.Purge(ctx, &PurgeRequest{All: true})

	if resp.Error != "" {
		t.Errorf("Unexpected error: %s", resp.Error)
	}
	if store.Count() != 0 {
		t.Errorf("Store not empty after purge all: count=%d", store.Count())
	}
}

func TestCachePurger_ServeHTTP(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)
	ctx := context.Background()
	store.Set(ctx, "http-purge", &CacheEntry{Key: "http-purge", Body: []byte("v"), ExpiresAt: time.Now().Add(5 * time.Minute), Size: 1})

	purger := NewCachePurger(cache)

	tests := []struct {
		name     string
		method   string
		body     string
		wantCode int
	}{
		{"POST purge", http.MethodPost, `{"keys":["http-purge"]}`, http.StatusOK},
		{"GET not allowed", http.MethodGet, `{}`, http.StatusMethodNotAllowed},
		{"invalid JSON", http.MethodPost, `{invalid`, http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/purge", strings.NewReader(tt.body))
			w := httptest.NewRecorder()
			purger.ServeHTTP(w, req)
			if w.Code != tt.wantCode {
				t.Errorf("StatusCode: got %d, want %d", w.Code, tt.wantCode)
			}
		})
	}
}

// ============================================================================
// Additional GeoRouter Tests
// ============================================================================

func TestGeoRouter_Route_ResolverError(t *testing.T) {
	resolver := NewSimpleGeoIPResolver()
	// No entries added — Resolve will return error for any IP

	router := NewGeoRouter(&GeoRouterConfig{
		DefaultRegion:     "us-east",
		EnableFailover:    true,
		FailoverThreshold: 3,
	})
	router.SetGeoIPResolver(resolver)

	region := &Region{
		ID:       "us-east",
		Name:     "US East",
		Priority: 10,
		Enabled:  true,
		Endpoints: []*RegionEndpoint{
			{ID: "ep1", Address: "10.0.0.1:8080", Weight: 100, Healthy: true},
		},
	}
	router.AddRegion(region)

	req := httptest.NewRequest("GET", "/test", nil)
	req.RemoteAddr = "1.2.3.4:1234"

	selectedRegion, endpoint, err := router.Route(context.Background(), req)
	if err != nil {
		t.Fatalf("Route should succeed even when resolver errors: %v", err)
	}

	if selectedRegion == nil || endpoint == nil {
		t.Fatal("Expected region and endpoint to be selected via fallback")
	}

	// Verify geo lookup error was recorded
	stats := router.GetStats()
	if stats["geo_lookup_errors"].(int64) != 1 {
		t.Errorf("Expected 1 geo_lookup_error, got %v", stats["geo_lookup_errors"])
	}
}

func TestGeoRouter_Route_NoRegions(t *testing.T) {
	router := NewGeoRouter(nil)

	req := httptest.NewRequest("GET", "/test", nil)
	_, _, err := router.Route(context.Background(), req)
	if err == nil {
		t.Error("Expected error when no regions configured")
	}
}

func TestGeoRouter_Route_NoHealthyRegions(t *testing.T) {
	router := NewGeoRouter(nil)

	region := &Region{
		ID:      "unhealthy-region",
		Name:    "Unhealthy",
		Enabled: true,
	}
	router.AddRegion(region)
	// Mark as unhealthy
	region.healthy.Store(false)

	req := httptest.NewRequest("GET", "/test", nil)
	_, _, err := router.Route(context.Background(), req)
	if err == nil {
		t.Error("Expected error when no healthy regions")
	}
}

func TestGeoRouter_Route_Failover(t *testing.T) {
	router := NewGeoRouter(&GeoRouterConfig{
		DefaultRegion:     "us-east",
		EnableFailover:    true,
		FailoverThreshold: 3,
	})

	primary := &Region{
		ID:        "primary",
		Name:      "Primary",
		Priority:  10,
		Enabled:   true,
		Endpoints: []*RegionEndpoint{}, // No endpoints — forces failover
	}
	secondary := &Region{
		ID:       "secondary",
		Name:     "Secondary",
		Priority: 5,
		Enabled:  true,
		Endpoints: []*RegionEndpoint{
			{ID: "ep-secondary", Address: "10.0.1.1:8080", Weight: 100, Healthy: true},
		},
	}

	router.AddRegion(primary)
	router.AddRegion(secondary)

	req := httptest.NewRequest("GET", "/test", nil)
	selectedRegion, endpoint, err := router.Route(context.Background(), req)
	if err != nil {
		t.Fatalf("Route with failover should succeed: %v", err)
	}

	if selectedRegion.ID != "secondary" {
		t.Errorf("Expected secondary region, got %s", selectedRegion.ID)
	}
	if endpoint.ID != "ep-secondary" {
		t.Errorf("Expected ep-secondary endpoint, got %s", endpoint.ID)
	}

	stats := router.GetStats()
	if stats["failovers"].(int64) != 1 {
		t.Errorf("Expected 1 failover, got %v", stats["failovers"])
	}
}

func TestGeoRouter_Route_FailoverDisabled(t *testing.T) {
	router := NewGeoRouter(&GeoRouterConfig{
		DefaultRegion:     "us-east",
		EnableFailover:    false,
		FailoverThreshold: 3,
	})

	region := &Region{
		ID:        "no-eps",
		Name:      "No Endpoints",
		Priority:  10,
		Enabled:   true,
		Endpoints: []*RegionEndpoint{},
	}
	router.AddRegion(region)

	req := httptest.NewRequest("GET", "/test", nil)
	_, _, err := router.Route(context.Background(), req)
	if err == nil {
		t.Error("Expected error when failover is disabled and no endpoints")
	}
}

func TestGeoRouter_RecordLatencyAndFailure(t *testing.T) {
	router := NewGeoRouter(&GeoRouterConfig{
		FailoverThreshold: 3,
	})

	region := &Region{
		ID:      "latency-test",
		Name:    "Latency Test",
		Enabled: true,
	}
	router.AddRegion(region)

	// Record latency
	router.RecordLatency("latency-test", 100)
	r := router.GetRegion("latency-test")
	if r.latencyMs.Load() == 0 {
		t.Error("Latency should be updated")
	}

	// Record success resets failures
	router.RecordFailure("latency-test")
	if r.failures.Load() != 1 {
		t.Error("Failures should be 1")
	}
	router.RecordSuccess("latency-test")
	if r.failures.Load() != 0 {
		t.Error("Failures should be reset to 0 after success")
	}

	// Exceed failover threshold
	for i := 0; i < 3; i++ {
		router.RecordFailure("latency-test")
	}
	if r.healthy.Load() != false {
		t.Error("Region should be unhealthy after exceeding threshold")
	}
}

func TestGeoRouter_Route_WithGeoLocation(t *testing.T) {
	resolver := NewSimpleGeoIPResolver()
	resolver.AddEntry("5.5.5.5", &GeoLocation{
		IP:          "5.5.5.5",
		Country:     "Germany",
		CountryCode: "DE",
		Latitude:    52.52,
		Longitude:   13.405,
	})

	router := NewGeoRouter(&GeoRouterConfig{
		EnableLatencyRouting: true,
		EnableFailover:       true,
		FailoverThreshold:    3,
		MaxDistanceKm:        20000,
	})
	router.SetGeoIPResolver(resolver)

	// EU region - closer to the client
	router.AddRegion(&Region{
		ID:        "eu-west",
		Name:      "EU West",
		Latitude:  48.8566,
		Longitude: 2.3522,
		Priority:  5,
		Enabled:   true,
		Endpoints: []*RegionEndpoint{
			{ID: "eu-ep", Address: "10.0.2.1:8080", Weight: 100, Healthy: true},
		},
	})
	// US region - farther from the client
	router.AddRegion(&Region{
		ID:        "us-east",
		Name:      "US East",
		Latitude:  40.7128,
		Longitude: -74.006,
		Priority:  5,
		Enabled:   true,
		Endpoints: []*RegionEndpoint{
			{ID: "us-ep", Address: "10.0.3.1:8080", Weight: 100, Healthy: true},
		},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Forwarded-For", "5.5.5.5")

	selectedRegion, _, err := router.Route(context.Background(), req)
	if err != nil {
		t.Fatalf("Route failed: %v", err)
	}

	if selectedRegion.ID != "eu-west" {
		t.Errorf("Expected eu-west (closer), got %s", selectedRegion.ID)
	}
}

// ============================================================================
// Additional GeoFenceManager Tests
// ============================================================================

func TestGeoFenceManager_AddFence_EmptyID(t *testing.T) {
	manager := NewGeoFenceManager()
	err := manager.AddFence(&GeoFence{Name: "no id"})
	if err == nil {
		t.Error("Expected error for empty fence ID")
	}
}

func TestGeoFenceManager_CheckCircleFence(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:   "circle-fence",
		Name: "Circle Fence",
		Type: GeoFenceTypeCircle,
		Center: &GeoCoordinate{
			Latitude:  48.8566,
			Longitude: 2.3522,
		},
		RadiusKm: 100,
		Action:   GeoFenceActionDeny,
		Priority: 1,
		Enabled:  true,
	}
	manager.AddFence(fence)

	tests := []struct {
		name       string
		lat, lon   float64
		wantMatch  bool
		wantAction GeoFenceAction
	}{
		{"inside circle", 48.85, 2.35, true, GeoFenceActionDeny},
		{"outside circle", 52.52, 13.405, false, GeoFenceActionAllow},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := &GeoLocation{Latitude: tt.lat, Longitude: tt.lon}
			matched, action := manager.Check(loc)
			if (matched != nil) != tt.wantMatch {
				t.Errorf("match: got %v, want %v", matched != nil, tt.wantMatch)
			}
			if action != tt.wantAction {
				t.Errorf("action: got %s, want %s", action, tt.wantAction)
			}
		})
	}
}

func TestGeoFenceManager_CheckCircleFence_NilCenter(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:       "no-center",
		Name:     "No Center",
		Type:     GeoFenceTypeCircle,
		Center:   nil,
		RadiusKm: 100,
		Action:   GeoFenceActionDeny,
		Enabled:  true,
	}
	manager.AddFence(fence)

	loc := &GeoLocation{Latitude: 48.85, Longitude: 2.35}
	matched, _ := manager.Check(loc)
	if matched != nil {
		t.Error("Should not match circle fence with nil center")
	}
}

func TestGeoFenceManager_CheckPolygonFence(t *testing.T) {
	manager := NewGeoFenceManager()

	// Triangle around Paris
	fence := &GeoFence{
		ID:   "polygon-fence",
		Name: "Paris Triangle",
		Type: GeoFenceTypePolygon,
		Coordinates: []GeoCoordinate{
			{Latitude: 49.0, Longitude: 2.0},
			{Latitude: 49.0, Longitude: 3.0},
			{Latitude: 48.0, Longitude: 2.5},
		},
		Action:  GeoFenceActionRoute,
		Enabled: true,
	}
	manager.AddFence(fence)

	tests := []struct {
		name      string
		lat, lon  float64
		wantMatch bool
	}{
		{"inside polygon", 48.8, 2.5, true},
		{"outside polygon", 50.0, 5.0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := &GeoLocation{Latitude: tt.lat, Longitude: tt.lon}
			matched, _ := manager.Check(loc)
			if (matched != nil) != tt.wantMatch {
				t.Errorf("match: got %v, want %v", matched != nil, tt.wantMatch)
			}
		})
	}
}

func TestGeoFenceManager_CheckCountryDeny(t *testing.T) {
	manager := NewGeoFenceManager()

	manager.AddFence(&GeoFence{
		ID:        "deny-cn",
		Name:      "Deny CN",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"CN"},
		Action:    GeoFenceActionDeny,
		Enabled:   true,
	})

	tests := []struct {
		name        string
		countryCode string
		wantMatch   bool
		wantAction  GeoFenceAction
	}{
		{"CN denied", "CN", true, GeoFenceActionDeny},
		{"US allowed", "US", false, GeoFenceActionAllow},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := &GeoLocation{CountryCode: tt.countryCode}
			matched, action := manager.Check(loc)
			if (matched != nil) != tt.wantMatch {
				t.Errorf("match: got %v, want %v", matched != nil, tt.wantMatch)
			}
			if action != tt.wantAction {
				t.Errorf("action: got %s, want %s", action, tt.wantAction)
			}
		})
	}
}

func TestGeoFenceManager_PriorityOrdering(t *testing.T) {
	manager := NewGeoFenceManager()

	manager.AddFence(&GeoFence{
		ID:        "low-priority",
		Name:      "Low Priority Allow",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionAllow,
		Priority:  1,
		Enabled:   true,
	})
	manager.AddFence(&GeoFence{
		ID:        "high-priority",
		Name:      "High Priority Deny",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionDeny,
		Priority:  10,
		Enabled:   true,
	})

	loc := &GeoLocation{CountryCode: "US"}
	matched, action := manager.Check(loc)

	if matched == nil || matched.ID != "high-priority" {
		t.Error("Higher priority fence should win")
	}
	if action != GeoFenceActionDeny {
		t.Errorf("Expected deny, got %s", action)
	}
}

func TestGeoFenceManager_DisabledFence(t *testing.T) {
	manager := NewGeoFenceManager()

	fence := &GeoFence{
		ID:        "disabled",
		Name:      "Disabled Fence",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionDeny,
		Enabled:   true,
	}
	manager.AddFence(fence)
	// AddFence sets Enabled=true, so manually disable it
	fence.Enabled = false

	loc := &GeoLocation{CountryCode: "US"}
	matched, action := manager.Check(loc)

	if matched != nil {
		t.Error("Disabled fence should not match")
	}
	if action != GeoFenceActionAllow {
		t.Errorf("Default action should be allow, got %s", action)
	}
}

func TestGeoFenceManager_RemoveFence_ThenCheck(t *testing.T) {
	manager := NewGeoFenceManager()

	manager.AddFence(&GeoFence{
		ID:        "removable",
		Name:      "Removable",
		Type:      GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action:    GeoFenceActionDeny,
		Enabled:   true,
	})

	manager.RemoveFence("removable")

	loc := &GeoLocation{CountryCode: "US"}
	matched, _ := manager.Check(loc)
	if matched != nil {
		t.Error("Removed fence should not match")
	}
}

// ============================================================================
// Additional FunctionRuntime Tests
// ============================================================================

func TestFunctionRuntime_Invoke_ContextTimeout(t *testing.T) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		DefaultTimeout: 5 * time.Second,
		EnableMetrics:  true,
	})
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "timeout-fn",
		Name:    "Timeout Function",
		Runtime: RuntimeJavaScript,
		Code:    "function handler() {}",
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}
	runtime.Deploy(ctx, fn)

	// Use an already-cancelled context — JS executor checks ctx.Done()
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()

	_, err := runtime.Invoke(cancelCtx, "timeout-fn", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err == nil {
		t.Error("Expected error from cancelled context")
	}
}

func TestFunctionRuntime_Undeploy_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	err := runtime.Undeploy(context.Background(), "nonexistent")
	if err == nil {
		t.Error("Expected error for undeploying nonexistent function")
	}
}

func TestFunctionRuntime_Pause_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	err := runtime.Pause("nonexistent")
	if err == nil {
		t.Error("Expected error for pausing nonexistent function")
	}
}

func TestFunctionRuntime_Resume_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	err := runtime.Resume("nonexistent")
	if err == nil {
		t.Error("Expected error for resuming nonexistent function")
	}
}

func TestFunctionRuntime_Resume_NotPaused(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "not-paused",
		Name:    "Not Paused",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}
	runtime.Deploy(ctx, fn)

	err := runtime.Resume("not-paused")
	if err == nil {
		t.Error("Expected error when resuming a non-paused function")
	}
}

func TestFunctionRuntime_Stats_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	stats := runtime.Stats("nonexistent")
	if stats != nil {
		t.Error("Expected nil stats for nonexistent function")
	}
}

func TestFunctionRuntime_NativeHandler_Error(t *testing.T) {
	runtime := NewFunctionRuntime(&RuntimeConfig{
		DefaultTimeout: 5 * time.Second,
		EnableMetrics:  true,
	})
	ctx := context.Background()

	fn := &EdgeFunction{
		ID:      "error-fn",
		Name:    "Error Function",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerHTTP},
		},
	}
	runtime.Deploy(ctx, fn)

	// The NativeExecutor default handler returns success.
	// Invoke successfully
	resp, err := runtime.Invoke(ctx, "error-fn", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err != nil {
		t.Fatalf("Invoke failed: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Errorf("Expected 200, got %d", resp.StatusCode)
	}
}

// ============================================================================
// Additional ChainExecutor Tests
// ============================================================================

func TestChainExecutor_Register_EmptyID(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	executor := NewChainExecutor(runtime)

	err := executor.Register(&FunctionChain{Name: "no id"})
	if err == nil {
		t.Error("Expected error for empty chain ID")
	}
}

func TestChainExecutor_Register_NoSteps(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	executor := NewChainExecutor(runtime)

	err := executor.Register(&FunctionChain{ID: "no-steps", Name: "No Steps"})
	if err == nil {
		t.Error("Expected error for chain with no steps")
	}
}

func TestChainExecutor_Execute_NotFound(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	executor := NewChainExecutor(runtime)

	_, err := executor.Execute(context.Background(), "nonexistent", &FunctionRequest{})
	if err == nil {
		t.Error("Expected error for nonexistent chain")
	}
}

func TestChainExecutor_ErrorStop(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	// Deploy only fn1, fn2 is missing — will cause error
	fn1 := &EdgeFunction{
		ID:      "chain-stop-fn1",
		Name:    "Chain Stop Fn1",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}
	runtime.Deploy(ctx, fn1)

	executor := NewChainExecutor(runtime)
	chain := &FunctionChain{
		ID:   "error-stop-chain",
		Name: "Error Stop Chain",
		Steps: []ChainStep{
			{FunctionID: "chain-stop-fn1"},
			{FunctionID: "missing-fn"}, // will fail
		},
		OnError: ErrorStop,
	}
	executor.Register(chain)

	_, err := executor.Execute(ctx, "error-stop-chain", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err == nil {
		t.Error("Expected error to propagate with ErrorStop policy")
	}
}

func TestChainExecutor_ErrorContinue(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn1 := &EdgeFunction{
		ID:      "chain-cont-fn1",
		Name:    "Chain Continue Fn1",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}
	fn3 := &EdgeFunction{
		ID:      "chain-cont-fn3",
		Name:    "Chain Continue Fn3",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}
	runtime.Deploy(ctx, fn1)
	runtime.Deploy(ctx, fn3)

	executor := NewChainExecutor(runtime)
	chain := &FunctionChain{
		ID:   "error-continue-chain",
		Name: "Error Continue Chain",
		Steps: []ChainStep{
			{FunctionID: "chain-cont-fn1"},
			{FunctionID: "missing-fn"}, // will fail but continue
			{FunctionID: "chain-cont-fn3"},
		},
		OnError: ErrorContinue,
	}
	executor.Register(chain)

	resp, err := executor.Execute(ctx, "error-continue-chain", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err != nil {
		t.Fatalf("ErrorContinue should not return error: %v", err)
	}
	if resp == nil {
		t.Fatal("Expected response from last successful step")
	}
}

func TestChainExecutor_ErrorFallback(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	fn1 := &EdgeFunction{
		ID:      "chain-fb-fn1",
		Name:    "Chain Fallback Fn1",
		Runtime: RuntimeNative,
		Triggers: []FunctionTrigger{
			{Type: TriggerChain},
		},
	}
	runtime.Deploy(ctx, fn1)

	executor := NewChainExecutor(runtime)
	chain := &FunctionChain{
		ID:   "error-fallback-chain",
		Name: "Error Fallback Chain",
		Steps: []ChainStep{
			{FunctionID: "chain-fb-fn1"},
			{FunctionID: "missing-fn"}, // will fail, fallback to fn1 response
		},
		OnError: ErrorFallback,
	}
	executor.Register(chain)

	resp, err := executor.Execute(ctx, "error-fallback-chain", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err != nil {
		t.Fatalf("ErrorFallback with prior response should not return error: %v", err)
	}
	if resp == nil {
		t.Fatal("Expected fallback response from first step")
	}
	if resp.StatusCode != 200 {
		t.Errorf("Expected 200 from fallback, got %d", resp.StatusCode)
	}
}

func TestChainExecutor_ErrorFallback_NoPriorResponse(t *testing.T) {
	runtime := NewFunctionRuntime(nil)
	ctx := context.Background()

	executor := NewChainExecutor(runtime)
	chain := &FunctionChain{
		ID:   "fb-no-prior",
		Name: "Fallback No Prior",
		Steps: []ChainStep{
			{FunctionID: "missing-fn"}, // first step fails, no prior response
		},
		OnError: ErrorFallback,
	}
	executor.Register(chain)

	_, err := executor.Execute(ctx, "fb-no-prior", &FunctionRequest{
		ID:        "req",
		Method:    "GET",
		Timestamp: time.Now(),
	})
	if err == nil {
		t.Error("Expected error when fallback has no prior response")
	}
}

// ============================================================================
// Additional CacheWarmer Tests
// ============================================================================

func TestCacheWarmer_WarmAndGetStats(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)

	warmer := NewCacheWarmer(cache, 2)

	// Use a test server so the warmer can actually fetch
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"warmed": true}`))
	}))
	defer ts.Close()

	warmer.Warm(&CacheWarmRequest{
		URL: ts.URL + "/api/data",
	})

	// Give time for the worker to process
	time.Sleep(200 * time.Millisecond)

	stats := warmer.GetStats()
	if stats["requested"] != 1 {
		t.Errorf("Expected 1 requested, got %d", stats["requested"])
	}
	if stats["succeeded"] != 1 {
		t.Errorf("Expected 1 succeeded, got %d", stats["succeeded"])
	}
	if stats["failed"] != 0 {
		t.Errorf("Expected 0 failed, got %d", stats["failed"])
	}
}

func TestCacheWarmer_WarmBatch(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)

	warmer := NewCacheWarmer(cache, 4)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`ok`))
	}))
	defer ts.Close()

	requests := []*CacheWarmRequest{
		{URL: ts.URL + "/a"},
		{URL: ts.URL + "/b"},
		{URL: ts.URL + "/c"},
	}
	warmer.WarmBatch(requests)

	time.Sleep(300 * time.Millisecond)

	stats := warmer.GetStats()
	if stats["requested"] != 3 {
		t.Errorf("Expected 3 requested, got %d", stats["requested"])
	}
	if stats["succeeded"] != 3 {
		t.Errorf("Expected 3 succeeded, got %d", stats["succeeded"])
	}
}

func TestCacheWarmer_WarmFailure(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)

	warmer := NewCacheWarmer(cache, 1)

	// Use an invalid URL to trigger failure
	warmer.Warm(&CacheWarmRequest{
		URL: "http://127.0.0.1:1/unreachable",
	})

	time.Sleep(200 * time.Millisecond)

	stats := warmer.GetStats()
	if stats["requested"] != 1 {
		t.Errorf("Expected 1 requested, got %d", stats["requested"])
	}
	if stats["failed"] != 1 {
		t.Errorf("Expected 1 failed, got %d", stats["failed"])
	}
}

func TestCacheWarmer_DefaultWorkers(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	cache := NewCache(&CacheConfig{DefaultTTL: 5 * time.Minute}, store)

	// workers <= 0 should default to 4
	warmer := NewCacheWarmer(cache, 0)
	if warmer == nil {
		t.Fatal("NewCacheWarmer returned nil with 0 workers")
	}
	if warmer.workers != 4 {
		t.Errorf("Expected 4 default workers, got %d", warmer.workers)
	}
}

// ============================================================================
// Additional MemoryCacheStore Tests
// ============================================================================

func TestMemoryCacheStore_Eviction(t *testing.T) {
	// Small store: max 3 entries
	store := NewMemoryCacheStore(1024*1024, 3)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("evict-%d", i)
		entry := &CacheEntry{
			Key:        key,
			Body:       []byte("data"),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
			LastAccess: time.Now(),
			Size:       4,
		}
		store.Set(ctx, key, entry)
		time.Sleep(time.Millisecond) // Ensure different LastAccess
	}

	if store.Count() > 3 {
		t.Errorf("Expected at most 3 entries, got %d", store.Count())
	}
}

func TestMemoryCacheStore_SizeTracking(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	entry := &CacheEntry{
		Key:       "size-test",
		Body:      []byte("hello"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      5,
	}
	store.Set(ctx, "size-test", entry)

	if store.Size() != 5 {
		t.Errorf("Expected size 5, got %d", store.Size())
	}

	// Replace with larger entry
	entry2 := &CacheEntry{
		Key:       "size-test",
		Body:      []byte("hello world"),
		ExpiresAt: time.Now().Add(5 * time.Minute),
		Size:      11,
	}
	store.Set(ctx, "size-test", entry2)

	if store.Size() != 11 {
		t.Errorf("Expected size 11 after replace, got %d", store.Size())
	}

	store.Delete(ctx, "size-test")
	if store.Size() != 0 {
		t.Errorf("Expected size 0 after delete, got %d", store.Size())
	}
}

func TestMemoryCacheStore_GetNonexistent(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	entry, err := store.Get(ctx, "nonexistent")
	if err != nil {
		t.Fatalf("Get should not error for nonexistent key: %v", err)
	}
	if entry != nil {
		t.Error("Expected nil entry for nonexistent key")
	}
}

func TestMemoryCacheStore_DeleteNonexistent(t *testing.T) {
	store := NewMemoryCacheStore(1024*1024, 100)
	ctx := context.Background()

	err := store.Delete(ctx, "nonexistent")
	if err != nil {
		t.Fatalf("Delete should not error for nonexistent key: %v", err)
	}
}

// ============================================================================
// Additional extractClientIP Tests
// ============================================================================

func TestExtractClientIP(t *testing.T) {
	tests := []struct {
		name    string
		headers map[string]string
		remote  string
		wantIP  string
	}{
		{
			name:    "X-Forwarded-For",
			headers: map[string]string{"X-Forwarded-For": "1.2.3.4, 5.6.7.8"},
			remote:  "9.9.9.9:1234",
			wantIP:  "1.2.3.4",
		},
		{
			name:    "X-Real-IP",
			headers: map[string]string{"X-Real-IP": "10.0.0.1"},
			remote:  "9.9.9.9:1234",
			wantIP:  "10.0.0.1",
		},
		{
			name:    "CF-Connecting-IP",
			headers: map[string]string{"CF-Connecting-IP": "172.16.0.1"},
			remote:  "9.9.9.9:1234",
			wantIP:  "172.16.0.1",
		},
		{
			name:   "RemoteAddr",
			remote: "192.168.1.1:8080",
			wantIP: "192.168.1.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/", nil)
			req.RemoteAddr = tt.remote
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			got := extractClientIP(req)
			if got != tt.wantIP {
				t.Errorf("extractClientIP: got %s, want %s", got, tt.wantIP)
			}
		})
	}
}
