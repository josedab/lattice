package edge

import (
	"context"
	"net/http"
	"net/http/httptest"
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
		ID:   "us-only",
		Name: "US Only",
		Type: GeoFenceTypeCountry,
		Countries: []string{"US"},
		Action: GeoFenceActionAllow,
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
