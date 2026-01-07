package chaos

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestEngine_AddExperiment(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		Name:    "Test Experiment",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultLatency,
				Percentage: 50,
				Latency: &LatencyConfig{
					Fixed: 100 * time.Millisecond,
				},
			},
		},
	}

	err := engine.AddExperiment(exp)
	if err != nil {
		t.Fatalf("failed to add experiment: %v", err)
	}

	if exp.ID == "" {
		t.Error("experiment ID should be set")
	}

	stats := engine.GetStats()
	if stats.TotalExperiments != 1 {
		t.Errorf("expected 1 total experiment, got %d", stats.TotalExperiments)
	}
	if stats.ActiveExperiments != 1 {
		t.Errorf("expected 1 active experiment, got %d", stats.ActiveExperiments)
	}
}

func TestEngine_EnableDisableExperiment(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "test-exp",
		Name:    "Test",
		Enabled: false,
	}
	engine.AddExperiment(exp)

	stats := engine.GetStats()
	if stats.ActiveExperiments != 0 {
		t.Errorf("expected 0 active experiments, got %d", stats.ActiveExperiments)
	}

	// Enable
	err := engine.EnableExperiment("test-exp")
	if err != nil {
		t.Fatalf("failed to enable: %v", err)
	}

	stats = engine.GetStats()
	if stats.ActiveExperiments != 1 {
		t.Errorf("expected 1 active experiment, got %d", stats.ActiveExperiments)
	}

	// Disable
	err = engine.DisableExperiment("test-exp")
	if err != nil {
		t.Fatalf("failed to disable: %v", err)
	}

	stats = engine.GetStats()
	if stats.ActiveExperiments != 0 {
		t.Errorf("expected 0 active experiments, got %d", stats.ActiveExperiments)
	}
}

func TestEngine_RemoveExperiment(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "test-exp",
		Name:    "Test",
		Enabled: true,
	}
	engine.AddExperiment(exp)

	err := engine.RemoveExperiment("test-exp")
	if err != nil {
		t.Fatalf("failed to remove: %v", err)
	}

	_, found := engine.GetExperiment("test-exp")
	if found {
		t.Error("experiment should be removed")
	}

	// Remove non-existent should error
	err = engine.RemoveExperiment("non-existent")
	if err == nil {
		t.Error("expected error for non-existent experiment")
	}
}

func TestEngine_ProcessRequest_Latency(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "latency-test",
		Name:    "Latency Test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultLatency,
				Percentage: 100, // Always apply
				Latency: &LatencyConfig{
					Fixed: 50 * time.Millisecond,
				},
			},
		},
		Selector: RequestSelector{
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	req := httptest.NewRequest("GET", "/test", nil)
	applied := engine.ProcessRequest(req)

	if applied == nil {
		t.Fatal("expected fault to be applied")
	}

	if applied.FaultType != FaultLatency {
		t.Errorf("expected latency fault, got %s", applied.FaultType)
	}

	if applied.Latency != 50*time.Millisecond {
		t.Errorf("expected 50ms latency, got %v", applied.Latency)
	}
}

func TestEngine_ProcessRequest_Error(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "error-test",
		Name:    "Error Test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultError,
				Percentage: 100,
				Error: &ErrorConfig{
					StatusCode: 503,
					Message:    "Service Unavailable",
				},
			},
		},
		Selector: RequestSelector{
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	req := httptest.NewRequest("GET", "/test", nil)
	applied := engine.ProcessRequest(req)

	if applied == nil {
		t.Fatal("expected fault to be applied")
	}

	if applied.StatusCode != 503 {
		t.Errorf("expected status 503, got %d", applied.StatusCode)
	}
}

func TestEngine_ProcessRequest_Selector(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "selector-test",
		Name:    "Selector Test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultError,
				Percentage: 100,
				Error: &ErrorConfig{
					StatusCode: 500,
				},
			},
		},
		Selector: RequestSelector{
			Paths:      []string{"/api/*"},
			Methods:    []string{"POST"},
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	// Should not match - wrong method
	req := httptest.NewRequest("GET", "/api/test", nil)
	applied := engine.ProcessRequest(req)
	if applied != nil {
		t.Error("should not apply to GET request")
	}

	// Should not match - wrong path
	req = httptest.NewRequest("POST", "/other/test", nil)
	applied = engine.ProcessRequest(req)
	if applied != nil {
		t.Error("should not apply to non-API path")
	}

	// Should match
	req = httptest.NewRequest("POST", "/api/users", nil)
	applied = engine.ProcessRequest(req)
	if applied == nil {
		t.Error("should apply to POST /api/users")
	}
}

func TestEngine_ProcessRequest_HeaderSelector(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "header-test",
		Name:    "Header Test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultError,
				Percentage: 100,
				Error: &ErrorConfig{
					StatusCode: 500,
				},
			},
		},
		Selector: RequestSelector{
			Headers: map[string]string{
				"X-Test": "chaos",
			},
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	// Without header - should not match
	req := httptest.NewRequest("GET", "/test", nil)
	applied := engine.ProcessRequest(req)
	if applied != nil {
		t.Error("should not apply without header")
	}

	// With header - should match
	req = httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Test", "chaos")
	applied = engine.ProcessRequest(req)
	if applied == nil {
		t.Error("should apply with matching header")
	}
}

func TestEngine_ProcessRequest_Disabled(t *testing.T) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "disabled-test",
		Name:    "Disabled Test",
		Enabled: false,
		Faults: []FaultConfig{
			{
				Type:       FaultError,
				Percentage: 100,
				Error: &ErrorConfig{
					StatusCode: 500,
				},
			},
		},
		Selector: RequestSelector{
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	req := httptest.NewRequest("GET", "/test", nil)
	applied := engine.ProcessRequest(req)
	if applied != nil {
		t.Error("disabled experiment should not apply")
	}
}

func TestEngine_Hooks(t *testing.T) {
	engine := NewEngine()

	hookCalled := false
	engine.AddHook(func(exp *Experiment, fault *FaultConfig, req *http.Request) {
		hookCalled = true
	})

	exp := &Experiment{
		ID:      "hook-test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultLatency,
				Percentage: 100,
				Latency:    &LatencyConfig{Fixed: time.Millisecond},
			},
		},
		Selector: RequestSelector{SampleRate: 100},
	}
	engine.AddExperiment(exp)

	req := httptest.NewRequest("GET", "/test", nil)
	engine.ProcessRequest(req)

	if !hookCalled {
		t.Error("hook should have been called")
	}
}

func TestMatchPath(t *testing.T) {
	tests := []struct {
		path    string
		pattern string
		want    bool
	}{
		{"/api/users", "/api/users", true},
		{"/api/users", "/api/*", true},
		{"/api/users/123", "/api/*", true},
		{"/api/users", "*", true},
		{"/api/users", "/*", true},
		{"/other/path", "/api/*", false},
		{"/api", "/api/users", false},
	}

	for _, tt := range tests {
		t.Run(tt.path+"_"+tt.pattern, func(t *testing.T) {
			got := matchPath(tt.path, tt.pattern)
			if got != tt.want {
				t.Errorf("matchPath(%q, %q) = %v, want %v", tt.path, tt.pattern, got, tt.want)
			}
		})
	}
}

func TestScenarios_NetworkLatency(t *testing.T) {
	exp := Scenarios.NetworkLatency(100*time.Millisecond, 50)

	if exp.Name != "Network Latency" {
		t.Errorf("unexpected name: %s", exp.Name)
	}

	if len(exp.Faults) != 1 {
		t.Fatalf("expected 1 fault, got %d", len(exp.Faults))
	}

	if exp.Faults[0].Type != FaultLatency {
		t.Errorf("expected latency fault")
	}

	if exp.Faults[0].Latency.Fixed != 100*time.Millisecond {
		t.Errorf("expected 100ms latency")
	}
}

func TestScenarios_ServiceUnavailable(t *testing.T) {
	exp := Scenarios.ServiceUnavailable(25)

	if len(exp.Faults) != 1 {
		t.Fatalf("expected 1 fault, got %d", len(exp.Faults))
	}

	if exp.Faults[0].Error.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503 status")
	}

	if exp.Faults[0].Percentage != 25 {
		t.Errorf("expected 25%% percentage")
	}
}

func TestScenarios_RandomErrors(t *testing.T) {
	exp := Scenarios.RandomErrors([]int{500, 502, 503}, 30)

	if len(exp.Faults) != 3 {
		t.Fatalf("expected 3 faults, got %d", len(exp.Faults))
	}

	// Each should have 10% (30/3)
	for _, f := range exp.Faults {
		if f.Percentage != 10 {
			t.Errorf("expected 10%% per fault, got %v", f.Percentage)
		}
	}
}

func TestFilter(t *testing.T) {
	engine := NewEngine()
	filter := NewFilter(engine)

	if filter.Name() != "chaos" {
		t.Errorf("expected name 'chaos', got %s", filter.Name())
	}
}

func TestCalculateLatency_Jitter(t *testing.T) {
	engine := NewEngine()

	cfg := &LatencyConfig{
		Fixed:  100 * time.Millisecond,
		Jitter: 20 * time.Millisecond,
	}

	// Run multiple times to verify jitter is applied
	minSeen := time.Hour
	maxSeen := time.Duration(0)

	for i := 0; i < 100; i++ {
		latency := engine.calculateLatency(cfg)
		if latency < minSeen {
			minSeen = latency
		}
		if latency > maxSeen {
			maxSeen = latency
		}
	}

	// Should see some variation due to jitter
	if maxSeen-minSeen < 10*time.Millisecond {
		t.Error("expected jitter to cause variation in latency")
	}
}

func TestCalculateLatency_Range(t *testing.T) {
	engine := NewEngine()

	cfg := &LatencyConfig{
		Min: 50 * time.Millisecond,
		Max: 150 * time.Millisecond,
	}

	for i := 0; i < 100; i++ {
		latency := engine.calculateLatency(cfg)
		if latency < cfg.Min || latency >= cfg.Max {
			t.Errorf("latency %v out of range [%v, %v)", latency, cfg.Min, cfg.Max)
		}
	}
}

func BenchmarkEngine_ProcessRequest(b *testing.B) {
	engine := NewEngine()

	exp := &Experiment{
		ID:      "bench-test",
		Enabled: true,
		Faults: []FaultConfig{
			{
				Type:       FaultLatency,
				Percentage: 50,
				Latency:    &LatencyConfig{Fixed: time.Nanosecond}, // Minimal latency for benchmark
			},
		},
		Selector: RequestSelector{
			Paths:      []string{"/api/*"},
			SampleRate: 100,
		},
	}
	engine.AddExperiment(exp)

	req := httptest.NewRequest("GET", "/api/test", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		engine.ProcessRequest(req)
	}
}

func BenchmarkEngine_MatchSelector(b *testing.B) {
	engine := NewEngine()

	selector := &RequestSelector{
		Paths:   []string{"/api/*", "/v1/*", "/v2/*"},
		Methods: []string{"GET", "POST", "PUT"},
		Headers: map[string]string{
			"X-API-Key": "test",
		},
		SampleRate: 100,
	}

	req := httptest.NewRequest("POST", "/api/users", nil)
	req.Header.Set("X-API-Key", "test")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		engine.matchesSelector(req, selector)
	}
}
