package mirror

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewMirror(t *testing.T) {
	mirror := NewMirror(nil)
	if mirror == nil {
		t.Fatal("mirror should not be nil")
	}

	stats := mirror.GetStats()
	if stats.TotalRequests.Load() != 0 {
		t.Error("expected 0 total requests")
	}
}

func TestMirror_StartStop(t *testing.T) {
	mirror := NewMirror(nil)

	ctx := context.Background()
	err := mirror.Start(ctx)
	if err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	if !mirror.running.Load() {
		t.Error("mirror should be running")
	}

	// Start again should fail
	err = mirror.Start(ctx)
	if err == nil {
		t.Error("expected error on double start")
	}

	err = mirror.Stop()
	if err != nil {
		t.Fatalf("failed to stop: %v", err)
	}

	if mirror.running.Load() {
		t.Error("mirror should not be running")
	}
}

func TestMirror_Mirror_FireAndForget(t *testing.T) {
	// Create a shadow server
	var shadowRequests atomic.Int64
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		shadowRequests.Add(1)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeFireAndForget

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	// Create a test request
	req := httptest.NewRequest("GET", "/api/test", nil)

	err := mirror.Mirror(req, nil)
	if err != nil {
		t.Fatalf("failed to mirror: %v", err)
	}

	// Wait for async processing
	time.Sleep(100 * time.Millisecond)

	stats := mirror.GetStats()
	if stats.MirroredRequests.Load() != 1 {
		t.Errorf("expected 1 mirrored request, got %d", stats.MirroredRequests.Load())
	}
	if shadowRequests.Load() != 1 {
		t.Errorf("expected 1 shadow request, got %d", shadowRequests.Load())
	}
}

func TestMirror_Mirror_Sync(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync
	config.CompareMode = CompareStatus

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	req := httptest.NewRequest("GET", "/api/test", nil)

	primaryResp := &CapturedResponse{
		StatusCode: 200,
		Body:       []byte(`{"status":"ok"}`),
	}

	err := mirror.Mirror(req, primaryResp)
	if err != nil {
		t.Fatalf("failed to mirror: %v", err)
	}

	stats := mirror.GetStats()
	if stats.SuccessfulMirrors.Load() != 1 {
		t.Errorf("expected 1 successful mirror, got %d", stats.SuccessfulMirrors.Load())
	}
}

func TestMirror_Mirror_WithBody(t *testing.T) {
	var receivedBody []byte
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	body := []byte(`{"key":"value"}`)
	req := httptest.NewRequest("POST", "/api/test", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	err := mirror.Mirror(req, nil)
	if err != nil {
		t.Fatalf("failed to mirror: %v", err)
	}

	if !bytes.Equal(receivedBody, body) {
		t.Errorf("expected body %s, got %s", body, receivedBody)
	}
}

func TestMirror_Mirror_Percentage(t *testing.T) {
	var shadowRequests atomic.Int64
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		shadowRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModePercentage
	config.Percentage = 50

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	for i := 0; i < 100; i++ {
		req := httptest.NewRequest("GET", "/api/test", nil)
		mirror.Mirror(req, nil)
	}

	time.Sleep(200 * time.Millisecond)

	// Should be roughly 50% mirrored
	stats := mirror.GetStats()
	mirrored := stats.MirroredRequests.Load()
	if mirrored < 30 || mirrored > 70 {
		t.Errorf("expected ~50 mirrored requests, got %d", mirrored)
	}
}

func TestMirror_Mirror_Timeout(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync
	config.Timeout = 50 * time.Millisecond

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	req := httptest.NewRequest("GET", "/api/test", nil)

	err := mirror.Mirror(req, nil)
	if err == nil {
		t.Error("expected timeout error")
	}

	stats := mirror.GetStats()
	if stats.Timeouts.Load() != 1 {
		t.Errorf("expected 1 timeout, got %d", stats.Timeouts.Load())
	}
}

func TestMirror_Compare_StatusMismatch(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync
	config.CompareMode = CompareStatus
	config.SamplingRate = 1.0

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	req := httptest.NewRequest("GET", "/api/test", nil)
	primaryResp := &CapturedResponse{StatusCode: 200}

	mirror.Mirror(req, primaryResp)

	stats := mirror.GetStats()
	if stats.StatusMismatches.Load() != 1 {
		t.Errorf("expected 1 status mismatch, got %d", stats.StatusMismatches.Load())
	}

	diffs := mirror.GetDiffs()
	if len(diffs) != 1 {
		t.Errorf("expected 1 diff, got %d", len(diffs))
	}
}

func TestMirror_Compare_BodyMismatch(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"different"}`))
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync
	config.CompareMode = CompareBody
	config.SamplingRate = 1.0

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	req := httptest.NewRequest("GET", "/api/test", nil)
	primaryResp := &CapturedResponse{
		StatusCode: 200,
		Body:       []byte(`{"status":"ok"}`),
	}

	mirror.Mirror(req, primaryResp)

	stats := mirror.GetStats()
	if stats.BodyMismatches.Load() != 1 {
		t.Errorf("expected 1 body mismatch, got %d", stats.BodyMismatches.Load())
	}
}

func TestDefaultComparator_Compare(t *testing.T) {
	comparator := &DefaultComparator{
		mode:          CompareBody,
		ignoreHeaders: []string{"Date"},
	}

	tests := []struct {
		name        string
		primary     *CapturedResponse
		shadow      *CapturedResponse
		expectMatch bool
	}{
		{
			name:        "nil primary",
			primary:     nil,
			shadow:      &CapturedResponse{StatusCode: 200},
			expectMatch: true,
		},
		{
			name:        "nil shadow",
			primary:     &CapturedResponse{StatusCode: 200},
			shadow:      nil,
			expectMatch: true,
		},
		{
			name:        "status match",
			primary:     &CapturedResponse{StatusCode: 200},
			shadow:      &CapturedResponse{StatusCode: 200},
			expectMatch: true,
		},
		{
			name:        "status mismatch",
			primary:     &CapturedResponse{StatusCode: 200},
			shadow:      &CapturedResponse{StatusCode: 500},
			expectMatch: false,
		},
		{
			name: "body match json",
			primary: &CapturedResponse{
				StatusCode: 200,
				Body:       []byte(`{"a":1,"b":2}`),
			},
			shadow: &CapturedResponse{
				StatusCode: 200,
				Body:       []byte(`{"b":2,"a":1}`),
			},
			expectMatch: true,
		},
		{
			name: "body mismatch",
			primary: &CapturedResponse{
				StatusCode: 200,
				Body:       []byte(`{"status":"ok"}`),
			},
			shadow: &CapturedResponse{
				StatusCode: 200,
				Body:       []byte(`{"status":"error"}`),
			},
			expectMatch: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			diff := comparator.Compare(tt.primary, tt.shadow)
			if tt.expectMatch && diff != nil {
				t.Errorf("expected match, got diff: %+v", diff)
			}
			if !tt.expectMatch && diff == nil {
				t.Error("expected diff, got nil")
			}
		})
	}
}

func TestDiffStore(t *testing.T) {
	store := &DiffStore{
		diffs:   make([]*DiffResult, 0),
		maxSize: 5,
	}

	// Add some diffs
	for i := 0; i < 7; i++ {
		store.Add(&DiffResult{
			StatusMatch: i%2 == 0,
		})
	}

	// Should be capped at maxSize
	if store.Count() != 5 {
		t.Errorf("expected 5 diffs, got %d", store.Count())
	}

	diffs := store.GetAll()
	if len(diffs) != 5 {
		t.Errorf("expected 5 diffs, got %d", len(diffs))
	}

	// Verify each diff has an ID
	for _, diff := range diffs {
		if diff.ID == "" {
			t.Error("diff ID should not be empty")
		}
		if diff.Timestamp.IsZero() {
			t.Error("diff timestamp should be set")
		}
	}

	// Clear
	store.Clear()
	if store.Count() != 0 {
		t.Errorf("expected 0 diffs after clear, got %d", store.Count())
	}
}

func TestTrafficSplitter(t *testing.T) {
	mirror := NewMirror(nil)
	splitter := NewTrafficSplitter(mirror)

	splitter.AddRule(SplitRule{
		Name:       "api-rule",
		PathPrefix: "/api/",
		Methods:    []string{"GET", "POST"},
		Enabled:    true,
	})

	tests := []struct {
		name     string
		method   string
		path     string
		expected bool
	}{
		{"matching path and method", "GET", "/api/users", true},
		{"matching path different method", "DELETE", "/api/users", false},
		{"non-matching path", "GET", "/other/path", false},
		{"POST method", "POST", "/api/data", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			result := splitter.ShouldMirror(req)
			if result != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestTrafficSplitter_HeaderMatch(t *testing.T) {
	mirror := NewMirror(nil)
	splitter := NewTrafficSplitter(mirror)

	splitter.AddRule(SplitRule{
		Name:    "header-rule",
		Headers: map[string]string{"X-Test": "enabled"},
		Enabled: true,
	})

	// With matching header
	req := httptest.NewRequest("GET", "/any", nil)
	req.Header.Set("X-Test", "enabled")
	if !splitter.ShouldMirror(req) {
		t.Error("expected to mirror with matching header")
	}

	// Without matching header
	req = httptest.NewRequest("GET", "/any", nil)
	req.Header.Set("X-Test", "disabled")
	if splitter.ShouldMirror(req) {
		t.Error("expected not to mirror with non-matching header")
	}
}

func TestTrafficSplitter_RemoveRule(t *testing.T) {
	mirror := NewMirror(nil)
	splitter := NewTrafficSplitter(mirror)

	splitter.AddRule(SplitRule{
		Name:       "rule1",
		PathPrefix: "/test",
		Enabled:    true,
	})

	req := httptest.NewRequest("GET", "/test/path", nil)
	if !splitter.ShouldMirror(req) {
		t.Error("expected to mirror before removal")
	}

	splitter.RemoveRule("rule1")

	if splitter.ShouldMirror(req) {
		t.Error("expected not to mirror after removal")
	}
}

func TestMirrorFilter(t *testing.T) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeSync

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	splitter := NewTrafficSplitter(mirror)
	splitter.AddRule(SplitRule{
		Name:       "api",
		PathPrefix: "/api/",
		Enabled:    true,
	})

	filter := NewMirrorFilter(mirror, splitter)

	// Matching request
	req := httptest.NewRequest("GET", "/api/test", nil)
	filter.ProcessRequest(req, nil)

	// Non-matching request
	req = httptest.NewRequest("GET", "/other", nil)
	filter.ProcessRequest(req, nil)

	stats := filter.GetStats()
	if stats.Processed.Load() != 2 {
		t.Errorf("expected 2 processed, got %d", stats.Processed.Load())
	}
	if stats.Mirrored.Load() != 1 {
		t.Errorf("expected 1 mirrored, got %d", stats.Mirrored.Load())
	}
	if stats.Skipped.Load() != 1 {
		t.Errorf("expected 1 skipped, got %d", stats.Skipped.Load())
	}
}

func TestReplayBuffer(t *testing.T) {
	buffer := NewReplayBuffer(5)

	// Capture some traffic
	for i := 0; i < 7; i++ {
		req := httptest.NewRequest("GET", "/test", nil)
		resp := &CapturedResponse{StatusCode: 200 + i}
		buffer.Capture(req, nil, resp)
	}

	captures := buffer.GetCaptures()
	if len(captures) != 5 {
		t.Errorf("expected 5 captures (max), got %d", len(captures))
	}

	// Verify IDs
	for _, c := range captures {
		if c.ID == "" {
			t.Error("capture ID should not be empty")
		}
		if c.Request == nil {
			t.Error("capture request should not be nil")
		}
	}

	// Clear
	buffer.Clear()
	captures = buffer.GetCaptures()
	if len(captures) != 0 {
		t.Errorf("expected 0 captures after clear, got %d", len(captures))
	}
}

func TestReplayBuffer_Replay(t *testing.T) {
	buffer := NewReplayBuffer(10)

	// Capture traffic
	req := httptest.NewRequest("GET", "/api/test", nil)
	originalResp := &CapturedResponse{StatusCode: 200}
	buffer.Capture(req, nil, originalResp)

	// Create replay target
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	ctx := context.Background()
	results, err := buffer.Replay(ctx, target.URL, http.DefaultClient)
	if err != nil {
		t.Fatalf("failed to replay: %v", err)
	}

	if len(results) != 1 {
		t.Errorf("expected 1 result, got %d", len(results))
	}

	result := results[0]
	if !result.StatusMatch {
		t.Error("expected status match")
	}
	if result.Error != "" {
		t.Errorf("unexpected error: %s", result.Error)
	}
}

func TestMirror_ExportDiffs(t *testing.T) {
	mirror := NewMirror(nil)

	// Add some diffs manually
	mirror.diffs.Add(&DiffResult{
		StatusMatch: false,
		Request:     RequestSummary{Method: "GET", URL: "/test"},
		Primary:     &CapturedResponse{StatusCode: 200},
		Shadow:      &CapturedResponse{StatusCode: 500},
	})

	jsonBytes, err := mirror.ExportDiffs()
	if err != nil {
		t.Fatalf("failed to export diffs: %v", err)
	}

	var exported []*DiffResult
	if err := json.Unmarshal(jsonBytes, &exported); err != nil {
		t.Fatalf("failed to unmarshal exported diffs: %v", err)
	}

	if len(exported) != 1 {
		t.Errorf("expected 1 exported diff, got %d", len(exported))
	}
}

func TestMirrorStats_Snapshot(t *testing.T) {
	stats := &MirrorStats{}
	stats.TotalRequests.Store(100)
	stats.MirroredRequests.Store(50)
	stats.SuccessfulMirrors.Store(45)
	stats.FailedMirrors.Store(5)

	snapshot := stats.Snapshot()

	if snapshot["total_requests"] != 100 {
		t.Errorf("expected 100 total requests, got %d", snapshot["total_requests"])
	}
	if snapshot["mirrored_requests"] != 50 {
		t.Errorf("expected 50 mirrored requests, got %d", snapshot["mirrored_requests"])
	}
}

func TestMirror_QueueFull(t *testing.T) {
	config := DefaultMirrorConfig()
	config.ShadowCluster = "http://localhost:9999"
	config.QueueSize = 1
	config.Mode = ModeAsync

	mirror := NewMirror(config)
	// Don't start workers - queue will fill up

	// Fill the queue
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("GET", "/test", nil)
		mirror.Mirror(req, nil)
	}

	stats := mirror.GetStats()
	if stats.QueueDropped.Load() == 0 {
		t.Error("expected some queue drops")
	}
}

func BenchmarkMirror_Mirror(b *testing.B) {
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer shadow.Close()

	config := DefaultMirrorConfig()
	config.ShadowCluster = shadow.URL
	config.Mode = ModeFireAndForget
	config.Workers = 50

	mirror := NewMirror(config)
	ctx := context.Background()
	mirror.Start(ctx)
	defer mirror.Stop()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("GET", "/api/test", nil)
		mirror.Mirror(req, nil)
	}
}

func BenchmarkDefaultComparator_Compare(b *testing.B) {
	comparator := &DefaultComparator{
		mode:          CompareBody,
		ignoreHeaders: []string{"Date", "X-Request-Id"},
	}

	primary := &CapturedResponse{
		StatusCode: 200,
		Headers:    http.Header{"Content-Type": []string{"application/json"}},
		Body:       []byte(`{"user":{"id":1,"name":"test","email":"test@example.com"}}`),
	}

	shadow := &CapturedResponse{
		StatusCode: 200,
		Headers:    http.Header{"Content-Type": []string{"application/json"}},
		Body:       []byte(`{"user":{"id":1,"name":"test","email":"test@example.com"}}`),
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		comparator.Compare(primary, shadow)
	}
}

func BenchmarkTrafficSplitter_ShouldMirror(b *testing.B) {
	mirror := NewMirror(nil)
	splitter := NewTrafficSplitter(mirror)

	for i := 0; i < 10; i++ {
		splitter.AddRule(SplitRule{
			Name:       "rule-" + string(rune('a'+i)),
			PathPrefix: "/api/v" + string(rune('1'+i)) + "/",
			Methods:    []string{"GET", "POST"},
			Enabled:    true,
		})
	}

	req := httptest.NewRequest("GET", "/api/v5/users", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		splitter.ShouldMirror(req)
	}
}

