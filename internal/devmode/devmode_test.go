package devmode

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestRecorder_Record(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.Mode = ModeRecord

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Create a test request
	req := httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("Content-Type", "application/json")

	// Create a test response
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`))),
	}
	resp.Header.Set("Content-Type", "application/json")

	// Record
	err = recorder.Record(req, resp, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to record: %v", err)
	}

	// Check stats
	stats := recorder.GetStats()
	if stats.TotalRecordings != 1 {
		t.Errorf("expected 1 recording, got %d", stats.TotalRecordings)
	}

	// List recordings
	recordings := recorder.ListRecordings()
	if len(recordings) != 1 {
		t.Errorf("expected 1 recording, got %d", len(recordings))
	}
}

func TestRecorder_Replay(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.MatchingStrategy = MatchURL

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record a request/response
	req := httptest.NewRequest("GET", "/api/users", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`[{"id":1,"name":"test"}]`))),
	}

	err = recorder.Record(req, resp, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to record: %v", err)
	}

	// Replay
	replayReq := httptest.NewRequest("GET", "/api/users", nil)
	replayResp, found := recorder.Replay(replayReq)

	if !found {
		t.Fatal("expected to find replay")
	}

	if replayResp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", replayResp.StatusCode)
	}

	body, _ := io.ReadAll(replayResp.Body)
	if string(body) != `[{"id":1,"name":"test"}]` {
		t.Errorf("unexpected body: %s", body)
	}

	if replayResp.Header.Get("X-Lattice-Replay") != "true" {
		t.Error("expected replay header")
	}
}

func TestRecorder_Mock(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Add mock
	recorder.AddMock(&MockResponse{
		Pattern:    "/api/mock/*",
		Method:     "GET",
		StatusCode: http.StatusOK,
		Headers:    map[string]string{"X-Mock": "true"},
		Body:       []byte(`{"mock": true}`),
		Enabled:    true,
	})

	// Test mock match
	req := httptest.NewRequest("GET", "/api/mock/test", nil)
	resp, found := recorder.GetMock(req)

	if !found {
		t.Fatal("expected to find mock")
	}

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	if resp.Header.Get("X-Mock") != "true" {
		t.Error("expected mock header")
	}

	// Test mock no match
	req2 := httptest.NewRequest("GET", "/api/other", nil)
	_, found = recorder.GetMock(req2)
	if found {
		t.Error("expected no mock match")
	}
}

func TestRecorder_Modes(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Test mode changes
	recorder.SetMode(ModeRecord)
	if recorder.GetMode() != ModeRecord {
		t.Error("expected record mode")
	}

	recorder.SetMode(ModeReplay)
	if recorder.GetMode() != ModeReplay {
		t.Error("expected replay mode")
	}

	recorder.SetMode(ModeMock)
	if recorder.GetMode() != ModeMock {
		t.Error("expected mock mode")
	}
}

func TestRecorder_FilterHeaders(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.ExcludeHeaders = []string{"Authorization", "Cookie"}

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	headers := http.Header{
		"Authorization": []string{"Bearer token"},
		"Cookie":        []string{"session=abc"},
		"Content-Type":  []string{"application/json"},
	}

	filtered := recorder.filterHeaders(headers)

	if _, exists := filtered["Authorization"]; exists {
		t.Error("Authorization should be excluded")
	}

	if _, exists := filtered["Cookie"]; exists {
		t.Error("Cookie should be excluded")
	}

	if _, exists := filtered["Content-Type"]; !exists {
		t.Error("Content-Type should be included")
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
		{"/api/users", "/other/*", false},
		{"/api/users", "/api/posts", false},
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

func TestFileStorage(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := NewFileStorage(tmpDir, false)
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	recording := &Recording{
		ID:        "test-id",
		Timestamp: time.Now(),
		Duration:  100 * time.Millisecond,
		Request: RecordedRequest{
			Method: "GET",
			URL:    "/test",
		},
		Response: RecordedResponse{
			StatusCode: 200,
			Body:       []byte("test body"),
		},
	}

	// Save
	err = storage.Save(recording.ID, recording)
	if err != nil {
		t.Fatalf("failed to save: %v", err)
	}

	// Load
	loaded, err := storage.Load(recording.ID)
	if err != nil {
		t.Fatalf("failed to load: %v", err)
	}

	if loaded.ID != recording.ID {
		t.Errorf("expected ID %s, got %s", recording.ID, loaded.ID)
	}

	// List
	ids, err := storage.List()
	if err != nil {
		t.Fatalf("failed to list: %v", err)
	}

	if len(ids) != 1 || ids[0] != "test-id" {
		t.Errorf("unexpected list result: %v", ids)
	}

	// Delete
	err = storage.Delete(recording.ID)
	if err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	ids, _ = storage.List()
	if len(ids) != 0 {
		t.Error("expected empty list after delete")
	}
}

func BenchmarkRecorder_Record(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "lattice-bench")
	if err != nil {
		b.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.CompressRecordings = false

	recorder, err := NewRecorder(config)
	if err != nil {
		b.Fatalf("failed to create recorder: %v", err)
	}

	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`))),
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("GET", "/api/test", nil)
		resp.Body = io.NopCloser(bytes.NewReader([]byte(`{"status":"ok"}`)))
		recorder.Record(req, resp, 50*time.Millisecond)
	}
}

func BenchmarkRecorder_Replay(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "lattice-bench")
	if err != nil {
		b.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.MatchingStrategy = MatchURL

	recorder, err := NewRecorder(config)
	if err != nil {
		b.Fatalf("failed to create recorder: %v", err)
	}

	// Add a recording
	req := httptest.NewRequest("GET", "/api/users", nil)
	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`[{"id":1}]`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		replayReq := httptest.NewRequest("GET", "/api/users", nil)
		recorder.Replay(replayReq)
	}
}
