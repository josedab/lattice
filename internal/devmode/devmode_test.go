package devmode

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/lattice-proxy/lattice/pkg/types"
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

// Tests for matching strategies

func TestRecorder_MatchExact(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.MatchingStrategy = MatchExact

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record a POST request with body
	body := []byte(`{"name":"test"}`)
	req := httptest.NewRequest("POST", "/api/users", bytes.NewReader(body))
	resp := &http.Response{
		StatusCode: http.StatusCreated,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"id":1}`))),
	}

	err = recorder.Record(req, resp, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("failed to record: %v", err)
	}

	// Exact match should succeed
	replayReq := httptest.NewRequest("POST", "/api/users", bytes.NewReader(body))
	replayResp, found := recorder.Replay(replayReq)
	if !found {
		t.Fatal("expected to find exact match")
	}
	if replayResp.StatusCode != http.StatusCreated {
		t.Errorf("expected status 201, got %d", replayResp.StatusCode)
	}

	// Different body should not match
	diffBodyReq := httptest.NewRequest("POST", "/api/users", bytes.NewReader([]byte(`{"name":"other"}`)))
	_, found = recorder.Replay(diffBodyReq)
	if found {
		t.Error("should not match with different body")
	}
}

func TestRecorder_MatchPathPrefix(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.MatchingStrategy = MatchPathPrefix

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record /api/users
	req := httptest.NewRequest("GET", "/api/users", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`[]`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	// Record /api (shorter prefix)
	req2 := httptest.NewRequest("GET", "/api", nil)
	resp2 := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"api":"v1"}`))),
	}
	recorder.Record(req2, resp2, 50*time.Millisecond)

	// /api/users/123 should match /api/users (longest prefix)
	replayReq := httptest.NewRequest("GET", "/api/users/123", nil)
	replayResp, found := recorder.Replay(replayReq)
	if !found {
		t.Fatal("expected to find path prefix match")
	}

	body, _ := io.ReadAll(replayResp.Body)
	if string(body) != `[]` {
		t.Errorf("expected to match /api/users recording, got body: %s", body)
	}
}

func TestRecorder_MatchFuzzy(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.MatchingStrategy = MatchFuzzy

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record
	body := []byte(`{"name":"test"}`)
	req := httptest.NewRequest("POST", "/api/users", bytes.NewReader(body))
	resp := &http.Response{
		StatusCode: http.StatusCreated,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"id":1}`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	// Fuzzy should try exact first, then URL, then prefix
	// Exact match
	exactReq := httptest.NewRequest("POST", "/api/users", bytes.NewReader(body))
	_, found := recorder.Replay(exactReq)
	if !found {
		t.Error("fuzzy should find exact match")
	}

	// URL match (different body)
	urlReq := httptest.NewRequest("POST", "/api/users", bytes.NewReader([]byte(`{"name":"other"}`)))
	_, found = recorder.Replay(urlReq)
	if !found {
		t.Error("fuzzy should fall back to URL match")
	}

	// Prefix match
	prefixReq := httptest.NewRequest("POST", "/api/users/123", nil)
	_, found = recorder.Replay(prefixReq)
	if !found {
		t.Error("fuzzy should fall back to prefix match")
	}
}

// Tests for shouldRecord with include/exclude paths

func TestRecorder_ShouldRecord_ExcludePaths(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.ExcludePaths = []string{"/health", "/metrics/*"}

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	tests := []struct {
		path   string
		should bool
	}{
		{"/api/users", true},
		{"/health", false},
		{"/metrics/cpu", false},
		{"/healthcheck", true}, // Not an exact match
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			got := recorder.shouldRecord(req)
			if got != tt.should {
				t.Errorf("shouldRecord(%s) = %v, want %v", tt.path, got, tt.should)
			}
		})
	}
}

func TestRecorder_ShouldRecord_IncludePaths(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.IncludePaths = []string{"/api/*"}

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	tests := []struct {
		path   string
		should bool
	}{
		{"/api/users", true},
		{"/api/posts", true},
		{"/other/path", false},
		{"/health", false},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			req := httptest.NewRequest("GET", tt.path, nil)
			got := recorder.shouldRecord(req)
			if got != tt.should {
				t.Errorf("shouldRecord(%s) = %v, want %v", tt.path, got, tt.should)
			}
		})
	}
}

// Tests for filterHeaders with include headers

func TestRecorder_FilterHeaders_IncludeOnly(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.IncludeHeaders = []string{"Content-Type", "Accept"}
	config.ExcludeHeaders = nil

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	headers := http.Header{
		"Content-Type":  []string{"application/json"},
		"Accept":        []string{"*/*"},
		"Authorization": []string{"Bearer token"},
		"X-Custom":      []string{"value"},
	}

	filtered := recorder.filterHeaders(headers)

	if _, exists := filtered["Content-Type"]; !exists {
		t.Error("Content-Type should be included")
	}
	if _, exists := filtered["Accept"]; !exists {
		t.Error("Accept should be included")
	}
	if _, exists := filtered["Authorization"]; exists {
		t.Error("Authorization should not be included (not in include list)")
	}
	if _, exists := filtered["X-Custom"]; exists {
		t.Error("X-Custom should not be included (not in include list)")
	}
}

// Tests for GetRecording, DeleteRecording, ClearRecordings

func TestRecorder_GetRecording(t *testing.T) {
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

	// Record
	req := httptest.NewRequest("GET", "/api/test", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"data":"test"}`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	// Get recording by ID
	recordings := recorder.ListRecordings()
	if len(recordings) == 0 {
		t.Fatal("expected at least one recording")
	}

	id := recordings[0].ID
	recording, found := recorder.GetRecording(id)
	if !found {
		t.Fatal("expected to find recording")
	}
	if recording.ID != id {
		t.Errorf("expected ID %s, got %s", id, recording.ID)
	}

	// Non-existent ID
	_, found = recorder.GetRecording("nonexistent")
	if found {
		t.Error("should not find nonexistent recording")
	}
}

func TestRecorder_DeleteRecording(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.CompressRecordings = false

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record
	req := httptest.NewRequest("GET", "/api/delete", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{}`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	recordings := recorder.ListRecordings()
	if len(recordings) != 1 {
		t.Fatal("expected one recording")
	}

	// Delete
	id := recordings[0].ID
	err = recorder.DeleteRecording(id)
	if err != nil {
		t.Fatalf("failed to delete recording: %v", err)
	}

	// Verify deleted
	_, found := recorder.GetRecording(id)
	if found {
		t.Error("recording should be deleted")
	}
}

func TestRecorder_ClearRecordings(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.CompressRecordings = false

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	// Record multiple
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest("GET", "/api/test"+string(rune('0'+i)), nil)
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader([]byte(`{}`))),
		}
		recorder.Record(req, resp, 50*time.Millisecond)
	}

	if len(recorder.ListRecordings()) != 3 {
		t.Fatal("expected 3 recordings")
	}

	// Clear
	err = recorder.ClearRecordings()
	if err != nil {
		t.Fatalf("failed to clear recordings: %v", err)
	}

	if len(recorder.ListRecordings()) != 0 {
		t.Error("expected 0 recordings after clear")
	}
}

// Tests for Mock functionality

func TestRecorder_RemoveMock(t *testing.T) {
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
		Pattern:    "/api/mock",
		StatusCode: 200,
		Enabled:    true,
	})

	// Verify it works
	req := httptest.NewRequest("GET", "/api/mock", nil)
	_, found := recorder.GetMock(req)
	if !found {
		t.Fatal("expected mock to exist")
	}

	// Remove mock
	recorder.RemoveMock("/api/mock")

	// Verify removed
	_, found = recorder.GetMock(req)
	if found {
		t.Error("mock should be removed")
	}
}

func TestRecorder_Mock_Disabled(t *testing.T) {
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

	// Add disabled mock
	recorder.AddMock(&MockResponse{
		Pattern:    "/api/disabled",
		StatusCode: 200,
		Enabled:    false,
	})

	req := httptest.NewRequest("GET", "/api/disabled", nil)
	_, found := recorder.GetMock(req)
	if found {
		t.Error("disabled mock should not match")
	}
}

func TestRecorder_Mock_MethodMatch(t *testing.T) {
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

	// Add POST-only mock
	recorder.AddMock(&MockResponse{
		Pattern:    "/api/post-only",
		Method:     "POST",
		StatusCode: 201,
		Enabled:    true,
	})

	// POST should match
	postReq := httptest.NewRequest("POST", "/api/post-only", nil)
	_, found := recorder.GetMock(postReq)
	if !found {
		t.Error("POST should match")
	}

	// GET should not match
	getReq := httptest.NewRequest("GET", "/api/post-only", nil)
	_, found = recorder.GetMock(getReq)
	if found {
		t.Error("GET should not match POST-only mock")
	}
}

// Tests for FileStorage with compression

func TestFileStorage_Compressed(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := NewFileStorage(tmpDir, true) // Enable compression
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	recording := &Recording{
		ID:        "compressed-test",
		Timestamp: time.Now(),
		Duration:  100 * time.Millisecond,
		Request: RecordedRequest{
			Method: "GET",
			URL:    "/test",
		},
		Response: RecordedResponse{
			StatusCode: 200,
			Body:       []byte("test body with some content to compress"),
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

	if string(loaded.Response.Body) != "test body with some content to compress" {
		t.Errorf("body mismatch after compression round-trip")
	}

	// List should find compressed file
	ids, err := storage.List()
	if err != nil {
		t.Fatalf("failed to list: %v", err)
	}
	if len(ids) != 1 || ids[0] != "compressed-test" {
		t.Errorf("unexpected list result: %v", ids)
	}

	// Delete
	err = storage.Delete(recording.ID)
	if err != nil {
		t.Fatalf("failed to delete: %v", err)
	}
}

func TestFileStorage_LoadAll(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := NewFileStorage(tmpDir, false)
	if err != nil {
		t.Fatalf("failed to create storage: %v", err)
	}

	// Save multiple recordings
	for i := 0; i < 3; i++ {
		recording := &Recording{
			ID:        "test-" + string(rune('a'+i)),
			Timestamp: time.Now(),
			Request:   RecordedRequest{Method: "GET"},
			Response:  RecordedResponse{StatusCode: 200},
		}
		err = storage.Save(recording.ID, recording)
		if err != nil {
			t.Fatalf("failed to save: %v", err)
		}
	}

	// LoadAll
	recordings, err := storage.LoadAll()
	if err != nil {
		t.Fatalf("failed to load all: %v", err)
	}

	if len(recordings) != 3 {
		t.Errorf("expected 3 recordings, got %d", len(recordings))
	}
}

// Tests for RecorderFilter integration

func TestRecorderFilter_Name(t *testing.T) {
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

	filter := recorder.CreateFilter()
	if filter.Name() != "devmode" {
		t.Errorf("expected filter name 'devmode', got '%s'", filter.Name())
	}
}

func TestRecorderFilter_OnRequest_ReplayMode(t *testing.T) {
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

	// Record a response
	req := httptest.NewRequest("GET", "/api/replay-test", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"replayed":true}`))),
	}
	recorder.Record(req, resp, 50*time.Millisecond)

	// Set replay mode
	recorder.SetMode(ModeReplay)

	filter := recorder.CreateFilter()
	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/api/replay-test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop when replay found")
	}

	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}

	if reqCtx.Response.Header.Get("X-Lattice-Replay") != "true" {
		t.Error("expected replay header")
	}
}

func TestRecorderFilter_OnRequest_MockMode(t *testing.T) {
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
		Pattern:    "/api/mock-test",
		StatusCode: 418,
		Body:       []byte(`{"mock":true}`),
		Enabled:    true,
	})

	// Set mock mode
	recorder.SetMode(ModeMock)

	filter := recorder.CreateFilter()
	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/api/mock-test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop when mock found")
	}

	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}

	if reqCtx.Response.StatusCode != 418 {
		t.Errorf("expected status 418, got %d", reqCtx.Response.StatusCode)
	}

	if reqCtx.Response.Header.Get("X-Lattice-Mock") != "true" {
		t.Error("expected mock header")
	}
}

func TestRecorderFilter_OnRequest_PassthroughMode(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir
	config.Mode = ModePassthrough

	recorder, err := NewRecorder(config)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	filter := recorder.CreateFilter()
	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/api/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue in passthrough mode")
	}

	if reqCtx.Response != nil {
		t.Error("response should not be set in passthrough mode")
	}
}

func TestRecorderFilter_OnResponse_RecordMode(t *testing.T) {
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

	filter := recorder.CreateFilter()
	reqCtx := &types.RequestContext{
		Request: httptest.NewRequest("GET", "/api/record-test", nil),
		Response: &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(bytes.NewReader([]byte(`{"recorded":true}`))),
		},
		StartTime: time.Now().Add(-50 * time.Millisecond),
		Metadata:  make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue after recording")
	}

	// Verify recording was created
	recordings := recorder.ListRecordings()
	if len(recordings) != 1 {
		t.Error("expected 1 recording")
	}
}

// Tests for NewRecorderWithLogger

func TestNewRecorderWithLogger(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	logger := observability.NewLogger(observability.LevelDebug)
	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir

	recorder, err := NewRecorderWithLogger(config, logger)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	if recorder.logger != logger {
		t.Error("expected custom logger to be set")
	}
}

func TestNewRecorderWithLogger_NilLogger(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "lattice-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	config := DefaultRecorderConfig()
	config.StoragePath = tmpDir

	recorder, err := NewRecorderWithLogger(config, nil)
	if err != nil {
		t.Fatalf("failed to create recorder: %v", err)
	}

	if recorder.logger == nil {
		t.Error("expected default logger to be created")
	}
}

func TestNewRecorder_NilConfig(t *testing.T) {
	// Ensure temp path used in default config doesn't exist before test
	recorder, err := NewRecorder(nil)
	if err != nil {
		// It's okay if this fails due to permissions, just testing nil config handling
		t.Skipf("skipping: %v", err)
	}
	defer os.RemoveAll(".lattice/recordings")

	if recorder.config == nil {
		t.Error("expected default config to be set")
	}
}

// Tests for hashBytes helper

func TestHashBytes(t *testing.T) {
	// Empty bytes
	if hash := hashBytes(nil); hash != "" {
		t.Errorf("expected empty hash for nil, got %s", hash)
	}
	if hash := hashBytes([]byte{}); hash != "" {
		t.Errorf("expected empty hash for empty slice, got %s", hash)
	}

	// Non-empty bytes
	hash := hashBytes([]byte("test data"))
	if hash == "" {
		t.Error("expected non-empty hash")
	}

	// Same input = same hash
	hash2 := hashBytes([]byte("test data"))
	if hash != hash2 {
		t.Error("expected same hash for same input")
	}

	// Different input = different hash
	hash3 := hashBytes([]byte("different data"))
	if hash == hash3 {
		t.Error("expected different hash for different input")
	}
}

// Tests for replay cache miss stats

func TestRecorder_ReplayCacheMiss(t *testing.T) {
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

	initialStats := recorder.GetStats()
	if initialStats.CacheMisses != 0 {
		t.Errorf("expected 0 cache misses initially, got %d", initialStats.CacheMisses)
	}

	// Try replay for non-existent recording
	req := httptest.NewRequest("GET", "/api/nonexistent", nil)
	_, found := recorder.Replay(req)
	if found {
		t.Error("should not find recording")
	}

	stats := recorder.GetStats()
	if stats.CacheMisses != 1 {
		t.Errorf("expected 1 cache miss, got %d", stats.CacheMisses)
	}
}
