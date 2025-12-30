package observability

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// ============== Metrics Tests ==============

func TestNewMetrics(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
	}{
		{"default namespace", ""},
		{"custom namespace", "myapp"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewMetrics(tt.namespace)
			if m == nil {
				t.Fatal("expected non-nil Metrics")
			}
			if m.registry == nil {
				t.Error("expected non-nil registry")
			}
			if m.RequestsTotal == nil {
				t.Error("expected non-nil RequestsTotal")
			}
			if m.RequestDuration == nil {
				t.Error("expected non-nil RequestDuration")
			}
		})
	}
}

func TestMetrics_Handler(t *testing.T) {
	m := NewMetrics("test")
	handler := m.Handler()

	if handler == nil {
		t.Fatal("expected non-nil handler")
	}

	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}

	body := w.Body.String()
	// Should contain Go runtime metrics
	if !strings.Contains(body, "go_goroutines") {
		t.Error("expected go_goroutines metric")
	}
}

func TestMetrics_RecordRequest(t *testing.T) {
	m := NewMetrics("test")

	// Record a request
	m.RecordRequest("http", "/api/users", "GET", 200, 50*time.Millisecond, 100, 500)

	// The metrics should be recorded without error
	// We can verify by checking the handler output
	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_requests_total") {
		t.Error("expected test_requests_total metric")
	}
	if !strings.Contains(body, "test_request_duration_seconds") {
		t.Error("expected test_request_duration_seconds metric")
	}
}

func TestMetrics_RecordUpstreamRequest(t *testing.T) {
	m := NewMetrics("test")

	// Record upstream request
	m.RecordUpstreamRequest("backend", "10.0.0.1:8080", 200, 25*time.Millisecond)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_upstream_requests_total") {
		t.Error("expected test_upstream_requests_total metric")
	}
}

func TestRequestRecorder(t *testing.T) {
	m := NewMetrics("test")

	// Start recording
	recorder := m.NewRequestRecorder("http", "/api/test", "POST")

	// Simulate some work
	time.Sleep(10 * time.Millisecond)

	// End recording
	recorder.End(201, 256, 1024)

	// Verify metrics were recorded
	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_requests_total") {
		t.Error("expected test_requests_total metric")
	}
}

func TestCounter(t *testing.T) {
	c := &Counter{}

	if c.Value() != 0 {
		t.Errorf("expected initial value 0, got %d", c.Value())
	}

	c.Inc()
	if c.Value() != 1 {
		t.Errorf("expected value 1, got %d", c.Value())
	}

	c.Inc()
	c.Inc()
	if c.Value() != 3 {
		t.Errorf("expected value 3, got %d", c.Value())
	}
}

func TestCounter_Concurrent(t *testing.T) {
	c := &Counter{}
	done := make(chan struct{})

	// Concurrent increments
	for i := 0; i < 100; i++ {
		go func() {
			c.Inc()
			done <- struct{}{}
		}()
	}

	// Wait for all to complete
	for i := 0; i < 100; i++ {
		<-done
	}

	if c.Value() != 100 {
		t.Errorf("expected value 100, got %d", c.Value())
	}
}

// ============== Logger Tests ==============

func TestNewLogger(t *testing.T) {
	tests := []struct {
		name  string
		level LogLevel
	}{
		{"debug logger", LevelDebug},
		{"info logger", LevelInfo},
		{"warn logger", LevelWarn},
		{"error logger", LevelError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := NewLogger(tt.level)
			if l == nil {
				t.Fatal("expected non-nil logger")
			}
			if l.level != tt.level {
				t.Errorf("expected level %d, got %d", tt.level, l.level)
			}
		})
	}
}

func TestLogLevel_String(t *testing.T) {
	tests := []struct {
		level    LogLevel
		expected string
	}{
		{LevelDebug, "debug"},
		{LevelInfo, "info"},
		{LevelWarn, "warn"},
		{LevelError, "error"},
		{LogLevel(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			if tt.level.String() != tt.expected {
				t.Errorf("expected %s, got %s", tt.expected, tt.level.String())
			}
		})
	}
}

func TestLogger_Debug(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelDebug).WithOutput(&buf)

	l.Debug("test message", map[string]any{"key": "value"})

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Level != "debug" {
		t.Errorf("expected level debug, got %s", entry.Level)
	}
	if entry.Message != "test message" {
		t.Errorf("expected message 'test message', got %s", entry.Message)
	}
	if entry.Fields["key"] != "value" {
		t.Errorf("expected key=value, got %v", entry.Fields["key"])
	}
}

func TestLogger_Info(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf)

	l.Info("info message")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Level != "info" {
		t.Errorf("expected level info, got %s", entry.Level)
	}
}

func TestLogger_Warn(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelWarn).WithOutput(&buf)

	l.Warn("warning message")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Level != "warn" {
		t.Errorf("expected level warn, got %s", entry.Level)
	}
}

func TestLogger_Error(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelError).WithOutput(&buf)

	l.Error("error message")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Level != "error" {
		t.Errorf("expected level error, got %s", entry.Level)
	}
}

func TestLogger_LevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelWarn).WithOutput(&buf)

	// These should be filtered out
	l.Debug("debug message")
	l.Info("info message")

	if buf.Len() != 0 {
		t.Error("expected debug and info to be filtered out")
	}

	// These should be logged
	l.Warn("warn message")

	if buf.Len() == 0 {
		t.Error("expected warn message to be logged")
	}
}

func TestLogger_WithFields(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf).WithFields(map[string]any{
		"service": "lattice",
		"version": "1.0",
	})

	l.Info("test")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Fields["service"] != "lattice" {
		t.Errorf("expected service=lattice, got %v", entry.Fields["service"])
	}
	if entry.Fields["version"] != "1.0" {
		t.Errorf("expected version=1.0, got %v", entry.Fields["version"])
	}
}

func TestLogger_WithField(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf).WithField("request_id", "abc123")

	l.Info("test")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Fields["request_id"] != "abc123" {
		t.Errorf("expected request_id=abc123, got %v", entry.Fields["request_id"])
	}
}

func TestLogger_WithOutput(t *testing.T) {
	var buf1, buf2 bytes.Buffer

	l1 := NewLogger(LevelInfo).WithOutput(&buf1)
	l2 := l1.WithOutput(&buf2)

	l1.Info("to buf1")
	l2.Info("to buf2")

	if !strings.Contains(buf1.String(), "to buf1") {
		t.Error("expected message in buf1")
	}
	if !strings.Contains(buf2.String(), "to buf2") {
		t.Error("expected message in buf2")
	}
	if strings.Contains(buf1.String(), "to buf2") {
		t.Error("buf2 message should not be in buf1")
	}
}

func TestLogger_LogRequest(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf)

	req := httptest.NewRequest("GET", "/api/users?page=1", nil)
	req.Header.Set("User-Agent", "test-agent")
	req.Header.Set("X-Request-ID", "req-123")

	l.LogRequest(req, 200, 1024, 50*time.Millisecond, "backend:8080")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if entry.Fields["type"] != "access" {
		t.Errorf("expected type=access, got %v", entry.Fields["type"])
	}
	if entry.Fields["method"] != "GET" {
		t.Errorf("expected method=GET, got %v", entry.Fields["method"])
	}
	if entry.Fields["path"] != "/api/users" {
		t.Errorf("expected path=/api/users, got %v", entry.Fields["path"])
	}
	if entry.Fields["status"].(float64) != 200 {
		t.Errorf("expected status=200, got %v", entry.Fields["status"])
	}
	if entry.Fields["upstream"] != "backend:8080" {
		t.Errorf("expected upstream=backend:8080, got %v", entry.Fields["upstream"])
	}
	if entry.Fields["trace_id"] != "req-123" {
		t.Errorf("expected trace_id=req-123, got %v", entry.Fields["trace_id"])
	}
}

func TestLogger_LogRequest_NoUpstream(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf)

	req := httptest.NewRequest("POST", "/api/data", nil)
	l.LogRequest(req, 201, 512, 25*time.Millisecond, "")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	if _, ok := entry.Fields["upstream"]; ok {
		t.Error("expected no upstream field when empty")
	}
}

func TestLogger_EmptyFields(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf)

	// Log without any fields
	l.Info("simple message")

	var entry LogEntry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("failed to parse log: %v", err)
	}

	// Fields should be nil when empty
	if entry.Fields != nil {
		t.Errorf("expected nil fields, got %v", entry.Fields)
	}
}

func TestCopyFields(t *testing.T) {
	original := map[string]any{
		"a": 1,
		"b": "two",
	}

	copied := copyFields(original)

	// Verify copy is correct
	if copied["a"] != 1 || copied["b"] != "two" {
		t.Error("copy should have same values")
	}

	// Modify original
	original["a"] = 999

	// Verify copy is independent
	if copied["a"] != 1 {
		t.Error("copy should be independent of original")
	}
}

// Benchmark tests
func BenchmarkMetrics_RecordRequest(b *testing.B) {
	m := NewMetrics("bench")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.RecordRequest("http", "/api/test", "GET", 200, 10*time.Millisecond, 100, 500)
	}
}

func BenchmarkLogger_Info(b *testing.B) {
	var buf bytes.Buffer
	l := NewLogger(LevelInfo).WithOutput(&buf)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Info("benchmark message", map[string]any{"iteration": i})
		buf.Reset()
	}
}

func BenchmarkCounter_Inc(b *testing.B) {
	c := &Counter{}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Inc()
	}
}
