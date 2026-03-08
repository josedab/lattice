package observability

import (
	"bytes"
	"context"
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

func TestMetrics_NewMetrics_HasAllFields(t *testing.T) {
	m := NewMetrics("test")

	// Check all new metrics are initialized
	if m.RequestLatencySummary == nil {
		t.Error("expected non-nil RequestLatencySummary")
	}
	if m.UpstreamLatencySummary == nil {
		t.Error("expected non-nil UpstreamLatencySummary")
	}
	if m.CircuitBreakerStateChanges == nil {
		t.Error("expected non-nil CircuitBreakerStateChanges")
	}
	if m.ConnectionPoolTimeouts == nil {
		t.Error("expected non-nil ConnectionPoolTimeouts")
	}
	if m.ConnectionPoolErrors == nil {
		t.Error("expected non-nil ConnectionPoolErrors")
	}
	if m.RetryAttemptsTotal == nil {
		t.Error("expected non-nil RetryAttemptsTotal")
	}
	if m.RetrySuccessTotal == nil {
		t.Error("expected non-nil RetrySuccessTotal")
	}
	if m.RateLimitedRequestsTotal == nil {
		t.Error("expected non-nil RateLimitedRequestsTotal")
	}
	if m.RateLimitTokensRemaining == nil {
		t.Error("expected non-nil RateLimitTokensRemaining")
	}
	if m.HealthCheckTotal == nil {
		t.Error("expected non-nil HealthCheckTotal")
	}
	if m.HealthCheckDuration == nil {
		t.Error("expected non-nil HealthCheckDuration")
	}
}

func TestMetrics_RecordCircuitBreakerStateChange(t *testing.T) {
	m := NewMetrics("test")

	// Record state changes
	m.RecordCircuitBreakerStateChange("backend", "10.0.0.1:8080", "closed", "open")
	m.RecordCircuitBreakerStateChange("backend", "10.0.0.1:8080", "open", "half_open")
	m.RecordCircuitBreakerStateChange("backend", "10.0.0.1:8080", "half_open", "closed")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_circuit_breaker_state_changes_total") {
		t.Error("expected test_circuit_breaker_state_changes_total metric")
	}
}

func TestMetrics_RecordConnectionPoolTimeout(t *testing.T) {
	m := NewMetrics("test")

	m.RecordConnectionPoolTimeout("backend", "10.0.0.1:8080")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_connection_pool_timeouts_total") {
		t.Error("expected test_connection_pool_timeouts_total metric")
	}
}

func TestMetrics_RecordConnectionPoolError(t *testing.T) {
	m := NewMetrics("test")

	m.RecordConnectionPoolError("backend", "10.0.0.1:8080", "connection_refused")
	m.RecordConnectionPoolError("backend", "10.0.0.1:8080", "dial_timeout")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_connection_pool_errors_total") {
		t.Error("expected test_connection_pool_errors_total metric")
	}
}

func TestMetrics_RecordRetryAttempt(t *testing.T) {
	m := NewMetrics("test")

	m.RecordRetryAttempt("backend", "/api/users", 1)
	m.RecordRetryAttempt("backend", "/api/users", 2)
	m.RecordRetryAttempt("backend", "/api/users", 3)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_retry_attempts_total") {
		t.Error("expected test_retry_attempts_total metric")
	}
}

func TestMetrics_RecordRetrySuccess(t *testing.T) {
	m := NewMetrics("test")

	m.RecordRetrySuccess("backend", "/api/users")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_retry_success_total") {
		t.Error("expected test_retry_success_total metric")
	}
}

func TestMetrics_RecordRateLimited(t *testing.T) {
	m := NewMetrics("test")

	m.RecordRateLimited("default", "/api/users")
	m.RecordRateLimited("default", "/api/users")
	m.RecordRateLimited("premium", "/api/admin")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_rate_limited_requests_total") {
		t.Error("expected test_rate_limited_requests_total metric")
	}
}

func TestMetrics_SetRateLimitTokens(t *testing.T) {
	m := NewMetrics("test")

	m.SetRateLimitTokens("default", 100.0)
	m.SetRateLimitTokens("premium", 500.0)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_rate_limit_tokens_remaining") {
		t.Error("expected test_rate_limit_tokens_remaining metric")
	}
}

func TestMetrics_RecordHealthCheck(t *testing.T) {
	m := NewMetrics("test")

	// Record successful health check
	m.RecordHealthCheck("backend", "10.0.0.1:8080", "http", true, 10*time.Millisecond)

	// Record failed health check
	m.RecordHealthCheck("backend", "10.0.0.2:8080", "http", false, 100*time.Millisecond)

	// Record TCP health check
	m.RecordHealthCheck("backend", "10.0.0.3:8080", "tcp", true, 5*time.Millisecond)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_health_check_total") {
		t.Error("expected test_health_check_total metric")
	}
	if !strings.Contains(body, "test_health_check_duration_seconds") {
		t.Error("expected test_health_check_duration_seconds metric")
	}
}

func TestMetrics_RequestLatencySummary(t *testing.T) {
	m := NewMetrics("test")

	// Record multiple requests to populate summary quantiles
	for i := 0; i < 100; i++ {
		duration := time.Duration(i+1) * time.Millisecond
		m.RecordRequest("http", "/api/test", "GET", 200, duration, 100, 500)
	}

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_request_latency_seconds") {
		t.Error("expected test_request_latency_seconds metric")
	}
	// Check that quantiles are present
	if !strings.Contains(body, "quantile=\"0.5\"") {
		t.Error("expected P50 quantile in metrics")
	}
	if !strings.Contains(body, "quantile=\"0.95\"") {
		t.Error("expected P95 quantile in metrics")
	}
	if !strings.Contains(body, "quantile=\"0.99\"") {
		t.Error("expected P99 quantile in metrics")
	}
}

func TestMetrics_UpstreamLatencySummary(t *testing.T) {
	m := NewMetrics("test")

	// Record multiple upstream requests
	for i := 0; i < 50; i++ {
		duration := time.Duration(i+1) * time.Millisecond
		m.RecordUpstreamRequest("backend", "10.0.0.1:8080", 200, duration)
	}

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_upstream_latency_seconds") {
		t.Error("expected test_upstream_latency_seconds metric")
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
			if l.GetLevel() != tt.level {
				t.Errorf("expected level %d, got %d", tt.level, l.GetLevel())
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

// ============== Tracing Tests ==============

func TestNewTracer(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{
		ServiceName:    "test-service",
		ServiceVersion: "1.0.0",
		Environment:    "test",
		SampleRate:     1.0,
	})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	if tracer == nil {
		t.Fatal("expected non-nil tracer")
	}
	if tracer.provider == nil {
		t.Error("expected non-nil provider")
	}
	if tracer.tracer == nil {
		t.Error("expected non-nil internal tracer")
	}
	if tracer.propagator == nil {
		t.Error("expected non-nil propagator")
	}
}

func TestNewTracer_PropagationFormats(t *testing.T) {
	tests := []struct {
		name   string
		format PropagationFormat
	}{
		{"W3C only", PropagationW3C},
		{"B3 single header", PropagationB3},
		{"B3 multi-header", PropagationB3Multi},
		{"All formats", PropagationAll},
		{"Default (empty)", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracer, err := NewTracer(&TracerConfig{
				ServiceName:       "test-service",
				PropagationFormat: tt.format,
			})
			if err != nil {
				t.Fatalf("failed to create tracer: %v", err)
			}
			defer tracer.Shutdown(context.Background())

			if tracer.propagator == nil {
				t.Error("expected non-nil propagator")
			}
		})
	}
}

func TestTracer_StartSpan(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	ctx, span := tracer.StartSpan(context.Background(), "test-span")
	defer span.End()

	if span == nil {
		t.Fatal("expected non-nil span")
	}
	if ctx == nil {
		t.Fatal("expected non-nil context")
	}

	// Verify span is in context
	spanFromCtx := tracer.SpanFromContext(ctx)
	if spanFromCtx != span {
		t.Error("span from context should match created span")
	}
}

func TestTracer_ExtractInjectContext(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{
		ServiceName:       "test",
		PropagationFormat: PropagationAll,
	})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	// Start a span to create trace context
	ctx, span := tracer.StartSpan(context.Background(), "test-span")
	defer span.End()

	// Inject into headers
	headers := http.Header{}
	tracer.InjectContext(ctx, headers)

	// Should have W3C traceparent
	if headers.Get("traceparent") == "" {
		t.Error("expected traceparent header to be injected")
	}

	// Extract from headers into new context
	newCtx := tracer.ExtractContext(context.Background(), headers)
	if newCtx == nil {
		t.Fatal("expected non-nil context after extraction")
	}
}

func TestTracer_TraceRequest(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	req := httptest.NewRequest("GET", "/api/test", nil)
	ctx, span := tracer.TraceRequest(context.Background(), req)
	defer span.End()

	if span == nil {
		t.Fatal("expected non-nil span")
	}
	if ctx == nil {
		t.Fatal("expected non-nil context")
	}
}

func TestTracer_TraceUpstreamRequest(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	req := httptest.NewRequest("POST", "http://backend:8080/api/data", nil)
	ctx, span := tracer.TraceUpstreamRequest(context.Background(), "backend", "10.0.0.1:8080", req)
	defer span.End()

	if span == nil {
		t.Fatal("expected non-nil span")
	}

	// Headers should have trace context injected
	if req.Header.Get("traceparent") == "" {
		t.Error("expected traceparent to be injected into upstream request")
	}

	_ = ctx // use ctx
}

func TestTracer_GetTraceInfoFromHeaders_W3C(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	headers := http.Header{}
	headers.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")

	info := tracer.GetTraceInfoFromHeaders(headers)

	if !info.Valid {
		t.Error("expected valid trace info")
	}
	if info.TraceID != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("unexpected trace ID: %s", info.TraceID)
	}
	if info.SpanID != "b7ad6b7169203331" {
		t.Errorf("unexpected span ID: %s", info.SpanID)
	}
	if !info.Sampled {
		t.Error("expected sampled=true")
	}
}

func TestTracer_GetTraceInfoFromHeaders_B3Multi(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	headers := http.Header{}
	headers.Set("X-B3-TraceId", "463ac35c9f6413ad48485a3953bb6124")
	headers.Set("X-B3-SpanId", "0020000000000001")
	headers.Set("X-B3-ParentSpanId", "0020000000000000")
	headers.Set("X-B3-Sampled", "1")

	info := tracer.GetTraceInfoFromHeaders(headers)

	if !info.Valid {
		t.Error("expected valid trace info")
	}
	if info.TraceID != "463ac35c9f6413ad48485a3953bb6124" {
		t.Errorf("unexpected trace ID: %s", info.TraceID)
	}
	if info.SpanID != "0020000000000001" {
		t.Errorf("unexpected span ID: %s", info.SpanID)
	}
	if info.ParentID != "0020000000000000" {
		t.Errorf("unexpected parent ID: %s", info.ParentID)
	}
	if !info.Sampled {
		t.Error("expected sampled=true")
	}
}

func TestTracer_GetTraceInfoFromHeaders_B3Single(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	headers := http.Header{}
	headers.Set("b3", "463ac35c9f6413ad48485a3953bb6124-0020000000000001-1-0020000000000000")

	info := tracer.GetTraceInfoFromHeaders(headers)

	if !info.Valid {
		t.Error("expected valid trace info")
	}
	if info.TraceID != "463ac35c9f6413ad48485a3953bb6124" {
		t.Errorf("unexpected trace ID: %s", info.TraceID)
	}
	if info.SpanID != "0020000000000001" {
		t.Errorf("unexpected span ID: %s", info.SpanID)
	}
	if !info.Sampled {
		t.Error("expected sampled=true")
	}
}

func TestTracer_GetTraceInfoFromHeaders_Empty(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	headers := http.Header{}
	info := tracer.GetTraceInfoFromHeaders(headers)

	if info.Valid {
		t.Error("expected invalid trace info for empty headers")
	}
}

func TestParseW3CTraceparent(t *testing.T) {
	tests := []struct {
		name     string
		header   string
		expected TraceInfo
	}{
		{
			name:   "valid traceparent sampled",
			header: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			expected: TraceInfo{
				TraceID: "0af7651916cd43dd8448eb211c80319c",
				SpanID:  "b7ad6b7169203331",
				Sampled: true,
				Valid:   true,
			},
		},
		{
			name:   "valid traceparent not sampled",
			header: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00",
			expected: TraceInfo{
				TraceID: "0af7651916cd43dd8448eb211c80319c",
				SpanID:  "b7ad6b7169203331",
				Sampled: false,
				Valid:   true,
			},
		},
		{
			name:     "invalid format",
			header:   "invalid",
			expected: TraceInfo{},
		},
		{
			name:     "missing parts",
			header:   "00-traceid",
			expected: TraceInfo{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := parseW3CTraceparent(tt.header)
			if result.Valid != tt.expected.Valid {
				t.Errorf("expected valid=%v, got %v", tt.expected.Valid, result.Valid)
			}
			if result.TraceID != tt.expected.TraceID {
				t.Errorf("expected traceID=%s, got %s", tt.expected.TraceID, result.TraceID)
			}
			if result.SpanID != tt.expected.SpanID {
				t.Errorf("expected spanID=%s, got %s", tt.expected.SpanID, result.SpanID)
			}
			if result.Sampled != tt.expected.Sampled {
				t.Errorf("expected sampled=%v, got %v", tt.expected.Sampled, result.Sampled)
			}
		})
	}
}

func TestParseB3SingleHeader(t *testing.T) {
	tests := []struct {
		name     string
		header   string
		expected TraceInfo
	}{
		{
			name:   "full format with parent",
			header: "463ac35c9f6413ad48485a3953bb6124-0020000000000001-1-0020000000000000",
			expected: TraceInfo{
				TraceID:  "463ac35c9f6413ad48485a3953bb6124",
				SpanID:   "0020000000000001",
				ParentID: "0020000000000000",
				Sampled:  true,
				Valid:    true,
			},
		},
		{
			name:   "without parent",
			header: "463ac35c9f6413ad48485a3953bb6124-0020000000000001-1",
			expected: TraceInfo{
				TraceID: "463ac35c9f6413ad48485a3953bb6124",
				SpanID:  "0020000000000001",
				Sampled: true,
				Valid:   true,
			},
		},
		{
			name:   "minimal format",
			header: "463ac35c9f6413ad48485a3953bb6124-0020000000000001",
			expected: TraceInfo{
				TraceID: "463ac35c9f6413ad48485a3953bb6124",
				SpanID:  "0020000000000001",
				Valid:   true,
			},
		},
		{
			name:   "debug flag",
			header: "463ac35c9f6413ad48485a3953bb6124-0020000000000001-d",
			expected: TraceInfo{
				TraceID: "463ac35c9f6413ad48485a3953bb6124",
				SpanID:  "0020000000000001",
				Sampled: true,
				Valid:   true,
			},
		},
		{
			name:     "invalid format",
			header:   "invalid",
			expected: TraceInfo{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := parseB3SingleHeader(tt.header)
			if result.Valid != tt.expected.Valid {
				t.Errorf("expected valid=%v, got %v", tt.expected.Valid, result.Valid)
			}
			if result.TraceID != tt.expected.TraceID {
				t.Errorf("expected traceID=%s, got %s", tt.expected.TraceID, result.TraceID)
			}
			if result.SpanID != tt.expected.SpanID {
				t.Errorf("expected spanID=%s, got %s", tt.expected.SpanID, result.SpanID)
			}
			if result.Sampled != tt.expected.Sampled {
				t.Errorf("expected sampled=%v, got %v", tt.expected.Sampled, result.Sampled)
			}
			if result.ParentID != tt.expected.ParentID {
				t.Errorf("expected parentID=%s, got %s", tt.expected.ParentID, result.ParentID)
			}
		})
	}
}

func TestTracer_TraceContextMiddleware(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	// Create a test handler that checks for span in context
	var spanFound bool
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := tracer.SpanFromContext(r.Context())
		spanFound = span != nil && span.SpanContext().IsValid()
		w.WriteHeader(http.StatusOK)
	})

	// Wrap with middleware
	wrapped := tracer.TraceContextMiddleware(handler)

	// Create request with trace context
	req := httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")

	w := httptest.NewRecorder()
	wrapped.ServeHTTP(w, req)

	if !spanFound {
		t.Error("expected span to be found in context within handler")
	}
	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}
}

func TestSpanContext_Operations(t *testing.T) {
	tracer, err := NewTracer(&TracerConfig{ServiceName: "test"})
	if err != nil {
		t.Fatalf("failed to create tracer: %v", err)
	}
	defer tracer.Shutdown(context.Background())

	sc := NewSpanContext(tracer, context.Background(), "test-span")
	defer sc.End(200, nil)

	// Test attribute setters
	sc.SetListener("http-listener")
	sc.SetRoute("/api/users")
	sc.SetCluster("backend-cluster")
	sc.SetEndpoint("10.0.0.1:8080")
	sc.SetRetryCount(2)

	// Test error recording
	sc.AddError(http.ErrHandlerTimeout)

	// Verify span and context are valid
	if sc.Span == nil {
		t.Error("expected non-nil span")
	}
	if sc.Context == nil {
		t.Error("expected non-nil context")
	}
}

func TestB3HeaderNames(t *testing.T) {
	// Verify header name constants
	if B3HeaderNames.TraceID != "X-B3-TraceId" {
		t.Errorf("unexpected TraceID header: %s", B3HeaderNames.TraceID)
	}
	if B3HeaderNames.SpanID != "X-B3-SpanId" {
		t.Errorf("unexpected SpanID header: %s", B3HeaderNames.SpanID)
	}
	if B3HeaderNames.ParentSpanID != "X-B3-ParentSpanId" {
		t.Errorf("unexpected ParentSpanID header: %s", B3HeaderNames.ParentSpanID)
	}
	if B3HeaderNames.Sampled != "X-B3-Sampled" {
		t.Errorf("unexpected Sampled header: %s", B3HeaderNames.Sampled)
	}
	if B3HeaderNames.Single != "b3" {
		t.Errorf("unexpected Single header: %s", B3HeaderNames.Single)
	}
}

func TestW3CHeaderNames(t *testing.T) {
	// Verify header name constants
	if W3CHeaderNames.Traceparent != "traceparent" {
		t.Errorf("unexpected Traceparent header: %s", W3CHeaderNames.Traceparent)
	}
	if W3CHeaderNames.Tracestate != "tracestate" {
		t.Errorf("unexpected Tracestate header: %s", W3CHeaderNames.Tracestate)
	}
}

func TestSplitString(t *testing.T) {
	tests := []struct {
		input    string
		delim    byte
		expected []string
	}{
		{"a-b-c", '-', []string{"a", "b", "c"}},
		{"a", '-', []string{"a"}},
		{"a--b", '-', []string{"a", "", "b"}},
		{"", '-', []string{""}},
	}

	for _, tt := range tests {
		result := splitString(tt.input, tt.delim)
		if len(result) != len(tt.expected) {
			t.Errorf("splitString(%q, %q): expected %v parts, got %v", tt.input, tt.delim, len(tt.expected), len(result))
			continue
		}
		for i, v := range result {
			if v != tt.expected[i] {
				t.Errorf("splitString(%q, %q)[%d]: expected %q, got %q", tt.input, tt.delim, i, tt.expected[i], v)
			}
		}
	}
}

func TestMetrics_RecordConfigReload(t *testing.T) {
	m := NewMetrics("test")

	m.RecordConfigReload(true, 50*time.Millisecond)
	m.RecordConfigReload(false, 100*time.Millisecond)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_config_reloads_total") {
		t.Error("expected test_config_reloads_total metric")
	}
	if !strings.Contains(body, "test_config_reload_duration_seconds") {
		t.Error("expected test_config_reload_duration_seconds metric")
	}
}

func TestMetrics_RecordConnectionPoolWait(t *testing.T) {
	m := NewMetrics("test")
	m.RecordConnectionPoolWait("cluster-a", "10.0.0.1:8080")
	m.RecordConnectionPoolWait("cluster-a", "10.0.0.1:8080")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_connection_pool_waits_total") {
		t.Error("expected test_connection_pool_waits_total metric")
	}
}

func TestMetrics_RecordDNSResolution(t *testing.T) {
	m := NewMetrics("test")
	m.RecordDNSResolution("example.com", 5*time.Millisecond, true)
	m.RecordDNSResolution("example.com", 100*time.Millisecond, false)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_dns_resolution_duration_seconds") {
		t.Error("expected test_dns_resolution_duration_seconds metric")
	}
	if !strings.Contains(body, "test_dns_lookups_total") {
		t.Error("expected test_dns_lookups_total metric")
	}
}

func TestMetrics_RecordRouteMatch(t *testing.T) {
	m := NewMetrics("test")
	m.RecordRouteMatch("listener-1", "route-a", true, time.Microsecond)
	m.RecordRouteMatch("listener-1", "route-b", false, 10*time.Microsecond)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_route_match_duration_seconds") {
		t.Error("expected test_route_match_duration_seconds metric")
	}
	if !strings.Contains(body, "test_route_matches_total") {
		t.Error("expected test_route_matches_total metric")
	}
}

func TestMetrics_RecordLoadBalancer(t *testing.T) {
	m := NewMetrics("test")
	m.RecordLoadBalancer("cluster-a", "round_robin", "10.0.0.1:8080", 5*time.Microsecond)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_load_balancer_selections_total") {
		t.Error("expected test_load_balancer_selections_total metric")
	}
	if !strings.Contains(body, "test_load_balancer_duration_seconds") {
		t.Error("expected test_load_balancer_duration_seconds metric")
	}
}

func TestMetrics_RecordFilter(t *testing.T) {
	m := NewMetrics("test")
	m.RecordFilter("rate_limit", "request", 2*time.Millisecond, "continue")
	m.RecordFilter("auth", "request", 5*time.Millisecond, "stop")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_filter_duration_seconds") {
		t.Error("expected test_filter_duration_seconds metric")
	}
	if !strings.Contains(body, "test_filter_executions_total") {
		t.Error("expected test_filter_executions_total metric")
	}
}

func TestMetrics_RecordTLSSessionReuse(t *testing.T) {
	m := NewMetrics("test")
	m.RecordTLSSessionReuse("cluster-a", true)
	m.RecordTLSSessionReuse("cluster-a", false)

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_tls_session_reuse_total") {
		t.Error("expected test_tls_session_reuse_total metric")
	}
}

func TestMetrics_RecordListenerAcceptError(t *testing.T) {
	m := NewMetrics("test")
	m.RecordListenerAcceptError("http-listener")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_listener_accept_errors_total") {
		t.Error("expected test_listener_accept_errors_total metric")
	}
}

func TestMetrics_RecordListenerAccepted(t *testing.T) {
	m := NewMetrics("test")
	m.RecordListenerAccepted("http-listener", "HTTP/1.1")
	m.RecordListenerAccepted("http-listener", "HTTP/2")

	handler := m.Handler()
	req := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "test_listener_accepted_total") {
		t.Error("expected test_listener_accepted_total metric")
	}
}
