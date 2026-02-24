package accesslog

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
		},
		{
			name: "custom config",
			config: &Config{
				Format: "json",
				Output: "stdout",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "access_log" {
				t.Errorf("expected name 'access_log', got %s", filter.Name())
			}
		})
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{
		Format: "json",
		Output: "stdout",
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if _, ok := reqCtx.Metadata["access_log_start"].(time.Time); !ok {
		t.Error("expected access_log_start to be stored in metadata")
	}
}

func TestFilter_OnResponse_SkipPaths(t *testing.T) {
	filter := New(&Config{
		Format:    "json",
		Output:    "stdout",
		SkipPaths: []string{"/health", "/ready"},
	})

	tests := []struct {
		path string
	}{
		{"/health"},
		{"/health/check"},
		{"/ready"},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			reqCtx := &types.RequestContext{
				Request:  httptest.NewRequest("GET", tt.path, nil),
				Response: &http.Response{StatusCode: 200},
				Metadata: map[string]any{
					"access_log_start": time.Now(),
				},
			}

			status := filter.OnResponse(context.Background(), reqCtx)
			if status != types.FilterContinue {
				t.Error("expected FilterContinue for skipped path")
			}
		})
	}
}

func TestFilter_OnResponse_SkipSuccessful(t *testing.T) {
	filter := New(&Config{
		Format:             "json",
		Output:             "stdout",
		SkipSuccessful:     true,
		SuccessStatusCodes: []int{200, 201, 204},
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 200},
		Metadata: map[string]any{
			"access_log_start": time.Now(),
		},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
}

func TestEntry_Build(t *testing.T) {
	filter := New(&Config{
		Format:       "json",
		Output:       "stdout",
		IncludeQuery: true,
	})

	req := httptest.NewRequest("GET", "/test?foo=bar", nil)
	req.Header.Set("User-Agent", "test-agent")
	req.Header.Set("X-Request-ID", "req-123")

	reqCtx := &types.RequestContext{
		Request: req,
		Response: &http.Response{
			StatusCode:    200,
			ContentLength: 1234,
		},
		Metadata: make(map[string]any),
	}

	entry := filter.buildEntry(reqCtx, 200, 100*time.Millisecond)

	if entry.Method != "GET" {
		t.Errorf("expected GET, got %s", entry.Method)
	}
	if entry.Path != "/test" {
		t.Errorf("expected /test, got %s", entry.Path)
	}
	if entry.Query != "foo=bar" {
		t.Errorf("expected foo=bar, got %s", entry.Query)
	}
	if entry.StatusCode != 200 {
		t.Errorf("expected 200, got %d", entry.StatusCode)
	}
	if entry.RequestID != "req-123" {
		t.Errorf("expected req-123, got %s", entry.RequestID)
	}
	if entry.UserAgent != "test-agent" {
		t.Errorf("expected test-agent, got %s", entry.UserAgent)
	}
}

func TestFilter_ExtractHeaders(t *testing.T) {
	filter := New(&Config{
		IncludeHeaders: true,
		HeadersToLog:   []string{"X-Request-ID", "Content-Type"},
		ExcludeHeaders: []string{"Authorization", "Cookie"},
	})

	headers := http.Header{
		"X-Request-ID":  []string{"req-123"},
		"Content-Type":  []string{"application/json"},
		"Authorization": []string{"Bearer token"},
		"Cookie":        []string{"session=abc"},
		"X-Other":       []string{"ignored"},
	}

	result := filter.extractHeaders(headers)

	// HTTP header keys are canonicalized (e.g., X-Request-Id)
	if result["X-Request-Id"] != "req-123" && result["X-Request-ID"] != "req-123" {
		t.Errorf("expected X-Request-ID to be included, got keys: %v", result)
	}
	if result["Content-Type"] != "application/json" {
		t.Error("expected Content-Type to be included")
	}
	if _, ok := result["Authorization"]; ok {
		t.Error("Authorization should be excluded")
	}
	if _, ok := result["Cookie"]; ok {
		t.Error("Cookie should be excluded")
	}
	if _, ok := result["X-Other"]; ok {
		t.Error("X-Other should not be included (not in HeadersToLog)")
	}
}

func TestFilter_FormatCustom(t *testing.T) {
	filter := New(&Config{
		Format:       "custom",
		CustomFormat: "$method $path - $status ($duration ms)",
	})

	entry := &Entry{
		Method:     "GET",
		Path:       "/api/users",
		StatusCode: 200,
		Duration:   15.5,
	}

	result := filter.formatCustom(entry)
	expected := "GET /api/users - 200 (15.500 ms)"
	if result != expected {
		t.Errorf("expected %q, got %q", expected, result)
	}
}

func TestNewFromConfig(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]any
	}{
		{
			name:   "empty config",
			config: map[string]any{},
		},
		{
			name: "full config",
			config: map[string]any{
				"output":          "stdout",
				"format":          "combined",
				"custom_format":   "$method $path",
				"include_headers": true,
				"headers_to_log":  []any{"Content-Type", "Accept"},
				"exclude_headers": []any{"Authorization"},
				"include_query":   true,
				"skip_paths":      []any{"/health", "/ready"},
				"skip_successful": true,
			},
		},
		{
			name: "format json",
			config: map[string]any{
				"format": "json",
			},
		},
		{
			name: "format common",
			config: map[string]any{
				"format": "common",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter, err := NewFromConfig(tt.config)
			if err != nil {
				t.Fatalf("NewFromConfig failed: %v", err)
			}
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "access_log" {
				t.Errorf("expected name 'access_log', got %s", filter.Name())
			}
		})
	}
}

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()

	if config.Output != "stdout" {
		t.Errorf("expected output 'stdout', got %s", config.Output)
	}
	if config.Format != "json" {
		t.Errorf("expected format 'json', got %s", config.Format)
	}
	if config.IncludeHeaders != false {
		t.Error("expected IncludeHeaders to be false")
	}
	if config.IncludeQuery != true {
		t.Error("expected IncludeQuery to be true")
	}
	if len(config.SkipPaths) != 2 {
		t.Errorf("expected 2 skip paths, got %d", len(config.SkipPaths))
	}
	if len(config.HeadersToLog) != 3 {
		t.Errorf("expected 3 headers to log, got %d", len(config.HeadersToLog))
	}
	if len(config.ExcludeHeaders) != 3 {
		t.Errorf("expected 3 exclude headers, got %d", len(config.ExcludeHeaders))
	}
	if config.MaxBodyBytes != 1024 {
		t.Errorf("expected MaxBodyBytes 1024, got %d", config.MaxBodyBytes)
	}
}

func TestFilter_WriteLog_JSON(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "json"},
		writer: &buf,
	}

	entry := &Entry{
		Timestamp:  "2024-01-01T00:00:00Z",
		Method:     "GET",
		Path:       "/api/test",
		StatusCode: 200,
		Duration:   15.5,
	}

	filter.writeLog(entry)

	output := buf.String()
	if !strings.Contains(output, `"method":"GET"`) {
		t.Error("expected JSON output to contain method")
	}
	if !strings.Contains(output, `"path":"/api/test"`) {
		t.Error("expected JSON output to contain path")
	}
}

func TestFilter_WriteLog_Common(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "common"},
		writer: &buf,
	}

	entry := &Entry{
		RemoteAddr: "192.168.1.1",
		Method:     "POST",
		Path:       "/api/users",
		Protocol:   "HTTP/1.1",
		StatusCode: 201,
		BytesSent:  128,
	}

	filter.writeLog(entry)

	output := buf.String()
	if !strings.Contains(output, "192.168.1.1") {
		t.Error("expected common format to contain remote addr")
	}
	if !strings.Contains(output, "POST /api/users HTTP/1.1") {
		t.Error("expected common format to contain request line")
	}
	if !strings.Contains(output, "201 128") {
		t.Error("expected common format to contain status and bytes")
	}
}

func TestFilter_WriteLog_Combined(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "combined"},
		writer: &buf,
	}

	entry := &Entry{
		RemoteAddr: "10.0.0.1",
		Method:     "GET",
		Path:       "/index.html",
		Protocol:   "HTTP/2.0",
		StatusCode: 200,
		BytesSent:  4096,
		Referer:    "https://example.com",
		UserAgent:  "Mozilla/5.0",
	}

	filter.writeLog(entry)

	output := buf.String()
	if !strings.Contains(output, "10.0.0.1") {
		t.Error("expected combined format to contain remote addr")
	}
	if !strings.Contains(output, "https://example.com") {
		t.Error("expected combined format to contain referer")
	}
	if !strings.Contains(output, "Mozilla/5.0") {
		t.Error("expected combined format to contain user agent")
	}
}

func TestFilter_WriteLog_CustomFormat(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{
			Format:       "custom",
			CustomFormat: "$method $path [$status] $duration ms",
		},
		writer: &buf,
	}

	entry := &Entry{
		Method:     "DELETE",
		Path:       "/api/items/123",
		StatusCode: 204,
		Duration:   5.25,
	}

	filter.writeLog(entry)

	output := strings.TrimSpace(buf.String())
	expected := "DELETE /api/items/123 [204] 5.250 ms"
	if output != expected {
		t.Errorf("expected %q, got %q", expected, output)
	}
}

func TestFilter_WriteLog_DefaultFormat(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "unknown"},
		writer: &buf,
	}

	entry := &Entry{
		Method:     "GET",
		Path:       "/test",
		StatusCode: 200,
	}

	filter.writeLog(entry)

	output := buf.String()
	// Default falls back to JSON
	if !strings.Contains(output, `"method":"GET"`) {
		t.Error("expected default format to fall back to JSON")
	}
}

func TestFilter_ExtractHeaders_IncludeAll(t *testing.T) {
	filter := New(&Config{
		IncludeHeaders: true,
		HeadersToLog:   []string{}, // Empty = include all
		ExcludeHeaders: []string{"Authorization"},
	})

	headers := http.Header{
		"Content-Type":  []string{"application/json"},
		"Accept":        []string{"*/*"},
		"X-Custom":      []string{"value1", "value2"},
		"Authorization": []string{"Bearer token"},
	}

	result := filter.extractHeaders(headers)

	if result["Content-Type"] != "application/json" {
		t.Error("expected Content-Type to be included")
	}
	if result["Accept"] != "*/*" {
		t.Error("expected Accept to be included")
	}
	if result["X-Custom"] != "value1" {
		t.Error("expected X-Custom to have first value")
	}
	if _, ok := result["Authorization"]; ok {
		t.Error("Authorization should be excluded")
	}
}

func TestFilter_OnResponse_NilResponse(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "json"},
		writer: &buf,
	}

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: nil, // No response
		Metadata: map[string]any{
			"access_log_start": time.Now(),
		},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	output := buf.String()
	if !strings.Contains(output, `"status_code":0`) {
		t.Error("expected status code 0 for nil response")
	}
}

func TestFilter_OnResponse_NoStartTime(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "json"},
		writer: &buf,
	}

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 200},
		Metadata: make(map[string]any), // No start time
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should still log, just with 0 duration
	if buf.Len() == 0 {
		t.Error("expected log output even without start time")
	}
}

func TestFilter_BuildEntry_WithUpstream(t *testing.T) {
	filter := New(&Config{Format: "json"})

	reqCtx := &types.RequestContext{
		Request: httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{
			StatusCode:    200,
			ContentLength: 512,
		},
		Upstream: &types.Upstream{
			Address: "upstream.local",
			Port:    8080,
		},
		Metadata: make(map[string]any),
	}

	entry := filter.buildEntry(reqCtx, 200, 100*time.Millisecond)

	if entry.Upstream != "upstream.local:8080" {
		t.Errorf("expected upstream 'upstream.local:8080', got %s", entry.Upstream)
	}
	if entry.BytesSent != 512 {
		t.Errorf("expected BytesSent 512, got %d", entry.BytesSent)
	}
}

func TestFilter_BuildEntry_WithError(t *testing.T) {
	filter := New(&Config{Format: "json"})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 500},
		Metadata: map[string]any{
			"error": fmt.Errorf("connection refused"),
		},
	}

	entry := filter.buildEntry(reqCtx, 500, 50*time.Millisecond)

	if entry.Error != "connection refused" {
		t.Errorf("expected error 'connection refused', got %s", entry.Error)
	}
}

func TestFilter_BuildEntry_WithHeaders(t *testing.T) {
	filter := New(&Config{
		Format:         "json",
		IncludeHeaders: true,
		HeadersToLog:   []string{"X-Request-ID"},
		ExcludeHeaders: []string{},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Request-ID", "abc-123")

	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}
	resp.Header.Set("X-Response-ID", "xyz-789")

	reqCtx := &types.RequestContext{
		Request:  req,
		Response: resp,
		Metadata: make(map[string]any),
	}

	entry := filter.buildEntry(reqCtx, 200, 10*time.Millisecond)

	if entry.Headers["X-Request-Id"] != "abc-123" && entry.Headers["X-Request-ID"] != "abc-123" {
		t.Errorf("expected request header X-Request-ID, got %v", entry.Headers)
	}
}

func TestFilter_FormatCustom_AllPlaceholders(t *testing.T) {
	filter := New(&Config{
		Format:       "custom",
		CustomFormat: "$timestamp|$method|$path|$query|$status|$duration|$bytes_sent|$bytes_recv|$remote_addr|$host|$protocol|$request_id|$user_agent|$referer|$upstream|$upstream_time|$error",
	})

	entry := &Entry{
		Timestamp:     "2024-01-01T12:00:00Z",
		Method:        "PUT",
		Path:          "/api/data",
		Query:         "id=1",
		StatusCode:    202,
		Duration:      25.5,
		BytesSent:     1024,
		BytesReceived: 512,
		RemoteAddr:    "1.2.3.4",
		Host:          "api.example.com",
		Protocol:      "HTTP/2.0",
		RequestID:     "req-uuid",
		UserAgent:     "CustomAgent/1.0",
		Referer:       "https://ref.example.com",
		Upstream:      "backend:9000",
		UpstreamTime:  10.5,
		Error:         "timeout",
	}

	result := filter.formatCustom(entry)

	if !strings.Contains(result, "2024-01-01T12:00:00Z") {
		t.Error("expected timestamp in custom format")
	}
	if !strings.Contains(result, "PUT") {
		t.Error("expected method in custom format")
	}
	if !strings.Contains(result, "/api/data") {
		t.Error("expected path in custom format")
	}
	if !strings.Contains(result, "id=1") {
		t.Error("expected query in custom format")
	}
	if !strings.Contains(result, "timeout") {
		t.Error("expected error in custom format")
	}
}

func TestFilter_Close_StdoutStderr(t *testing.T) {
	// Test that Close doesn't close stdout/stderr
	filter := New(&Config{Output: "stdout"})
	if err := filter.Close(); err != nil {
		t.Errorf("unexpected error closing stdout filter: %v", err)
	}

	filter = New(&Config{Output: "stderr"})
	if err := filter.Close(); err != nil {
		t.Errorf("unexpected error closing stderr filter: %v", err)
	}
}

func TestFilter_Close_CustomWriter(t *testing.T) {
	// Test Close with a custom io.WriteCloser
	var closed bool
	mockCloser := &mockWriteCloser{
		closeFn: func() error {
			closed = true
			return nil
		},
	}

	filter := &Filter{
		config: &Config{},
		writer: mockCloser,
	}

	err := filter.Close()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !closed {
		t.Error("expected writer to be closed")
	}
}

type mockWriteCloser struct {
	closeFn func() error
}

func (m *mockWriteCloser) Write(p []byte) (n int, err error) {
	return len(p), nil
}

func (m *mockWriteCloser) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

func TestFilter_OnResponse_SkipSuccessful_NonSuccess(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{
			Format:             "json",
			SkipSuccessful:     true,
			SuccessStatusCodes: []int{200, 201, 204},
		},
		writer: &buf,
	}

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: &http.Response{StatusCode: 500}, // Error response
		Metadata: map[string]any{
			"access_log_start": time.Now(),
		},
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	// Should log error responses even when SkipSuccessful is true
	if buf.Len() == 0 {
		t.Error("expected log output for error response")
	}
}

func TestNew_StderrOutput(t *testing.T) {
	filter := New(&Config{Output: "stderr"})
	if filter == nil {
		t.Fatal("expected non-nil filter")
	}
}

func TestNew_FileOutput_Invalid(t *testing.T) {
	// Test with invalid file path - should fall back to stdout
	filter := New(&Config{Output: "/nonexistent/directory/file.log"})
	if filter == nil {
		t.Fatal("expected non-nil filter")
	}
	// Filter should still work, falling back to stdout
}

func BenchmarkFilter_OnResponse(b *testing.B) {
	// Create a filter that writes to a discard writer
	filter := &Filter{
		config: &Config{
			Format:    "json",
			SkipPaths: []string{"/health"},
		},
		writer: io.Discard,
	}

	ctx := context.Background()
	body := []byte(`{"ok": true}`)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request: httptest.NewRequest("GET", "/api/test", nil),
			Response: &http.Response{
				StatusCode: 200,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader(body)),
			},
			Metadata: map[string]any{
				"access_log_start": time.Now(),
			},
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}

func TestBuildEntry_RequestIDFromMetadata(t *testing.T) {
	var buf bytes.Buffer
	filter := &Filter{
		config: &Config{Format: "json"},
		writer: &buf,
	}

	// Test 1: Request ID from header
	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Request-Id", "header-id-123")
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: map[string]any{"access_log_start": time.Now()},
	}

	entry := filter.buildEntry(reqCtx, 200, time.Millisecond)
	if entry.RequestID != "header-id-123" {
		t.Errorf("expected request ID from header, got %q", entry.RequestID)
	}

	// Test 2: Request ID from metadata when header is absent
	req2 := httptest.NewRequest("GET", "/test", nil)
	reqCtx2 := &types.RequestContext{
		Request: req2,
		Metadata: map[string]any{
			"access_log_start": time.Now(),
			"request_id":       "metadata-id-456",
		},
	}

	entry2 := filter.buildEntry(reqCtx2, 200, time.Millisecond)
	if entry2.RequestID != "metadata-id-456" {
		t.Errorf("expected request ID from metadata, got %q", entry2.RequestID)
	}

	// Test 3: Header takes precedence over metadata
	req3 := httptest.NewRequest("GET", "/test", nil)
	req3.Header.Set("X-Request-Id", "header-wins")
	reqCtx3 := &types.RequestContext{
		Request: req3,
		Metadata: map[string]any{
			"access_log_start": time.Now(),
			"request_id":       "metadata-loses",
		},
	}

	entry3 := filter.buildEntry(reqCtx3, 200, time.Millisecond)
	if entry3.RequestID != "header-wins" {
		t.Errorf("expected header to take precedence, got %q", entry3.RequestID)
	}
}
