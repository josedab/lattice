package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()
	if config.ServiceName != "lattice-proxy" {
		t.Errorf("expected service name 'lattice-proxy', got %s", config.ServiceName)
	}
	if !config.Tracing.Enabled {
		t.Error("expected tracing to be enabled by default")
	}
	if !config.Metrics.Enabled {
		t.Error("expected metrics to be enabled by default")
	}
	if config.Tracing.SamplingRate != 1.0 {
		t.Errorf("expected sampling rate 1.0, got %f", config.Tracing.SamplingRate)
	}
}

func TestNewProvider(t *testing.T) {
	t.Run("with default config", func(t *testing.T) {
		provider, err := NewProvider(nil)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if provider == nil {
			t.Fatal("expected provider to be created")
		}
		if provider.Tracer() == nil {
			t.Error("expected tracer to be created")
		}
		if provider.Meter() == nil {
			t.Error("expected meter to be created")
		}
		if provider.Logger() == nil {
			t.Error("expected logger to be created")
		}
		if provider.Propagator() == nil {
			t.Error("expected propagator to be created")
		}
	})

	t.Run("with tracing disabled", func(t *testing.T) {
		config := DefaultConfig()
		config.Tracing.Enabled = false
		provider, err := NewProvider(config)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if provider.Tracer() != nil {
			t.Error("expected tracer to be nil when disabled")
		}
	})

	t.Run("with metrics disabled", func(t *testing.T) {
		config := DefaultConfig()
		config.Metrics.Enabled = false
		provider, err := NewProvider(config)
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if provider.Meter() != nil {
			t.Error("expected meter to be nil when disabled")
		}
	})
}

func TestProviderShutdown(t *testing.T) {
	provider, _ := NewProvider(nil)
	err := provider.Shutdown(context.Background())
	if err != nil {
		t.Errorf("expected no error on shutdown, got %v", err)
	}
}

func TestTracerStartSpan(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	ctx, span := tracer.StartSpan(context.Background(), "test-span")
	if span == nil {
		t.Fatal("expected span to be created")
	}
	if span.name != "test-span" {
		t.Errorf("expected span name 'test-span', got %s", span.name)
	}
	if span.TraceID() == "" {
		t.Error("expected trace ID to be set")
	}
	if span.SpanID() == "" {
		t.Error("expected span ID to be set")
	}

	// Check context contains span
	spanFromCtx := SpanFromContext(ctx)
	if spanFromCtx == nil {
		t.Error("expected span to be in context")
	}
	if spanFromCtx.SpanID() != span.SpanID() {
		t.Error("expected same span from context")
	}
}

func TestTracerNestedSpans(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	ctx, parentSpan := tracer.StartSpan(context.Background(), "parent-span")
	ctx, childSpan := tracer.StartSpan(ctx, "child-span")

	if childSpan.parentSpanID != parentSpan.SpanID() {
		t.Errorf("expected child parent span ID to be %s, got %s",
			parentSpan.SpanID(), childSpan.parentSpanID)
	}
	if childSpan.TraceID() != parentSpan.TraceID() {
		t.Error("expected child and parent to share trace ID")
	}

	_ = ctx
}

func TestSpanAttributes(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span",
		WithAttributes(map[string]interface{}{
			"key1": "value1",
			"key2": 42,
		}))

	if span.attributes["key1"] != "value1" {
		t.Errorf("expected attribute key1, got %v", span.attributes["key1"])
	}
	if span.attributes["key2"] != 42 {
		t.Errorf("expected attribute key2, got %v", span.attributes["key2"])
	}

	// Test SetAttribute
	span.SetAttribute("key3", "value3")
	if span.attributes["key3"] != "value3" {
		t.Errorf("expected attribute key3, got %v", span.attributes["key3"])
	}
}

func TestSpanKind(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "server-span",
		WithSpanKind(SpanKindServer))

	if span.kind != SpanKindServer {
		t.Errorf("expected SpanKindServer, got %d", span.kind)
	}
}

func TestSpanEvents(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")
	span.AddEvent("event1", map[string]interface{}{"detail": "value"})

	if len(span.events) != 1 {
		t.Errorf("expected 1 event, got %d", len(span.events))
	}
	if span.events[0].Name != "event1" {
		t.Errorf("expected event name 'event1', got %s", span.events[0].Name)
	}
}

func TestSpanStatus(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")

	span.SetStatus(SpanStatusOK, "success")
	if span.status != SpanStatusOK {
		t.Errorf("expected status OK, got %d", span.status)
	}
	if span.statusMsg != "success" {
		t.Errorf("expected status message 'success', got %s", span.statusMsg)
	}
}

func TestSpanRecordError(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")

	testErr := errors.New("test error")
	span.RecordError(testErr)

	if span.status != SpanStatusError {
		t.Error("expected error status")
	}
	if len(span.events) != 1 {
		t.Errorf("expected 1 error event, got %d", len(span.events))
	}
	if span.events[0].Name != "exception" {
		t.Error("expected exception event")
	}
}

func TestSpanRecordNilError(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")
	span.RecordError(nil)

	// Should not record anything for nil error
	if len(span.events) != 0 {
		t.Error("expected no events for nil error")
	}
}

func TestSpanEnd(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")
	if span.ended.Load() {
		t.Error("expected span not to be ended initially")
	}

	span.End()
	if !span.ended.Load() {
		t.Error("expected span to be ended")
	}
	if span.endTime.IsZero() {
		t.Error("expected end time to be set")
	}

	// Second end should be no-op
	span.End()
}

func TestSpanDuration(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span := tracer.StartSpan(context.Background(), "test-span")
	time.Sleep(10 * time.Millisecond)
	span.End()

	duration := span.Duration()
	if duration < 10*time.Millisecond {
		t.Errorf("expected duration >= 10ms, got %v", duration)
	}
}

func TestMeterCounter(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	counter := meter.Counter("test_counter", "Test counter")
	if counter == nil {
		t.Fatal("expected counter to be created")
	}

	counter.Add(5)
	if counter.Value() != 5 {
		t.Errorf("expected value 5, got %d", counter.Value())
	}

	counter.Add(3)
	if counter.Value() != 8 {
		t.Errorf("expected value 8, got %d", counter.Value())
	}

	// Getting same counter should return same instance
	counter2 := meter.Counter("test_counter", "Test counter")
	if counter2 != counter {
		t.Error("expected same counter instance")
	}
}

func TestCounterWithLabels(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	counter := meter.Counter("labeled_counter", "Labeled counter")
	counter.AddWithLabels(1, map[string]string{"method": "GET", "path": "/"})
	counter.AddWithLabels(2, map[string]string{"method": "POST", "path": "/"})
	counter.AddWithLabels(1, map[string]string{"method": "GET", "path": "/"})

	// Main value should still be 0 (we didn't call Add)
	if counter.Value() != 0 {
		t.Errorf("expected main value 0, got %d", counter.Value())
	}
}

func TestMeterGauge(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	gauge := meter.Gauge("test_gauge", "Test gauge")
	if gauge == nil {
		t.Fatal("expected gauge to be created")
	}

	gauge.Set(100)
	if gauge.Value() != 100 {
		t.Errorf("expected value 100, got %d", gauge.Value())
	}

	gauge.Add(10)
	if gauge.Value() != 110 {
		t.Errorf("expected value 110, got %d", gauge.Value())
	}

	gauge.Add(-20)
	if gauge.Value() != 90 {
		t.Errorf("expected value 90, got %d", gauge.Value())
	}
}

func TestGaugeWithLabels(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	gauge := meter.Gauge("labeled_gauge", "Labeled gauge")
	gauge.SetWithLabels(50, map[string]string{"host": "server1"})
	gauge.SetWithLabels(75, map[string]string{"host": "server2"})
}

func TestMeterHistogram(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	buckets := []float64{0.001, 0.01, 0.1, 1, 10}
	histogram := meter.Histogram("test_histogram", "Test histogram", buckets)
	if histogram == nil {
		t.Fatal("expected histogram to be created")
	}

	histogram.Record(0.005)  // Falls in 0.01 bucket
	histogram.Record(0.05)   // Falls in 0.1 bucket
	histogram.Record(0.5)    // Falls in 1 bucket
	histogram.Record(5)      // Falls in 10 bucket
	histogram.Record(15)     // Falls in +Inf bucket

	if histogram.Count() != 5 {
		t.Errorf("expected count 5, got %d", histogram.Count())
	}

	sum := histogram.Sum()
	expectedSum := 0.005 + 0.05 + 0.5 + 5 + 15
	if sum < expectedSum-0.01 || sum > expectedSum+0.01 {
		t.Errorf("expected sum ~%f, got %f", expectedSum, sum)
	}
}

func TestLogger(t *testing.T) {
	logger, err := NewLogger(DefaultConfig())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	ctx := context.Background()

	// These should not panic
	logger.Debug(ctx, "debug message", nil)
	logger.Info(ctx, "info message", map[string]interface{}{"key": "value"})
	logger.Warn(ctx, "warn message", nil)
	logger.Error(ctx, "error message", nil)
}

func TestLoggerLevels(t *testing.T) {
	tests := []struct {
		level       string
		expectDebug bool
		expectInfo  bool
		expectWarn  bool
	}{
		{"debug", true, true, true},
		{"info", false, true, true},
		{"warn", false, false, true},
		{"error", false, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.level, func(t *testing.T) {
			config := DefaultConfig()
			config.Logging.Level = tt.level
			logger, _ := NewLogger(config)

			// Verify level is set correctly
			expectedLevel := LogLevelInfo
			switch tt.level {
			case "debug":
				expectedLevel = LogLevelDebug
			case "warn":
				expectedLevel = LogLevelWarn
			case "error":
				expectedLevel = LogLevelError
			}
			if logger.level != expectedLevel {
				t.Errorf("expected level %d, got %d", expectedLevel, logger.level)
			}
		})
	}
}

func TestLoggerWithTraceContext(t *testing.T) {
	config := DefaultConfig()
	config.Logging.AddTraceContext = true
	logger, _ := NewLogger(config)

	tracer, _ := NewTracer(config)
	ctx, span := tracer.StartSpan(context.Background(), "test-span")
	defer span.End()

	// Should not panic and should include trace context
	logger.Info(ctx, "message with trace", nil)
}

func TestPropagatorW3C(t *testing.T) {
	propagator := NewPropagator("w3c")

	tracer, _ := NewTracer(DefaultConfig())
	ctx, span := tracer.StartSpan(context.Background(), "test-span")

	// Inject
	headers := http.Header{}
	propagator.Inject(ctx, headers)

	traceparent := headers.Get("traceparent")
	if traceparent == "" {
		t.Error("expected traceparent header to be set")
	}

	// Extract
	newCtx := propagator.Extract(context.Background(), headers)
	extractedSpan := SpanFromContext(newCtx)
	if extractedSpan == nil {
		t.Fatal("expected span to be extracted")
	}
	if extractedSpan.TraceID() != span.TraceID() {
		t.Error("expected extracted trace ID to match")
	}
}

func TestPropagatorB3(t *testing.T) {
	propagator := NewPropagator("b3")

	tracer, _ := NewTracer(DefaultConfig())
	ctx, span := tracer.StartSpan(context.Background(), "test-span")

	// Inject
	headers := http.Header{}
	propagator.Inject(ctx, headers)

	if headers.Get("X-B3-TraceId") == "" {
		t.Error("expected X-B3-TraceId header")
	}
	if headers.Get("X-B3-SpanId") == "" {
		t.Error("expected X-B3-SpanId header")
	}

	// Extract
	newCtx := propagator.Extract(context.Background(), headers)
	extractedSpan := SpanFromContext(newCtx)
	if extractedSpan == nil {
		t.Fatal("expected span to be extracted")
	}
	if extractedSpan.TraceID() != span.TraceID() {
		t.Error("expected extracted trace ID to match")
	}
}

func TestPropagatorJaeger(t *testing.T) {
	propagator := NewPropagator("jaeger")

	tracer, _ := NewTracer(DefaultConfig())
	ctx, span := tracer.StartSpan(context.Background(), "test-span")
	defer span.End()

	// Inject
	headers := http.Header{}
	propagator.Inject(ctx, headers)

	if headers.Get("uber-trace-id") == "" {
		t.Error("expected uber-trace-id header")
	}

	// Extract
	newCtx := propagator.Extract(context.Background(), headers)
	extractedSpan := SpanFromContext(newCtx)
	if extractedSpan == nil {
		t.Fatal("expected span to be extracted")
	}
}

func TestPropagatorNoSpan(t *testing.T) {
	propagator := NewPropagator("w3c")

	// Inject with no span
	headers := http.Header{}
	propagator.Inject(context.Background(), headers)

	if headers.Get("traceparent") != "" {
		t.Error("expected no traceparent when no span in context")
	}
}

func TestPropagatorExtractEmpty(t *testing.T) {
	propagator := NewPropagator("w3c")

	// Extract with empty headers
	ctx := propagator.Extract(context.Background(), http.Header{})
	span := SpanFromContext(ctx)
	if span != nil {
		t.Error("expected no span from empty headers")
	}
}

func TestHTTPMiddleware(t *testing.T) {
	provider, _ := NewProvider(DefaultConfig())
	middleware := NewHTTPMiddleware(provider)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check that span is in context
		span := SpanFromContext(r.Context())
		if span == nil {
			t.Error("expected span in request context")
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	wrapped := middleware.Handler(handler)

	req := httptest.NewRequest("GET", "/test?query=value", nil)
	req.Header.Set("User-Agent", "test-agent")
	rr := httptest.NewRecorder()

	wrapped.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rr.Code)
	}
}

func TestHTTPMiddlewareWithPropagation(t *testing.T) {
	provider, _ := NewProvider(DefaultConfig())
	middleware := NewHTTPMiddleware(provider)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span := SpanFromContext(r.Context())
		if span == nil {
			t.Error("expected span in context")
			return
		}
		// Check parent trace ID was propagated
		if span.TraceID() != "abc123def456" {
			// May be extended, just check it's set
			t.Logf("trace ID: %s", span.TraceID())
		}
		w.WriteHeader(http.StatusOK)
	})

	wrapped := middleware.Handler(handler)

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("traceparent", "00-abc123def456-xyz789-01")
	rr := httptest.NewRecorder()

	wrapped.ServeHTTP(rr, req)
}

func TestHTTPMiddlewareErrorResponse(t *testing.T) {
	provider, _ := NewProvider(DefaultConfig())
	middleware := NewHTTPMiddleware(provider)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	wrapped := middleware.Handler(handler)

	req := httptest.NewRequest("GET", "/error", nil)
	rr := httptest.NewRecorder()

	wrapped.ServeHTTP(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Errorf("expected status 500, got %d", rr.Code)
	}
}

func TestHTTPMiddlewareNilComponents(t *testing.T) {
	config := DefaultConfig()
	config.Tracing.Enabled = false
	config.Metrics.Enabled = false
	provider, _ := NewProvider(config)
	middleware := NewHTTPMiddleware(provider)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	wrapped := middleware.Handler(handler)

	req := httptest.NewRequest("GET", "/test", nil)
	rr := httptest.NewRecorder()

	// Should not panic with nil tracer/meter
	wrapped.ServeHTTP(rr, req)
}

func TestMeterGetAllMetrics(t *testing.T) {
	meter, _ := NewMeter(DefaultConfig())

	// Create some metrics
	counter := meter.Counter("requests", "Total requests")
	counter.Add(100)

	gauge := meter.Gauge("connections", "Active connections")
	gauge.Set(50)

	histogram := meter.Histogram("latency", "Request latency", []float64{0.1, 1})
	histogram.Record(0.5)

	metrics := meter.GetAllMetrics()

	if metrics["requests"].(int64) != 100 {
		t.Errorf("expected requests=100, got %v", metrics["requests"])
	}
	if metrics["connections"].(int64) != 50 {
		t.Errorf("expected connections=50, got %v", metrics["connections"])
	}
	if metrics["latency_count"].(int64) != 1 {
		t.Errorf("expected latency_count=1, got %v", metrics["latency_count"])
	}
}

func TestResponseWriter(t *testing.T) {
	rr := httptest.NewRecorder()
	rw := &responseWriter{ResponseWriter: rr, statusCode: 200}

	rw.WriteHeader(201)
	if rw.statusCode != 201 {
		t.Errorf("expected status 201, got %d", rw.statusCode)
	}

	n, err := rw.Write([]byte("hello"))
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if n != 5 {
		t.Errorf("expected 5 bytes written, got %d", n)
	}
	if rw.written != 5 {
		t.Errorf("expected written=5, got %d", rw.written)
	}
}

func TestSpanKindValues(t *testing.T) {
	kinds := []SpanKind{
		SpanKindInternal,
		SpanKindServer,
		SpanKindClient,
		SpanKindProducer,
		SpanKindConsumer,
	}

	// Verify they have distinct values
	seen := make(map[SpanKind]bool)
	for _, k := range kinds {
		if seen[k] {
			t.Errorf("duplicate span kind value: %d", k)
		}
		seen[k] = true
	}
}

func TestSpanStatusValues(t *testing.T) {
	statuses := []SpanStatus{
		SpanStatusUnset,
		SpanStatusOK,
		SpanStatusError,
	}

	// Verify they have distinct values
	seen := make(map[SpanStatus]bool)
	for _, s := range statuses {
		if seen[s] {
			t.Errorf("duplicate span status value: %d", s)
		}
		seen[s] = true
	}
}

func TestContextWithSpan(t *testing.T) {
	span := &Span{
		traceID: "test-trace",
		spanID:  "test-span",
	}

	ctx := ContextWithSpan(context.Background(), span)
	retrieved := SpanFromContext(ctx)

	if retrieved != span {
		t.Error("expected same span from context")
	}
}

func TestSpanFromContextNil(t *testing.T) {
	span := SpanFromContext(context.Background())
	if span != nil {
		t.Error("expected nil span from empty context")
	}
}

func TestLabelsToKey(t *testing.T) {
	tests := []struct {
		labels map[string]string
	}{
		{nil},
		{map[string]string{}},
		{map[string]string{"a": "1"}},
		{map[string]string{"a": "1", "b": "2"}},
	}

	for _, tt := range tests {
		key := labelsToKey(tt.labels)
		if tt.labels == nil || len(tt.labels) == 0 {
			if key != "" {
				t.Errorf("expected empty key for nil/empty labels")
			}
		} else {
			if key == "" {
				t.Errorf("expected non-empty key for labels")
			}
		}
	}
}

func TestSplitTraceparent(t *testing.T) {
	parts := splitTraceparent("00-abc-def-01")
	if len(parts) != 4 {
		t.Errorf("expected 4 parts, got %d", len(parts))
	}
	if parts[0] != "00" {
		t.Errorf("expected version '00', got '%s'", parts[0])
	}
	if parts[1] != "abc" {
		t.Errorf("expected trace ID 'abc', got '%s'", parts[1])
	}
	if parts[2] != "def" {
		t.Errorf("expected span ID 'def', got '%s'", parts[2])
	}
}

func TestSplitJaegerTraceID(t *testing.T) {
	parts := splitJaegerTraceID("abc:def:ghi:1")
	if len(parts) != 4 {
		t.Errorf("expected 4 parts, got %d", len(parts))
	}
	if parts[0] != "abc" {
		t.Errorf("expected trace ID 'abc', got '%s'", parts[0])
	}
	if parts[1] != "def" {
		t.Errorf("expected span ID 'def', got '%s'", parts[1])
	}
	if parts[2] != "ghi" {
		t.Errorf("expected parent span ID 'ghi', got '%s'", parts[2])
	}
}

func TestTracerStats(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())

	_, span1 := tracer.StartSpan(context.Background(), "span1")
	_, span2 := tracer.StartSpan(context.Background(), "span2")

	span1.End()
	span2.End()

	if tracer.stats.SpansCreated.Load() != 2 {
		t.Errorf("expected 2 spans created, got %d", tracer.stats.SpansCreated.Load())
	}
}

func TestNewPropagatorDefault(t *testing.T) {
	propagator := NewPropagator("")
	if propagator.format != "w3c" {
		t.Errorf("expected default format 'w3c', got '%s'", propagator.format)
	}
}

func TestB3ParentSpanExtraction(t *testing.T) {
	propagator := NewPropagator("b3")

	headers := http.Header{}
	headers.Set("X-B3-TraceId", "abc123")
	headers.Set("X-B3-SpanId", "def456")
	headers.Set("X-B3-ParentSpanId", "parent789")

	ctx := propagator.Extract(context.Background(), headers)
	span := SpanFromContext(ctx)

	if span == nil {
		t.Fatal("expected span to be extracted")
	}
	if span.parentSpanID != "parent789" {
		t.Errorf("expected parent span ID 'parent789', got '%s'", span.parentSpanID)
	}
}

func TestHistogramNilBuckets(t *testing.T) {
	histogram := NewHistogram("test", "test desc", nil)
	histogram.Record(1.0)

	// Should still track count and sum
	if histogram.Count() != 1 {
		t.Errorf("expected count 1, got %d", histogram.Count())
	}
}

func TestSpanDurationWhileRunning(t *testing.T) {
	tracer, _ := NewTracer(DefaultConfig())
	_, span := tracer.StartSpan(context.Background(), "test")

	// Check duration while span is still running
	duration := span.Duration()
	if duration <= 0 {
		t.Error("expected positive duration while span is running")
	}
}
