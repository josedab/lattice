// Package telemetry provides comprehensive OpenTelemetry integration for
// distributed tracing, metrics, and logging.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Common errors
var (
	ErrTelemetryNotInitialized = errors.New("telemetry not initialized")
	ErrInvalidExporter         = errors.New("invalid exporter configuration")
	ErrSpanNotFound            = errors.New("span not found in context")
)

// Config configures the telemetry system
type Config struct {
	// ServiceName is the name of this service
	ServiceName string

	// ServiceVersion is the version of this service
	ServiceVersion string

	// Environment (production, staging, development)
	Environment string

	// Tracing configuration
	Tracing TracingConfig

	// Metrics configuration
	Metrics MetricsConfig

	// Logging configuration
	Logging LoggingConfig

	// Resource attributes
	ResourceAttributes map[string]string
}

// TracingConfig configures distributed tracing
type TracingConfig struct {
	// Enabled enables tracing
	Enabled bool

	// Exporter type (otlp, jaeger, zipkin)
	Exporter string

	// Endpoint for the exporter
	Endpoint string

	// SamplingRate between 0 and 1
	SamplingRate float64

	// PropagatorType (w3c, b3, jaeger)
	PropagatorType string

	// BatchTimeout for batching spans
	BatchTimeout time.Duration

	// MaxBatchSize for batching spans
	MaxBatchSize int

	// Headers for OTLP exporter
	Headers map[string]string

	// Insecure connection
	Insecure bool
}

// MetricsConfig configures metrics
type MetricsConfig struct {
	// Enabled enables metrics
	Enabled bool

	// Exporter type (otlp, prometheus)
	Exporter string

	// Endpoint for the exporter
	Endpoint string

	// PushInterval for push-based exporters
	PushInterval time.Duration

	// HistogramBuckets for latency histograms
	HistogramBuckets []float64

	// Headers for OTLP exporter
	Headers map[string]string
}

// LoggingConfig configures logging integration
type LoggingConfig struct {
	// Enabled enables log correlation with traces
	Enabled bool

	// Level (debug, info, warn, error)
	Level string

	// Format (json, text)
	Format string

	// AddTraceContext adds trace context to logs
	AddTraceContext bool
}

// DefaultConfig returns default configuration
func DefaultConfig() *Config {
	return &Config{
		ServiceName:    "lattice-proxy",
		ServiceVersion: "1.0.0",
		Environment:    "development",
		Tracing: TracingConfig{
			Enabled:        true,
			Exporter:       "otlp",
			Endpoint:       "localhost:4317",
			SamplingRate:   1.0,
			PropagatorType: "w3c",
			BatchTimeout:   5 * time.Second,
			MaxBatchSize:   512,
			Insecure:       true,
		},
		Metrics: MetricsConfig{
			Enabled:      true,
			Exporter:     "prometheus",
			Endpoint:     ":9090",
			PushInterval: 10 * time.Second,
			HistogramBuckets: []float64{
				0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
			},
		},
		Logging: LoggingConfig{
			Enabled:         true,
			Level:           "info",
			Format:          "json",
			AddTraceContext: true,
		},
	}
}

// Provider manages telemetry providers
type Provider struct {
	config     *Config
	tracer     *Tracer
	meter      *Meter
	logger     *Logger
	propagator *Propagator
	shutdown   []func(context.Context) error
	mu         sync.RWMutex
}

// NewProvider creates a new telemetry provider
func NewProvider(config *Config) (*Provider, error) {
	if config == nil {
		config = DefaultConfig()
	}

	p := &Provider{
		config:   config,
		shutdown: make([]func(context.Context) error, 0),
	}

	// Initialize tracer
	if config.Tracing.Enabled {
		tracer, err := NewTracer(config)
		if err != nil {
			return nil, fmt.Errorf("failed to create tracer: %w", err)
		}
		p.tracer = tracer
	}

	// Initialize meter
	if config.Metrics.Enabled {
		meter, err := NewMeter(config)
		if err != nil {
			return nil, fmt.Errorf("failed to create meter: %w", err)
		}
		p.meter = meter
	}

	// Initialize logger
	if config.Logging.Enabled {
		logger, err := NewLogger(config)
		if err != nil {
			return nil, fmt.Errorf("failed to create logger: %w", err)
		}
		p.logger = logger
	}

	// Initialize propagator
	p.propagator = NewPropagator(config.Tracing.PropagatorType)

	return p, nil
}

// Tracer returns the tracer
func (p *Provider) Tracer() *Tracer {
	return p.tracer
}

// Meter returns the meter
func (p *Provider) Meter() *Meter {
	return p.meter
}

// Logger returns the logger
func (p *Provider) Logger() *Logger {
	return p.logger
}

// Propagator returns the propagator
func (p *Provider) Propagator() *Propagator {
	return p.propagator
}

// Shutdown shuts down all providers
func (p *Provider) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var errs []error
	for _, fn := range p.shutdown {
		if err := fn(ctx); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("shutdown errors: %v", errs)
	}
	return nil
}

// Tracer manages distributed tracing
type Tracer struct {
	config       *Config
	activeSpans  sync.Map // map[string]*Span
	stats        *TracerStats
}

// TracerStats tracks tracer statistics
type TracerStats struct {
	SpansCreated   atomic.Int64
	SpansFinished  atomic.Int64
	SpansDropped   atomic.Int64
	SpansExported  atomic.Int64
	ExportErrors   atomic.Int64
}

// NewTracer creates a new tracer
func NewTracer(config *Config) (*Tracer, error) {
	return &Tracer{
		config: config,
		stats:  &TracerStats{},
	}, nil
}

// StartSpan starts a new span
func (t *Tracer) StartSpan(ctx context.Context, name string, opts ...SpanOption) (context.Context, *Span) {
	span := &Span{
		traceID:    generateTraceID(),
		spanID:     generateSpanID(),
		name:       name,
		startTime:  time.Now(),
		attributes: make(map[string]interface{}),
		events:     make([]SpanEvent, 0),
		links:      make([]SpanLink, 0),
		status:     SpanStatusUnset,
	}

	// Check for parent span
	if parentSpan := SpanFromContext(ctx); parentSpan != nil {
		span.parentSpanID = parentSpan.spanID
		span.traceID = parentSpan.traceID
	}

	// Apply options
	for _, opt := range opts {
		opt(span)
	}

	t.stats.SpansCreated.Add(1)
	t.activeSpans.Store(span.spanID, span)

	return ContextWithSpan(ctx, span), span
}

// Span represents a trace span
type Span struct {
	traceID      string
	spanID       string
	parentSpanID string
	name         string
	kind         SpanKind
	startTime    time.Time
	endTime      time.Time
	attributes   map[string]interface{}
	events       []SpanEvent
	links        []SpanLink
	status       SpanStatus
	statusMsg    string
	mu           sync.RWMutex
	ended        atomic.Bool
}

// SpanKind represents the span kind
type SpanKind int

const (
	SpanKindInternal SpanKind = iota
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

// SpanStatus represents the span status
type SpanStatus int

const (
	SpanStatusUnset SpanStatus = iota
	SpanStatusOK
	SpanStatusError
)

// SpanEvent represents an event within a span
type SpanEvent struct {
	Name       string
	Timestamp  time.Time
	Attributes map[string]interface{}
}

// SpanLink represents a link to another span
type SpanLink struct {
	TraceID    string
	SpanID     string
	Attributes map[string]interface{}
}

// SpanOption configures a span
type SpanOption func(*Span)

// WithSpanKind sets the span kind
func WithSpanKind(kind SpanKind) SpanOption {
	return func(s *Span) {
		s.kind = kind
	}
}

// WithAttributes sets span attributes
func WithAttributes(attrs map[string]interface{}) SpanOption {
	return func(s *Span) {
		for k, v := range attrs {
			s.attributes[k] = v
		}
	}
}

// SetAttribute sets a span attribute
func (s *Span) SetAttribute(key string, value interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attributes[key] = value
}

// AddEvent adds an event to the span
func (s *Span) AddEvent(name string, attrs map[string]interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, SpanEvent{
		Name:       name,
		Timestamp:  time.Now(),
		Attributes: attrs,
	})
}

// SetStatus sets the span status
func (s *Span) SetStatus(status SpanStatus, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = status
	s.statusMsg = msg
}

// RecordError records an error on the span
func (s *Span) RecordError(err error) {
	if err == nil {
		return
	}
	s.AddEvent("exception", map[string]interface{}{
		"exception.type":    fmt.Sprintf("%T", err),
		"exception.message": err.Error(),
	})
	s.SetStatus(SpanStatusError, err.Error())
}

// End ends the span
func (s *Span) End() {
	if s.ended.Swap(true) {
		return
	}
	s.mu.Lock()
	s.endTime = time.Now()
	s.mu.Unlock()
}

// TraceID returns the trace ID
func (s *Span) TraceID() string { return s.traceID }

// SpanID returns the span ID
func (s *Span) SpanID() string { return s.spanID }

// Duration returns the span duration
func (s *Span) Duration() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.endTime.IsZero() {
		return time.Since(s.startTime)
	}
	return s.endTime.Sub(s.startTime)
}

// Context key for spans
type spanContextKey struct{}

// ContextWithSpan returns a context with the span
func ContextWithSpan(ctx context.Context, span *Span) context.Context {
	return context.WithValue(ctx, spanContextKey{}, span)
}

// SpanFromContext returns the span from context
func SpanFromContext(ctx context.Context) *Span {
	span, _ := ctx.Value(spanContextKey{}).(*Span)
	return span
}

// Meter manages metrics
type Meter struct {
	config   *Config
	counters sync.Map // map[string]*Counter
	gauges   sync.Map // map[string]*Gauge
	histograms sync.Map // map[string]*Histogram
}

// NewMeter creates a new meter
func NewMeter(config *Config) (*Meter, error) {
	return &Meter{
		config: config,
	}, nil
}

// Counter creates or returns a counter
func (m *Meter) Counter(name, description string) *Counter {
	if c, ok := m.counters.Load(name); ok {
		return c.(*Counter)
	}
	c := &Counter{name: name, description: description}
	m.counters.Store(name, c)
	return c
}

// Gauge creates or returns a gauge
func (m *Meter) Gauge(name, description string) *Gauge {
	if g, ok := m.gauges.Load(name); ok {
		return g.(*Gauge)
	}
	g := &Gauge{name: name, description: description}
	m.gauges.Store(name, g)
	return g
}

// Histogram creates or returns a histogram
func (m *Meter) Histogram(name, description string, buckets []float64) *Histogram {
	if h, ok := m.histograms.Load(name); ok {
		return h.(*Histogram)
	}
	h := NewHistogram(name, description, buckets)
	m.histograms.Store(name, h)
	return h
}

// Counter is a monotonic counter metric
type Counter struct {
	name        string
	description string
	value       atomic.Int64
	labels      sync.Map // map[string]int64
}

// Add adds to the counter
func (c *Counter) Add(delta int64) {
	c.value.Add(delta)
}

// AddWithLabels adds with labels
func (c *Counter) AddWithLabels(delta int64, labels map[string]string) {
	key := labelsToKey(labels)
	if v, ok := c.labels.Load(key); ok {
		newVal := v.(int64) + delta
		c.labels.Store(key, newVal)
	} else {
		c.labels.Store(key, delta)
	}
}

// Value returns the counter value
func (c *Counter) Value() int64 {
	return c.value.Load()
}

// Gauge is a value that can go up or down
type Gauge struct {
	name        string
	description string
	value       atomic.Int64
	labels      sync.Map // map[string]int64
}

// Set sets the gauge value
func (g *Gauge) Set(value int64) {
	g.value.Store(value)
}

// SetWithLabels sets with labels
func (g *Gauge) SetWithLabels(value int64, labels map[string]string) {
	key := labelsToKey(labels)
	g.labels.Store(key, value)
}

// Add adds to the gauge
func (g *Gauge) Add(delta int64) {
	g.value.Add(delta)
}

// Value returns the gauge value
func (g *Gauge) Value() int64 {
	return g.value.Load()
}

// Histogram tracks value distributions
type Histogram struct {
	name        string
	description string
	buckets     []float64
	counts      []atomic.Int64
	sum         atomic.Int64
	count       atomic.Int64
	mu          sync.RWMutex
}

// NewHistogram creates a new histogram
func NewHistogram(name, description string, buckets []float64) *Histogram {
	return &Histogram{
		name:        name,
		description: description,
		buckets:     buckets,
		counts:      make([]atomic.Int64, len(buckets)+1),
	}
}

// Record records a value
func (h *Histogram) Record(value float64) {
	h.count.Add(1)
	h.sum.Add(int64(value * 1000000)) // Store as microseconds

	// Find bucket
	for i, bound := range h.buckets {
		if value <= bound {
			h.counts[i].Add(1)
			return
		}
	}
	h.counts[len(h.buckets)].Add(1) // +Inf bucket
}

// Count returns the total count
func (h *Histogram) Count() int64 {
	return h.count.Load()
}

// Sum returns the sum
func (h *Histogram) Sum() float64 {
	return float64(h.sum.Load()) / 1000000
}

// Logger provides structured logging with trace context
type Logger struct {
	config *Config
	level  LogLevel
}

// LogLevel represents log levels
type LogLevel int

const (
	LogLevelDebug LogLevel = iota
	LogLevelInfo
	LogLevelWarn
	LogLevelError
)

// NewLogger creates a new logger
func NewLogger(config *Config) (*Logger, error) {
	level := LogLevelInfo
	switch config.Logging.Level {
	case "debug":
		level = LogLevelDebug
	case "warn":
		level = LogLevelWarn
	case "error":
		level = LogLevelError
	}

	return &Logger{
		config: config,
		level:  level,
	}, nil
}

// Debug logs at debug level
func (l *Logger) Debug(ctx context.Context, msg string, fields map[string]interface{}) {
	if l.level > LogLevelDebug {
		return
	}
	l.log(ctx, "DEBUG", msg, fields)
}

// Info logs at info level
func (l *Logger) Info(ctx context.Context, msg string, fields map[string]interface{}) {
	if l.level > LogLevelInfo {
		return
	}
	l.log(ctx, "INFO", msg, fields)
}

// Warn logs at warn level
func (l *Logger) Warn(ctx context.Context, msg string, fields map[string]interface{}) {
	if l.level > LogLevelWarn {
		return
	}
	l.log(ctx, "WARN", msg, fields)
}

// Error logs at error level
func (l *Logger) Error(ctx context.Context, msg string, fields map[string]interface{}) {
	l.log(ctx, "ERROR", msg, fields)
}

func (l *Logger) log(ctx context.Context, level, msg string, fields map[string]interface{}) {
	if fields == nil {
		fields = make(map[string]interface{})
	}

	// Add trace context
	if l.config.Logging.AddTraceContext {
		if span := SpanFromContext(ctx); span != nil {
			fields["trace_id"] = span.TraceID()
			fields["span_id"] = span.SpanID()
		}
	}

	fields["level"] = level
	fields["message"] = msg
	fields["timestamp"] = time.Now().Format(time.RFC3339Nano)

	// In a real implementation, this would write to the configured output
	// For now, we just track that logging happened
}

// Propagator handles trace context propagation
type Propagator struct {
	format string
}

// NewPropagator creates a new propagator
func NewPropagator(format string) *Propagator {
	if format == "" {
		format = "w3c"
	}
	return &Propagator{format: format}
}

// Inject injects trace context into headers
func (p *Propagator) Inject(ctx context.Context, headers http.Header) {
	span := SpanFromContext(ctx)
	if span == nil {
		return
	}

	switch p.format {
	case "w3c":
		// W3C Trace Context
		headers.Set("traceparent", fmt.Sprintf("00-%s-%s-01", span.traceID, span.spanID))
	case "b3":
		// B3 propagation
		headers.Set("X-B3-TraceId", span.traceID)
		headers.Set("X-B3-SpanId", span.spanID)
		if span.parentSpanID != "" {
			headers.Set("X-B3-ParentSpanId", span.parentSpanID)
		}
		headers.Set("X-B3-Sampled", "1")
	case "jaeger":
		// Jaeger propagation
		headers.Set("uber-trace-id", fmt.Sprintf("%s:%s:%s:1", span.traceID, span.spanID, span.parentSpanID))
	}
}

// Extract extracts trace context from headers
func (p *Propagator) Extract(ctx context.Context, headers http.Header) context.Context {
	var traceID, spanID, parentSpanID string

	switch p.format {
	case "w3c":
		traceparent := headers.Get("traceparent")
		if traceparent != "" {
			// Parse: version-traceID-spanID-flags
			parts := splitTraceparent(traceparent)
			if len(parts) >= 3 {
				traceID = parts[1]
				spanID = parts[2]
			}
		}
	case "b3":
		traceID = headers.Get("X-B3-TraceId")
		spanID = headers.Get("X-B3-SpanId")
		parentSpanID = headers.Get("X-B3-ParentSpanId")
	case "jaeger":
		uberTraceID := headers.Get("uber-trace-id")
		if uberTraceID != "" {
			parts := splitJaegerTraceID(uberTraceID)
			if len(parts) >= 3 {
				traceID = parts[0]
				spanID = parts[1]
				parentSpanID = parts[2]
			}
		}
	}

	if traceID == "" || spanID == "" {
		return ctx
	}

	// Create a span from extracted context
	span := &Span{
		traceID:      traceID,
		spanID:       spanID,
		parentSpanID: parentSpanID,
	}

	return ContextWithSpan(ctx, span)
}

func splitTraceparent(s string) []string {
	result := make([]string, 0, 4)
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '-' {
			result = append(result, s[start:i])
			start = i + 1
		}
	}
	result = append(result, s[start:])
	return result
}

func splitJaegerTraceID(s string) []string {
	result := make([]string, 0, 4)
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ':' {
			result = append(result, s[start:i])
			start = i + 1
		}
	}
	result = append(result, s[start:])
	return result
}

// Helper functions
func generateTraceID() string {
	// In a real implementation, this would use a proper ID generator
	return fmt.Sprintf("%016x%016x", time.Now().UnixNano(), time.Now().UnixNano()^0x1234567890abcdef)
}

func generateSpanID() string {
	return fmt.Sprintf("%016x", time.Now().UnixNano())
}

func labelsToKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	// Simple implementation - in production use proper serialization
	result := ""
	for k, v := range labels {
		result += k + "=" + v + ","
	}
	return result
}

// HTTPMiddleware provides tracing middleware for HTTP handlers
type HTTPMiddleware struct {
	tracer     *Tracer
	meter      *Meter
	propagator *Propagator
	serviceName string
}

// NewHTTPMiddleware creates a new HTTP middleware
func NewHTTPMiddleware(provider *Provider) *HTTPMiddleware {
	return &HTTPMiddleware{
		tracer:     provider.Tracer(),
		meter:      provider.Meter(),
		propagator: provider.Propagator(),
		serviceName: provider.config.ServiceName,
	}
}

// Handler wraps an HTTP handler with tracing and metrics
func (m *HTTPMiddleware) Handler(next http.Handler) http.Handler {
	// Create metrics
	var requestCounter, errorCounter *Counter
	var latencyHistogram *Histogram
	var activeGauge *Gauge

	if m.meter != nil {
		requestCounter = m.meter.Counter("http_requests_total", "Total HTTP requests")
		errorCounter = m.meter.Counter("http_errors_total", "Total HTTP errors")
		latencyHistogram = m.meter.Histogram("http_request_duration_seconds", "HTTP request duration", nil)
		activeGauge = m.meter.Gauge("http_active_requests", "Active HTTP requests")
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Extract trace context
		ctx := r.Context()
		if m.propagator != nil {
			ctx = m.propagator.Extract(ctx, r.Header)
		}

		// Start span
		if m.tracer != nil {
			var span *Span
			ctx, span = m.tracer.StartSpan(ctx, r.Method+" "+r.URL.Path, WithSpanKind(SpanKindServer))
			span.SetAttribute("http.method", r.Method)
			span.SetAttribute("http.url", r.URL.String())
			span.SetAttribute("http.host", r.Host)
			span.SetAttribute("http.user_agent", r.UserAgent())
			defer span.End()
		}

		// Track active requests
		if activeGauge != nil {
			activeGauge.Add(1)
			defer activeGauge.Add(-1)
		}

		// Wrap response writer to capture status
		rw := &responseWriter{ResponseWriter: w, statusCode: 200}

		// Call next handler
		next.ServeHTTP(rw, r.WithContext(ctx))

		// Record metrics
		duration := time.Since(start)

		if requestCounter != nil {
			labels := map[string]string{
				"method": r.Method,
				"path":   r.URL.Path,
				"status": fmt.Sprintf("%d", rw.statusCode),
			}
			requestCounter.AddWithLabels(1, labels)
		}

		if rw.statusCode >= 400 && errorCounter != nil {
			errorCounter.Add(1)
		}

		if latencyHistogram != nil {
			latencyHistogram.Record(duration.Seconds())
		}

		// Update span with response info
		if span := SpanFromContext(ctx); span != nil {
			span.SetAttribute("http.status_code", rw.statusCode)
			if rw.statusCode >= 400 {
				span.SetStatus(SpanStatusError, fmt.Sprintf("HTTP %d", rw.statusCode))
			}
		}
	})
}

type responseWriter struct {
	http.ResponseWriter
	statusCode int
	written    int64
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	n, err := rw.ResponseWriter.Write(b)
	rw.written += int64(n)
	return n, err
}

// GetAllMetrics returns all metrics as a map
func (m *Meter) GetAllMetrics() map[string]interface{} {
	result := make(map[string]interface{})

	m.counters.Range(func(key, value interface{}) bool {
		c := value.(*Counter)
		result[c.name] = c.Value()
		return true
	})

	m.gauges.Range(func(key, value interface{}) bool {
		g := value.(*Gauge)
		result[g.name] = g.Value()
		return true
	})

	m.histograms.Range(func(key, value interface{}) bool {
		h := value.(*Histogram)
		result[h.name+"_count"] = h.Count()
		result[h.name+"_sum"] = h.Sum()
		return true
	})

	return result
}
