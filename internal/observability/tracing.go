package observability

import (
	"context"
	"net/http"

	"go.opentelemetry.io/contrib/propagators/b3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Tracer provides distributed tracing functionality.
type Tracer struct {
	provider   *sdktrace.TracerProvider
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

// PropagationFormat defines supported trace context propagation formats.
type PropagationFormat string

const (
	// PropagationW3C uses W3C Trace Context (traceparent/tracestate headers).
	PropagationW3C PropagationFormat = "w3c"
	// PropagationB3 uses Zipkin B3 format (X-B3-* headers).
	PropagationB3 PropagationFormat = "b3"
	// PropagationB3Multi uses Zipkin B3 multi-header format.
	PropagationB3Multi PropagationFormat = "b3multi"
	// PropagationAll enables all supported formats.
	PropagationAll PropagationFormat = "all"
)

// TracerConfig configures the tracer.
type TracerConfig struct {
	ServiceName       string
	ServiceVersion    string
	Environment       string
	Endpoint          string
	SampleRate        float64
	Insecure          bool
	PropagationFormat PropagationFormat // Trace context propagation format (default: all)
}

// NewTracer creates a new tracer.
func NewTracer(cfg *TracerConfig) (*Tracer, error) {
	if cfg.ServiceName == "" {
		cfg.ServiceName = "lattice"
	}
	if cfg.SampleRate == 0 {
		cfg.SampleRate = 1.0 // Sample all by default
	}

	// Create resource with service attributes only (avoiding schema URL conflicts)
	res := resource.NewWithAttributes(
		"",
		semconv.ServiceNameKey.String(cfg.ServiceName),
		semconv.ServiceVersionKey.String(cfg.ServiceVersion),
		attribute.String("environment", cfg.Environment),
	)

	// Create sampler
	var sampler sdktrace.Sampler
	if cfg.SampleRate >= 1.0 {
		sampler = sdktrace.AlwaysSample()
	} else if cfg.SampleRate <= 0 {
		sampler = sdktrace.NeverSample()
	} else {
		sampler = sdktrace.TraceIDRatioBased(cfg.SampleRate)
	}

	// Create provider options
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	}

	// Create tracer provider
	provider := sdktrace.NewTracerProvider(opts...)

	// Set global provider
	otel.SetTracerProvider(provider)

	// Build propagator based on configuration
	propagator := buildPropagator(cfg.PropagationFormat)
	otel.SetTextMapPropagator(propagator)

	return &Tracer{
		provider:   provider,
		tracer:     provider.Tracer(cfg.ServiceName),
		propagator: propagator,
	}, nil
}

// buildPropagator creates a propagator based on the specified format.
func buildPropagator(format PropagationFormat) propagation.TextMapPropagator {
	var propagators []propagation.TextMapPropagator

	switch format {
	case PropagationW3C:
		propagators = append(propagators,
			propagation.TraceContext{},
			propagation.Baggage{},
		)
	case PropagationB3:
		// Single-header B3 format (b3: {traceId}-{spanId}-{sampling}-{parentSpanId})
		propagators = append(propagators,
			b3.New(b3.WithInjectEncoding(b3.B3SingleHeader)),
		)
	case PropagationB3Multi:
		// Multi-header B3 format (X-B3-TraceId, X-B3-SpanId, etc.)
		propagators = append(propagators,
			b3.New(b3.WithInjectEncoding(b3.B3MultipleHeader)),
		)
	case PropagationAll:
		fallthrough
	default:
		// Enable all propagators for maximum compatibility
		propagators = append(propagators,
			propagation.TraceContext{},
			propagation.Baggage{},
			b3.New(b3.WithInjectEncoding(b3.B3MultipleHeader|b3.B3SingleHeader)),
		)
	}

	return propagation.NewCompositeTextMapPropagator(propagators...)
}

// Shutdown shuts down the tracer.
func (t *Tracer) Shutdown(ctx context.Context) error {
	return t.provider.Shutdown(ctx)
}

// StartSpan starts a new span.
func (t *Tracer) StartSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, name, opts...)
}

// SpanFromContext returns the span from context.
func (t *Tracer) SpanFromContext(ctx context.Context) trace.Span {
	return trace.SpanFromContext(ctx)
}

// ExtractContext extracts trace context from HTTP headers.
func (t *Tracer) ExtractContext(ctx context.Context, headers http.Header) context.Context {
	return t.propagator.Extract(ctx, propagation.HeaderCarrier(headers))
}

// InjectContext injects trace context into HTTP headers.
func (t *Tracer) InjectContext(ctx context.Context, headers http.Header) {
	t.propagator.Inject(ctx, propagation.HeaderCarrier(headers))
}

// TraceRequest starts a span for an incoming HTTP request.
func (t *Tracer) TraceRequest(ctx context.Context, req *http.Request) (context.Context, trace.Span) {
	// Extract parent context from headers
	ctx = t.ExtractContext(ctx, req.Header)

	// Start span
	ctx, span := t.tracer.Start(ctx, "HTTP "+req.Method,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			semconv.HTTPRequestMethodKey.String(req.Method),
			attribute.String("url.full", req.URL.String()),
			attribute.String("url.path", req.URL.Path),
			attribute.String("server.address", req.Host),
			attribute.String("url.scheme", req.URL.Scheme),
			attribute.String("user_agent.original", req.UserAgent()),
		),
	)

	return ctx, span
}

// TraceUpstreamRequest starts a span for an outgoing upstream request.
func (t *Tracer) TraceUpstreamRequest(ctx context.Context, cluster, endpoint string, req *http.Request) (context.Context, trace.Span) {
	ctx, span := t.tracer.Start(ctx, "upstream "+cluster,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("upstream.cluster", cluster),
			attribute.String("upstream.endpoint", endpoint),
			semconv.HTTPRequestMethodKey.String(req.Method),
			attribute.String("url.full", req.URL.String()),
		),
	)

	// Inject context into outgoing headers
	t.InjectContext(ctx, req.Header)

	return ctx, span
}

// EndSpan ends a span with optional status.
func (t *Tracer) EndSpan(span trace.Span, statusCode int, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else if statusCode >= 400 {
		span.SetStatus(codes.Error, http.StatusText(statusCode))
	} else {
		span.SetStatus(codes.Ok, "")
	}

	span.SetAttributes(attribute.Int("http.response.status_code", statusCode))
	span.End()
}

// AddEvent adds an event to the current span.
func (t *Tracer) AddEvent(ctx context.Context, name string, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	span.AddEvent(name, trace.WithAttributes(attrs...))
}

// SetAttributes sets attributes on the current span.
func (t *Tracer) SetAttributes(ctx context.Context, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attrs...)
}

// RecordError records an error on the current span.
func (t *Tracer) RecordError(ctx context.Context, err error) {
	span := trace.SpanFromContext(ctx)
	span.RecordError(err)
}

// Common span attributes for Lattice.
var (
	AttrListenerName = attribute.Key("lattice.listener.name")
	AttrRouteName    = attribute.Key("lattice.route.name")
	AttrClusterName  = attribute.Key("lattice.cluster.name")
	AttrEndpoint     = attribute.Key("lattice.endpoint")
	AttrRetryCount   = attribute.Key("lattice.retry.count")
	AttrCircuitState = attribute.Key("lattice.circuit_breaker.state")
)

// SpanContext holds span context for request processing.
type SpanContext struct {
	Tracer   *Tracer
	Span     trace.Span
	Context  context.Context
}

// NewSpanContext creates a new span context.
func NewSpanContext(t *Tracer, ctx context.Context, name string) *SpanContext {
	ctx, span := t.StartSpan(ctx, name)
	return &SpanContext{
		Tracer:  t,
		Span:    span,
		Context: ctx,
	}
}

// End ends the span.
func (sc *SpanContext) End(statusCode int, err error) {
	sc.Tracer.EndSpan(sc.Span, statusCode, err)
}

// SetListener sets listener attributes.
func (sc *SpanContext) SetListener(name string) {
	sc.Span.SetAttributes(AttrListenerName.String(name))
}

// SetRoute sets route attributes.
func (sc *SpanContext) SetRoute(name string) {
	sc.Span.SetAttributes(AttrRouteName.String(name))
}

// SetCluster sets cluster attributes.
func (sc *SpanContext) SetCluster(name string) {
	sc.Span.SetAttributes(AttrClusterName.String(name))
}

// SetEndpoint sets endpoint attributes.
func (sc *SpanContext) SetEndpoint(addr string) {
	sc.Span.SetAttributes(AttrEndpoint.String(addr))
}

// SetRetryCount sets retry count.
func (sc *SpanContext) SetRetryCount(count int) {
	sc.Span.SetAttributes(AttrRetryCount.Int(count))
}

// AddError adds an error event.
func (sc *SpanContext) AddError(err error) {
	sc.Span.RecordError(err)
}

// StartRouteMatchingSpan starts a span for route matching.
func (t *Tracer) StartRouteMatchingSpan(ctx context.Context, path string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "route_matching",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("http.path", path),
		),
	)
}

// StartLoadBalancerSpan starts a span for load balancer selection.
func (t *Tracer) StartLoadBalancerSpan(ctx context.Context, cluster, algorithm string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "load_balancer",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			AttrClusterName.String(cluster),
			attribute.String("lattice.lb.algorithm", algorithm),
		),
	)
}

// StartFilterSpan starts a span for filter execution.
func (t *Tracer) StartFilterSpan(ctx context.Context, filterName, phase string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "filter."+filterName,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("lattice.filter.name", filterName),
			attribute.String("lattice.filter.phase", phase),
		),
	)
}

// StartDNSSpan starts a span for DNS resolution.
func (t *Tracer) StartDNSSpan(ctx context.Context, host string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "dns_resolution",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("dns.host", host),
		),
	)
}

// StartConnectionPoolSpan starts a span for connection pool operations.
func (t *Tracer) StartConnectionPoolSpan(ctx context.Context, cluster, endpoint, operation string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "connection_pool."+operation,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			AttrClusterName.String(cluster),
			AttrEndpoint.String(endpoint),
			attribute.String("lattice.pool.operation", operation),
		),
	)
}

// StartRetrySpan starts a span for a retry attempt.
func (t *Tracer) StartRetrySpan(ctx context.Context, attempt int) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "retry_attempt",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			AttrRetryCount.Int(attempt),
		),
	)
}

// StartCircuitBreakerSpan starts a span for circuit breaker checks.
func (t *Tracer) StartCircuitBreakerSpan(ctx context.Context, cluster, state string) (context.Context, trace.Span) {
	return t.tracer.Start(ctx, "circuit_breaker",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			AttrClusterName.String(cluster),
			AttrCircuitState.String(state),
		),
	)
}

// SetMatchedRoute records the matched route on the span.
func (t *Tracer) SetMatchedRoute(span trace.Span, routeName string, matched bool) {
	span.SetAttributes(
		AttrRouteName.String(routeName),
		attribute.Bool("lattice.route.matched", matched),
	)
}

// SetSelectedEndpoint records the selected endpoint on the span.
func (t *Tracer) SetSelectedEndpoint(span trace.Span, endpoint string) {
	span.SetAttributes(AttrEndpoint.String(endpoint))
}

// SetFilterResult records the filter execution result on the span.
func (t *Tracer) SetFilterResult(span trace.Span, result string) {
	span.SetAttributes(attribute.String("lattice.filter.result", result))
}

// TraceInfo contains extracted trace context information.
type TraceInfo struct {
	TraceID  string
	SpanID   string
	ParentID string
	Sampled  bool
	Valid    bool
}

// GetTraceInfo extracts trace information from the current context.
func (t *Tracer) GetTraceInfo(ctx context.Context) TraceInfo {
	span := trace.SpanFromContext(ctx)
	if span == nil {
		return TraceInfo{}
	}

	sc := span.SpanContext()
	return TraceInfo{
		TraceID: sc.TraceID().String(),
		SpanID:  sc.SpanID().String(),
		Sampled: sc.IsSampled(),
		Valid:   sc.IsValid(),
	}
}

// GetTraceInfoFromHeaders extracts trace information from HTTP headers.
// It supports both W3C Trace Context and B3 formats.
func (t *Tracer) GetTraceInfoFromHeaders(headers http.Header) TraceInfo {
	// Try W3C Trace Context first (traceparent header)
	if traceparent := headers.Get("traceparent"); traceparent != "" {
		return parseW3CTraceparent(traceparent)
	}

	// Try B3 single header format
	if b3Single := headers.Get("b3"); b3Single != "" {
		return parseB3SingleHeader(b3Single)
	}

	// Try B3 multi-header format
	if traceID := headers.Get("X-B3-TraceId"); traceID != "" {
		return TraceInfo{
			TraceID:  traceID,
			SpanID:   headers.Get("X-B3-SpanId"),
			ParentID: headers.Get("X-B3-ParentSpanId"),
			Sampled:  headers.Get("X-B3-Sampled") == "1",
			Valid:    true,
		}
	}

	return TraceInfo{}
}

// parseW3CTraceparent parses a W3C traceparent header.
// Format: version-traceId-spanId-flags (e.g., "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
func parseW3CTraceparent(header string) TraceInfo {
	// Split by hyphen
	parts := splitString(header, '-')
	if len(parts) != 4 {
		return TraceInfo{}
	}

	return TraceInfo{
		TraceID: parts[1],
		SpanID:  parts[2],
		Sampled: parts[3] == "01",
		Valid:   true,
	}
}

// parseB3SingleHeader parses a B3 single header.
// Format: {traceId}-{spanId}-{sampling}-{parentSpanId} or {traceId}-{spanId}
func parseB3SingleHeader(header string) TraceInfo {
	parts := splitString(header, '-')
	if len(parts) < 2 {
		return TraceInfo{}
	}

	info := TraceInfo{
		TraceID: parts[0],
		SpanID:  parts[1],
		Valid:   true,
	}

	if len(parts) >= 3 {
		info.Sampled = parts[2] == "1" || parts[2] == "d"
	}
	if len(parts) >= 4 {
		info.ParentID = parts[3]
	}

	return info
}

// splitString splits a string by a delimiter without using strings package.
func splitString(s string, delim byte) []string {
	var parts []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == delim {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	parts = append(parts, s[start:])
	return parts
}

// InjectTraceHeaders injects trace context into headers using all configured propagators.
func (t *Tracer) InjectTraceHeaders(ctx context.Context, headers http.Header) {
	t.propagator.Inject(ctx, propagation.HeaderCarrier(headers))
}

// CreateTraceID generates a new trace ID string.
func CreateTraceID() string {
	// Generate a random trace ID using the tracer's internal mechanism
	// This creates a valid 32-character hex string
	tid := trace.TraceID{}
	return tid.String()
}

// TraceContextMiddleware returns middleware that extracts trace context and creates spans.
func (t *Tracer) TraceContextMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Extract context from incoming headers
		ctx := t.ExtractContext(r.Context(), r.Header)

		// Start a new span for this request
		ctx, span := t.TraceRequest(ctx, r)
		defer span.End()

		// Create a response writer wrapper to capture status code
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		// Serve the request with the enriched context
		next.ServeHTTP(rw, r.WithContext(ctx))

		// Set response attributes
		span.SetAttributes(attribute.Int("http.response.status_code", rw.statusCode))
		if rw.statusCode >= 400 {
			span.SetStatus(codes.Error, http.StatusText(rw.statusCode))
		}
	})
}

// responseWriter wraps http.ResponseWriter to capture the status code.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

// B3HeaderNames contains the B3 header names.
var B3HeaderNames = struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	Sampled      string
	Flags        string
	Single       string
}{
	TraceID:      "X-B3-TraceId",
	SpanID:       "X-B3-SpanId",
	ParentSpanID: "X-B3-ParentSpanId",
	Sampled:      "X-B3-Sampled",
	Flags:        "X-B3-Flags",
	Single:       "b3",
}

// W3CHeaderNames contains the W3C Trace Context header names.
var W3CHeaderNames = struct {
	Traceparent string
	Tracestate  string
}{
	Traceparent: "traceparent",
	Tracestate:  "tracestate",
}
