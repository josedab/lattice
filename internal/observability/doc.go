// Package observability provides metrics, distributed tracing, and
// structured logging for Lattice.
//
// # Metrics
//
// The Metrics type collects Prometheus metrics for monitoring:
//
//	metrics := observability.NewMetrics("lattice")
//
//	// Record request
//	metrics.RecordRequest("GET", "/api", "backend", 200, 50*time.Millisecond)
//
//	// Record connection pool stats
//	metrics.RecordConnectionPool("backend", "10.0.0.1:8080", 10, 5, 5)
//
//	// Record load balancer selection
//	metrics.RecordLoadBalancer("backend", "round_robin", "10.0.0.1:8080", time.Microsecond)
//
// Available metrics include:
//   - Request counters and latency histograms
//   - Connection pool sizes (active, idle, total)
//   - Health check results
//   - Circuit breaker state changes
//   - Filter execution times
//   - DNS resolution times
//   - TLS session reuse rates
//
// # Tracing
//
// The Tracer type provides OpenTelemetry distributed tracing:
//
//	tracer, err := observability.NewTracer(&TracerConfig{
//	    ServiceName: "lattice",
//	    Endpoint:    "http://jaeger:14268/api/traces",
//	    SampleRate:  0.1,
//	})
//
//	// Trace incoming request
//	ctx, span := tracer.TraceRequest(ctx, req)
//	defer tracer.EndSpan(span, statusCode, err)
//
//	// Trace upstream request
//	ctx, span := tracer.TraceUpstreamRequest(ctx, "backend", "10.0.0.1:8080", req)
//
// Specialized span creators are provided for common operations:
//   - StartRouteMatchingSpan: Route matching phase
//   - StartLoadBalancerSpan: Load balancer selection
//   - StartFilterSpan: Filter execution
//   - StartDNSSpan: DNS resolution
//   - StartConnectionPoolSpan: Connection pool operations
//   - StartRetrySpan: Retry attempts
//   - StartCircuitBreakerSpan: Circuit breaker checks
//
// # Context Propagation
//
// Trace context is automatically propagated via HTTP headers:
//
//	// Extract from incoming request
//	ctx = tracer.ExtractContext(ctx, req.Header)
//
//	// Inject into outgoing request
//	tracer.InjectContext(ctx, outReq.Header)
//
// # SpanContext Helper
//
// The SpanContext type provides convenient span management:
//
//	sc := observability.NewSpanContext(tracer, ctx, "operation")
//	defer sc.End(statusCode, err)
//
//	sc.SetCluster("backend")
//	sc.SetEndpoint("10.0.0.1:8080")
//	sc.SetRetryCount(2)
//
// # Logging
//
// The Logger type provides structured JSON logging:
//
//	logger := observability.NewLogger("lattice", "info")
//	logger.Info("request processed",
//	    "method", "GET",
//	    "path", "/api",
//	    "status", 200,
//	)
package observability
