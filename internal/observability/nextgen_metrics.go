// Package observability implements metrics, tracing, and logging.
package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// NextGenMetrics contains metrics for next-generation features.
type NextGenMetrics struct {
	// Edge computing metrics
	EdgeCacheHits           *prometheus.CounterVec
	EdgeCacheMisses         *prometheus.CounterVec
	EdgeCacheSize           *prometheus.GaugeVec
	EdgeCacheEvictions      *prometheus.CounterVec
	EdgeFunctionExecutions  *prometheus.CounterVec
	EdgeFunctionDuration    *prometheus.HistogramVec
	EdgeFunctionErrors      *prometheus.CounterVec
	EdgeFunctionMemory      *prometheus.GaugeVec
	EdgeGeoRoutingDecisions *prometheus.CounterVec
	EdgeGeoRoutingLatency   *prometheus.HistogramVec

	// gRPC-Web gateway metrics
	GRPCWebRequestsTotal   *prometheus.CounterVec
	GRPCWebRequestDuration *prometheus.HistogramVec
	GRPCWebStreamDuration  *prometheus.HistogramVec
	GRPCWebStreamsActive   *prometheus.GaugeVec
	GRPCWebBytesReceived   *prometheus.CounterVec
	GRPCWebBytesSent       *prometheus.CounterVec
	GRPCWebWebsocketConns  *prometheus.GaugeVec
	GRPCWebErrors          *prometheus.CounterVec

	// Protocol detection metrics
	ProtocolDetections        *prometheus.CounterVec
	ProtocolDetectionDuration *prometheus.HistogramVec
	ProtocolDetectionErrors   *prometheus.CounterVec

	// GitOps metrics
	GitOpsSyncsTotal        *prometheus.CounterVec
	GitOpsSyncDuration      *prometheus.HistogramVec
	GitOpsSyncErrors        *prometheus.CounterVec
	GitOpsDriftsDetected    *prometheus.CounterVec
	GitOpsDriftScore        *prometheus.GaugeVec
	GitOpsRemediations      *prometheus.CounterVec
	GitOpsConfigChanges     *prometheus.CounterVec
	GitOpsLastSyncTimestamp *prometheus.GaugeVec

	// GraphQL federation metrics
	GraphQLRequestsTotal    *prometheus.CounterVec
	GraphQLRequestDuration  *prometheus.HistogramVec
	GraphQLQueryDepth       *prometheus.HistogramVec
	GraphQLQueryComplexity  *prometheus.HistogramVec
	GraphQLCacheHits        *prometheus.CounterVec
	GraphQLCacheMisses      *prometheus.CounterVec
	GraphQLUpstreamRequests *prometheus.CounterVec
	GraphQLUpstreamDuration *prometheus.HistogramVec
	GraphQLBatchSize        *prometheus.HistogramVec
	GraphQLErrors           *prometheus.CounterVec

	registry *prometheus.Registry
}

// NewNextGenMetrics creates a new next-gen metrics instance.
func NewNextGenMetrics(namespace string, registry *prometheus.Registry) *NextGenMetrics {
	if namespace == "" {
		namespace = "lattice"
	}

	m := &NextGenMetrics{
		registry: registry,
	}

	// ========================================================================
	// Edge Computing Metrics
	// ========================================================================

	m.EdgeCacheHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "cache_hits_total",
			Help:      "Total number of edge cache hits",
		},
		[]string{"cache", "path_prefix"},
	)

	m.EdgeCacheMisses = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "cache_misses_total",
			Help:      "Total number of edge cache misses",
		},
		[]string{"cache", "path_prefix"},
	)

	m.EdgeCacheSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "cache_size_bytes",
			Help:      "Current size of edge cache in bytes",
		},
		[]string{"cache"},
	)

	m.EdgeCacheEvictions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "cache_evictions_total",
			Help:      "Total number of edge cache evictions",
		},
		[]string{"cache", "reason"},
	)

	m.EdgeFunctionExecutions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "function_executions_total",
			Help:      "Total number of edge function executions",
		},
		[]string{"function_id", "runtime", "status"},
	)

	m.EdgeFunctionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "function_duration_seconds",
			Help:      "Edge function execution duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		},
		[]string{"function_id", "runtime"},
	)

	m.EdgeFunctionErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "function_errors_total",
			Help:      "Total number of edge function errors",
		},
		[]string{"function_id", "runtime", "error_type"},
	)

	m.EdgeFunctionMemory = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "function_memory_bytes",
			Help:      "Memory used by edge function in bytes",
		},
		[]string{"function_id", "runtime"},
	)

	m.EdgeGeoRoutingDecisions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "geo_routing_decisions_total",
			Help:      "Total number of geo-routing decisions",
		},
		[]string{"source_region", "target_region", "action"},
	)

	m.EdgeGeoRoutingLatency = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "edge",
			Name:      "geo_routing_latency_seconds",
			Help:      "Geo-routing decision latency in seconds",
			Buckets:   []float64{.0001, .0005, .001, .005, .01},
		},
		[]string{"source_region"},
	)

	// ========================================================================
	// gRPC-Web Gateway Metrics
	// ========================================================================

	m.GRPCWebRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "requests_total",
			Help:      "Total number of gRPC-Web requests",
		},
		[]string{"method", "content_type", "status"},
	)

	m.GRPCWebRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "request_duration_seconds",
			Help:      "gRPC-Web request duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		},
		[]string{"method"},
	)

	m.GRPCWebStreamDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "stream_duration_seconds",
			Help:      "gRPC-Web stream duration in seconds",
			Buckets:   prometheus.ExponentialBuckets(1, 2, 10),
		},
		[]string{"method", "stream_type"},
	)

	m.GRPCWebStreamsActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "streams_active",
			Help:      "Number of active gRPC-Web streams",
		},
		[]string{"stream_type"},
	)

	m.GRPCWebBytesReceived = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "bytes_received_total",
			Help:      "Total bytes received by gRPC-Web gateway",
		},
		[]string{"method"},
	)

	m.GRPCWebBytesSent = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "bytes_sent_total",
			Help:      "Total bytes sent by gRPC-Web gateway",
		},
		[]string{"method"},
	)

	m.GRPCWebWebsocketConns = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "websocket_connections",
			Help:      "Number of active WebSocket connections",
		},
		[]string{},
	)

	m.GRPCWebErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "grpcweb",
			Name:      "errors_total",
			Help:      "Total number of gRPC-Web errors",
		},
		[]string{"method", "error_code"},
	)

	// ========================================================================
	// Protocol Detection Metrics
	// ========================================================================

	m.ProtocolDetections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "protocol",
			Name:      "detections_total",
			Help:      "Total number of protocol detections",
		},
		[]string{"protocol", "listener"},
	)

	m.ProtocolDetectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "protocol",
			Name:      "detection_duration_seconds",
			Help:      "Protocol detection duration in seconds",
			Buckets:   []float64{.0001, .0005, .001, .005, .01, .025, .05},
		},
		[]string{"listener"},
	)

	m.ProtocolDetectionErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "protocol",
			Name:      "detection_errors_total",
			Help:      "Total number of protocol detection errors",
		},
		[]string{"listener", "error_type"},
	)

	// ========================================================================
	// GitOps Metrics
	// ========================================================================

	m.GitOpsSyncsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "syncs_total",
			Help:      "Total number of GitOps sync operations",
		},
		[]string{"source", "status"},
	)

	m.GitOpsSyncDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "sync_duration_seconds",
			Help:      "GitOps sync duration in seconds",
			Buckets:   []float64{.1, .25, .5, 1, 2.5, 5, 10, 30, 60},
		},
		[]string{"source"},
	)

	m.GitOpsSyncErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "sync_errors_total",
			Help:      "Total number of GitOps sync errors",
		},
		[]string{"source", "error_type"},
	)

	m.GitOpsDriftsDetected = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "drifts_detected_total",
			Help:      "Total number of configuration drifts detected",
		},
		[]string{"severity"},
	)

	m.GitOpsDriftScore = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "drift_score",
			Help:      "Current drift score (0-1)",
		},
		[]string{"source"},
	)

	m.GitOpsRemediations = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "remediations_total",
			Help:      "Total number of drift remediations",
		},
		[]string{"source", "status"},
	)

	m.GitOpsConfigChanges = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "config_changes_total",
			Help:      "Total number of configuration changes applied",
		},
		[]string{"source", "operation"},
	)

	m.GitOpsLastSyncTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "gitops",
			Name:      "last_sync_timestamp_seconds",
			Help:      "Timestamp of last successful sync",
		},
		[]string{"source"},
	)

	// ========================================================================
	// GraphQL Federation Metrics
	// ========================================================================

	m.GraphQLRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "requests_total",
			Help:      "Total number of GraphQL requests",
		},
		[]string{"operation_type", "operation_name", "status"},
	)

	m.GraphQLRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "request_duration_seconds",
			Help:      "GraphQL request duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		},
		[]string{"operation_type", "operation_name"},
	)

	m.GraphQLQueryDepth = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "query_depth",
			Help:      "GraphQL query depth",
			Buckets:   []float64{1, 2, 3, 5, 7, 10, 15, 20},
		},
		[]string{"operation_type"},
	)

	m.GraphQLQueryComplexity = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "query_complexity",
			Help:      "GraphQL query complexity score",
			Buckets:   []float64{10, 25, 50, 100, 200, 500, 1000},
		},
		[]string{"operation_type"},
	)

	m.GraphQLCacheHits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "cache_hits_total",
			Help:      "Total number of GraphQL query cache hits",
		},
		[]string{"operation_type"},
	)

	m.GraphQLCacheMisses = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "cache_misses_total",
			Help:      "Total number of GraphQL query cache misses",
		},
		[]string{"operation_type"},
	)

	m.GraphQLUpstreamRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "upstream_requests_total",
			Help:      "Total number of requests to GraphQL upstreams",
		},
		[]string{"upstream", "status"},
	)

	m.GraphQLUpstreamDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "upstream_duration_seconds",
			Help:      "GraphQL upstream request duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
		},
		[]string{"upstream"},
	)

	m.GraphQLBatchSize = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "batch_size",
			Help:      "GraphQL query batch size",
			Buckets:   []float64{1, 2, 5, 10, 20, 50, 100},
		},
		[]string{},
	)

	m.GraphQLErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "graphql",
			Name:      "errors_total",
			Help:      "Total number of GraphQL errors",
		},
		[]string{"operation_type", "error_type"},
	)

	// Register all metrics
	if registry != nil {
		registry.MustRegister(
			// Edge metrics
			m.EdgeCacheHits,
			m.EdgeCacheMisses,
			m.EdgeCacheSize,
			m.EdgeCacheEvictions,
			m.EdgeFunctionExecutions,
			m.EdgeFunctionDuration,
			m.EdgeFunctionErrors,
			m.EdgeFunctionMemory,
			m.EdgeGeoRoutingDecisions,
			m.EdgeGeoRoutingLatency,
			// gRPC-Web metrics
			m.GRPCWebRequestsTotal,
			m.GRPCWebRequestDuration,
			m.GRPCWebStreamDuration,
			m.GRPCWebStreamsActive,
			m.GRPCWebBytesReceived,
			m.GRPCWebBytesSent,
			m.GRPCWebWebsocketConns,
			m.GRPCWebErrors,
			// Protocol metrics
			m.ProtocolDetections,
			m.ProtocolDetectionDuration,
			m.ProtocolDetectionErrors,
			// GitOps metrics
			m.GitOpsSyncsTotal,
			m.GitOpsSyncDuration,
			m.GitOpsSyncErrors,
			m.GitOpsDriftsDetected,
			m.GitOpsDriftScore,
			m.GitOpsRemediations,
			m.GitOpsConfigChanges,
			m.GitOpsLastSyncTimestamp,
			// GraphQL metrics
			m.GraphQLRequestsTotal,
			m.GraphQLRequestDuration,
			m.GraphQLQueryDepth,
			m.GraphQLQueryComplexity,
			m.GraphQLCacheHits,
			m.GraphQLCacheMisses,
			m.GraphQLUpstreamRequests,
			m.GraphQLUpstreamDuration,
			m.GraphQLBatchSize,
			m.GraphQLErrors,
		)
	}

	return m
}

// ============================================================================
// Edge Computing Recording Methods
// ============================================================================

// RecordEdgeCacheHit records an edge cache hit.
func (m *NextGenMetrics) RecordEdgeCacheHit(cache, pathPrefix string) {
	m.EdgeCacheHits.WithLabelValues(cache, pathPrefix).Inc()
}

// RecordEdgeCacheMiss records an edge cache miss.
func (m *NextGenMetrics) RecordEdgeCacheMiss(cache, pathPrefix string) {
	m.EdgeCacheMisses.WithLabelValues(cache, pathPrefix).Inc()
}

// SetEdgeCacheSize sets the current edge cache size.
func (m *NextGenMetrics) SetEdgeCacheSize(cache string, sizeBytes int64) {
	m.EdgeCacheSize.WithLabelValues(cache).Set(float64(sizeBytes))
}

// RecordEdgeCacheEviction records an edge cache eviction.
func (m *NextGenMetrics) RecordEdgeCacheEviction(cache, reason string) {
	m.EdgeCacheEvictions.WithLabelValues(cache, reason).Inc()
}

// RecordEdgeFunctionExecution records an edge function execution.
func (m *NextGenMetrics) RecordEdgeFunctionExecution(functionID, runtime, status string, duration time.Duration) {
	m.EdgeFunctionExecutions.WithLabelValues(functionID, runtime, status).Inc()
	m.EdgeFunctionDuration.WithLabelValues(functionID, runtime).Observe(duration.Seconds())
}

// RecordEdgeFunctionError records an edge function error.
func (m *NextGenMetrics) RecordEdgeFunctionError(functionID, runtime, errorType string) {
	m.EdgeFunctionErrors.WithLabelValues(functionID, runtime, errorType).Inc()
}

// SetEdgeFunctionMemory sets the memory usage for an edge function.
func (m *NextGenMetrics) SetEdgeFunctionMemory(functionID, runtime string, memoryBytes int64) {
	m.EdgeFunctionMemory.WithLabelValues(functionID, runtime).Set(float64(memoryBytes))
}

// RecordEdgeGeoRouting records a geo-routing decision.
func (m *NextGenMetrics) RecordEdgeGeoRouting(sourceRegion, targetRegion, action string, duration time.Duration) {
	m.EdgeGeoRoutingDecisions.WithLabelValues(sourceRegion, targetRegion, action).Inc()
	m.EdgeGeoRoutingLatency.WithLabelValues(sourceRegion).Observe(duration.Seconds())
}

// ============================================================================
// gRPC-Web Gateway Recording Methods
// ============================================================================

// RecordGRPCWebRequest records a gRPC-Web request.
func (m *NextGenMetrics) RecordGRPCWebRequest(method, contentType, status string, duration time.Duration) {
	m.GRPCWebRequestsTotal.WithLabelValues(method, contentType, status).Inc()
	m.GRPCWebRequestDuration.WithLabelValues(method).Observe(duration.Seconds())
}

// RecordGRPCWebStream records a gRPC-Web stream.
func (m *NextGenMetrics) RecordGRPCWebStream(method, streamType string, duration time.Duration) {
	m.GRPCWebStreamDuration.WithLabelValues(method, streamType).Observe(duration.Seconds())
}

// SetGRPCWebStreamsActive sets the number of active streams.
func (m *NextGenMetrics) SetGRPCWebStreamsActive(streamType string, count int) {
	m.GRPCWebStreamsActive.WithLabelValues(streamType).Set(float64(count))
}

// RecordGRPCWebBytes records bytes sent/received.
func (m *NextGenMetrics) RecordGRPCWebBytes(method string, received, sent int64) {
	m.GRPCWebBytesReceived.WithLabelValues(method).Add(float64(received))
	m.GRPCWebBytesSent.WithLabelValues(method).Add(float64(sent))
}

// SetGRPCWebWebsocketConns sets the number of active WebSocket connections.
func (m *NextGenMetrics) SetGRPCWebWebsocketConns(count int) {
	m.GRPCWebWebsocketConns.WithLabelValues().Set(float64(count))
}

// RecordGRPCWebError records a gRPC-Web error.
func (m *NextGenMetrics) RecordGRPCWebError(method, errorCode string) {
	m.GRPCWebErrors.WithLabelValues(method, errorCode).Inc()
}

// ============================================================================
// Protocol Detection Recording Methods
// ============================================================================

// RecordProtocolDetection records a protocol detection.
func (m *NextGenMetrics) RecordProtocolDetection(protocol, listener string, duration time.Duration) {
	m.ProtocolDetections.WithLabelValues(protocol, listener).Inc()
	m.ProtocolDetectionDuration.WithLabelValues(listener).Observe(duration.Seconds())
}

// RecordProtocolDetectionError records a protocol detection error.
func (m *NextGenMetrics) RecordProtocolDetectionError(listener, errorType string) {
	m.ProtocolDetectionErrors.WithLabelValues(listener, errorType).Inc()
}

// ============================================================================
// GitOps Recording Methods
// ============================================================================

// RecordGitOpsSync records a GitOps sync operation.
func (m *NextGenMetrics) RecordGitOpsSync(source, status string, duration time.Duration) {
	m.GitOpsSyncsTotal.WithLabelValues(source, status).Inc()
	m.GitOpsSyncDuration.WithLabelValues(source).Observe(duration.Seconds())
	if status == "success" {
		m.GitOpsLastSyncTimestamp.WithLabelValues(source).SetToCurrentTime()
	}
}

// RecordGitOpsSyncError records a GitOps sync error.
func (m *NextGenMetrics) RecordGitOpsSyncError(source, errorType string) {
	m.GitOpsSyncErrors.WithLabelValues(source, errorType).Inc()
}

// RecordGitOpsDrift records a detected drift.
func (m *NextGenMetrics) RecordGitOpsDrift(severity string, score float64, source string) {
	m.GitOpsDriftsDetected.WithLabelValues(severity).Inc()
	m.GitOpsDriftScore.WithLabelValues(source).Set(score)
}

// RecordGitOpsRemediation records a drift remediation.
func (m *NextGenMetrics) RecordGitOpsRemediation(source, status string) {
	m.GitOpsRemediations.WithLabelValues(source, status).Inc()
}

// RecordGitOpsConfigChange records a configuration change.
func (m *NextGenMetrics) RecordGitOpsConfigChange(source, operation string) {
	m.GitOpsConfigChanges.WithLabelValues(source, operation).Inc()
}

// ============================================================================
// GraphQL Federation Recording Methods
// ============================================================================

// RecordGraphQLRequest records a GraphQL request.
func (m *NextGenMetrics) RecordGraphQLRequest(operationType, operationName, status string, duration time.Duration) {
	m.GraphQLRequestsTotal.WithLabelValues(operationType, operationName, status).Inc()
	m.GraphQLRequestDuration.WithLabelValues(operationType, operationName).Observe(duration.Seconds())
}

// RecordGraphQLQueryMetrics records query depth and complexity.
func (m *NextGenMetrics) RecordGraphQLQueryMetrics(operationType string, depth, complexity int) {
	m.GraphQLQueryDepth.WithLabelValues(operationType).Observe(float64(depth))
	m.GraphQLQueryComplexity.WithLabelValues(operationType).Observe(float64(complexity))
}

// RecordGraphQLCacheHit records a GraphQL cache hit.
func (m *NextGenMetrics) RecordGraphQLCacheHit(operationType string) {
	m.GraphQLCacheHits.WithLabelValues(operationType).Inc()
}

// RecordGraphQLCacheMiss records a GraphQL cache miss.
func (m *NextGenMetrics) RecordGraphQLCacheMiss(operationType string) {
	m.GraphQLCacheMisses.WithLabelValues(operationType).Inc()
}

// RecordGraphQLUpstreamRequest records a request to a GraphQL upstream.
func (m *NextGenMetrics) RecordGraphQLUpstreamRequest(upstream, status string, duration time.Duration) {
	m.GraphQLUpstreamRequests.WithLabelValues(upstream, status).Inc()
	m.GraphQLUpstreamDuration.WithLabelValues(upstream).Observe(duration.Seconds())
}

// RecordGraphQLBatch records a batched GraphQL request.
func (m *NextGenMetrics) RecordGraphQLBatch(batchSize int) {
	m.GraphQLBatchSize.WithLabelValues().Observe(float64(batchSize))
}

// RecordGraphQLError records a GraphQL error.
func (m *NextGenMetrics) RecordGraphQLError(operationType, errorType string) {
	m.GraphQLErrors.WithLabelValues(operationType, errorType).Inc()
}
