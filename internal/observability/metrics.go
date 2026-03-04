// Package observability implements metrics, tracing, and logging.
package observability

import (
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics contains all Lattice metrics.
type Metrics struct {
	// Request metrics
	RequestsTotal   *prometheus.CounterVec
	RequestDuration *prometheus.HistogramVec
	RequestSize     *prometheus.HistogramVec
	ResponseSize    *prometheus.HistogramVec
	ActiveRequests  *prometheus.GaugeVec

	// Request latency summary (for direct percentile access)
	RequestLatencySummary *prometheus.SummaryVec

	// Upstream metrics
	UpstreamRequestsTotal   *prometheus.CounterVec
	UpstreamRequestDuration *prometheus.HistogramVec
	UpstreamConnections     *prometheus.GaugeVec
	UpstreamHealthy         *prometheus.GaugeVec
	UpstreamLatencySummary  *prometheus.SummaryVec

	// Circuit breaker metrics
	CircuitBreakerState        *prometheus.GaugeVec
	CircuitBreakerTrips        *prometheus.CounterVec
	CircuitBreakerStateChanges *prometheus.CounterVec

	// Connection metrics
	ConnectionsTotal   *prometheus.CounterVec
	ConnectionsActive  *prometheus.GaugeVec
	ConnectionDuration *prometheus.HistogramVec

	// Connection pool metrics
	ConnectionPoolSize     *prometheus.GaugeVec
	ConnectionPoolActive   *prometheus.GaugeVec
	ConnectionPoolIdle     *prometheus.GaugeVec
	ConnectionPoolWaits    *prometheus.CounterVec
	ConnectionPoolTimeouts *prometheus.CounterVec
	ConnectionPoolErrors   *prometheus.CounterVec

	// Retry metrics
	RetryAttemptsTotal *prometheus.CounterVec
	RetrySuccessTotal  *prometheus.CounterVec

	// Rate limiter metrics
	RateLimitedRequestsTotal *prometheus.CounterVec
	RateLimitTokensRemaining *prometheus.GaugeVec

	// Health check metrics
	HealthCheckTotal    *prometheus.CounterVec
	HealthCheckDuration *prometheus.HistogramVec

	// TLS metrics
	TLSHandshakesTotal   *prometheus.CounterVec
	TLSHandshakeDuration *prometheus.HistogramVec
	CertificateExpiry    *prometheus.GaugeVec
	TLSSessionReuse      *prometheus.CounterVec

	// DNS metrics
	DNSResolutionDuration *prometheus.HistogramVec
	DNSLookupsTotal       *prometheus.CounterVec

	// Route matching metrics
	RouteMatchDuration *prometheus.HistogramVec
	RouteMatchesTotal  *prometheus.CounterVec

	// Load balancer metrics
	LoadBalancerSelections *prometheus.CounterVec
	LoadBalancerDuration   *prometheus.HistogramVec

	// Filter metrics
	FilterDuration   *prometheus.HistogramVec
	FilterExecutions *prometheus.CounterVec
	FilterPanics     *prometheus.CounterVec

	// xDS metrics
	XDSUpdatesTotal   *prometheus.CounterVec
	XDSUpdateDuration *prometheus.HistogramVec
	XDSConnected      *prometheus.GaugeVec

	// Internal metrics
	ConfigReloads        *prometheus.CounterVec
	ConfigReloadDuration *prometheus.HistogramVec

	// Listener metrics
	ListenerAcceptErrors  *prometheus.CounterVec
	ListenerAcceptedTotal *prometheus.CounterVec

	registry *prometheus.Registry
}

// NewMetrics creates a new metrics instance.
func NewMetrics(namespace string) *Metrics {
	if namespace == "" {
		namespace = "lattice"
	}

	m := &Metrics{
		registry: prometheus.NewRegistry(),
	}

	// Request metrics
	m.RequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "requests_total",
			Help:      "Total number of requests processed",
		},
		[]string{"listener", "route", "method", "status_code"},
	)

	m.RequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "request_duration_seconds",
			Help:      "Request duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		},
		[]string{"listener", "route", "method"},
	)

	m.RequestSize = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "request_size_bytes",
			Help:      "Request size in bytes",
			Buckets:   prometheus.ExponentialBuckets(100, 10, 7),
		},
		[]string{"listener", "route"},
	)

	m.ResponseSize = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "response_size_bytes",
			Help:      "Response size in bytes",
			Buckets:   prometheus.ExponentialBuckets(100, 10, 7),
		},
		[]string{"listener", "route"},
	)

	m.ActiveRequests = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "active_requests",
			Help:      "Number of active requests",
		},
		[]string{"listener"},
	)

	// Request latency summary with quantiles (P50, P95, P99)
	m.RequestLatencySummary = prometheus.NewSummaryVec(
		prometheus.SummaryOpts{
			Namespace:  namespace,
			Name:       "request_latency_seconds",
			Help:       "Request latency in seconds with quantiles",
			Objectives: map[float64]float64{0.5: 0.05, 0.95: 0.01, 0.99: 0.001},
			MaxAge:     10 * time.Minute,
		},
		[]string{"listener", "route", "method"},
	)

	// Upstream metrics
	m.UpstreamRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "upstream_requests_total",
			Help:      "Total number of requests to upstreams",
		},
		[]string{"cluster", "endpoint", "status_code"},
	)

	m.UpstreamRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "upstream_request_duration_seconds",
			Help:      "Upstream request duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		},
		[]string{"cluster", "endpoint"},
	)

	m.UpstreamConnections = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "upstream_connections",
			Help:      "Number of connections to upstream",
		},
		[]string{"cluster", "endpoint"},
	)

	m.UpstreamHealthy = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "upstream_healthy",
			Help:      "Whether the upstream is healthy (1) or not (0)",
		},
		[]string{"cluster", "endpoint"},
	)

	// Upstream latency summary with quantiles
	m.UpstreamLatencySummary = prometheus.NewSummaryVec(
		prometheus.SummaryOpts{
			Namespace:  namespace,
			Name:       "upstream_latency_seconds",
			Help:       "Upstream request latency in seconds with quantiles",
			Objectives: map[float64]float64{0.5: 0.05, 0.95: 0.01, 0.99: 0.001},
			MaxAge:     10 * time.Minute,
		},
		[]string{"cluster", "endpoint"},
	)

	// Circuit breaker metrics
	m.CircuitBreakerState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "circuit_breaker_state",
			Help:      "Circuit breaker state (0=closed, 1=open, 2=half-open)",
		},
		[]string{"cluster", "endpoint"},
	)

	m.CircuitBreakerTrips = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "circuit_breaker_trips_total",
			Help:      "Total number of circuit breaker trips",
		},
		[]string{"cluster", "endpoint"},
	)

	m.CircuitBreakerStateChanges = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "circuit_breaker_state_changes_total",
			Help:      "Total number of circuit breaker state transitions",
		},
		[]string{"cluster", "endpoint", "from_state", "to_state"},
	)

	// Connection metrics
	m.ConnectionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connections_total",
			Help:      "Total number of connections",
		},
		[]string{"listener", "protocol"},
	)

	m.ConnectionsActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "connections_active",
			Help:      "Number of active connections",
		},
		[]string{"listener"},
	)

	m.ConnectionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "connection_duration_seconds",
			Help:      "Connection duration in seconds",
			Buckets:   prometheus.ExponentialBuckets(1, 2, 10),
		},
		[]string{"listener"},
	)

	// Connection pool metrics
	m.ConnectionPoolSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "connection_pool_size",
			Help:      "Total size of the connection pool",
		},
		[]string{"cluster", "endpoint"},
	)

	m.ConnectionPoolActive = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "connection_pool_active",
			Help:      "Number of active connections in the pool",
		},
		[]string{"cluster", "endpoint"},
	)

	m.ConnectionPoolIdle = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "connection_pool_idle",
			Help:      "Number of idle connections in the pool",
		},
		[]string{"cluster", "endpoint"},
	)

	m.ConnectionPoolWaits = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connection_pool_waits_total",
			Help:      "Number of times a request waited for a pool connection",
		},
		[]string{"cluster", "endpoint"},
	)

	m.ConnectionPoolTimeouts = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connection_pool_timeouts_total",
			Help:      "Number of connection pool timeout events",
		},
		[]string{"cluster", "endpoint"},
	)

	m.ConnectionPoolErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "connection_pool_errors_total",
			Help:      "Number of connection pool errors",
		},
		[]string{"cluster", "endpoint", "error_type"},
	)

	// Retry metrics
	m.RetryAttemptsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "retry_attempts_total",
			Help:      "Total number of retry attempts",
		},
		[]string{"cluster", "route", "attempt"},
	)

	m.RetrySuccessTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "retry_success_total",
			Help:      "Total number of successful retries",
		},
		[]string{"cluster", "route"},
	)

	// Rate limiter metrics
	m.RateLimitedRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "rate_limited_requests_total",
			Help:      "Total number of rate-limited requests",
		},
		[]string{"limiter", "route"},
	)

	m.RateLimitTokensRemaining = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "rate_limit_tokens_remaining",
			Help:      "Number of tokens remaining in the rate limiter bucket",
		},
		[]string{"limiter"},
	)

	// Health check metrics
	m.HealthCheckTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "health_check_total",
			Help:      "Total number of health checks performed",
		},
		[]string{"cluster", "endpoint", "check_type", "result"},
	)

	m.HealthCheckDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "health_check_duration_seconds",
			Help:      "Health check duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		},
		[]string{"cluster", "endpoint", "check_type"},
	)

	// TLS metrics
	m.TLSHandshakesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "tls_handshakes_total",
			Help:      "Total number of TLS handshakes",
		},
		[]string{"listener", "version", "cipher_suite", "status"},
	)

	m.TLSHandshakeDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "tls_handshake_duration_seconds",
			Help:      "TLS handshake duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5},
		},
		[]string{"listener"},
	)

	m.CertificateExpiry = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "certificate_expiry_timestamp_seconds",
			Help:      "Certificate expiry timestamp in seconds",
		},
		[]string{"listener", "type"},
	)

	m.TLSSessionReuse = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "tls_session_reuse_total",
			Help:      "Number of TLS session resumptions",
		},
		[]string{"cluster", "reused"},
	)

	// DNS metrics
	m.DNSResolutionDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "dns_resolution_duration_seconds",
			Help:      "DNS resolution duration in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		},
		[]string{"host"},
	)

	m.DNSLookupsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dns_lookups_total",
			Help:      "Total number of DNS lookups",
		},
		[]string{"host", "status"},
	)

	// Route matching metrics
	m.RouteMatchDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "route_match_duration_seconds",
			Help:      "Route matching duration in seconds",
			Buckets:   []float64{.0001, .0005, .001, .005, .01},
		},
		[]string{"listener"},
	)

	m.RouteMatchesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "route_matches_total",
			Help:      "Total number of route matches",
		},
		[]string{"listener", "route", "matched"},
	)

	// Load balancer metrics
	m.LoadBalancerSelections = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "load_balancer_selections_total",
			Help:      "Total number of endpoint selections",
		},
		[]string{"cluster", "algorithm", "endpoint"},
	)

	m.LoadBalancerDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "load_balancer_duration_seconds",
			Help:      "Load balancer selection duration in seconds",
			Buckets:   []float64{.00001, .00005, .0001, .0005, .001},
		},
		[]string{"cluster", "algorithm"},
	)

	// Filter metrics
	m.FilterDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "filter_duration_seconds",
			Help:      "Filter execution duration in seconds",
		},
		[]string{"filter", "phase"},
	)

	m.FilterExecutions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "filter_executions_total",
			Help:      "Total number of filter executions",
		},
		[]string{"filter", "phase", "result"},
	)

	m.FilterPanics = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "filter_panics_total",
			Help:      "Total number of panics recovered in filter chain execution",
		},
		[]string{"chain", "filter", "phase"},
	)

	// xDS metrics
	m.XDSUpdatesTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "xds_updates_total",
			Help:      "Total number of xDS updates received",
		},
		[]string{"type", "status"},
	)

	m.XDSUpdateDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "xds_update_duration_seconds",
			Help:      "Time to process xDS updates",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		},
		[]string{"type"},
	)

	m.XDSConnected = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "xds_connected",
			Help:      "Whether connected to xDS server (1) or not (0)",
		},
		[]string{"server"},
	)

	// Config metrics
	m.ConfigReloads = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "config_reloads_total",
			Help:      "Total number of configuration reloads",
		},
		[]string{"status"},
	)

	m.ConfigReloadDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "config_reload_duration_seconds",
			Help:      "Time to reload configuration",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		},
		[]string{},
	)

	m.ListenerAcceptErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "listener_accept_errors_total",
			Help:      "Total number of listener accept errors",
		},
		[]string{"listener"},
	)
	m.ListenerAcceptedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "listener_accepted_total",
			Help:      "Total number of connections accepted by listeners",
		},
		[]string{"listener", "protocol"},
	)

	// Register all metrics
	m.registry.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.RequestSize,
		m.ResponseSize,
		m.ActiveRequests,
		m.RequestLatencySummary,
		m.UpstreamRequestsTotal,
		m.UpstreamRequestDuration,
		m.UpstreamConnections,
		m.UpstreamHealthy,
		m.UpstreamLatencySummary,
		m.CircuitBreakerState,
		m.CircuitBreakerTrips,
		m.CircuitBreakerStateChanges,
		m.ConnectionsTotal,
		m.ConnectionsActive,
		m.ConnectionDuration,
		m.ConnectionPoolSize,
		m.ConnectionPoolActive,
		m.ConnectionPoolIdle,
		m.ConnectionPoolWaits,
		m.ConnectionPoolTimeouts,
		m.ConnectionPoolErrors,
		m.RetryAttemptsTotal,
		m.RetrySuccessTotal,
		m.RateLimitedRequestsTotal,
		m.RateLimitTokensRemaining,
		m.HealthCheckTotal,
		m.HealthCheckDuration,
		m.TLSHandshakesTotal,
		m.TLSHandshakeDuration,
		m.CertificateExpiry,
		m.TLSSessionReuse,
		m.DNSResolutionDuration,
		m.DNSLookupsTotal,
		m.RouteMatchDuration,
		m.RouteMatchesTotal,
		m.LoadBalancerSelections,
		m.LoadBalancerDuration,
		m.FilterDuration,
		m.FilterExecutions,
		m.FilterPanics,
		m.XDSUpdatesTotal,
		m.XDSUpdateDuration,
		m.XDSConnected,
		m.ConfigReloads,
		m.ConfigReloadDuration,
		m.ListenerAcceptErrors,
		m.ListenerAcceptedTotal,
	)

	// Register Go collector
	m.registry.MustRegister(prometheus.NewGoCollector())
	m.registry.MustRegister(prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))

	return m
}

// Handler returns an HTTP handler for the metrics endpoint.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	})
}

// RecordRequest records request metrics.
func (m *Metrics) RecordRequest(listener, route, method string, statusCode int, duration time.Duration, reqSize, respSize int64) {
	status := strconv.Itoa(statusCode)

	m.RequestsTotal.WithLabelValues(listener, route, method, status).Inc()
	m.RequestDuration.WithLabelValues(listener, route, method).Observe(duration.Seconds())
	m.RequestLatencySummary.WithLabelValues(listener, route, method).Observe(duration.Seconds())
	m.RequestSize.WithLabelValues(listener, route).Observe(float64(reqSize))
	m.ResponseSize.WithLabelValues(listener, route).Observe(float64(respSize))
}

// RecordUpstreamRequest records upstream request metrics.
func (m *Metrics) RecordUpstreamRequest(cluster, endpoint string, statusCode int, duration time.Duration) {
	status := strconv.Itoa(statusCode)

	m.UpstreamRequestsTotal.WithLabelValues(cluster, endpoint, status).Inc()
	m.UpstreamRequestDuration.WithLabelValues(cluster, endpoint).Observe(duration.Seconds())
	m.UpstreamLatencySummary.WithLabelValues(cluster, endpoint).Observe(duration.Seconds())
}

// RequestRecorder provides a convenient way to record request metrics.
type RequestRecorder struct {
	metrics   *Metrics
	listener  string
	route     string
	method    string
	startTime time.Time
}

// NewRequestRecorder creates a new request recorder.
func (m *Metrics) NewRequestRecorder(listener, route, method string) *RequestRecorder {
	m.ActiveRequests.WithLabelValues(listener).Inc()

	return &RequestRecorder{
		metrics:   m,
		listener:  listener,
		route:     route,
		method:    method,
		startTime: time.Now(),
	}
}

// End ends recording and writes metrics.
func (r *RequestRecorder) End(statusCode int, reqSize, respSize int64) {
	duration := time.Since(r.startTime)
	r.metrics.RecordRequest(r.listener, r.route, r.method, statusCode, duration, reqSize, respSize)
	r.metrics.ActiveRequests.WithLabelValues(r.listener).Dec()
}

// Counter is a simple thread-safe counter.
type Counter struct {
	mu    sync.RWMutex
	value int64
}

// Inc increments the counter.
func (c *Counter) Inc() {
	c.mu.Lock()
	c.value++
	c.mu.Unlock()
}

// Value returns the current value.
func (c *Counter) Value() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.value
}

// RecordConnectionPool records connection pool metrics.
func (m *Metrics) RecordConnectionPool(cluster, endpoint string, size, active, idle int) {
	m.ConnectionPoolSize.WithLabelValues(cluster, endpoint).Set(float64(size))
	m.ConnectionPoolActive.WithLabelValues(cluster, endpoint).Set(float64(active))
	m.ConnectionPoolIdle.WithLabelValues(cluster, endpoint).Set(float64(idle))
}

// RecordConnectionPoolWait records when a request waited for a pool connection.
func (m *Metrics) RecordConnectionPoolWait(cluster, endpoint string) {
	m.ConnectionPoolWaits.WithLabelValues(cluster, endpoint).Inc()
}

// RecordDNSResolution records DNS resolution metrics.
func (m *Metrics) RecordDNSResolution(host string, duration time.Duration, success bool) {
	m.DNSResolutionDuration.WithLabelValues(host).Observe(duration.Seconds())
	status := "success"
	if !success {
		status = "error"
	}
	m.DNSLookupsTotal.WithLabelValues(host, status).Inc()
}

// RecordRouteMatch records route matching metrics.
func (m *Metrics) RecordRouteMatch(listener, route string, matched bool, duration time.Duration) {
	m.RouteMatchDuration.WithLabelValues(listener).Observe(duration.Seconds())
	matchedStr := "true"
	if !matched {
		matchedStr = "false"
	}
	m.RouteMatchesTotal.WithLabelValues(listener, route, matchedStr).Inc()
}

// RecordLoadBalancer records load balancer selection metrics.
func (m *Metrics) RecordLoadBalancer(cluster, algorithm, endpoint string, duration time.Duration) {
	m.LoadBalancerSelections.WithLabelValues(cluster, algorithm, endpoint).Inc()
	m.LoadBalancerDuration.WithLabelValues(cluster, algorithm).Observe(duration.Seconds())
}

// RecordFilter records filter execution metrics.
func (m *Metrics) RecordFilter(filter, phase string, duration time.Duration, result string) {
	m.FilterDuration.WithLabelValues(filter, phase).Observe(duration.Seconds())
	m.FilterExecutions.WithLabelValues(filter, phase, result).Inc()
}

// RecordTLSSessionReuse records TLS session reuse metrics.
func (m *Metrics) RecordTLSSessionReuse(cluster string, reused bool) {
	reusedStr := "false"
	if reused {
		reusedStr = "true"
	}
	m.TLSSessionReuse.WithLabelValues(cluster, reusedStr).Inc()
}

// RecordCircuitBreakerStateChange records circuit breaker state transitions.
func (m *Metrics) RecordCircuitBreakerStateChange(cluster, endpoint, fromState, toState string) {
	m.CircuitBreakerStateChanges.WithLabelValues(cluster, endpoint, fromState, toState).Inc()
}

// RecordConnectionPoolTimeout records connection pool timeout events.
func (m *Metrics) RecordConnectionPoolTimeout(cluster, endpoint string) {
	m.ConnectionPoolTimeouts.WithLabelValues(cluster, endpoint).Inc()
}

// RecordConnectionPoolError records connection pool errors.
func (m *Metrics) RecordConnectionPoolError(cluster, endpoint, errorType string) {
	m.ConnectionPoolErrors.WithLabelValues(cluster, endpoint, errorType).Inc()
}

// RecordRetryAttempt records retry attempt metrics.
func (m *Metrics) RecordRetryAttempt(cluster, route string, attempt int) {
	m.RetryAttemptsTotal.WithLabelValues(cluster, route, strconv.Itoa(attempt)).Inc()
}

// RecordRetrySuccess records successful retry metrics.
func (m *Metrics) RecordRetrySuccess(cluster, route string) {
	m.RetrySuccessTotal.WithLabelValues(cluster, route).Inc()
}

// RecordRateLimited records when a request is rate-limited.
func (m *Metrics) RecordRateLimited(limiter, route string) {
	m.RateLimitedRequestsTotal.WithLabelValues(limiter, route).Inc()
}

// SetRateLimitTokens sets the current token count for a rate limiter.
func (m *Metrics) SetRateLimitTokens(limiter string, tokens float64) {
	m.RateLimitTokensRemaining.WithLabelValues(limiter).Set(tokens)
}

// RecordHealthCheck records health check metrics.
func (m *Metrics) RecordHealthCheck(cluster, endpoint, checkType string, success bool, duration time.Duration) {
	result := "success"
	if !success {
		result = "failure"
	}
	m.HealthCheckTotal.WithLabelValues(cluster, endpoint, checkType, result).Inc()
	m.HealthCheckDuration.WithLabelValues(cluster, endpoint, checkType).Observe(duration.Seconds())
}

// RecordConfigReload records a configuration reload attempt.
func (m *Metrics) RecordConfigReload(success bool, duration time.Duration) {
	status := "success"
	if !success {
		status = "failure"
	}
	m.ConfigReloads.WithLabelValues(status).Inc()
	m.ConfigReloadDuration.WithLabelValues().Observe(duration.Seconds())
}

// RecordListenerAcceptError records a listener accept error.
func (m *Metrics) RecordListenerAcceptError(listener string) {
	m.ListenerAcceptErrors.WithLabelValues(listener).Inc()
}

// RecordListenerAccepted records a successful connection accept.
func (m *Metrics) RecordListenerAccepted(listener, protocol string) {
	m.ListenerAcceptedTotal.WithLabelValues(listener, protocol).Inc()
}
