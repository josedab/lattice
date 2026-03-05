package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/config"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// requestIDHeader is the header used to propagate request IDs.
const requestIDHeader = "X-Request-Id"

// generateRequestID returns a random 16-byte hex-encoded request ID.
func generateRequestID() string {
	var buf [16]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

// RequestHandler handles HTTP requests through the proxy.
type RequestHandler struct {
	server *Server
}

// NewRequestHandler creates a new request handler.
func NewRequestHandler(s *Server) *RequestHandler {
	return &RequestHandler{server: s}
}

// ServeHTTP implements http.Handler.
func (h *RequestHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	// Track active connection
	atomic.AddInt64(&h.server.activeConns, 1)
	defer atomic.AddInt64(&h.server.activeConns, -1)

	// Add HSTS header only when request arrived over TLS (RFC 6797)
	if req.TLS != nil {
		w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	}

	// Generate or propagate request ID
	requestID := req.Header.Get(requestIDHeader)
	if requestID == "" {
		requestID = generateRequestID()
	}
	w.Header().Set(requestIDHeader, requestID)
	req.Header.Set(requestIDHeader, requestID)

	// Reject requests if draining
	if h.server.IsDraining() {
		w.Header().Set("Connection", "close")
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}

	// Backpressure: reject if at max concurrency
	if h.server.maxConcurrent != nil {
		select {
		case h.server.maxConcurrent <- struct{}{}:
			defer func() { <-h.server.maxConcurrent }()
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "service overloaded", http.StatusServiceUnavailable)
			return
		}
	}

	// Route gRPC-Web requests to gRPC-Web gateway
	if h.server.grpcWebHandler != nil && isGRPCWebRequest(req) {
		h.server.grpcWebHandler.ServeHTTP(w, req)
		return
	}

	// Route GraphQL requests to GraphQL gateway
	if h.server.graphqlHandler != nil && strings.HasPrefix(req.URL.Path, h.server.graphqlPathPrefix) {
		h.server.graphqlHandler.ServeHTTP(w, req)
		return
	}

	startTime := time.Now()

	// Wrap response writer to track bytes written
	mw := &metricsResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}

	// Start tracing span for this request (propagates parent context from headers)
	var requestSpan trace.Span
	if h.server.tracer != nil {
		var tracedCtx context.Context
		tracedCtx, requestSpan = h.server.tracer.TraceRequest(req.Context(), req)
		req = req.WithContext(tracedCtx)
	}

	// Determine request timeout — use per-route if available, else server default
	reqTimeout := h.server.config.Server.DefaultRequestTimeout
	if reqTimeout == 0 {
		reqTimeout = config.DefaultServerRequestTimeout
	}

	// We'll apply timeout after route matching if there's a per-route timeout
	baseCtx := req.Context()
	ctx, cancel := context.WithTimeout(baseCtx, reqTimeout)
	defer cancel()
	req = req.WithContext(ctx)

	// Create request context
	reqCtx := &types.RequestContext{
		Request:   req,
		StartTime: startTime,
		Metadata:  map[string]any{"request_id": requestID},
	}

	// Get route
	routeConfig, action := h.server.router.Route(req)
	if routeConfig == nil {
		if requestSpan != nil {
			h.server.tracer.EndSpan(requestSpan, http.StatusNotFound, nil)
		}
		http.Error(w, "not found", http.StatusNotFound)
		h.server.metrics.RecordRequest("", "", req.Method, http.StatusNotFound, time.Since(startTime), 0, 0)
		return
	}

	reqCtx.Route = routeConfig

	// Add route and cluster info to tracing span
	if requestSpan != nil {
		requestSpan.SetAttributes(
			attribute.String("lattice.route", routeConfig.Name),
		)
	}

	// Apply per-route request timeout if configured (overrides server default)
	if routeConfig.RequestTimeout > 0 {
		cancel() // cancel the server-level timeout context
		var routeCancel context.CancelFunc
		ctx, routeCancel = context.WithTimeout(baseCtx, routeConfig.RequestTimeout)
		defer routeCancel()
		req = req.WithContext(ctx)
		reqCtx.Request = req
	}

	// Get cluster name
	clusterName := h.server.router.RouteAction(action)
	if clusterName == "" {
		h.server.logger.Error("route has no cluster configured", map[string]any{
			"route":      routeConfig.Name,
			"request_id": requestID,
		})
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}

	// Get cluster
	cl := h.server.clusterManager.GetCluster(clusterName)
	if cl == nil {
		h.server.logger.Error("cluster not found", map[string]any{
			"cluster":    clusterName,
			"route":      routeConfig.Name,
			"request_id": requestID,
		})
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}

	// Select endpoint (use keyed selection for session affinity if configured)
	var endpoint *cluster.Endpoint
	var err error

	clusterConfig := cl.Config()
	if clusterConfig.HashPolicy != nil && cl.SupportsSessionAffinity() {
		hashKey := cluster.ExtractHashKey(req, clusterConfig.HashPolicy)
		endpoint, err = cl.SelectEndpointWithKey(hashKey)
	} else {
		endpoint, err = cl.SelectEndpoint()
	}

	if err != nil {
		h.server.logger.Error("endpoint selection failed", map[string]any{
			"cluster":    clusterName,
			"error":      err.Error(),
			"request_id": requestID,
		})
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}

	// Process request filters — use route-specific chain if configured, else "default"
	chainName := "default"
	if routeConfig.FilterChain != "" {
		chainName = routeConfig.FilterChain
	}
	filterChain := h.server.filterManager.GetChain(chainName)
	if filterChain != nil {
		status := filterChain.ProcessRequest(req.Context(), reqCtx)
		if status == types.FilterStop {
			if reqCtx.Response != nil {
				h.server.forwarder.WriteResponse(mw, reqCtx.Response)
			} else {
				http.Error(mw, "request blocked", http.StatusForbidden)
			}
			return
		}
	}

	// Forward request to upstream (with retry if configured)
	resp, err := h.forwardWithRetry(req, cl, endpoint, routeConfig, requestID)
	if err != nil {
		statusCode := http.StatusBadGateway
		if ctx.Err() == context.DeadlineExceeded {
			statusCode = http.StatusGatewayTimeout
		}
		h.server.logger.Error("upstream request failed", map[string]any{
			"cluster":    clusterName,
			"endpoint":   endpoint.Addr(),
			"error":      err.Error(),
			"request_id": requestID,
		})
		if requestSpan != nil {
			h.server.tracer.EndSpan(requestSpan, statusCode, err)
		}
		http.Error(w, http.StatusText(statusCode), statusCode)
		return
	}
	defer resp.Body.Close()

	reqCtx.Response = resp

	// Process response filters
	if filterChain != nil {
		filterChain.ProcessResponse(req.Context(), reqCtx)
	}

	// Write response
	h.server.forwarder.CopyResponse(mw, resp)

	// Record metrics and end tracing span
	duration := time.Since(startTime)
	h.server.metrics.RecordRequest("", routeConfig.Name, req.Method, resp.StatusCode, duration, req.ContentLength, mw.bytesWritten)
	h.server.metrics.RecordUpstreamRequest(clusterName, endpoint.Addr(), resp.StatusCode, duration)
	if requestSpan != nil {
		requestSpan.SetAttributes(attribute.String("lattice.cluster", clusterName))
		h.server.tracer.EndSpan(requestSpan, resp.StatusCode, nil)
	}
}

// forwardWithRetry forwards a request, retrying on failure per the route's retry policy.
func (h *RequestHandler) forwardWithRetry(
	req *http.Request,
	cl *cluster.Cluster,
	endpoint *cluster.Endpoint,
	routeConfig *types.RouteConfig,
	requestID string,
) (*http.Response, error) {
	resp, err := h.server.forwarder.ForwardRequest(req, cl, endpoint)
	if err == nil && !isRetryableStatus(resp.StatusCode, routeConfig.RetryPolicy) {
		return resp, nil
	}

	// No retry policy or body can't be replayed — return as-is
	if routeConfig.RetryPolicy == nil || routeConfig.RetryPolicy.NumRetries == 0 {
		return resp, err
	}

	// Determine if this is a connection-level failure eligible for retry
	connectFailure := err != nil && isConnectFailure(err) && hasRetryCondition(routeConfig.RetryPolicy, "connect-failure")
	resetFailure := err != nil && isConnectionReset(err) && hasRetryCondition(routeConfig.RetryPolicy, "reset")

	// Only retry safe (idempotent) methods, unless it's a connect-failure or reset
	// (request never reached the server, so any method is safe to retry)
	if !connectFailure && !resetFailure && req.Method != http.MethodGet && req.Method != http.MethodHead {
		return resp, err
	}

	policy := routeConfig.RetryPolicy
	maxRetries := int(policy.NumRetries)
	baseInterval := 25 * time.Millisecond
	maxInterval := 250 * time.Millisecond
	if policy.RetryBackoff != nil {
		if policy.RetryBackoff.BaseInterval > 0 {
			baseInterval = policy.RetryBackoff.BaseInterval
		}
		if policy.RetryBackoff.MaxInterval > 0 {
			maxInterval = policy.RetryBackoff.MaxInterval
		}
	}

	for attempt := 0; attempt < maxRetries; attempt++ {
		if req.Context().Err() != nil {
			if resp != nil {
				resp.Body.Close()
			}
			return nil, req.Context().Err()
		}

		// Close previous response body if retrying a status code
		if resp != nil {
			resp.Body.Close()
		}

		// Exponential backoff
		backoff := baseInterval * (1 << uint(attempt))
		if backoff > maxInterval {
			backoff = maxInterval
		}
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		}

		// Try a different endpoint if available
		newEndpoint, selectErr := cl.SelectEndpoint()
		if selectErr == nil {
			endpoint = newEndpoint
		}

		resp, err = h.server.forwarder.ForwardRequest(req, cl, endpoint)
		if err == nil && !isRetryableStatus(resp.StatusCode, policy) {
			return resp, nil
		}
	}

	return resp, err
}

// isRetryableStatus checks if a response status code should trigger a retry.
func isRetryableStatus(statusCode int, policy *types.RetryPolicy) bool {
	if policy == nil || len(policy.RetryOn) == 0 {
		return false
	}
	for _, condition := range policy.RetryOn {
		switch condition {
		case "5xx":
			if statusCode >= 500 && statusCode < 600 {
				return true
			}
		case "gateway-error":
			if statusCode == 502 || statusCode == 503 || statusCode == 504 {
				return true
			}
		case "reset":
			// Reset retries are handled via isConnectFailure for connection-level resets;
			// at the status code level, 502 is the closest proxy indicator.
			if statusCode == 502 {
				return true
			}
		case "retriable-status-codes":
			for _, code := range policy.RetriableStatusCodes {
				if statusCode == code {
					return true
				}
			}
		}
	}
	return false
}

// isConnectFailure returns true if the error represents a connection-level failure
// (dial error, DNS resolution failure, connection refused, etc.).
func isConnectFailure(err error) bool {
	if err == nil {
		return false
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	// Check for common connection error messages as a fallback
	msg := err.Error()
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "dial tcp") ||
		strings.Contains(msg, "connect:") ||
		strings.Contains(msg, "i/o timeout")
}

// isConnectionReset returns true if the error indicates the connection was reset by the peer.
func isConnectionReset(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset")
}

// hasRetryCondition checks if a retry policy includes a specific condition.
func hasRetryCondition(policy *types.RetryPolicy, condition string) bool {
	if policy == nil {
		return false
	}
	for _, c := range policy.RetryOn {
		if c == condition {
			return true
		}
	}
	return false
}

// isGRPCWebRequest returns true if the request uses a gRPC-Web content type.
func isGRPCWebRequest(req *http.Request) bool {
	ct := req.Header.Get("Content-Type")
	return strings.HasPrefix(ct, "application/grpc-web") ||
		strings.HasPrefix(ct, "application/grpc-web+proto") ||
		strings.HasPrefix(ct, "application/grpc-web-text")
}

// metricsResponseWriter wraps http.ResponseWriter to track bytes written.
type metricsResponseWriter struct {
	http.ResponseWriter
	bytesWritten int64
	statusCode   int
}

func (w *metricsResponseWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytesWritten += int64(n)
	return n, err
}

func (w *metricsResponseWriter) WriteHeader(statusCode int) {
	w.statusCode = statusCode
	w.ResponseWriter.WriteHeader(statusCode)
}
