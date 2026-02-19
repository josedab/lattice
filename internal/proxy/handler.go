package proxy

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/pkg/types"
)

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

	// Add HSTS header to all proxy responses
	w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")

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

	startTime := time.Now()

	// Create request context
	reqCtx := &types.RequestContext{
		Request:   req,
		StartTime: startTime,
		Metadata:  make(map[string]any),
	}

	// Get route
	routeConfig, action := h.server.router.Route(req)
	if routeConfig == nil {
		http.Error(w, "not found", http.StatusNotFound)
		h.server.metrics.RecordRequest("", "", req.Method, http.StatusNotFound, time.Since(startTime), 0, 0)
		return
	}

	reqCtx.Route = routeConfig

	// Get cluster name
	clusterName := h.server.router.RouteAction(action)
	if clusterName == "" {
		h.server.logger.Error("route has no cluster configured", map[string]any{
			"route": routeConfig.Name,
		})
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}

	// Get cluster
	cl := h.server.clusterManager.GetCluster(clusterName)
	if cl == nil {
		h.server.logger.Error("cluster not found", map[string]any{
			"cluster": clusterName,
			"route":   routeConfig.Name,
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
			"cluster": clusterName,
			"error":   err.Error(),
		})
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}

	// Process request filters
	filterChain := h.server.filterManager.GetChain("default")
	if filterChain != nil {
		status := filterChain.ProcessRequest(req.Context(), reqCtx)
		if status == types.FilterStop {
			if reqCtx.Response != nil {
				h.server.forwarder.WriteResponse(w, reqCtx.Response)
			} else {
				http.Error(w, "request blocked", http.StatusForbidden)
			}
			return
		}
	}

	// Forward request to upstream
	resp, err := h.server.forwarder.ForwardRequest(req, cl, endpoint)
	if err != nil {
		h.server.logger.Error("upstream request failed", map[string]any{
			"cluster":  clusterName,
			"endpoint": endpoint.Addr(),
			"error":    err.Error(),
		})
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	reqCtx.Response = resp

	// Process response filters
	if filterChain != nil {
		filterChain.ProcessResponse(req.Context(), reqCtx)
	}

	// Write response
	h.server.forwarder.CopyResponse(w, resp)

	// Record metrics
	duration := time.Since(startTime)
	h.server.metrics.RecordRequest("", routeConfig.Name, req.Method, resp.StatusCode, duration, req.ContentLength, 0)
	h.server.metrics.RecordUpstreamRequest(clusterName, endpoint.Addr(), resp.StatusCode, duration)
}
