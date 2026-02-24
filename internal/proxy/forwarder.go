package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
)

// Forwarder handles forwarding requests to upstream servers.
type Forwarder struct {
	httpClients *cluster.HTTPClientPool
	logger      Logger
	tracer      *observability.Tracer
}

// Logger interface for logging operations.
type Logger interface {
	Error(msg string, fields ...map[string]any)
}

// NewForwarder creates a new forwarder.
func NewForwarder(clients *cluster.HTTPClientPool, logger Logger, tracer *observability.Tracer) *Forwarder {
	return &Forwarder{
		httpClients: clients,
		logger:      logger,
		tracer:      tracer,
	}
}

// ForwardRequest forwards a request to an upstream endpoint.
func (f *Forwarder) ForwardRequest(req *http.Request, cl *cluster.Cluster, endpoint *cluster.Endpoint) (*http.Response, error) {
	// Determine upstream protocol based on cluster TLS configuration
	scheme := "http"
	if cl.UseTLS() {
		scheme = "https"
	}

	// Create upstream request
	upstreamURL := fmt.Sprintf("%s://%s%s", scheme, endpoint.Addr(), req.URL.Path)
	if req.URL.RawQuery != "" {
		upstreamURL += "?" + req.URL.RawQuery
	}

	upstreamReq, err := http.NewRequestWithContext(req.Context(), req.Method, upstreamURL, req.Body)
	if err != nil {
		return nil, err
	}

	// Copy headers
	for k, vv := range req.Header {
		for _, v := range vv {
			upstreamReq.Header.Add(k, v)
		}
	}

	// Determine the incoming protocol for X-Forwarded-Proto
	incomingProto := "http"
	if req.TLS != nil {
		incomingProto = "https"
	}

	// Add forwarding headers
	upstreamReq.Header.Set("X-Forwarded-For", req.RemoteAddr)
	upstreamReq.Header.Set("X-Forwarded-Host", req.Host)
	upstreamReq.Header.Set("X-Forwarded-Proto", incomingProto)

	// Start upstream tracing span and inject trace context into outgoing headers
	if f.tracer != nil {
		var upstreamSpanCtx context.Context
		upstreamSpanCtx, upstreamSpan := f.tracer.TraceUpstreamRequest(req.Context(), cl.Config().Name, endpoint.Addr(), upstreamReq)
		upstreamReq = upstreamReq.WithContext(upstreamSpanCtx)
		defer upstreamSpan.End()
	}

	// Track active request
	endpoint.IncrementActive()
	defer endpoint.DecrementActive()

	// Get HTTP client
	client := f.httpClients.GetClient(cl)

	// Make request
	resp, err := client.Do(upstreamReq)
	if err != nil {
		endpoint.RecordFailure()
		return nil, err
	}

	return resp, nil
}

// copyResponseHeaders copies all response headers to the ResponseWriter.
func copyResponseHeaders(dst http.ResponseWriter, src *http.Response) {
	for k, vv := range src.Header {
		for _, v := range vv {
			dst.Header().Add(k, v)
		}
	}
}

// WriteResponse writes an http.Response to the ResponseWriter.
func (f *Forwarder) WriteResponse(w http.ResponseWriter, resp *http.Response) {
	copyResponseHeaders(w, resp)
	w.WriteHeader(resp.StatusCode)
	if resp.Body != nil {
		if _, err := io.Copy(w, resp.Body); err != nil {
			f.logger.Error("error writing filter response body", map[string]any{
				"error": err.Error(),
			})
		}
		resp.Body.Close()
	}
}

// CopyResponse copies the response headers and body to the ResponseWriter.
func (f *Forwarder) CopyResponse(w http.ResponseWriter, resp *http.Response) {
	copyResponseHeaders(w, resp)
	w.WriteHeader(resp.StatusCode)

	// Copy response body
	if _, err := io.Copy(w, resp.Body); err != nil {
		f.logger.Error("error writing response body", map[string]any{
			"error": err.Error(),
		})
	}
}
