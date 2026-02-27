package proxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/internal/observability"
)

// hopByHopHeaders are headers that MUST NOT be forwarded per RFC 7230 §6.1.
// These are connection-specific and not meant for the upstream.
var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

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
	scheme := "http"
	if cl.UseTLS() {
		scheme = "https"
	}

	upstreamURL := fmt.Sprintf("%s://%s%s", scheme, endpoint.Addr(), req.URL.Path)
	if req.URL.RawQuery != "" {
		upstreamURL += "?" + req.URL.RawQuery
	}

	upstreamReq, err := http.NewRequestWithContext(req.Context(), req.Method, upstreamURL, req.Body)
	if err != nil {
		return nil, err
	}

	// Copy headers, filtering out hop-by-hop headers (RFC 7230 §6.1)
	copyRequestHeaders(upstreamReq.Header, req.Header)

	// Set forwarding headers
	setForwardingHeaders(upstreamReq, req)

	// Start upstream tracing span
	if f.tracer != nil {
		var upstreamSpanCtx context.Context
		upstreamSpanCtx, upstreamSpan := f.tracer.TraceUpstreamRequest(req.Context(), cl.Config().Name, endpoint.Addr(), upstreamReq)
		upstreamReq = upstreamReq.WithContext(upstreamSpanCtx)
		defer upstreamSpan.End()
	}

	endpoint.IncrementActive()
	defer endpoint.DecrementActive()

	client := f.httpClients.GetClient(cl)
	resp, err := client.Do(upstreamReq)
	if err != nil {
		endpoint.RecordFailure()
		return nil, err
	}

	return resp, nil
}

// copyRequestHeaders copies request headers, filtering hop-by-hop headers.
func copyRequestHeaders(dst, src http.Header) {
	for k, vv := range src {
		if hopByHopHeaders[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

// setForwardingHeaders sets standard proxy forwarding headers on the upstream request.
func setForwardingHeaders(upstream *http.Request, original *http.Request) {
	clientIP, clientPort := extractClientAddr(original.RemoteAddr)

	// X-Forwarded-For: append client IP to existing chain
	if prior := original.Header.Get("X-Forwarded-For"); prior != "" {
		upstream.Header.Set("X-Forwarded-For", prior+", "+clientIP)
	} else {
		upstream.Header.Set("X-Forwarded-For", clientIP)
	}

	upstream.Header.Set("X-Forwarded-Host", original.Host)

	proto := "http"
	if original.TLS != nil {
		proto = "https"
	}
	upstream.Header.Set("X-Forwarded-Proto", proto)

	if clientPort != "" {
		upstream.Header.Set("X-Forwarded-Port", clientPort)
	}

	// Via header per RFC 7230 §5.7.1
	protoVersion := "1.1"
	if original.ProtoMajor == 2 {
		protoVersion = "2.0"
	}
	via := fmt.Sprintf("%s lattice", protoVersion)
	if priorVia := original.Header.Get("Via"); priorVia != "" {
		via = priorVia + ", " + via
	}
	upstream.Header.Set("Via", via)
}

// extractClientAddr splits a RemoteAddr (ip:port or [ip]:port) into IP and port.
func extractClientAddr(remoteAddr string) (ip, port string) {
	host, p, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		// RemoteAddr may not have a port (e.g., Unix socket)
		return strings.TrimSpace(remoteAddr), ""
	}
	return host, p
}

// copyResponseHeaders copies upstream response headers, filtering hop-by-hop headers.
func copyResponseHeaders(dst http.ResponseWriter, src *http.Response) {
	for k, vv := range src.Header {
		if hopByHopHeaders[http.CanonicalHeaderKey(k)] {
			continue
		}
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

	if _, err := io.Copy(w, resp.Body); err != nil {
		f.logger.Error("error writing response body", map[string]any{
			"error": err.Error(),
		})
	}
}
