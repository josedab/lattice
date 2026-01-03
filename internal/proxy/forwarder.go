package proxy

import (
	"fmt"
	"io"
	"net/http"

	"github.com/lattice-proxy/lattice/internal/cluster"
)

// Forwarder handles forwarding requests to upstream servers.
type Forwarder struct {
	httpClients *cluster.HTTPClientPool
	logger      Logger
}

// Logger interface for logging operations.
type Logger interface {
	Error(msg string, fields ...map[string]any)
}

// NewForwarder creates a new forwarder.
func NewForwarder(clients *cluster.HTTPClientPool, logger Logger) *Forwarder {
	return &Forwarder{
		httpClients: clients,
		logger:      logger,
	}
}

// ForwardRequest forwards a request to an upstream endpoint.
func (f *Forwarder) ForwardRequest(req *http.Request, cl *cluster.Cluster, endpoint *cluster.Endpoint) (*http.Response, error) {
	// Create upstream request
	upstreamURL := fmt.Sprintf("http://%s%s", endpoint.Addr(), req.URL.Path)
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

	// Add forwarding headers
	upstreamReq.Header.Set("X-Forwarded-For", req.RemoteAddr)
	upstreamReq.Header.Set("X-Forwarded-Host", req.Host)
	upstreamReq.Header.Set("X-Forwarded-Proto", "http")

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

// WriteResponse writes an http.Response to the ResponseWriter.
func (f *Forwarder) WriteResponse(w http.ResponseWriter, resp *http.Response) {
	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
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
	// Copy response headers
	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	// Copy response body
	if _, err := io.Copy(w, resp.Body); err != nil {
		f.logger.Error("error writing response body", map[string]any{
			"error": err.Error(),
		})
	}
}
