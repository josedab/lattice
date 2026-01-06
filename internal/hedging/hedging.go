// Package hedging implements request hedging for reducing tail latency.
// Hedging sends duplicate requests to multiple backends and uses the first
// response that arrives, canceling any in-flight requests.
package hedging

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Common errors
var (
	ErrAllRequestsFailed = errors.New("all hedged requests failed")
	ErrNoBackends        = errors.New("no backends available")
	ErrHedgingDisabled   = errors.New("hedging is disabled")
)

// Policy defines when and how to hedge requests.
type Policy struct {
	// Enabled controls whether hedging is active
	Enabled bool

	// MaxConcurrentRequests is the maximum number of concurrent hedged requests
	MaxConcurrentRequests int

	// HedgeDelay is the time to wait before sending the first hedged request
	HedgeDelay time.Duration

	// HedgeOnTimeout hedges if the request hasn't completed by the timeout
	HedgeOnTimeout bool

	// HedgeOnError hedges if the primary request returns an error
	HedgeOnError bool

	// AllowedMethods lists HTTP methods that can be hedged (empty = all safe methods)
	AllowedMethods []string

	// MaxPendingRequests limits the number of pending hedged requests
	MaxPendingRequests int

	// Budget limits hedging to a percentage of normal traffic
	HedgingBudget float64
}

// DefaultPolicy returns a sensible default hedging policy.
func DefaultPolicy() *Policy {
	return &Policy{
		Enabled:               true,
		MaxConcurrentRequests: 2,
		HedgeDelay:            10 * time.Millisecond,
		HedgeOnTimeout:        true,
		HedgeOnError:          true,
		AllowedMethods:        []string{"GET", "HEAD", "OPTIONS"},
		MaxPendingRequests:    100,
		HedgingBudget:         0.1, // 10% budget
	}
}

// Backend represents a target for hedged requests.
type Backend interface {
	// Do executes the request and returns a response
	Do(ctx context.Context, req *http.Request) (*http.Response, error)

	// ID returns a unique identifier for the backend
	ID() string
}

// Hedger manages hedged request execution.
type Hedger struct {
	policy  *Policy
	mu      sync.RWMutex
	stats   Stats
	statsMu sync.RWMutex

	// Rate limiting for hedging budget
	requestCount int64
	hedgedCount  int64

	// Pending request tracking
	pendingRequests int64
}

// Stats contains hedging statistics.
type Stats struct {
	TotalRequests       int64
	HedgedRequests      int64
	WonByHedge          int64 // Times a hedged request finished first
	WonByPrimary        int64 // Times the primary request finished first
	AllFailed           int64
	LatencySavedNs      int64 // Estimated latency saved by hedging
	HedgeBudgetExceeded int64
}

// NewHedger creates a new hedger with the given policy.
func NewHedger(policy *Policy) *Hedger {
	if policy == nil {
		policy = DefaultPolicy()
	}
	return &Hedger{
		policy: policy,
	}
}

// Policy returns the current hedging policy.
func (h *Hedger) Policy() *Policy {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.policy
}

// SetPolicy updates the hedging policy.
func (h *Hedger) SetPolicy(policy *Policy) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.policy = policy
}

// Stats returns current hedging statistics.
func (h *Hedger) Stats() Stats {
	h.statsMu.RLock()
	defer h.statsMu.RUnlock()
	return h.stats
}

// ResetStats resets all statistics.
func (h *Hedger) ResetStats() {
	h.statsMu.Lock()
	defer h.statsMu.Unlock()
	h.stats = Stats{}
	atomic.StoreInt64(&h.requestCount, 0)
	atomic.StoreInt64(&h.hedgedCount, 0)
}

// CanHedge checks if the request can be hedged based on the policy.
func (h *Hedger) CanHedge(req *http.Request) bool {
	h.mu.RLock()
	policy := h.policy
	h.mu.RUnlock()

	if !policy.Enabled {
		return false
	}

	// Check method
	if len(policy.AllowedMethods) > 0 {
		allowed := false
		for _, m := range policy.AllowedMethods {
			if m == req.Method {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}

	// Check pending requests limit
	pending := atomic.LoadInt64(&h.pendingRequests)
	if pending >= int64(policy.MaxPendingRequests) {
		return false
	}

	// Check hedging budget
	total := atomic.LoadInt64(&h.requestCount)
	hedged := atomic.LoadInt64(&h.hedgedCount)
	if total > 0 && float64(hedged)/float64(total) > policy.HedgingBudget {
		h.statsMu.Lock()
		h.stats.HedgeBudgetExceeded++
		h.statsMu.Unlock()
		return false
	}

	return true
}

// Result holds the result of a hedged request.
type Result struct {
	Response  *http.Response
	Error     error
	BackendID string
	Duration  time.Duration
	IsHedge   bool
}

// Execute sends a hedged request to multiple backends.
func (h *Hedger) Execute(ctx context.Context, req *http.Request, backends []Backend) (*Result, error) {
	if len(backends) == 0 {
		return nil, ErrNoBackends
	}

	h.mu.RLock()
	policy := h.policy
	h.mu.RUnlock()

	if !policy.Enabled {
		return nil, ErrHedgingDisabled
	}

	atomic.AddInt64(&h.requestCount, 1)
	h.statsMu.Lock()
	h.stats.TotalRequests++
	h.statsMu.Unlock()

	atomic.AddInt64(&h.pendingRequests, 1)
	defer atomic.AddInt64(&h.pendingRequests, -1)

	// Determine how many requests to send
	numRequests := min(len(backends), policy.MaxConcurrentRequests)

	// Create context for cancellation
	hedgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Result channel
	results := make(chan *Result, numRequests)
	var wg sync.WaitGroup

	startTime := time.Now()

	// Send primary request
	wg.Add(1)
	go func() {
		defer wg.Done()
		h.sendRequest(hedgeCtx, req, backends[0], results, false, startTime)
	}()

	// Schedule hedged requests
	for i := 1; i < numRequests; i++ {
		backendIdx := i
		delay := time.Duration(i) * policy.HedgeDelay

		wg.Add(1)
		go func() {
			defer wg.Done()

			// Wait for delay or context cancellation
			select {
			case <-hedgeCtx.Done():
				return
			case <-time.After(delay):
				atomic.AddInt64(&h.hedgedCount, 1)
				h.statsMu.Lock()
				h.stats.HedgedRequests++
				h.statsMu.Unlock()

				h.sendRequest(hedgeCtx, req, backends[backendIdx], results, true, startTime)
			}
		}()
	}

	// Wait for first successful result or all failures
	var result *Result
	var firstResponseTime time.Duration
	successCount := 0
	errorCount := 0

	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		if res.Error == nil && isSuccessfulResponse(res.Response) {
			if result == nil {
				// First successful response
				result = res
				firstResponseTime = res.Duration
				cancel() // Cancel other requests

				// Track who won
				h.statsMu.Lock()
				if res.IsHedge {
					h.stats.WonByHedge++
				} else {
					h.stats.WonByPrimary++
				}
				h.statsMu.Unlock()
			} else {
				// Close body of later responses
				if res.Response != nil && res.Response.Body != nil {
					res.Response.Body.Close()
				}

				// Calculate latency saved
				if res.IsHedge && res.Duration > firstResponseTime {
					saved := res.Duration - firstResponseTime
					h.statsMu.Lock()
					h.stats.LatencySavedNs += int64(saved)
					h.statsMu.Unlock()
				}
			}
			successCount++
		} else {
			errorCount++
			if res.Response != nil && res.Response.Body != nil {
				res.Response.Body.Close()
			}
		}
	}

	if result == nil {
		h.statsMu.Lock()
		h.stats.AllFailed++
		h.statsMu.Unlock()
		return nil, ErrAllRequestsFailed
	}

	return result, nil
}

// sendRequest sends a single request to a backend.
func (h *Hedger) sendRequest(ctx context.Context, req *http.Request, backend Backend, results chan<- *Result, isHedge bool, startTime time.Time) {
	// Clone request for hedging
	clonedReq := cloneRequest(ctx, req)

	resp, err := backend.Do(ctx, clonedReq)
	duration := time.Since(startTime)

	select {
	case results <- &Result{
		Response:  resp,
		Error:     err,
		BackendID: backend.ID(),
		Duration:  duration,
		IsHedge:   isHedge,
	}:
	case <-ctx.Done():
		// Context cancelled, close response if any
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
	}
}

// cloneRequest creates a copy of the request for hedging.
func cloneRequest(ctx context.Context, req *http.Request) *http.Request {
	// Create new request with context
	cloned := req.Clone(ctx)

	// For requests with body, we need to handle carefully
	// Since we're hedging, we assume idempotent requests with no body
	// or GetBody is set
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err == nil {
			cloned.Body = body
		}
	}

	return cloned
}

// isSuccessfulResponse checks if a response is successful.
func isSuccessfulResponse(resp *http.Response) bool {
	if resp == nil {
		return false
	}
	return resp.StatusCode >= 200 && resp.StatusCode < 500
}

// HTTPBackend wraps an http.Client as a Backend.
type HTTPBackend struct {
	id     string
	client *http.Client
	url    string
}

// NewHTTPBackend creates a new HTTP backend.
func NewHTTPBackend(id, url string, client *http.Client) *HTTPBackend {
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPBackend{
		id:     id,
		client: client,
		url:    url,
	}
}

// ID returns the backend identifier.
func (b *HTTPBackend) ID() string {
	return b.id
}

// Do executes the request.
func (b *HTTPBackend) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	// Update URL if needed
	if b.url != "" && req.URL != nil {
		req.URL.Host = b.url
	}
	return b.client.Do(req.WithContext(ctx))
}

// FuncBackend wraps a function as a Backend.
type FuncBackend struct {
	id string
	fn func(context.Context, *http.Request) (*http.Response, error)
}

// NewFuncBackend creates a backend from a function.
func NewFuncBackend(id string, fn func(context.Context, *http.Request) (*http.Response, error)) *FuncBackend {
	return &FuncBackend{id: id, fn: fn}
}

// ID returns the backend identifier.
func (b *FuncBackend) ID() string {
	return b.id
}

// Do executes the request.
func (b *FuncBackend) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	return b.fn(ctx, req)
}

// Middleware provides HTTP middleware for hedging.
type Middleware struct {
	hedger   *Hedger
	selector BackendSelector
}

// BackendSelector selects backends for hedging.
type BackendSelector interface {
	// Select returns backends for the given request
	Select(req *http.Request) []Backend
}

// NewMiddleware creates hedging middleware.
func NewMiddleware(hedger *Hedger, selector BackendSelector) *Middleware {
	return &Middleware{
		hedger:   hedger,
		selector: selector,
	}
}

// Wrap wraps an http.Handler with hedging support.
func (m *Middleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check if hedging is applicable
		if !m.hedger.CanHedge(r) {
			next.ServeHTTP(w, r)
			return
		}

		backends := m.selector.Select(r)
		if len(backends) == 0 {
			next.ServeHTTP(w, r)
			return
		}

		result, err := m.hedger.Execute(r.Context(), r, backends)
		if err != nil {
			// Fallback to normal handling
			next.ServeHTTP(w, r)
			return
		}

		// Write the hedged response
		copyResponse(w, result.Response)
	})
}

// copyResponse copies a response to a ResponseWriter.
func copyResponse(w http.ResponseWriter, resp *http.Response) {
	if resp == nil {
		http.Error(w, "No response", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// Copy headers
	for key, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}

	// Write status
	w.WriteHeader(resp.StatusCode)

	// Copy body
	io.Copy(w, resp.Body)
}

// min returns the minimum of two ints.
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
