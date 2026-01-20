// Package mirror provides request shadowing and mirroring capabilities for Lattice.
// It enables duplicating traffic to shadow services for testing without affecting
// production traffic.
package mirror

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// MirrorMode defines how traffic is mirrored.
type MirrorMode string

const (
	ModeFireAndForget MirrorMode = "fire_and_forget" // Send and don't wait
	ModeAsync         MirrorMode = "async"           // Send async, collect response
	ModeSync          MirrorMode = "sync"            // Wait for shadow response (testing only)
	ModePercentage    MirrorMode = "percentage"      // Mirror a percentage of traffic
)

// CompareMode defines how to compare responses.
type CompareMode string

const (
	CompareNone       CompareMode = "none"        // No comparison
	CompareStatus     CompareMode = "status"      // Compare status codes only
	CompareHeaders    CompareMode = "headers"     // Compare status + headers
	CompareBody       CompareMode = "body"        // Compare full response
	CompareCustom     CompareMode = "custom"      // Custom comparison function
)

// MirrorConfig configures the mirror.
type MirrorConfig struct {
	Mode              MirrorMode
	CompareMode       CompareMode
	ShadowCluster     string
	Percentage        float64 // For ModePercentage (0-100)
	Timeout           time.Duration
	MaxBodySize       int64
	IgnoreHeaders     []string
	SamplingRate      float64 // For diff collection (0-1)
	QueueSize         int
	Workers           int
	RetryCount        int
	RetryDelay        time.Duration
}

// DefaultMirrorConfig returns sensible defaults.
func DefaultMirrorConfig() *MirrorConfig {
	return &MirrorConfig{
		Mode:          ModeFireAndForget,
		CompareMode:   CompareStatus,
		Percentage:    100,
		Timeout:       5 * time.Second,
		MaxBodySize:   1 << 20, // 1MB
		IgnoreHeaders: []string{"Date", "X-Request-Id", "X-Trace-Id"},
		SamplingRate:  0.1,
		QueueSize:     10000,
		Workers:       10,
		RetryCount:    0,
		RetryDelay:    100 * time.Millisecond,
	}
}

// Mirror handles request shadowing.
type Mirror struct {
	config     *MirrorConfig
	client     *http.Client
	queue      chan *mirrorRequest
	stats      *MirrorStats
	diffs      *DiffStore
	comparator ResponseComparator
	mu         sync.RWMutex
	running    atomic.Bool
	wg         sync.WaitGroup
}

// MirrorStats tracks mirror statistics.
type MirrorStats struct {
	TotalRequests     atomic.Int64
	MirroredRequests  atomic.Int64
	SuccessfulMirrors atomic.Int64
	FailedMirrors     atomic.Int64
	Timeouts          atomic.Int64
	QueueDropped      atomic.Int64
	StatusMismatches  atomic.Int64
	HeaderMismatches  atomic.Int64
	BodyMismatches    atomic.Int64
	AvgLatencyMicros  atomic.Int64
	TotalLatencyMicros atomic.Int64
}

// mirrorRequest represents a request to be mirrored.
type mirrorRequest struct {
	original     *http.Request
	body         []byte
	primaryResp  *CapturedResponse
	timestamp    time.Time
	retryCount   int
}

// CapturedResponse holds a captured HTTP response.
type CapturedResponse struct {
	StatusCode int               `json:"status_code"`
	Headers    http.Header       `json:"headers"`
	Body       []byte            `json:"body"`
	Latency    time.Duration     `json:"latency"`
	Error      string            `json:"error,omitempty"`
}

// DiffResult contains the comparison between primary and shadow.
type DiffResult struct {
	ID             string            `json:"id"`
	Timestamp      time.Time         `json:"timestamp"`
	Request        RequestSummary    `json:"request"`
	Primary        *CapturedResponse `json:"primary"`
	Shadow         *CapturedResponse `json:"shadow"`
	StatusMatch    bool              `json:"status_match"`
	HeadersMatch   bool              `json:"headers_match"`
	BodyMatch      bool              `json:"body_match"`
	HeaderDiffs    []HeaderDiff      `json:"header_diffs,omitempty"`
	BodyDiff       string            `json:"body_diff,omitempty"`
}

// RequestSummary contains request information.
type RequestSummary struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
}

// HeaderDiff represents a header difference.
type HeaderDiff struct {
	Name          string `json:"name"`
	PrimaryValue  string `json:"primary_value"`
	ShadowValue   string `json:"shadow_value"`
}

// ResponseComparator compares responses.
type ResponseComparator interface {
	Compare(primary, shadow *CapturedResponse) *DiffResult
}

// DiffStore stores comparison results.
type DiffStore struct {
	diffs    []*DiffResult
	maxSize  int
	mu       sync.RWMutex
}

// NewMirror creates a new mirror.
func NewMirror(config *MirrorConfig) *Mirror {
	if config == nil {
		config = DefaultMirrorConfig()
	}

	m := &Mirror{
		config: config,
		client: &http.Client{
			Timeout: config.Timeout,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		queue: make(chan *mirrorRequest, config.QueueSize),
		stats: &MirrorStats{},
		diffs: &DiffStore{
			diffs:   make([]*DiffResult, 0, 1000),
			maxSize: 1000,
		},
	}

	m.comparator = &DefaultComparator{
		mode:          config.CompareMode,
		ignoreHeaders: config.IgnoreHeaders,
	}

	return m
}

// Start starts the mirror workers.
func (m *Mirror) Start(ctx context.Context) error {
	if m.running.Swap(true) {
		return fmt.Errorf("mirror already running")
	}

	for i := 0; i < m.config.Workers; i++ {
		m.wg.Add(1)
		go m.worker(ctx)
	}

	return nil
}

// Stop stops the mirror.
func (m *Mirror) Stop() error {
	if !m.running.Swap(false) {
		return fmt.Errorf("mirror not running")
	}

	close(m.queue)
	m.wg.Wait()

	return nil
}

// Mirror duplicates a request to the shadow cluster.
func (m *Mirror) Mirror(req *http.Request, primaryResp *CapturedResponse) error {
	m.stats.TotalRequests.Add(1)

	// Check percentage
	if m.config.Mode == ModePercentage {
		if !m.shouldMirror() {
			return nil
		}
	}

	// Read and buffer body
	var body []byte
	if req.Body != nil {
		var err error
		body, err = io.ReadAll(io.LimitReader(req.Body, m.config.MaxBodySize))
		if err != nil {
			m.stats.FailedMirrors.Add(1)
			return fmt.Errorf("reading request body: %w", err)
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
	}

	mr := &mirrorRequest{
		original:    req.Clone(context.Background()),
		body:        body,
		primaryResp: primaryResp,
		timestamp:   time.Now(),
	}

	if m.config.Mode == ModeSync {
		return m.mirrorSync(mr)
	}

	// Async modes
	select {
	case m.queue <- mr:
		m.stats.MirroredRequests.Add(1)
	default:
		m.stats.QueueDropped.Add(1)
		return fmt.Errorf("mirror queue full")
	}

	return nil
}

// shouldMirror determines if a request should be mirrored based on percentage.
func (m *Mirror) shouldMirror() bool {
	// Use atomic counter for simple percentage-based sampling
	count := m.stats.TotalRequests.Load()
	return float64(count%100) < m.config.Percentage
}

// worker processes mirrored requests.
func (m *Mirror) worker(ctx context.Context) {
	defer m.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case mr, ok := <-m.queue:
			if !ok {
				return
			}
			m.processMirrorRequest(mr)
		}
	}
}

// processMirrorRequest sends a mirrored request.
func (m *Mirror) processMirrorRequest(mr *mirrorRequest) {
	start := time.Now()

	// Create shadow request
	shadowReq, err := m.createShadowRequest(mr)
	if err != nil {
		m.stats.FailedMirrors.Add(1)
		return
	}

	// Send to shadow
	var shadowResp *CapturedResponse
	for attempt := 0; attempt <= m.config.RetryCount; attempt++ {
		shadowResp, err = m.sendRequest(shadowReq)
		if err == nil {
			break
		}
		if attempt < m.config.RetryCount {
			time.Sleep(m.config.RetryDelay)
		}
	}

	latency := time.Since(start)
	m.stats.TotalLatencyMicros.Add(latency.Microseconds())

	if err != nil {
		m.stats.FailedMirrors.Add(1)
		if shadowResp == nil {
			shadowResp = &CapturedResponse{Error: err.Error()}
		}
	} else {
		m.stats.SuccessfulMirrors.Add(1)
	}

	shadowResp.Latency = latency

	// Compare responses
	if m.config.CompareMode != CompareNone && mr.primaryResp != nil {
		diff := m.comparator.Compare(mr.primaryResp, shadowResp)
		if diff != nil {
			diff.Request = RequestSummary{
				Method: mr.original.Method,
				URL:    mr.original.URL.String(),
			}
			m.recordDiff(diff)
		}
	}

	// Update average latency
	total := m.stats.MirroredRequests.Load()
	if total > 0 {
		avgLatency := m.stats.TotalLatencyMicros.Load() / total
		m.stats.AvgLatencyMicros.Store(avgLatency)
	}
}

// createShadowRequest creates the shadow request.
func (m *Mirror) createShadowRequest(mr *mirrorRequest) (*http.Request, error) {
	var body io.Reader
	if mr.body != nil {
		body = bytes.NewReader(mr.body)
	}

	// Modify URL to point to shadow cluster
	shadowURL := m.config.ShadowCluster + mr.original.URL.Path
	if mr.original.URL.RawQuery != "" {
		shadowURL += "?" + mr.original.URL.RawQuery
	}

	req, err := http.NewRequest(mr.original.Method, shadowURL, body)
	if err != nil {
		return nil, err
	}

	// Copy headers
	for k, v := range mr.original.Header {
		req.Header[k] = v
	}

	// Mark as mirrored request
	req.Header.Set("X-Mirror-Request", "true")
	req.Header.Set("X-Mirror-Original-Host", mr.original.Host)
	req.Header.Set("X-Mirror-Timestamp", mr.timestamp.Format(time.RFC3339Nano))

	return req, nil
}

// sendRequest sends the shadow request.
func (m *Mirror) sendRequest(req *http.Request) (*CapturedResponse, error) {
	ctx, cancel := context.WithTimeout(req.Context(), m.config.Timeout)
	defer cancel()

	req = req.WithContext(ctx)

	resp, err := m.client.Do(req)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			m.stats.Timeouts.Add(1)
		}
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, m.config.MaxBodySize))
	if err != nil {
		return nil, err
	}

	return &CapturedResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header,
		Body:       body,
	}, nil
}

// mirrorSync performs synchronous mirroring.
func (m *Mirror) mirrorSync(mr *mirrorRequest) error {
	m.stats.MirroredRequests.Add(1)

	shadowReq, err := m.createShadowRequest(mr)
	if err != nil {
		m.stats.FailedMirrors.Add(1)
		return err
	}

	start := time.Now()
	shadowResp, err := m.sendRequest(shadowReq)
	latency := time.Since(start)

	if err != nil {
		m.stats.FailedMirrors.Add(1)
		return err
	}

	m.stats.SuccessfulMirrors.Add(1)
	shadowResp.Latency = latency

	// Compare responses
	if m.config.CompareMode != CompareNone && mr.primaryResp != nil {
		diff := m.comparator.Compare(mr.primaryResp, shadowResp)
		if diff != nil {
			diff.Request = RequestSummary{
				Method: mr.original.Method,
				URL:    mr.original.URL.String(),
			}
			m.recordDiff(diff)
		}
	}

	return nil
}

// recordDiff records a comparison difference.
func (m *Mirror) recordDiff(diff *DiffResult) {
	// Check if we should sample this diff
	if m.config.SamplingRate < 1.0 {
		count := m.stats.MirroredRequests.Load()
		if float64(count%100)/100 >= m.config.SamplingRate {
			return
		}
	}

	m.diffs.Add(diff)

	// Update stats
	if !diff.StatusMatch {
		m.stats.StatusMismatches.Add(1)
	}
	if !diff.HeadersMatch {
		m.stats.HeaderMismatches.Add(1)
	}
	if !diff.BodyMatch {
		m.stats.BodyMismatches.Add(1)
	}
}

// GetStats returns mirror statistics.
func (m *Mirror) GetStats() *MirrorStats {
	return m.stats
}

// GetDiffs returns recorded differences.
func (m *Mirror) GetDiffs() []*DiffResult {
	return m.diffs.GetAll()
}

// ClearDiffs clears recorded differences.
func (m *Mirror) ClearDiffs() {
	m.diffs.Clear()
}

// SetComparator sets a custom comparator.
func (m *Mirror) SetComparator(c ResponseComparator) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.comparator = c
}

// Add adds a diff result.
func (ds *DiffStore) Add(diff *DiffResult) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	diff.ID = generateDiffID(diff)
	diff.Timestamp = time.Now()

	if len(ds.diffs) >= ds.maxSize {
		// Remove oldest
		ds.diffs = ds.diffs[1:]
	}
	ds.diffs = append(ds.diffs, diff)
}

// GetAll returns all diffs.
func (ds *DiffStore) GetAll() []*DiffResult {
	ds.mu.RLock()
	defer ds.mu.RUnlock()

	result := make([]*DiffResult, len(ds.diffs))
	copy(result, ds.diffs)
	return result
}

// Clear clears all diffs.
func (ds *DiffStore) Clear() {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.diffs = ds.diffs[:0]
}

// Count returns number of stored diffs.
func (ds *DiffStore) Count() int {
	ds.mu.RLock()
	defer ds.mu.RUnlock()
	return len(ds.diffs)
}

// generateDiffID generates a unique ID for a diff.
func generateDiffID(diff *DiffResult) string {
	h := sha256.New()
	h.Write([]byte(diff.Request.Method))
	h.Write([]byte(diff.Request.URL))
	h.Write([]byte(fmt.Sprintf("%d", time.Now().UnixNano())))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// DefaultComparator is the default response comparator.
type DefaultComparator struct {
	mode          CompareMode
	ignoreHeaders []string
}

// Compare compares two responses.
func (c *DefaultComparator) Compare(primary, shadow *CapturedResponse) *DiffResult {
	if primary == nil || shadow == nil {
		return nil
	}

	diff := &DiffResult{
		Primary: primary,
		Shadow:  shadow,
	}

	// Compare status
	diff.StatusMatch = primary.StatusCode == shadow.StatusCode

	// Compare headers if needed
	if c.mode == CompareHeaders || c.mode == CompareBody {
		diff.HeadersMatch, diff.HeaderDiffs = c.compareHeaders(primary.Headers, shadow.Headers)
	} else {
		diff.HeadersMatch = true
	}

	// Compare body if needed
	if c.mode == CompareBody {
		diff.BodyMatch, diff.BodyDiff = c.compareBody(primary.Body, shadow.Body)
	} else {
		diff.BodyMatch = true
	}

	// Return nil if everything matches
	if diff.StatusMatch && diff.HeadersMatch && diff.BodyMatch {
		return nil
	}

	return diff
}

// compareHeaders compares response headers.
func (c *DefaultComparator) compareHeaders(primary, shadow http.Header) (bool, []HeaderDiff) {
	diffs := make([]HeaderDiff, 0)
	ignoreSet := make(map[string]bool)
	for _, h := range c.ignoreHeaders {
		ignoreSet[h] = true
	}

	// Check primary headers
	for k, v := range primary {
		if ignoreSet[k] {
			continue
		}
		shadowVal := shadow.Get(k)
		if len(v) > 0 && v[0] != shadowVal {
			diffs = append(diffs, HeaderDiff{
				Name:         k,
				PrimaryValue: v[0],
				ShadowValue:  shadowVal,
			})
		}
	}

	// Check for missing headers in primary
	for k, v := range shadow {
		if ignoreSet[k] {
			continue
		}
		if primary.Get(k) == "" && len(v) > 0 {
			diffs = append(diffs, HeaderDiff{
				Name:         k,
				PrimaryValue: "",
				ShadowValue:  v[0],
			})
		}
	}

	return len(diffs) == 0, diffs
}

// compareBody compares response bodies.
func (c *DefaultComparator) compareBody(primary, shadow []byte) (bool, string) {
	if bytes.Equal(primary, shadow) {
		return true, ""
	}

	// Try JSON comparison
	var primaryJSON, shadowJSON interface{}
	if json.Unmarshal(primary, &primaryJSON) == nil &&
		json.Unmarshal(shadow, &shadowJSON) == nil {
		// Both are valid JSON, compare semantically
		primaryNorm, _ := json.Marshal(primaryJSON)
		shadowNorm, _ := json.Marshal(shadowJSON)
		if bytes.Equal(primaryNorm, shadowNorm) {
			return true, ""
		}
	}

	// Return abbreviated diff
	diff := fmt.Sprintf("primary: %s..., shadow: %s...",
		truncate(string(primary), 100),
		truncate(string(shadow), 100))

	return false, diff
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}

// TrafficSplitter splits traffic between primary and shadow.
type TrafficSplitter struct {
	mirror      *Mirror
	rules       []SplitRule
	mu          sync.RWMutex
}

// SplitRule defines when to mirror traffic.
type SplitRule struct {
	Name        string
	PathPrefix  string
	Methods     []string
	Headers     map[string]string
	Percentage  float64
	Enabled     bool
}

// NewTrafficSplitter creates a traffic splitter.
func NewTrafficSplitter(mirror *Mirror) *TrafficSplitter {
	return &TrafficSplitter{
		mirror: mirror,
		rules:  make([]SplitRule, 0),
	}
}

// AddRule adds a split rule.
func (ts *TrafficSplitter) AddRule(rule SplitRule) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.rules = append(ts.rules, rule)
}

// RemoveRule removes a rule by name.
func (ts *TrafficSplitter) RemoveRule(name string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	for i, rule := range ts.rules {
		if rule.Name == name {
			ts.rules = append(ts.rules[:i], ts.rules[i+1:]...)
			return
		}
	}
}

// ShouldMirror checks if a request should be mirrored.
func (ts *TrafficSplitter) ShouldMirror(req *http.Request) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()

	for _, rule := range ts.rules {
		if !rule.Enabled {
			continue
		}
		if ts.matchesRule(req, &rule) {
			return true
		}
	}

	return false
}

// matchesRule checks if a request matches a rule.
func (ts *TrafficSplitter) matchesRule(req *http.Request, rule *SplitRule) bool {
	// Check path prefix
	if rule.PathPrefix != "" {
		if len(req.URL.Path) < len(rule.PathPrefix) ||
			req.URL.Path[:len(rule.PathPrefix)] != rule.PathPrefix {
			return false
		}
	}

	// Check methods
	if len(rule.Methods) > 0 {
		found := false
		for _, m := range rule.Methods {
			if req.Method == m {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}

	// Check headers
	for k, v := range rule.Headers {
		if req.Header.Get(k) != v {
			return false
		}
	}

	return true
}

// MirrorFilter implements request filtering for the mirror.
type MirrorFilter struct {
	mirror   *Mirror
	splitter *TrafficSplitter
	stats    *MirrorFilterStats
}

// MirrorFilterStats tracks filter statistics.
type MirrorFilterStats struct {
	Processed atomic.Int64
	Mirrored  atomic.Int64
	Skipped   atomic.Int64
}

// NewMirrorFilter creates a mirror filter.
func NewMirrorFilter(mirror *Mirror, splitter *TrafficSplitter) *MirrorFilter {
	return &MirrorFilter{
		mirror:   mirror,
		splitter: splitter,
		stats:    &MirrorFilterStats{},
	}
}

// ProcessRequest processes a request through the filter.
func (f *MirrorFilter) ProcessRequest(req *http.Request, primaryResp *CapturedResponse) {
	f.stats.Processed.Add(1)

	if f.splitter != nil && !f.splitter.ShouldMirror(req) {
		f.stats.Skipped.Add(1)
		return
	}

	if err := f.mirror.Mirror(req, primaryResp); err == nil {
		f.stats.Mirrored.Add(1)
	} else {
		f.stats.Skipped.Add(1)
	}
}

// GetStats returns filter stats.
func (f *MirrorFilter) GetStats() *MirrorFilterStats {
	return f.stats
}

// ReplayBuffer stores captured traffic for replay.
type ReplayBuffer struct {
	captures  []*CapturedTraffic
	maxSize   int
	mu        sync.RWMutex
}

// CapturedTraffic represents captured request/response pair.
type CapturedTraffic struct {
	ID        string            `json:"id"`
	Timestamp time.Time         `json:"timestamp"`
	Request   *CapturedRequest  `json:"request"`
	Response  *CapturedResponse `json:"response"`
}

// CapturedRequest represents a captured HTTP request.
type CapturedRequest struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	Body    []byte            `json:"body,omitempty"`
}

// NewReplayBuffer creates a replay buffer.
func NewReplayBuffer(maxSize int) *ReplayBuffer {
	return &ReplayBuffer{
		captures: make([]*CapturedTraffic, 0, maxSize),
		maxSize:  maxSize,
	}
}

// Capture stores a request/response pair.
func (rb *ReplayBuffer) Capture(req *http.Request, body []byte, resp *CapturedResponse) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	headers := make(map[string]string)
	for k, v := range req.Header {
		if len(v) > 0 {
			headers[k] = v[0]
		}
	}

	capture := &CapturedTraffic{
		ID:        generateCaptureID(),
		Timestamp: time.Now(),
		Request: &CapturedRequest{
			Method:  req.Method,
			URL:     req.URL.String(),
			Headers: headers,
			Body:    body,
		},
		Response: resp,
	}

	if len(rb.captures) >= rb.maxSize {
		rb.captures = rb.captures[1:]
	}
	rb.captures = append(rb.captures, capture)
}

// GetCaptures returns all captured traffic.
func (rb *ReplayBuffer) GetCaptures() []*CapturedTraffic {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	result := make([]*CapturedTraffic, len(rb.captures))
	copy(result, rb.captures)
	return result
}

// Clear clears the buffer.
func (rb *ReplayBuffer) Clear() {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.captures = rb.captures[:0]
}

// Replay replays captured traffic against a target.
func (rb *ReplayBuffer) Replay(ctx context.Context, target string, client *http.Client) ([]*ReplayResult, error) {
	rb.mu.RLock()
	captures := make([]*CapturedTraffic, len(rb.captures))
	copy(captures, rb.captures)
	rb.mu.RUnlock()

	results := make([]*ReplayResult, 0, len(captures))

	for _, capture := range captures {
		select {
		case <-ctx.Done():
			return results, ctx.Err()
		default:
		}

		result := rb.replayOne(ctx, capture, target, client)
		results = append(results, result)
	}

	return results, nil
}

// ReplayResult contains the result of replaying a request.
type ReplayResult struct {
	CaptureID      string            `json:"capture_id"`
	OriginalResp   *CapturedResponse `json:"original_response"`
	ReplayResp     *CapturedResponse `json:"replay_response"`
	StatusMatch    bool              `json:"status_match"`
	Latency        time.Duration     `json:"latency"`
	Error          string            `json:"error,omitempty"`
}

func (rb *ReplayBuffer) replayOne(ctx context.Context, capture *CapturedTraffic, target string, client *http.Client) *ReplayResult {
	result := &ReplayResult{
		CaptureID:    capture.ID,
		OriginalResp: capture.Response,
	}

	var body io.Reader
	if capture.Request.Body != nil {
		body = bytes.NewReader(capture.Request.Body)
	}

	req, err := http.NewRequestWithContext(ctx, capture.Request.Method, target+capture.Request.URL, body)
	if err != nil {
		result.Error = err.Error()
		return result
	}

	for k, v := range capture.Request.Headers {
		req.Header.Set(k, v)
	}

	start := time.Now()
	resp, err := client.Do(req)
	result.Latency = time.Since(start)

	if err != nil {
		result.Error = err.Error()
		return result
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit

	result.ReplayResp = &CapturedResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header,
		Body:       respBody,
		Latency:    result.Latency,
	}

	result.StatusMatch = capture.Response != nil &&
		capture.Response.StatusCode == resp.StatusCode

	return result
}

func generateCaptureID() string {
	h := sha256.New()
	h.Write([]byte(fmt.Sprintf("%d", time.Now().UnixNano())))
	return hex.EncodeToString(h.Sum(nil))[:12]
}

// ExportDiffs exports diffs as JSON.
func (m *Mirror) ExportDiffs() ([]byte, error) {
	diffs := m.GetDiffs()
	return json.Marshal(diffs)
}

// StatsSnapshot returns a copy of current stats.
func (s *MirrorStats) Snapshot() map[string]int64 {
	return map[string]int64{
		"total_requests":      s.TotalRequests.Load(),
		"mirrored_requests":   s.MirroredRequests.Load(),
		"successful_mirrors":  s.SuccessfulMirrors.Load(),
		"failed_mirrors":      s.FailedMirrors.Load(),
		"timeouts":            s.Timeouts.Load(),
		"queue_dropped":       s.QueueDropped.Load(),
		"status_mismatches":   s.StatusMismatches.Load(),
		"header_mismatches":   s.HeaderMismatches.Load(),
		"body_mismatches":     s.BodyMismatches.Load(),
		"avg_latency_micros":  s.AvgLatencyMicros.Load(),
	}
}
