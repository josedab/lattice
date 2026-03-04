package ratelimit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Algorithm defines the rate limiting algorithm.
type Algorithm string

const (
	AlgorithmTokenBucket   Algorithm = "token_bucket"
	AlgorithmSlidingWindow Algorithm = "sliding_window"
	AlgorithmLeakyBucket   Algorithm = "leaky_bucket"
	AlgorithmFixedWindow   Algorithm = "fixed_window"
	AlgorithmConcurrent    Algorithm = "concurrent"
)

// Scope defines the rate limit scope.
type Scope string

const (
	ScopeGlobal     Scope = "global"      // Shared across all instances
	ScopePerService Scope = "per_service" // Per service
	ScopePerRoute   Scope = "per_route"   // Per route
	ScopePerClient  Scope = "per_client"  // Per client/IP
	ScopePerUser    Scope = "per_user"    // Per user ID
	ScopePerAPI     Scope = "per_api"     // Per API key
)

// LimiterConfig configures the rate limiter.
type LimiterConfig struct {
	Algorithm         Algorithm
	Scope             Scope
	RequestsPerSecond float64
	BurstSize         int
	WindowSize        time.Duration
	CleanupInterval   time.Duration
	SyncInterval      time.Duration
	KeyExtractor      KeyExtractor
	Store             RateLimitStore
	QuotaConfig       *QuotaConfig
	AdaptiveConfig    *AdaptiveConfig
	ShadowMode        bool // When true, rate limits are computed but never enforced
}

// DefaultLimiterConfig returns sensible defaults.
func DefaultLimiterConfig() *LimiterConfig {
	return &LimiterConfig{
		Algorithm:         AlgorithmTokenBucket,
		Scope:             ScopePerClient,
		RequestsPerSecond: 100,
		BurstSize:         200,
		WindowSize:        time.Minute,
		CleanupInterval:   time.Minute,
		SyncInterval:      100 * time.Millisecond,
	}
}

// KeyExtractor extracts rate limit keys from requests.
type KeyExtractor func(req *Request) string

// Request represents a rate limit request.
type Request struct {
	Service   string
	Route     string
	ClientIP  string
	UserID    string
	APIKey    string
	Headers   map[string]string
	Timestamp time.Time
}

// Response represents a rate limit response.
type Response struct {
	Allowed     bool          `json:"allowed"`
	Remaining   int64         `json:"remaining"`
	Limit       int64         `json:"limit"`
	ResetAfter  time.Duration `json:"reset_after"`
	RetryAfter  time.Duration `json:"retry_after,omitempty"`
	CurrentRate float64       `json:"current_rate"`
}

// RateLimitStore provides distributed state storage.
type RateLimitStore interface {
	// Get retrieves the current count for a key
	Get(ctx context.Context, key string) (int64, error)
	// Increment atomically increments and returns new value
	Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
	// Set sets a value with TTL
	Set(ctx context.Context, key string, value int64, ttl time.Duration) error
	// GetMulti retrieves multiple keys
	GetMulti(ctx context.Context, keys []string) (map[string]int64, error)
}

// Limiter is the main distributed rate limiter.
type Limiter struct {
	config     *LimiterConfig
	localState sync.Map // map[string]*limitState
	stats      *LimiterStats
	quotas     *QuotaManager
	adaptive   *AdaptiveController
	mu         sync.RWMutex
	running    atomic.Bool
}

// limitState tracks rate limit state for a key.
type limitState struct {
	tokens      float64
	lastUpdate  time.Time
	requests    int64
	windowStart time.Time
	mu          sync.Mutex
}

// LimiterStats tracks limiter statistics.
type LimiterStats struct {
	TotalRequests   atomic.Int64
	AllowedRequests atomic.Int64
	DeniedRequests  atomic.Int64
	ShadowDenied    atomic.Int64 // Requests that would be denied in shadow mode
	ThrottledKeys   atomic.Int64
	CurrentLoad     atomic.Int64
	AvgLatency      atomic.Int64
}

// NewLimiter creates a new distributed rate limiter.
func NewLimiter(config *LimiterConfig) *Limiter {
	if config == nil {
		config = DefaultLimiterConfig()
	}

	if config.KeyExtractor == nil {
		config.KeyExtractor = defaultKeyExtractor(config.Scope)
	}

	l := &Limiter{
		config: config,
		stats:  &LimiterStats{},
	}

	if config.QuotaConfig != nil {
		l.quotas = NewQuotaManager(config.QuotaConfig)
	}

	if config.AdaptiveConfig != nil {
		l.adaptive = NewAdaptiveController(config.AdaptiveConfig)
	}

	return l
}

// defaultKeyExtractor returns a key extractor for the given scope.
func defaultKeyExtractor(scope Scope) KeyExtractor {
	return func(req *Request) string {
		switch scope {
		case ScopeGlobal:
			return "global"
		case ScopePerService:
			return req.Service
		case ScopePerRoute:
			return req.Service + ":" + req.Route
		case ScopePerClient:
			return req.ClientIP
		case ScopePerUser:
			return req.UserID
		case ScopePerAPI:
			return req.APIKey
		default:
			return req.ClientIP
		}
	}
}

// Start starts the limiter background tasks.
func (l *Limiter) Start(ctx context.Context) error {
	if l.running.Swap(true) {
		return fmt.Errorf("limiter already running")
	}

	go l.cleanupLoop(ctx)
	go l.syncLoop(ctx)

	if l.adaptive != nil {
		go l.adaptive.Run(ctx, l)
	}

	return nil
}

// Stop stops the limiter.
func (l *Limiter) Stop() error {
	if !l.running.Swap(false) {
		return fmt.Errorf("limiter not running")
	}
	return nil
}

// Allow checks if a request should be allowed.
func (l *Limiter) Allow(ctx context.Context, req *Request) *Response {
	l.stats.TotalRequests.Add(1)

	key := l.config.KeyExtractor(req)

	// Check quotas first
	if l.quotas != nil {
		if !l.quotas.CheckQuota(req) {
			l.stats.DeniedRequests.Add(1)
			return &Response{
				Allowed:    false,
				Remaining:  0,
				ResetAfter: l.quotas.TimeToReset(req),
			}
		}
	}

	// Get effective limit (may be adjusted by adaptive controller)
	limit := l.config.RequestsPerSecond
	if l.adaptive != nil {
		limit = l.adaptive.GetAdjustedLimit(key)
	}

	var resp *Response
	switch l.config.Algorithm {
	case AlgorithmTokenBucket:
		resp = l.tokenBucket(ctx, key, limit)
	case AlgorithmSlidingWindow:
		resp = l.slidingWindow(ctx, key, limit)
	case AlgorithmLeakyBucket:
		resp = l.leakyBucket(ctx, key, limit)
	case AlgorithmFixedWindow:
		resp = l.fixedWindow(ctx, key, limit)
	case AlgorithmConcurrent:
		resp = l.concurrent(ctx, key, int(limit))
	default:
		resp = l.tokenBucket(ctx, key, limit)
	}

	if resp.Allowed {
		l.stats.AllowedRequests.Add(1)
		if l.quotas != nil {
			l.quotas.Consume(req)
		}
	} else {
		// In shadow mode, record the denial but allow the request
		if l.config.ShadowMode {
			l.stats.ShadowDenied.Add(1)
			l.stats.AllowedRequests.Add(1)
			resp.Allowed = true
		} else {
			l.stats.DeniedRequests.Add(1)
			l.stats.ThrottledKeys.Add(1)
		}
	}

	return resp
}

// tokenBucket implements token bucket algorithm.
func (l *Limiter) tokenBucket(ctx context.Context, key string, rate float64) *Response {
	state := l.getOrCreateState(key)

	state.mu.Lock()
	defer state.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(state.lastUpdate).Seconds()

	// Add tokens based on elapsed time
	state.tokens = math.Min(
		float64(l.config.BurstSize),
		state.tokens+elapsed*rate,
	)
	state.lastUpdate = now

	if state.tokens >= 1 {
		state.tokens--
		return &Response{
			Allowed:     true,
			Remaining:   int64(state.tokens),
			Limit:       int64(l.config.BurstSize),
			ResetAfter:  time.Duration((float64(l.config.BurstSize)-state.tokens)/rate) * time.Second,
			CurrentRate: rate,
		}
	}

	// Calculate when a token will be available
	retryAfter := time.Duration((1-state.tokens)/rate*1000) * time.Millisecond

	return &Response{
		Allowed:     false,
		Remaining:   0,
		Limit:       int64(l.config.BurstSize),
		ResetAfter:  retryAfter,
		RetryAfter:  retryAfter,
		CurrentRate: rate,
	}
}

// slidingWindow implements sliding window log algorithm.
func (l *Limiter) slidingWindow(ctx context.Context, key string, rate float64) *Response {
	state := l.getOrCreateState(key)

	state.mu.Lock()
	defer state.mu.Unlock()

	now := time.Now()
	windowStart := now.Add(-l.config.WindowSize)

	// If using distributed store
	if l.config.Store != nil {
		windowKey := fmt.Sprintf("%s:%d", key, now.UnixMilli()/l.config.WindowSize.Milliseconds())
		count, err := l.config.Store.Increment(ctx, windowKey, 1, l.config.WindowSize*2)
		if err != nil {
			// Fall back to local
			count = state.requests
		}

		limit := int64(rate * l.config.WindowSize.Seconds())
		allowed := count <= limit

		return &Response{
			Allowed:     allowed,
			Remaining:   max(0, limit-count),
			Limit:       limit,
			ResetAfter:  l.config.WindowSize - now.Sub(state.windowStart),
			CurrentRate: rate,
		}
	}

	// Local sliding window
	if now.Sub(state.windowStart) >= l.config.WindowSize {
		// Start new window
		state.requests = 1
		state.windowStart = now
		limit := int64(rate * l.config.WindowSize.Seconds())
		return &Response{
			Allowed:     true,
			Remaining:   limit - 1,
			Limit:       limit,
			ResetAfter:  l.config.WindowSize,
			CurrentRate: rate,
		}
	}

	// Calculate weighted count
	elapsed := now.Sub(state.windowStart)
	weight := 1 - elapsed.Seconds()/l.config.WindowSize.Seconds()
	weightedCount := float64(state.requests) * weight

	limit := int64(rate * l.config.WindowSize.Seconds())
	// Use ceiling to handle floating point precision (0.9999 should be treated as 1)
	if int64(math.Ceil(weightedCount)) < limit {
		state.requests++
		return &Response{
			Allowed:     true,
			Remaining:   limit - int64(math.Ceil(weightedCount)) - 1,
			Limit:       limit,
			ResetAfter:  l.config.WindowSize - elapsed,
			CurrentRate: rate,
		}
	}

	retryAfter := time.Duration(float64(l.config.WindowSize) * (weightedCount - float64(limit) + 1) / float64(limit))

	return &Response{
		Allowed:     false,
		Remaining:   0,
		Limit:       limit,
		ResetAfter:  windowStart.Add(l.config.WindowSize).Sub(now),
		RetryAfter:  retryAfter,
		CurrentRate: rate,
	}
}

// leakyBucket implements leaky bucket algorithm.
func (l *Limiter) leakyBucket(ctx context.Context, key string, rate float64) *Response {
	state := l.getOrCreateState(key)

	state.mu.Lock()
	defer state.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(state.lastUpdate).Seconds()

	// Leak tokens
	state.tokens = math.Max(0, state.tokens-elapsed*rate)
	state.lastUpdate = now

	// Check if there's room for this request (use ceiling to handle float precision)
	if int(math.Ceil(state.tokens)) < l.config.BurstSize {
		state.tokens++
		return &Response{
			Allowed:     true,
			Remaining:   int64(l.config.BurstSize) - int64(math.Ceil(state.tokens)),
			Limit:       int64(l.config.BurstSize),
			ResetAfter:  time.Duration(state.tokens/rate) * time.Second,
			CurrentRate: rate,
		}
	}

	// Queue is full
	retryAfter := time.Duration(1/rate*1000) * time.Millisecond

	return &Response{
		Allowed:     false,
		Remaining:   0,
		Limit:       int64(l.config.BurstSize),
		RetryAfter:  retryAfter,
		CurrentRate: rate,
	}
}

// fixedWindow implements fixed window counter algorithm.
func (l *Limiter) fixedWindow(ctx context.Context, key string, rate float64) *Response {
	state := l.getOrCreateState(key)

	state.mu.Lock()
	defer state.mu.Unlock()

	now := time.Now()

	// Check if we're in a new window
	if now.Sub(state.windowStart) >= l.config.WindowSize {
		state.requests = 0
		state.windowStart = now
	}

	limit := int64(rate * l.config.WindowSize.Seconds())

	if state.requests < limit {
		state.requests++
		return &Response{
			Allowed:     true,
			Remaining:   limit - state.requests,
			Limit:       limit,
			ResetAfter:  l.config.WindowSize - now.Sub(state.windowStart),
			CurrentRate: rate,
		}
	}

	return &Response{
		Allowed:     false,
		Remaining:   0,
		Limit:       limit,
		ResetAfter:  state.windowStart.Add(l.config.WindowSize).Sub(now),
		RetryAfter:  state.windowStart.Add(l.config.WindowSize).Sub(now),
		CurrentRate: rate,
	}
}

// concurrent implements concurrent request limiting.
func (l *Limiter) concurrent(ctx context.Context, key string, maxConcurrent int) *Response {
	state := l.getOrCreateState(key)

	state.mu.Lock()

	if int(state.requests) < maxConcurrent {
		state.requests++
		state.mu.Unlock()
		return &Response{
			Allowed:   true,
			Remaining: int64(maxConcurrent) - state.requests,
			Limit:     int64(maxConcurrent),
		}
	}

	state.mu.Unlock()

	return &Response{
		Allowed:    false,
		Remaining:  0,
		Limit:      int64(maxConcurrent),
		RetryAfter: 100 * time.Millisecond,
	}
}

// Release releases a concurrent slot.
func (l *Limiter) Release(key string) {
	if l.config.Algorithm != AlgorithmConcurrent {
		return
	}

	state := l.getOrCreateState(key)
	state.mu.Lock()
	if state.requests > 0 {
		state.requests--
	}
	state.mu.Unlock()
}

// getOrCreateState gets or creates limit state for a key.
func (l *Limiter) getOrCreateState(key string) *limitState {
	if state, ok := l.localState.Load(key); ok {
		return state.(*limitState)
	}

	// Initialize tokens based on algorithm:
	// - Token bucket starts full (BurstSize)
	// - Leaky bucket starts empty (0)
	initialTokens := float64(l.config.BurstSize)
	if l.config.Algorithm == AlgorithmLeakyBucket {
		initialTokens = 0
	}

	state := &limitState{
		tokens:      initialTokens,
		lastUpdate:  time.Now(),
		windowStart: time.Now(),
	}

	actual, _ := l.localState.LoadOrStore(key, state)
	return actual.(*limitState)
}

// cleanupLoop removes stale entries.
func (l *Limiter) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(l.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !l.running.Load() {
				return
			}
			l.cleanup()
		}
	}
}

// cleanup removes old entries.
func (l *Limiter) cleanup() {
	cutoff := time.Now().Add(-l.config.WindowSize * 2)

	l.localState.Range(func(key, value interface{}) bool {
		state := value.(*limitState)
		state.mu.Lock()
		if state.lastUpdate.Before(cutoff) {
			l.localState.Delete(key)
		}
		state.mu.Unlock()
		return true
	})
}

// syncLoop synchronizes state with distributed store.
func (l *Limiter) syncLoop(ctx context.Context) {
	if l.config.Store == nil {
		return
	}

	ticker := time.NewTicker(l.config.SyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !l.running.Load() {
				return
			}
			l.sync(ctx)
		}
	}
}

// sync synchronizes with distributed store.
func (l *Limiter) sync(ctx context.Context) {
	// Collect keys to sync
	keys := make([]string, 0)
	l.localState.Range(func(key, _ interface{}) bool {
		keys = append(keys, key.(string))
		return true
	})

	if len(keys) == 0 {
		return
	}

	// Get remote values
	remote, err := l.config.Store.GetMulti(ctx, keys)
	if err != nil {
		return
	}

	// Update local state
	for key, remoteCount := range remote {
		if state, ok := l.localState.Load(key); ok {
			s := state.(*limitState)
			s.mu.Lock()
			// Take the max (conservative approach)
			if remoteCount > s.requests {
				s.requests = remoteCount
			}
			s.mu.Unlock()
		}
	}
}

// GetStats returns limiter statistics.
func (l *Limiter) GetStats() *LimiterStats {
	return l.stats
}

// QuotaConfig configures quota management.
type QuotaConfig struct {
	DefaultQuota  int64
	QuotaPeriod   time.Duration
	WarningLevel  float64 // 0-1, percentage at which to warn
	ServiceQuotas map[string]int64
	UserQuotas    map[string]int64
}

// QuotaManager manages usage quotas.
type QuotaManager struct {
	config *QuotaConfig
	usage  sync.Map // map[string]*quotaUsage
}

type quotaUsage struct {
	count     atomic.Int64
	resetTime time.Time
	mu        sync.Mutex
}

// NewQuotaManager creates a quota manager.
func NewQuotaManager(config *QuotaConfig) *QuotaManager {
	return &QuotaManager{
		config: config,
	}
}

// CheckQuota checks if quota is available.
func (qm *QuotaManager) CheckQuota(req *Request) bool {
	key := qm.getQuotaKey(req)
	quota := qm.getQuota(req)

	usage := qm.getUsage(key)
	return usage.count.Load() < quota
}

// Consume records quota usage.
func (qm *QuotaManager) Consume(req *Request) {
	key := qm.getQuotaKey(req)
	usage := qm.getUsage(key)
	usage.count.Add(1)
}

// TimeToReset returns time until quota reset.
func (qm *QuotaManager) TimeToReset(req *Request) time.Duration {
	key := qm.getQuotaKey(req)
	usage := qm.getUsage(key)
	return time.Until(usage.resetTime)
}

// getQuotaKey returns the quota key for a request.
func (qm *QuotaManager) getQuotaKey(req *Request) string {
	if req.UserID != "" {
		return "user:" + req.UserID
	}
	if req.APIKey != "" {
		return "api:" + req.APIKey
	}
	return "service:" + req.Service
}

// getQuota returns the quota for a request.
func (qm *QuotaManager) getQuota(req *Request) int64 {
	if req.UserID != "" {
		if q, ok := qm.config.UserQuotas[req.UserID]; ok {
			return q
		}
	}
	if req.Service != "" {
		if q, ok := qm.config.ServiceQuotas[req.Service]; ok {
			return q
		}
	}
	return qm.config.DefaultQuota
}

// getUsage gets or creates usage tracking.
func (qm *QuotaManager) getUsage(key string) *quotaUsage {
	if u, ok := qm.usage.Load(key); ok {
		usage := u.(*quotaUsage)
		usage.mu.Lock()
		if time.Now().After(usage.resetTime) {
			usage.count.Store(0)
			usage.resetTime = time.Now().Add(qm.config.QuotaPeriod)
		}
		usage.mu.Unlock()
		return usage
	}

	usage := &quotaUsage{
		resetTime: time.Now().Add(qm.config.QuotaPeriod),
	}
	actual, _ := qm.usage.LoadOrStore(key, usage)
	return actual.(*quotaUsage)
}

// AdaptiveConfig configures adaptive rate limiting.
type AdaptiveConfig struct {
	TargetLatency     time.Duration
	TargetErrorRate   float64
	AdjustmentFactor  float64
	MinLimit          float64
	MaxLimit          float64
	MeasurementWindow time.Duration
}

// AdaptiveController adjusts limits based on system behavior.
type AdaptiveController struct {
	config       *AdaptiveConfig
	limits       sync.Map // map[string]float64
	measurements sync.Map // map[string]*measurement
}

type measurement struct {
	latencies []time.Duration
	errors    int64
	total     int64
	mu        sync.Mutex
}

// NewAdaptiveController creates an adaptive controller.
func NewAdaptiveController(config *AdaptiveConfig) *AdaptiveController {
	return &AdaptiveController{
		config: config,
	}
}

// GetAdjustedLimit returns the adjusted limit for a key.
func (ac *AdaptiveController) GetAdjustedLimit(key string) float64 {
	if limit, ok := ac.limits.Load(key); ok {
		return limit.(float64)
	}
	return ac.config.MaxLimit
}

// RecordLatency records a request latency.
func (ac *AdaptiveController) RecordLatency(key string, latency time.Duration) {
	m := ac.getMeasurement(key)
	m.mu.Lock()
	m.latencies = append(m.latencies, latency)
	m.total++
	m.mu.Unlock()
}

// RecordError records an error.
func (ac *AdaptiveController) RecordError(key string) {
	m := ac.getMeasurement(key)
	m.mu.Lock()
	m.errors++
	m.total++
	m.mu.Unlock()
}

// getMeasurement gets or creates a measurement.
func (ac *AdaptiveController) getMeasurement(key string) *measurement {
	if m, ok := ac.measurements.Load(key); ok {
		return m.(*measurement)
	}

	m := &measurement{
		latencies: make([]time.Duration, 0, 100),
	}
	actual, _ := ac.measurements.LoadOrStore(key, m)
	return actual.(*measurement)
}

// Run runs the adaptive controller.
func (ac *AdaptiveController) Run(ctx context.Context, limiter *Limiter) {
	ticker := time.NewTicker(ac.config.MeasurementWindow)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ac.adjust()
		}
	}
}

// adjust adjusts limits based on measurements.
func (ac *AdaptiveController) adjust() {
	ac.measurements.Range(func(key, value interface{}) bool {
		m := value.(*measurement)
		k := key.(string)

		m.mu.Lock()
		if m.total == 0 {
			m.mu.Unlock()
			return true
		}

		// Calculate average latency
		var avgLatency time.Duration
		if len(m.latencies) > 0 {
			var sum time.Duration
			for _, l := range m.latencies {
				sum += l
			}
			avgLatency = sum / time.Duration(len(m.latencies))
		}

		// Calculate error rate
		errorRate := float64(m.errors) / float64(m.total)

		// Reset measurements
		m.latencies = m.latencies[:0]
		m.errors = 0
		m.total = 0
		m.mu.Unlock()

		// Get current limit
		currentLimit := ac.GetAdjustedLimit(k)

		// Adjust based on conditions
		var newLimit float64
		if avgLatency > ac.config.TargetLatency || errorRate > ac.config.TargetErrorRate {
			// Reduce limit
			newLimit = currentLimit * (1 - ac.config.AdjustmentFactor)
		} else {
			// Increase limit
			newLimit = currentLimit * (1 + ac.config.AdjustmentFactor/2)
		}

		// Clamp to bounds
		newLimit = math.Max(ac.config.MinLimit, math.Min(ac.config.MaxLimit, newLimit))

		ac.limits.Store(k, newLimit)

		return true
	})
}

// RateLimitFilter implements a filter for rate limiting.
type RateLimitFilter struct {
	limiter *Limiter
	stats   *RateLimitFilterStats
}

// RateLimitFilterStats tracks filter stats.
type RateLimitFilterStats struct {
	Processed atomic.Int64
	Allowed   atomic.Int64
	Denied    atomic.Int64
}

// NewRateLimitFilter creates a rate limit filter.
func NewRateLimitFilter(limiter *Limiter) *RateLimitFilter {
	return &RateLimitFilter{
		limiter: limiter,
		stats:   &RateLimitFilterStats{},
	}
}

// Process processes a request.
func (f *RateLimitFilter) Process(ctx context.Context, req *Request) *Response {
	f.stats.Processed.Add(1)

	resp := f.limiter.Allow(ctx, req)

	if resp.Allowed {
		f.stats.Allowed.Add(1)
	} else {
		f.stats.Denied.Add(1)
	}

	return resp
}

// GetStats returns filter stats.
func (f *RateLimitFilter) GetStats() *RateLimitFilterStats {
	return f.stats
}

// ConsistentHash provides consistent hashing for distributed rate limiting.
type ConsistentHash struct {
	replicas int
	ring     []uint64
	nodes    map[uint64]string
	mu       sync.RWMutex
}

// NewConsistentHash creates a consistent hash ring.
func NewConsistentHash(replicas int) *ConsistentHash {
	return &ConsistentHash{
		replicas: replicas,
		ring:     make([]uint64, 0),
		nodes:    make(map[uint64]string),
	}
}

// AddNode adds a node to the ring.
func (ch *ConsistentHash) AddNode(node string) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	for i := 0; i < ch.replicas; i++ {
		hash := ch.hash(fmt.Sprintf("%s:%d", node, i))
		ch.ring = append(ch.ring, hash)
		ch.nodes[hash] = node
	}

	ch.sortRing()
}

// RemoveNode removes a node from the ring.
func (ch *ConsistentHash) RemoveNode(node string) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	for i := 0; i < ch.replicas; i++ {
		hash := ch.hash(fmt.Sprintf("%s:%d", node, i))
		delete(ch.nodes, hash)

		for j, h := range ch.ring {
			if h == hash {
				ch.ring = append(ch.ring[:j], ch.ring[j+1:]...)
				break
			}
		}
	}
}

// GetNode returns the node responsible for a key.
func (ch *ConsistentHash) GetNode(key string) string {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	if len(ch.ring) == 0 {
		return ""
	}

	hash := ch.hash(key)

	// Binary search for the first node >= hash
	idx := ch.search(hash)
	if idx >= len(ch.ring) {
		idx = 0
	}

	return ch.nodes[ch.ring[idx]]
}

func (ch *ConsistentHash) hash(key string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(key))
	return h.Sum64()
}

func (ch *ConsistentHash) sortRing() {
	// Simple bubble sort for small rings
	for i := 0; i < len(ch.ring); i++ {
		for j := i + 1; j < len(ch.ring); j++ {
			if ch.ring[i] > ch.ring[j] {
				ch.ring[i], ch.ring[j] = ch.ring[j], ch.ring[i]
			}
		}
	}
}

func (ch *ConsistentHash) search(hash uint64) int {
	lo, hi := 0, len(ch.ring)
	for lo < hi {
		mid := (lo + hi) / 2
		if ch.ring[mid] < hash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// InMemoryStore is an in-memory rate limit store for testing.
type InMemoryStore struct {
	data sync.Map
}

// NewInMemoryStore creates an in-memory store.
func NewInMemoryStore() *InMemoryStore {
	return &InMemoryStore{}
}

type storeEntry struct {
	value   int64
	expires time.Time
}

// Get retrieves a value.
func (s *InMemoryStore) Get(ctx context.Context, key string) (int64, error) {
	if v, ok := s.data.Load(key); ok {
		entry := v.(*storeEntry)
		if time.Now().Before(entry.expires) {
			return entry.value, nil
		}
		s.data.Delete(key)
	}
	return 0, nil
}

// Increment atomically increments.
func (s *InMemoryStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	for {
		if v, ok := s.data.Load(key); ok {
			entry := v.(*storeEntry)
			if time.Now().Before(entry.expires) {
				newEntry := &storeEntry{
					value:   entry.value + delta,
					expires: entry.expires,
				}
				if s.data.CompareAndSwap(key, entry, newEntry) {
					return newEntry.value, nil
				}
				continue
			}
		}

		newEntry := &storeEntry{
			value:   delta,
			expires: time.Now().Add(ttl),
		}
		if _, loaded := s.data.LoadOrStore(key, newEntry); !loaded {
			return delta, nil
		}
	}
}

// Set sets a value.
func (s *InMemoryStore) Set(ctx context.Context, key string, value int64, ttl time.Duration) error {
	s.data.Store(key, &storeEntry{
		value:   value,
		expires: time.Now().Add(ttl),
	})
	return nil
}

// GetMulti retrieves multiple values.
func (s *InMemoryStore) GetMulti(ctx context.Context, keys []string) (map[string]int64, error) {
	result := make(map[string]int64)
	for _, key := range keys {
		val, _ := s.Get(ctx, key)
		result[key] = val
	}
	return result, nil
}

// generateKey generates a rate limit key.
func generateKey(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// EncodeResponse encodes response headers.
func (r *Response) EncodeHeaders() map[string]string {
	headers := make(map[string]string)
	headers["X-RateLimit-Limit"] = fmt.Sprintf("%d", r.Limit)
	headers["X-RateLimit-Remaining"] = fmt.Sprintf("%d", r.Remaining)
	headers["X-RateLimit-Reset"] = fmt.Sprintf("%d", time.Now().Add(r.ResetAfter).Unix())
	if !r.Allowed && r.RetryAfter > 0 {
		headers["Retry-After"] = fmt.Sprintf("%d", int(r.RetryAfter.Seconds()))
	}
	return headers
}

// StatsSnapshot returns a copy of current stats.
func (s *LimiterStats) Snapshot() map[string]int64 {
	return map[string]int64{
		"total_requests":   s.TotalRequests.Load(),
		"allowed_requests": s.AllowedRequests.Load(),
		"denied_requests":  s.DeniedRequests.Load(),
		"throttled_keys":   s.ThrottledKeys.Load(),
		"current_load":     s.CurrentLoad.Load(),
		"avg_latency":      s.AvgLatency.Load(),
	}
}
