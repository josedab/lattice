// Package adaptive provides adaptive load balancing algorithms that adjust
// based on real-time endpoint performance metrics.
package adaptive

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Common errors
var (
	ErrNoEndpoints      = errors.New("no endpoints available")
	ErrNoHealthy        = errors.New("no healthy endpoints")
	ErrInvalidAlgorithm = errors.New("invalid load balancing algorithm")
)

// Algorithm defines the load balancing algorithm
type Algorithm string

const (
	AlgorithmP2C            Algorithm = "p2c"              // Power of Two Choices
	AlgorithmWeightedP2C    Algorithm = "weighted_p2c"     // Weighted Power of Two Choices
	AlgorithmLeastLoaded    Algorithm = "least_loaded"     // Least Loaded
	AlgorithmPEAK_EWMA      Algorithm = "peak_ewma"        // Peak EWMA
	AlgorithmAdaptive       Algorithm = "adaptive"         // Adaptive (auto-tuning)
	AlgorithmLatencyWeighted Algorithm = "latency_weighted" // Latency Weighted
)

// Endpoint represents a backend endpoint
type Endpoint struct {
	Address     string
	Port        int
	Weight      int
	Healthy     atomic.Bool

	// Metrics
	activeRequests  atomic.Int64
	totalRequests   atomic.Int64
	totalErrors     atomic.Int64
	latencySum      atomic.Int64
	latencyCount    atomic.Int64
	lastLatency     atomic.Int64
	ewmaLatency     atomic.Int64
	peakLatency     atomic.Int64

	// Timestamps
	lastSuccess     atomic.Int64
	lastError       atomic.Int64
	lastUpdate      atomic.Int64
}

// NewEndpoint creates a new endpoint
func NewEndpoint(address string, port, weight int) *Endpoint {
	ep := &Endpoint{
		Address: address,
		Port:    port,
		Weight:  weight,
	}
	ep.Healthy.Store(true)
	return ep
}

// RecordRequest records a request start
func (e *Endpoint) RecordRequest() {
	e.activeRequests.Add(1)
	e.totalRequests.Add(1)
}

// RecordResponse records a request completion
func (e *Endpoint) RecordResponse(latency time.Duration, err error) {
	e.activeRequests.Add(-1)
	e.lastUpdate.Store(time.Now().UnixNano())

	if err != nil {
		e.totalErrors.Add(1)
		e.lastError.Store(time.Now().UnixNano())
	} else {
		e.lastSuccess.Store(time.Now().UnixNano())

		// Update latency metrics
		latencyNs := int64(latency)
		e.lastLatency.Store(latencyNs)
		e.latencySum.Add(latencyNs)
		e.latencyCount.Add(1)

		// Update EWMA latency (alpha = 0.3)
		alpha := 0.3
		currentEWMA := e.ewmaLatency.Load()
		if currentEWMA == 0 {
			e.ewmaLatency.Store(latencyNs)
		} else {
			newEWMA := int64(alpha*float64(latencyNs) + (1-alpha)*float64(currentEWMA))
			e.ewmaLatency.Store(newEWMA)
		}

		// Update peak latency with decay
		peak := e.peakLatency.Load()
		if latencyNs > peak {
			e.peakLatency.Store(latencyNs)
		} else {
			// Decay peak by 5%
			decayedPeak := int64(float64(peak) * 0.95)
			if decayedPeak < latencyNs {
				decayedPeak = latencyNs
			}
			e.peakLatency.Store(decayedPeak)
		}
	}
}

// ActiveRequests returns the number of active requests
func (e *Endpoint) ActiveRequests() int64 {
	return e.activeRequests.Load()
}

// Load calculates the endpoint load score
func (e *Endpoint) Load() float64 {
	active := float64(e.activeRequests.Load())
	weight := float64(e.Weight)
	if weight <= 0 {
		weight = 1
	}

	// Higher is worse (more loaded)
	return active / weight
}

// LatencyScore calculates a latency-based score
func (e *Endpoint) LatencyScore() float64 {
	ewma := e.ewmaLatency.Load()
	if ewma == 0 {
		return 0
	}
	return float64(ewma)
}

// PeakEWMAScore calculates PEAK EWMA score
func (e *Endpoint) PeakEWMAScore() float64 {
	peak := float64(e.peakLatency.Load())
	active := float64(e.activeRequests.Load())
	weight := float64(e.Weight)
	if weight <= 0 {
		weight = 1
	}

	// Combine peak latency with load
	if peak == 0 {
		return active / weight
	}
	return (peak * (active + 1)) / weight
}

// ErrorRate returns the error rate
func (e *Endpoint) ErrorRate() float64 {
	total := e.totalRequests.Load()
	if total == 0 {
		return 0
	}
	return float64(e.totalErrors.Load()) / float64(total)
}

// AvgLatency returns the average latency
func (e *Endpoint) AvgLatency() time.Duration {
	count := e.latencyCount.Load()
	if count == 0 {
		return 0
	}
	return time.Duration(e.latencySum.Load() / count)
}

// Stats returns endpoint statistics
func (e *Endpoint) Stats() map[string]interface{} {
	return map[string]interface{}{
		"address":         e.Address,
		"port":            e.Port,
		"weight":          e.Weight,
		"healthy":         e.Healthy.Load(),
		"active_requests": e.activeRequests.Load(),
		"total_requests":  e.totalRequests.Load(),
		"total_errors":    e.totalErrors.Load(),
		"error_rate":      e.ErrorRate(),
		"avg_latency":     e.AvgLatency().String(),
		"ewma_latency":    time.Duration(e.ewmaLatency.Load()).String(),
		"peak_latency":    time.Duration(e.peakLatency.Load()).String(),
	}
}

// LoadBalancer is the adaptive load balancer
type LoadBalancer struct {
	algorithm   Algorithm
	endpoints   []*Endpoint
	config      *Config
	stats       *Stats
	mu          sync.RWMutex
	rand        *rand.Rand
	adaptiveState *AdaptiveState
}

// Config configures the load balancer
type Config struct {
	// Algorithm to use
	Algorithm Algorithm

	// HealthCheckInterval for periodic checks
	HealthCheckInterval time.Duration

	// UnhealthyThreshold consecutive errors to mark unhealthy
	UnhealthyThreshold int

	// HealthyThreshold consecutive successes to mark healthy
	HealthyThreshold int

	// P2C configuration
	P2CChoices int // Number of random choices (default 2)

	// EWMA configuration
	EWMADecayTime time.Duration

	// Adaptive configuration
	AdaptiveEnabled  bool
	AdaptiveInterval time.Duration
}

// DefaultConfig returns default configuration
func DefaultConfig() *Config {
	return &Config{
		Algorithm:           AlgorithmP2C,
		HealthCheckInterval: 10 * time.Second,
		UnhealthyThreshold:  3,
		HealthyThreshold:    2,
		P2CChoices:          2,
		EWMADecayTime:       10 * time.Second,
		AdaptiveEnabled:     false,
		AdaptiveInterval:    30 * time.Second,
	}
}

// Stats tracks load balancer statistics
type Stats struct {
	TotalSelections    atomic.Int64
	SuccessfulRequests atomic.Int64
	FailedRequests     atomic.Int64
	HealthyEndpoints   atomic.Int64
	UnhealthyEndpoints atomic.Int64
}

// AdaptiveState tracks state for adaptive algorithm
type AdaptiveState struct {
	currentAlgorithm Algorithm
	latencyHistory   []float64
	errorRateHistory []float64
	lastEvaluation   time.Time
	mu               sync.Mutex
}

// NewLoadBalancer creates a new adaptive load balancer
func NewLoadBalancer(config *Config) *LoadBalancer {
	if config == nil {
		config = DefaultConfig()
	}

	lb := &LoadBalancer{
		algorithm: config.Algorithm,
		endpoints: make([]*Endpoint, 0),
		config:    config,
		stats:     &Stats{},
		rand:      rand.New(rand.NewSource(time.Now().UnixNano())),
		adaptiveState: &AdaptiveState{
			currentAlgorithm: config.Algorithm,
			latencyHistory:   make([]float64, 0, 100),
			errorRateHistory: make([]float64, 0, 100),
		},
	}

	return lb
}

// AddEndpoint adds an endpoint
func (lb *LoadBalancer) AddEndpoint(endpoint *Endpoint) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.endpoints = append(lb.endpoints, endpoint)
	lb.updateHealthyCount()
}

// RemoveEndpoint removes an endpoint
func (lb *LoadBalancer) RemoveEndpoint(address string, port int) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for i, ep := range lb.endpoints {
		if ep.Address == address && ep.Port == port {
			lb.endpoints = append(lb.endpoints[:i], lb.endpoints[i+1:]...)
			lb.updateHealthyCount()
			return true
		}
	}
	return false
}

// GetEndpoints returns all endpoints
func (lb *LoadBalancer) GetEndpoints() []*Endpoint {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	result := make([]*Endpoint, len(lb.endpoints))
	copy(result, lb.endpoints)
	return result
}

func (lb *LoadBalancer) updateHealthyCount() {
	var healthy, unhealthy int64
	for _, ep := range lb.endpoints {
		if ep.Healthy.Load() {
			healthy++
		} else {
			unhealthy++
		}
	}
	lb.stats.HealthyEndpoints.Store(healthy)
	lb.stats.UnhealthyEndpoints.Store(unhealthy)
}

// Select selects an endpoint
func (lb *LoadBalancer) Select(ctx context.Context) (*Endpoint, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.endpoints) == 0 {
		return nil, ErrNoEndpoints
	}

	// Get healthy endpoints
	healthy := lb.getHealthyEndpoints()
	if len(healthy) == 0 {
		return nil, ErrNoHealthy
	}

	lb.stats.TotalSelections.Add(1)

	// Select based on algorithm
	var selected *Endpoint
	switch lb.algorithm {
	case AlgorithmP2C:
		selected = lb.selectP2C(healthy)
	case AlgorithmWeightedP2C:
		selected = lb.selectWeightedP2C(healthy)
	case AlgorithmLeastLoaded:
		selected = lb.selectLeastLoaded(healthy)
	case AlgorithmPEAK_EWMA:
		selected = lb.selectPeakEWMA(healthy)
	case AlgorithmLatencyWeighted:
		selected = lb.selectLatencyWeighted(healthy)
	case AlgorithmAdaptive:
		selected = lb.selectAdaptive(healthy)
	default:
		selected = lb.selectP2C(healthy)
	}

	return selected, nil
}

func (lb *LoadBalancer) getHealthyEndpoints() []*Endpoint {
	healthy := make([]*Endpoint, 0, len(lb.endpoints))
	for _, ep := range lb.endpoints {
		if ep.Healthy.Load() {
			healthy = append(healthy, ep)
		}
	}
	return healthy
}

// P2C: Power of Two Choices
func (lb *LoadBalancer) selectP2C(endpoints []*Endpoint) *Endpoint {
	n := len(endpoints)
	if n == 1 {
		return endpoints[0]
	}

	// Pick two random endpoints
	i := lb.rand.Intn(n)
	j := lb.rand.Intn(n)
	for j == i && n > 1 {
		j = lb.rand.Intn(n)
	}

	// Return the one with fewer active requests
	if endpoints[i].ActiveRequests() <= endpoints[j].ActiveRequests() {
		return endpoints[i]
	}
	return endpoints[j]
}

// Weighted P2C: considers weights
func (lb *LoadBalancer) selectWeightedP2C(endpoints []*Endpoint) *Endpoint {
	n := len(endpoints)
	if n == 1 {
		return endpoints[0]
	}

	// Pick two random endpoints
	i := lb.rand.Intn(n)
	j := lb.rand.Intn(n)
	for j == i && n > 1 {
		j = lb.rand.Intn(n)
	}

	// Return the one with lower load score
	if endpoints[i].Load() <= endpoints[j].Load() {
		return endpoints[i]
	}
	return endpoints[j]
}

// Least Loaded: selects endpoint with fewest active requests
func (lb *LoadBalancer) selectLeastLoaded(endpoints []*Endpoint) *Endpoint {
	var best *Endpoint
	bestLoad := float64(math.MaxFloat64)

	for _, ep := range endpoints {
		load := ep.Load()
		if load < bestLoad {
			bestLoad = load
			best = ep
		}
	}

	return best
}

// Peak EWMA: uses peak EWMA latency for selection
func (lb *LoadBalancer) selectPeakEWMA(endpoints []*Endpoint) *Endpoint {
	var best *Endpoint
	bestScore := float64(math.MaxFloat64)

	for _, ep := range endpoints {
		score := ep.PeakEWMAScore()
		if score < bestScore {
			bestScore = score
			best = ep
		}
	}

	return best
}

// Latency Weighted: uses inverse latency as weight
func (lb *LoadBalancer) selectLatencyWeighted(endpoints []*Endpoint) *Endpoint {
	// Calculate total weight (inverse of latency)
	var totalWeight float64
	weights := make([]float64, len(endpoints))

	for i, ep := range endpoints {
		latency := ep.LatencyScore()
		if latency <= 0 {
			latency = 1 // Default to 1ns if no data
		}
		// Weight is inverse of latency (faster = higher weight)
		weight := 1.0 / latency * float64(ep.Weight)
		weights[i] = weight
		totalWeight += weight
	}

	// Random selection weighted by inverse latency
	r := lb.rand.Float64() * totalWeight
	var cumulative float64
	for i, w := range weights {
		cumulative += w
		if r <= cumulative {
			return endpoints[i]
		}
	}

	return endpoints[len(endpoints)-1]
}

// Adaptive: automatically selects best algorithm based on conditions
func (lb *LoadBalancer) selectAdaptive(endpoints []*Endpoint) *Endpoint {
	lb.adaptiveState.mu.Lock()

	// Periodically evaluate and switch algorithms
	if time.Since(lb.adaptiveState.lastEvaluation) > lb.config.AdaptiveInterval {
		lb.evaluateAndSwitchAlgorithm(endpoints)
		lb.adaptiveState.lastEvaluation = time.Now()
	}

	currentAlgo := lb.adaptiveState.currentAlgorithm
	lb.adaptiveState.mu.Unlock()

	// Use the currently selected algorithm
	switch currentAlgo {
	case AlgorithmP2C:
		return lb.selectP2C(endpoints)
	case AlgorithmPEAK_EWMA:
		return lb.selectPeakEWMA(endpoints)
	case AlgorithmLatencyWeighted:
		return lb.selectLatencyWeighted(endpoints)
	case AlgorithmLeastLoaded:
		return lb.selectLeastLoaded(endpoints)
	default:
		return lb.selectP2C(endpoints)
	}
}

func (lb *LoadBalancer) evaluateAndSwitchAlgorithm(endpoints []*Endpoint) {
	// Calculate current metrics
	var totalLatency float64
	var totalErrors int64
	var totalRequests int64

	for _, ep := range endpoints {
		totalLatency += float64(ep.ewmaLatency.Load())
		totalErrors += ep.totalErrors.Load()
		totalRequests += ep.totalRequests.Load()
	}

	avgLatency := totalLatency / float64(len(endpoints))
	errorRate := float64(0)
	if totalRequests > 0 {
		errorRate = float64(totalErrors) / float64(totalRequests)
	}

	// Record history
	lb.adaptiveState.latencyHistory = append(lb.adaptiveState.latencyHistory, avgLatency)
	lb.adaptiveState.errorRateHistory = append(lb.adaptiveState.errorRateHistory, errorRate)

	// Keep only last 100 samples
	if len(lb.adaptiveState.latencyHistory) > 100 {
		lb.adaptiveState.latencyHistory = lb.adaptiveState.latencyHistory[1:]
		lb.adaptiveState.errorRateHistory = lb.adaptiveState.errorRateHistory[1:]
	}

	// Calculate variance in latency
	variance := calculateVariance(lb.adaptiveState.latencyHistory)

	// Decision logic:
	// - High variance in latency: use Peak EWMA
	// - High error rate: use Least Loaded
	// - Low variance, low errors: use P2C for speed
	// - Otherwise: use Latency Weighted

	if errorRate > 0.1 { // >10% error rate
		lb.adaptiveState.currentAlgorithm = AlgorithmLeastLoaded
	} else if variance > 1e12 { // High variance in latency
		lb.adaptiveState.currentAlgorithm = AlgorithmPEAK_EWMA
	} else if errorRate < 0.01 && variance < 1e9 { // Low errors, low variance
		lb.adaptiveState.currentAlgorithm = AlgorithmP2C
	} else {
		lb.adaptiveState.currentAlgorithm = AlgorithmLatencyWeighted
	}
}

func calculateVariance(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}

	// Calculate mean
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))

	// Calculate variance
	var variance float64
	for _, v := range values {
		diff := v - mean
		variance += diff * diff
	}
	return variance / float64(len(values))
}

// RecordResult records the result of a request
func (lb *LoadBalancer) RecordResult(endpoint *Endpoint, latency time.Duration, err error) {
	endpoint.RecordResponse(latency, err)

	if err != nil {
		lb.stats.FailedRequests.Add(1)
	} else {
		lb.stats.SuccessfulRequests.Add(1)
	}

	lb.updateHealthyCount()
}

// GetStats returns load balancer statistics
func (lb *LoadBalancer) GetStats() map[string]interface{} {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	endpointStats := make([]map[string]interface{}, len(lb.endpoints))
	for i, ep := range lb.endpoints {
		endpointStats[i] = ep.Stats()
	}

	return map[string]interface{}{
		"algorithm":           string(lb.algorithm),
		"total_selections":    lb.stats.TotalSelections.Load(),
		"successful_requests": lb.stats.SuccessfulRequests.Load(),
		"failed_requests":     lb.stats.FailedRequests.Load(),
		"healthy_endpoints":   lb.stats.HealthyEndpoints.Load(),
		"unhealthy_endpoints": lb.stats.UnhealthyEndpoints.Load(),
		"endpoints":           endpointStats,
	}
}

// WeightedRoundRobin implements weighted round robin with smooth distribution
type WeightedRoundRobin struct {
	endpoints     []*Endpoint
	currentWeights []int
	effectiveWeights []int
	mu            sync.Mutex
}

// NewWeightedRoundRobin creates a new weighted round robin balancer
func NewWeightedRoundRobin(endpoints []*Endpoint) *WeightedRoundRobin {
	wrr := &WeightedRoundRobin{
		endpoints:        endpoints,
		currentWeights:   make([]int, len(endpoints)),
		effectiveWeights: make([]int, len(endpoints)),
	}

	for i, ep := range endpoints {
		wrr.effectiveWeights[i] = ep.Weight
	}

	return wrr
}

// Select selects an endpoint using smooth weighted round robin
func (wrr *WeightedRoundRobin) Select() *Endpoint {
	wrr.mu.Lock()
	defer wrr.mu.Unlock()

	if len(wrr.endpoints) == 0 {
		return nil
	}

	// Find total effective weight
	var total int
	for i, ep := range wrr.endpoints {
		if ep.Healthy.Load() {
			total += wrr.effectiveWeights[i]
		}
	}

	if total == 0 {
		return nil
	}

	// Find best endpoint
	var best int = -1
	var bestWeight int = 0

	for i, ep := range wrr.endpoints {
		if !ep.Healthy.Load() {
			continue
		}

		wrr.currentWeights[i] += wrr.effectiveWeights[i]

		if best == -1 || wrr.currentWeights[i] > bestWeight {
			best = i
			bestWeight = wrr.currentWeights[i]
		}
	}

	if best == -1 {
		return nil
	}

	wrr.currentWeights[best] -= total
	return wrr.endpoints[best]
}

// Subsetter provides endpoint subsetting for large clusters
type Subsetter struct {
	fullSet    []*Endpoint
	subsetSize int
	subset     []*Endpoint
	lastUpdate time.Time
	interval   time.Duration
	mu         sync.RWMutex
	rand       *rand.Rand
}

// NewSubsetter creates a new endpoint subsetter
func NewSubsetter(subsetSize int, interval time.Duration) *Subsetter {
	return &Subsetter{
		subsetSize: subsetSize,
		interval:   interval,
		rand:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// SetEndpoints sets the full endpoint set
func (s *Subsetter) SetEndpoints(endpoints []*Endpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fullSet = endpoints
	s.updateSubset()
}

// GetSubset returns the current subset
func (s *Subsetter) GetSubset() []*Endpoint {
	s.mu.Lock()
	defer s.mu.Unlock()

	if time.Since(s.lastUpdate) > s.interval {
		s.updateSubset()
	}

	result := make([]*Endpoint, len(s.subset))
	copy(result, s.subset)
	return result
}

func (s *Subsetter) updateSubset() {
	n := len(s.fullSet)
	if n <= s.subsetSize {
		s.subset = s.fullSet
		s.lastUpdate = time.Now()
		return
	}

	// Random selection without replacement
	indices := s.rand.Perm(n)[:s.subsetSize]
	sort.Ints(indices)

	s.subset = make([]*Endpoint, s.subsetSize)
	for i, idx := range indices {
		s.subset[i] = s.fullSet[idx]
	}
	s.lastUpdate = time.Now()
}
