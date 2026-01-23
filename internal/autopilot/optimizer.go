package autopilot

import (
	"math"
	"time"
)

// RecommendationType identifies the type of recommendation.
type RecommendationType int

const (
	RecommendationWeightAdjust RecommendationType = iota
	RecommendationCircuitBreaker
	RecommendationRetryPolicy
)

func (t RecommendationType) String() string {
	switch t {
	case RecommendationWeightAdjust:
		return "weight_adjust"
	case RecommendationCircuitBreaker:
		return "circuit_breaker"
	case RecommendationRetryPolicy:
		return "retry_policy"
	default:
		return "unknown"
	}
}

// Recommendation represents an auto-pilot configuration recommendation.
type Recommendation struct {
	Type      RecommendationType `json:"type"`
	Cluster   string             `json:"cluster"`
	Reason    string             `json:"reason"`
	Detail    any                `json:"detail"`
	Score     float64            `json:"score"`
	Applied   bool               `json:"applied"`
	Error     string             `json:"error,omitempty"`
	Timestamp time.Time          `json:"timestamp"`
}

// WeightAdjustment recommends new endpoint weights.
type WeightAdjustment struct {
	OldWeights map[string]uint32 `json:"old_weights"`
	NewWeights map[string]uint32 `json:"new_weights"`
}

// CircuitBreakerTuning recommends circuit breaker settings.
type CircuitBreakerTuning struct {
	MaxConnections     uint32  `json:"max_connections"`
	MaxPendingRequests uint32  `json:"max_pending_requests"`
	MaxRequests        uint32  `json:"max_requests"`
	MaxRetries         uint32  `json:"max_retries"`
	ErrorThreshold     float64 `json:"error_threshold"`
}

// RetryTuning recommends retry policy settings.
type RetryTuning struct {
	NumRetries    uint32        `json:"num_retries"`
	PerTryTimeout time.Duration `json:"per_try_timeout"`
	BackoffBase   time.Duration `json:"backoff_base"`
	BackoffMax    time.Duration `json:"backoff_max"`
}

// Optimizer generates optimization recommendations from cluster snapshots.
type Optimizer struct {
	config *EngineConfig
}

// NewOptimizer creates a new optimizer.
func NewOptimizer(config *EngineConfig) *Optimizer {
	return &Optimizer{config: config}
}

// Optimize analyzes a cluster snapshot and generates recommendations.
func (o *Optimizer) Optimize(clusterName string, snapshot ClusterSnapshot) []Recommendation {
	var recs []Recommendation

	if rec, ok := o.optimizeWeights(clusterName, snapshot); ok {
		recs = append(recs, rec)
	}

	if rec, ok := o.optimizeCircuitBreaker(clusterName, snapshot); ok {
		recs = append(recs, rec)
	}

	if rec, ok := o.optimizeRetries(clusterName, snapshot); ok {
		recs = append(recs, rec)
	}

	return recs
}

// optimizeWeights adjusts routing weights based on endpoint performance.
// Endpoints with lower latency and error rates get higher weights.
func (o *Optimizer) optimizeWeights(clusterName string, snapshot ClusterSnapshot) (Recommendation, bool) {
	if len(snapshot.Endpoints) < 2 {
		return Recommendation{}, false
	}

	// Calculate performance score for each endpoint (lower is better)
	scores := make(map[string]float64)
	var totalScore float64

	for name, ep := range snapshot.Endpoints {
		if ep.Requests == 0 {
			continue
		}
		// Score = weighted combination of latency and error rate
		latencyScore := float64(ep.P50Latency.Milliseconds())
		errorPenalty := ep.ErrorRate * 1000 // Heavy penalty for errors
		score := 1.0 / (latencyScore + errorPenalty + 1.0)
		scores[name] = score
		totalScore += score
	}

	if totalScore == 0 {
		return Recommendation{}, false
	}

	// Convert scores to weights (1-100 scale)
	newWeights := make(map[string]uint32, len(scores))
	oldWeights := make(map[string]uint32, len(scores))
	maxDiff := 0.0

	for name, score := range scores {
		normalizedWeight := uint32(math.Round((score / totalScore) * 100))
		if normalizedWeight < 1 {
			normalizedWeight = 1
		}
		newWeights[name] = normalizedWeight
		// Assume equal starting weights
		oldWeights[name] = uint32(100 / len(scores))
		diff := math.Abs(float64(newWeights[name]) - float64(oldWeights[name]))
		if diff > maxDiff {
			maxDiff = diff
		}
	}

	// Only recommend if change exceeds convergence threshold
	if maxDiff < o.config.ConvergenceThreshold*100 {
		return Recommendation{}, false
	}

	// Clamp adjustment to MaxAdjustmentPercent
	for name := range newWeights {
		old := float64(oldWeights[name])
		new_ := float64(newWeights[name])
		maxChange := old * (o.config.MaxAdjustmentPercent / 100.0)
		if new_-old > maxChange {
			newWeights[name] = uint32(old + maxChange)
		} else if old-new_ > maxChange {
			newWeights[name] = uint32(old - maxChange)
		}
	}

	return Recommendation{
		Type:    RecommendationWeightAdjust,
		Cluster: clusterName,
		Reason:  "endpoint performance imbalance detected",
		Detail: WeightAdjustment{
			OldWeights: oldWeights,
			NewWeights: newWeights,
		},
		Score:     maxDiff / 100.0,
		Timestamp: time.Now(),
	}, true
}

// optimizeCircuitBreaker tunes circuit breaker thresholds based on error patterns.
func (o *Optimizer) optimizeCircuitBreaker(clusterName string, snapshot ClusterSnapshot) (Recommendation, bool) {
	if snapshot.ErrorRate < 0.01 {
		return Recommendation{}, false
	}

	// High error rate: tighten circuit breaker
	maxRequests := uint32(100)
	if snapshot.ErrorRate > 0.1 {
		maxRequests = 50
	} else if snapshot.ErrorRate > 0.05 {
		maxRequests = 75
	}

	return Recommendation{
		Type:    RecommendationCircuitBreaker,
		Cluster: clusterName,
		Reason:  "error rate exceeds threshold",
		Detail: CircuitBreakerTuning{
			MaxConnections:     1024,
			MaxPendingRequests: maxRequests,
			MaxRequests:        maxRequests * 2,
			MaxRetries:         3,
			ErrorThreshold:     snapshot.ErrorRate,
		},
		Score:     snapshot.ErrorRate,
		Timestamp: time.Now(),
	}, true
}

// optimizeRetries tunes retry policy based on transient error patterns.
func (o *Optimizer) optimizeRetries(clusterName string, snapshot ClusterSnapshot) (Recommendation, bool) {
	// Analyze 5xx rate across endpoints to determine if retries help
	var total5xx, totalReqs int64
	var maxP99 time.Duration

	for _, ep := range snapshot.Endpoints {
		totalReqs += ep.Requests
		total5xx += int64(ep.ErrorRate * float64(ep.Requests))
		if ep.P99Latency > maxP99 {
			maxP99 = ep.P99Latency
		}
	}

	transientRate := safeDiv(float64(total5xx), float64(totalReqs))
	if transientRate < 0.005 {
		return Recommendation{}, false
	}

	// Scale retries based on transient error rate
	numRetries := uint32(1)
	if transientRate > 0.05 {
		numRetries = 3
	} else if transientRate > 0.02 {
		numRetries = 2
	}

	// Per-try timeout based on observed P99
	perTryTimeout := maxP99 * 2
	if perTryTimeout < 100*time.Millisecond {
		perTryTimeout = 100 * time.Millisecond
	}
	if perTryTimeout > 10*time.Second {
		perTryTimeout = 10 * time.Second
	}

	return Recommendation{
		Type:    RecommendationRetryPolicy,
		Cluster: clusterName,
		Reason:  "transient errors detected, retries may improve reliability",
		Detail: RetryTuning{
			NumRetries:    numRetries,
			PerTryTimeout: perTryTimeout,
			BackoffBase:   25 * time.Millisecond,
			BackoffMax:    250 * time.Millisecond,
		},
		Score:     transientRate,
		Timestamp: time.Now(),
	}, true
}
