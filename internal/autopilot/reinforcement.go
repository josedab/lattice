package autopilot

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// RLConfig configures the reinforcement learning optimizer.
type RLConfig struct {
	// LearningRate controls how quickly the model adapts (0.0-1.0).
	LearningRate float64
	// DiscountFactor weighs future vs immediate rewards (0.0-1.0).
	DiscountFactor float64
	// ExplorationRate controls random action selection (epsilon-greedy).
	ExplorationRate float64
	// ExplorationDecay reduces exploration over time.
	ExplorationDecay float64
	// MinExplorationRate is the floor for exploration.
	MinExplorationRate float64
	// HistoryWindow is how far back to consider for rewards.
	HistoryWindow time.Duration
	// MaxEpisodes caps total learning episodes.
	MaxEpisodes int
	// GuardrailMaxChange caps maximum config change per step (percentage).
	GuardrailMaxChange float64
	// GuardrailMinHealthy is the minimum healthy endpoint ratio.
	GuardrailMinHealthy float64
	// RewardWeights configures the reward function components.
	RewardWeights RewardWeights
}

// RewardWeights configures the reward function.
type RewardWeights struct {
	LatencyReduction float64 `json:"latency_reduction"`
	ErrorReduction   float64 `json:"error_reduction"`
	ThroughputGain   float64 `json:"throughput_gain"`
	Stability        float64 `json:"stability"`
}

// DefaultRLConfig returns default RL configuration.
func DefaultRLConfig() *RLConfig {
	return &RLConfig{
		LearningRate:        0.1,
		DiscountFactor:      0.95,
		ExplorationRate:     0.3,
		ExplorationDecay:    0.995,
		MinExplorationRate:  0.05,
		HistoryWindow:       10 * time.Minute,
		MaxEpisodes:         10000,
		GuardrailMaxChange:  15.0,
		GuardrailMinHealthy: 0.5,
		RewardWeights: RewardWeights{
			LatencyReduction: 0.4,
			ErrorReduction:   0.3,
			ThroughputGain:   0.2,
			Stability:        0.1,
		},
	}
}

// RLState represents the observed environment state.
type RLState struct {
	ClusterName    string            `json:"cluster_name"`
	AvgLatencyMs   float64           `json:"avg_latency_ms"`
	P99LatencyMs   float64           `json:"p99_latency_ms"`
	ErrorRate      float64           `json:"error_rate"`
	RequestRate    float64           `json:"request_rate"`
	EndpointStates []EndpointRLState `json:"endpoint_states"`
	Timestamp      time.Time         `json:"timestamp"`
}

// EndpointRLState represents per-endpoint state.
type EndpointRLState struct {
	Name      string  `json:"name"`
	LatencyMs float64 `json:"latency_ms"`
	ErrorRate float64 `json:"error_rate"`
	Weight    float64 `json:"weight"`
	Healthy   bool    `json:"healthy"`
}

// RLAction represents an action the RL agent can take.
type RLAction struct {
	Type         RLActionType       `json:"type"`
	WeightDeltas map[string]float64 `json:"weight_deltas,omitempty"`
	CBThreshold  float64            `json:"cb_threshold,omitempty"`
	RetryBudget  int                `json:"retry_budget,omitempty"`
}

// RLActionType defines the types of actions.
type RLActionType int

const (
	ActionAdjustWeights RLActionType = iota
	ActionTuneCircuitBreaker
	ActionTuneRetryBudget
	ActionNoOp
)

func (a RLActionType) String() string {
	switch a {
	case ActionAdjustWeights:
		return "adjust_weights"
	case ActionTuneCircuitBreaker:
		return "tune_circuit_breaker"
	case ActionTuneRetryBudget:
		return "tune_retry_budget"
	case ActionNoOp:
		return "no_op"
	default:
		return "unknown"
	}
}

// RLEpisode records one step of the RL process.
type RLEpisode struct {
	State     RLState   `json:"state"`
	Action    RLAction  `json:"action"`
	Reward    float64   `json:"reward"`
	NextState RLState   `json:"next_state"`
	Timestamp time.Time `json:"timestamp"`
}

// RLOptimizer uses reinforcement learning for traffic optimization.
type RLOptimizer struct {
	config   *RLConfig
	qTable   map[string]map[string]float64 // state_key -> action_key -> Q-value
	episodes []RLEpisode
	baseline map[string]*BaselineMetrics
	mu       sync.RWMutex
}

// BaselineMetrics stores the baseline metrics for reward calculation.
type BaselineMetrics struct {
	AvgLatencyMs float64
	P99LatencyMs float64
	ErrorRate    float64
	RequestRate  float64
	CapturedAt   time.Time
}

// NewRLOptimizer creates a new RL-based optimizer.
func NewRLOptimizer(config *RLConfig) *RLOptimizer {
	if config == nil {
		config = DefaultRLConfig()
	}
	return &RLOptimizer{
		config:   config,
		qTable:   make(map[string]map[string]float64),
		episodes: make([]RLEpisode, 0, 1000),
		baseline: make(map[string]*BaselineMetrics),
	}
}

// ObserveState converts a cluster snapshot to an RL state.
func (rl *RLOptimizer) ObserveState(clusterName string, snapshot ClusterSnapshot) RLState {
	state := RLState{
		ClusterName: clusterName,
		ErrorRate:   snapshot.ErrorRate,
		RequestRate: float64(snapshot.TotalRequests),
		Timestamp:   time.Now(),
	}

	var totalLatency float64
	var maxP99 float64
	count := 0

	for name, ep := range snapshot.Endpoints {
		epState := EndpointRLState{
			Name:      name,
			LatencyMs: float64(ep.AvgLatency.Milliseconds()),
			ErrorRate: ep.ErrorRate,
			Healthy:   ep.ErrorRate < 0.5,
		}
		state.EndpointStates = append(state.EndpointStates, epState)

		totalLatency += float64(ep.P50Latency.Milliseconds())
		p99 := float64(ep.P99Latency.Milliseconds())
		if p99 > maxP99 {
			maxP99 = p99
		}
		count++
	}

	if count > 0 {
		state.AvgLatencyMs = totalLatency / float64(count)
	}
	state.P99LatencyMs = maxP99

	return state
}

// SelectAction chooses an action using epsilon-greedy policy.
func (rl *RLOptimizer) SelectAction(state RLState) RLAction {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	stateKey := rl.stateKey(state)

	// Epsilon-greedy exploration
	if pseudoRandom(state.Timestamp.UnixNano()) < rl.config.ExplorationRate {
		return rl.randomAction(state)
	}

	// Exploit: choose best known action
	actions, ok := rl.qTable[stateKey]
	if !ok || len(actions) == 0 {
		return rl.defaultAction(state)
	}

	bestAction := ""
	bestValue := math.Inf(-1)
	for actionKey, value := range actions {
		if value > bestValue {
			bestValue = value
			bestAction = actionKey
		}
	}

	return rl.decodeAction(bestAction, state)
}

// CalculateReward computes the reward for a state transition.
func (rl *RLOptimizer) CalculateReward(prevState, newState RLState) float64 {
	rl.mu.RLock()
	baseline := rl.baseline[prevState.ClusterName]
	rl.mu.RUnlock()

	if baseline == nil {
		// First observation; use previous state as baseline
		baseline = &BaselineMetrics{
			AvgLatencyMs: prevState.AvgLatencyMs,
			P99LatencyMs: prevState.P99LatencyMs,
			ErrorRate:    prevState.ErrorRate,
			RequestRate:  prevState.RequestRate,
		}
	}

	w := rl.config.RewardWeights

	// Latency improvement (positive = good)
	latencyReward := 0.0
	if baseline.P99LatencyMs > 0 {
		latencyReward = (baseline.P99LatencyMs - newState.P99LatencyMs) / baseline.P99LatencyMs
	}

	// Error reduction (positive = good)
	errorReward := 0.0
	if baseline.ErrorRate > 0 {
		errorReward = (baseline.ErrorRate - newState.ErrorRate) / baseline.ErrorRate
	} else if newState.ErrorRate == 0 {
		errorReward = 1.0
	}

	// Throughput gain
	throughputReward := 0.0
	if baseline.RequestRate > 0 {
		throughputReward = (newState.RequestRate - baseline.RequestRate) / baseline.RequestRate
	}

	// Stability (penalize large changes)
	stabilityReward := 1.0 - math.Abs(latencyReward)

	reward := w.LatencyReduction*latencyReward +
		w.ErrorReduction*errorReward +
		w.ThroughputGain*throughputReward +
		w.Stability*stabilityReward

	return clamp(reward, -1.0, 1.0)
}

// UpdateQTable updates the Q-table after an episode.
func (rl *RLOptimizer) UpdateQTable(episode RLEpisode) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	stateKey := rl.stateKey(episode.State)
	actionKey := rl.actionKey(episode.Action)
	nextStateKey := rl.stateKey(episode.NextState)

	// Initialize Q-table entries if needed
	if rl.qTable[stateKey] == nil {
		rl.qTable[stateKey] = make(map[string]float64)
	}

	// Get max Q-value for next state
	maxNextQ := 0.0
	if nextActions, ok := rl.qTable[nextStateKey]; ok {
		for _, v := range nextActions {
			if v > maxNextQ {
				maxNextQ = v
			}
		}
	}

	// Q-learning update: Q(s,a) = Q(s,a) + α * (r + γ * max Q(s',a') - Q(s,a))
	oldQ := rl.qTable[stateKey][actionKey]
	newQ := oldQ + rl.config.LearningRate*(episode.Reward+rl.config.DiscountFactor*maxNextQ-oldQ)
	rl.qTable[stateKey][actionKey] = newQ

	// Decay exploration
	if rl.config.ExplorationRate > rl.config.MinExplorationRate {
		rl.config.ExplorationRate *= rl.config.ExplorationDecay
	}

	// Record episode
	rl.episodes = append(rl.episodes, episode)
	if len(rl.episodes) > rl.config.MaxEpisodes {
		rl.episodes = rl.episodes[len(rl.episodes)-rl.config.MaxEpisodes:]
	}
}

// UpdateBaseline updates the baseline metrics for a cluster.
func (rl *RLOptimizer) UpdateBaseline(clusterName string, state RLState) {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.baseline[clusterName] = &BaselineMetrics{
		AvgLatencyMs: state.AvgLatencyMs,
		P99LatencyMs: state.P99LatencyMs,
		ErrorRate:    state.ErrorRate,
		RequestRate:  state.RequestRate,
		CapturedAt:   time.Now(),
	}
}

// ApplyGuardrails validates an action against safety guardrails.
func (rl *RLOptimizer) ApplyGuardrails(action RLAction, state RLState) (RLAction, bool) {
	switch action.Type {
	case ActionAdjustWeights:
		// Clamp weight deltas
		for name, delta := range action.WeightDeltas {
			clamped := clamp(delta, -rl.config.GuardrailMaxChange, rl.config.GuardrailMaxChange)
			action.WeightDeltas[name] = clamped
		}

		// Ensure minimum healthy endpoints maintain weight
		healthyCount := 0
		for _, ep := range state.EndpointStates {
			if ep.Healthy {
				healthyCount++
			}
		}
		healthyRatio := float64(healthyCount) / float64(max(len(state.EndpointStates), 1))
		if healthyRatio < rl.config.GuardrailMinHealthy {
			return RLAction{Type: ActionNoOp}, false
		}

	case ActionTuneCircuitBreaker:
		// Don't allow disabling circuit breaker entirely
		if action.CBThreshold <= 0 || action.CBThreshold > 1.0 {
			action.CBThreshold = clamp(action.CBThreshold, 0.01, 0.5)
		}

	case ActionTuneRetryBudget:
		// Cap retry budget
		if action.RetryBudget < 0 {
			action.RetryBudget = 0
		}
		if action.RetryBudget > 5 {
			action.RetryBudget = 5
		}
	}

	return action, true
}

// GetEpisodes returns recorded episodes.
func (rl *RLOptimizer) GetEpisodes() []RLEpisode {
	rl.mu.RLock()
	defer rl.mu.RUnlock()
	result := make([]RLEpisode, len(rl.episodes))
	copy(result, rl.episodes)
	return result
}

// GetStats returns RL optimizer statistics.
func (rl *RLOptimizer) GetStats() RLStats {
	rl.mu.RLock()
	defer rl.mu.RUnlock()

	totalReward := 0.0
	for _, ep := range rl.episodes {
		totalReward += ep.Reward
	}

	avgReward := 0.0
	if len(rl.episodes) > 0 {
		avgReward = totalReward / float64(len(rl.episodes))
	}

	return RLStats{
		TotalEpisodes:   len(rl.episodes),
		QTableSize:      len(rl.qTable),
		ExplorationRate: rl.config.ExplorationRate,
		AvgReward:       avgReward,
		TotalReward:     totalReward,
		BaselinesSet:    len(rl.baseline),
	}
}

// RLStats contains RL optimizer statistics.
type RLStats struct {
	TotalEpisodes   int     `json:"total_episodes"`
	QTableSize      int     `json:"q_table_size"`
	ExplorationRate float64 `json:"exploration_rate"`
	AvgReward       float64 `json:"avg_reward"`
	TotalReward     float64 `json:"total_reward"`
	BaselinesSet    int     `json:"baselines_set"`
}

// ToRecommendations converts an RL action into autopilot recommendations.
func (rl *RLOptimizer) ToRecommendations(action RLAction, state RLState) []Recommendation {
	var recs []Recommendation

	switch action.Type {
	case ActionAdjustWeights:
		newWeights := make(map[string]uint32)
		oldWeights := make(map[string]uint32)
		for _, ep := range state.EndpointStates {
			oldW := uint32(math.Max(ep.Weight, 1))
			delta := action.WeightDeltas[ep.Name]
			newW := uint32(math.Max(float64(oldW)*(1+delta/100.0), 1))
			oldWeights[ep.Name] = oldW
			newWeights[ep.Name] = newW
		}
		recs = append(recs, Recommendation{
			Type:      RecommendationWeightAdjust,
			Cluster:   state.ClusterName,
			Reason:    "RL optimizer: weight adjustment based on learned policy",
			Detail:    WeightAdjustment{OldWeights: oldWeights, NewWeights: newWeights},
			Score:     0.8,
			Timestamp: time.Now(),
		})

	case ActionTuneCircuitBreaker:
		maxReqs := uint32(100)
		if action.CBThreshold > 0.1 {
			maxReqs = 50
		}
		recs = append(recs, Recommendation{
			Type:    RecommendationCircuitBreaker,
			Cluster: state.ClusterName,
			Reason:  fmt.Sprintf("RL optimizer: circuit breaker tuning (threshold=%.2f)", action.CBThreshold),
			Detail: CircuitBreakerTuning{
				MaxConnections:     1024,
				MaxPendingRequests: maxReqs,
				MaxRequests:        maxReqs * 2,
				MaxRetries:         uint32(action.RetryBudget),
				ErrorThreshold:     action.CBThreshold,
			},
			Score:     0.7,
			Timestamp: time.Now(),
		})

	case ActionTuneRetryBudget:
		recs = append(recs, Recommendation{
			Type:    RecommendationRetryPolicy,
			Cluster: state.ClusterName,
			Reason:  fmt.Sprintf("RL optimizer: retry budget=%d", action.RetryBudget),
			Detail: RetryTuning{
				NumRetries:    uint32(action.RetryBudget),
				PerTryTimeout: 500 * time.Millisecond,
				BackoffBase:   25 * time.Millisecond,
				BackoffMax:    250 * time.Millisecond,
			},
			Score:     0.6,
			Timestamp: time.Now(),
		})
	}

	return recs
}

// Helper functions

func (rl *RLOptimizer) stateKey(state RLState) string {
	// Discretize state into buckets for the Q-table
	latBucket := int(state.AvgLatencyMs / 10)
	errBucket := int(state.ErrorRate * 100)
	epCount := len(state.EndpointStates)
	return fmt.Sprintf("%s:lat%d:err%d:ep%d", state.ClusterName, latBucket, errBucket, epCount)
}

func (rl *RLOptimizer) actionKey(action RLAction) string {
	return fmt.Sprintf("%s", action.Type)
}

func (rl *RLOptimizer) randomAction(state RLState) RLAction {
	// Select a random action type based on state conditions
	seed := state.Timestamp.UnixNano()
	actionType := RLActionType(seed % 3)

	switch actionType {
	case ActionAdjustWeights:
		deltas := make(map[string]float64)
		for i, ep := range state.EndpointStates {
			delta := (pseudoRandom(seed+int64(i)) - 0.5) * rl.config.GuardrailMaxChange * 2
			deltas[ep.Name] = delta
		}
		return RLAction{Type: ActionAdjustWeights, WeightDeltas: deltas}

	case ActionTuneCircuitBreaker:
		threshold := 0.05 + pseudoRandom(seed)*0.45
		return RLAction{Type: ActionTuneCircuitBreaker, CBThreshold: threshold}

	case ActionTuneRetryBudget:
		budget := int(pseudoRandom(seed)*4) + 1
		return RLAction{Type: ActionTuneRetryBudget, RetryBudget: budget}

	default:
		return RLAction{Type: ActionNoOp}
	}
}

func (rl *RLOptimizer) defaultAction(state RLState) RLAction {
	// Choose action based on current state heuristics
	if state.ErrorRate > 0.05 {
		return RLAction{Type: ActionTuneCircuitBreaker, CBThreshold: state.ErrorRate}
	}
	if state.P99LatencyMs > 100 {
		deltas := make(map[string]float64)
		for _, ep := range state.EndpointStates {
			if ep.LatencyMs > state.AvgLatencyMs*1.5 {
				deltas[ep.Name] = -5.0 // Reduce weight of slow endpoints
			} else {
				deltas[ep.Name] = 2.0 // Increase weight of fast endpoints
			}
		}
		return RLAction{Type: ActionAdjustWeights, WeightDeltas: deltas}
	}
	return RLAction{Type: ActionNoOp}
}

func (rl *RLOptimizer) decodeAction(actionKey string, state RLState) RLAction {
	switch actionKey {
	case "adjust_weights":
		return rl.defaultAction(state)
	case "tune_circuit_breaker":
		return RLAction{Type: ActionTuneCircuitBreaker, CBThreshold: state.ErrorRate * 1.5}
	case "tune_retry_budget":
		budget := 2
		if state.ErrorRate > 0.1 {
			budget = 3
		}
		return RLAction{Type: ActionTuneRetryBudget, RetryBudget: budget}
	default:
		return RLAction{Type: ActionNoOp}
	}
}

// pseudoRandom returns a deterministic pseudo-random float in [0,1) from a seed.
func pseudoRandom(seed int64) float64 {
	// Simple LCG for deterministic behavior in tests
	x := uint64(seed)*6364136223846793005 + 1442695040888963407
	return float64(x>>33) / float64(1<<31)
}

func clamp(v, min, max float64) float64 {
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}
