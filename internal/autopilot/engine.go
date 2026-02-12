package autopilot

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// EngineState represents the current state of the auto-pilot engine.
type EngineState int

const (
	EngineStateStopped EngineState = iota
	EngineStateRunning
	EngineStatePaused
	EngineStateLearning
)

func (s EngineState) String() string {
	switch s {
	case EngineStateStopped:
		return "stopped"
	case EngineStateRunning:
		return "running"
	case EngineStatePaused:
		return "paused"
	case EngineStateLearning:
		return "learning"
	default:
		return "unknown"
	}
}

// EngineConfig configures the auto-pilot engine.
type EngineConfig struct {
	// EvalInterval is the interval between optimization evaluations.
	EvalInterval time.Duration
	// LearningPeriod is the initial observation period before making changes.
	LearningPeriod time.Duration
	// MaxAdjustmentPercent is the maximum percentage change per evaluation cycle.
	MaxAdjustmentPercent float64
	// MinSampleSize is the minimum number of requests before evaluation.
	MinSampleSize int
	// ConvergenceThreshold defines when metrics are considered stable.
	ConvergenceThreshold float64
	// RollbackOnRegression enables automatic rollback on performance regression.
	RollbackOnRegression bool
	// DryRun logs recommendations without applying them.
	DryRun bool
}

// DefaultEngineConfig returns a default engine configuration.
func DefaultEngineConfig() *EngineConfig {
	return &EngineConfig{
		EvalInterval:         30 * time.Second,
		LearningPeriod:       5 * time.Minute,
		MaxAdjustmentPercent: 10.0,
		MinSampleSize:        100,
		ConvergenceThreshold: 0.05,
		RollbackOnRegression: true,
		DryRun:               false,
	}
}

// Engine is the auto-pilot optimization engine.
type Engine struct {
	config       *EngineConfig
	state        EngineState
	optimizer    *Optimizer
	rlOptimizer  *RLOptimizer
	timeSeries   *TimeSeriesStore
	collector    *MetricsCollector
	applier      ConfigApplier
	callbacks    []func(Recommendation)
	history      []Recommendation
	mu           sync.RWMutex
	cancelFunc   context.CancelFunc
	enableRL     bool
	lastRLStates map[string]RLState
}

// ConfigApplier applies configuration changes to the mesh.
type ConfigApplier interface {
	ApplyWeights(clusterName string, weights map[string]uint32) error
	ApplyCircuitBreaker(clusterName string, cfg CircuitBreakerTuning) error
	ApplyRetryPolicy(routeName string, cfg RetryTuning) error
}

// NewEngine creates a new auto-pilot engine.
func NewEngine(config *EngineConfig, applier ConfigApplier) *Engine {
	if config == nil {
		config = DefaultEngineConfig()
	}
	return &Engine{
		config:       config,
		state:        EngineStateStopped,
		optimizer:    NewOptimizer(config),
		rlOptimizer:  NewRLOptimizer(nil),
		timeSeries:   NewTimeSeriesStore(nil),
		collector:    NewMetricsCollector(),
		applier:      applier,
		history:      make([]Recommendation, 0, 100),
		lastRLStates: make(map[string]RLState),
	}
}

// NewEngineWithRL creates a new auto-pilot engine with RL configuration.
func NewEngineWithRL(config *EngineConfig, rlConfig *RLConfig, applier ConfigApplier) *Engine {
	if config == nil {
		config = DefaultEngineConfig()
	}
	return &Engine{
		config:       config,
		state:        EngineStateStopped,
		optimizer:    NewOptimizer(config),
		rlOptimizer:  NewRLOptimizer(rlConfig),
		timeSeries:   NewTimeSeriesStore(nil),
		collector:    NewMetricsCollector(),
		applier:      applier,
		history:      make([]Recommendation, 0, 100),
		enableRL:     true,
		lastRLStates: make(map[string]RLState),
	}
}

// SetRLEnabled enables or disables reinforcement learning.
func (e *Engine) SetRLEnabled(enabled bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.enableRL = enabled
}

// GetRLStats returns RL optimizer statistics.
func (e *Engine) GetRLStats() RLStats {
	return e.rlOptimizer.GetStats()
}

// GetTimeSeries returns the time-series store.
func (e *Engine) GetTimeSeries() *TimeSeriesStore {
	return e.timeSeries
}

// Start begins the auto-pilot optimization loop.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.state != EngineStateStopped {
		e.mu.Unlock()
		return fmt.Errorf("engine already running")
	}
	e.state = EngineStateLearning
	ctx, e.cancelFunc = context.WithCancel(ctx)
	e.mu.Unlock()

	go e.run(ctx)
	return nil
}

// Stop stops the auto-pilot engine.
func (e *Engine) Stop() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cancelFunc != nil {
		e.cancelFunc()
	}
	e.state = EngineStateStopped
}

// Pause pauses the auto-pilot engine without stopping metric collection.
func (e *Engine) Pause() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == EngineStateRunning {
		e.state = EngineStatePaused
	}
}

// Resume resumes a paused engine.
func (e *Engine) Resume() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == EngineStatePaused {
		e.state = EngineStateRunning
	}
}

// State returns the current engine state.
func (e *Engine) State() EngineState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.state
}

// OnRecommendation registers a callback for new recommendations.
func (e *Engine) OnRecommendation(cb func(Recommendation)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.callbacks = append(e.callbacks, cb)
}

// RecordRequest records a request observation for the auto-pilot to analyze.
func (e *Engine) RecordRequest(obs RequestObservation) {
	e.collector.Record(obs)
}

// GetRecommendations returns the history of recommendations.
func (e *Engine) GetRecommendations() []Recommendation {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := make([]Recommendation, len(e.history))
	copy(result, e.history)
	return result
}

// GetStats returns current engine statistics.
func (e *Engine) GetStats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return EngineStats{
		State:                e.state.String(),
		TotalObservations:    e.collector.TotalObservations(),
		TotalRecommendations: len(e.history),
		ClusterStats:         e.collector.GetClusterStats(),
	}
}

func (e *Engine) run(ctx context.Context) {
	learningTimer := time.NewTimer(e.config.LearningPeriod)
	defer learningTimer.Stop()

	ticker := time.NewTicker(e.config.EvalInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-learningTimer.C:
			e.mu.Lock()
			if e.state == EngineStateLearning {
				e.state = EngineStateRunning
			}
			e.mu.Unlock()
		case <-ticker.C:
			e.mu.RLock()
			state := e.state
			e.mu.RUnlock()

			if state != EngineStateRunning {
				continue
			}
			e.evaluate()
		}
	}
}

func (e *Engine) evaluate() {
	snapshots := e.collector.Snapshot()
	if len(snapshots) == 0 {
		return
	}

	for clusterName, snapshot := range snapshots {
		if snapshot.TotalRequests < int64(e.config.MinSampleSize) {
			continue
		}

		// Record time-series data
		e.timeSeries.Record(clusterName, snapshot)

		var recs []Recommendation

		e.mu.RLock()
		useRL := e.enableRL
		e.mu.RUnlock()

		if useRL {
			recs = e.evaluateRL(clusterName, snapshot)
		} else {
			recs = e.optimizer.Optimize(clusterName, snapshot)
		}

		for _, rec := range recs {
			e.mu.Lock()
			e.history = append(e.history, rec)
			callbacks := make([]func(Recommendation), len(e.callbacks))
			copy(callbacks, e.callbacks)
			e.mu.Unlock()

			for _, cb := range callbacks {
				cb(rec)
			}

			if !e.config.DryRun {
				e.apply(rec)
			}
		}
	}
}

func (e *Engine) evaluateRL(clusterName string, snapshot ClusterSnapshot) []Recommendation {
	// Observe current state
	currentState := e.rlOptimizer.ObserveState(clusterName, snapshot)

	// If we have a previous state, compute reward and update Q-table
	e.mu.RLock()
	prevState, hasPrev := e.lastRLStates[clusterName]
	e.mu.RUnlock()

	if hasPrev {
		reward := e.rlOptimizer.CalculateReward(prevState, currentState)
		action := e.rlOptimizer.SelectAction(prevState)
		episode := RLEpisode{
			State:     prevState,
			Action:    action,
			Reward:    reward,
			NextState: currentState,
			Timestamp: time.Now(),
		}
		e.rlOptimizer.UpdateQTable(episode)
	} else {
		// Set baseline on first observation
		e.rlOptimizer.UpdateBaseline(clusterName, currentState)
	}

	// Select action for current state
	action := e.rlOptimizer.SelectAction(currentState)

	// Apply guardrails
	action, safe := e.rlOptimizer.ApplyGuardrails(action, currentState)
	if !safe {
		e.mu.Lock()
		e.lastRLStates[clusterName] = currentState
		e.mu.Unlock()
		return nil
	}

	// Store current state for next episode
	e.mu.Lock()
	e.lastRLStates[clusterName] = currentState
	e.mu.Unlock()

	if action.Type == ActionNoOp {
		return nil
	}

	return e.rlOptimizer.ToRecommendations(action, currentState)
}

func (e *Engine) apply(rec Recommendation) {
	if e.applier == nil {
		return
	}

	var err error
	switch rec.Type {
	case RecommendationWeightAdjust:
		if wa, ok := rec.Detail.(WeightAdjustment); ok {
			err = e.applier.ApplyWeights(rec.Cluster, wa.NewWeights)
		}
	case RecommendationCircuitBreaker:
		if cb, ok := rec.Detail.(CircuitBreakerTuning); ok {
			err = e.applier.ApplyCircuitBreaker(rec.Cluster, cb)
		}
	case RecommendationRetryPolicy:
		if rp, ok := rec.Detail.(RetryTuning); ok {
			err = e.applier.ApplyRetryPolicy(rec.Cluster, rp)
		}
	}

	if err != nil {
		rec.Applied = false
		rec.Error = err.Error()
	} else {
		rec.Applied = true
	}
}

// EngineStats contains engine statistics.
type EngineStats struct {
	State                string                     `json:"state"`
	TotalObservations    int64                      `json:"total_observations"`
	TotalRecommendations int                        `json:"total_recommendations"`
	ClusterStats         map[string]*ClusterMetrics `json:"cluster_stats"`
}
