package autopilot

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestEngineLifecycle(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig(), nil)

	if engine.State() != EngineStateStopped {
		t.Errorf("expected stopped, got %s", engine.State())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := engine.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	// Should be in learning state initially
	if engine.State() != EngineStateLearning {
		t.Errorf("expected learning, got %s", engine.State())
	}

	// Duplicate start should fail
	if err := engine.Start(ctx); err == nil {
		t.Error("expected error on duplicate start")
	}

	engine.Stop()
	if engine.State() != EngineStateStopped {
		t.Errorf("expected stopped, got %s", engine.State())
	}
}

func TestMetricsCollector(t *testing.T) {
	mc := NewMetricsCollector()

	observations := []RequestObservation{
		{Cluster: "c1", Endpoint: "ep1", Latency: 10 * time.Millisecond, StatusCode: 200},
		{Cluster: "c1", Endpoint: "ep1", Latency: 20 * time.Millisecond, StatusCode: 200},
		{Cluster: "c1", Endpoint: "ep2", Latency: 50 * time.Millisecond, StatusCode: 200},
		{Cluster: "c1", Endpoint: "ep2", Latency: 100 * time.Millisecond, StatusCode: 500, Error: true},
	}

	for _, obs := range observations {
		mc.Record(obs)
	}

	if mc.TotalObservations() != 4 {
		t.Errorf("expected 4 observations, got %d", mc.TotalObservations())
	}

	snapshots := mc.Snapshot()
	c1, ok := snapshots["c1"]
	if !ok {
		t.Fatal("cluster c1 not found")
	}

	if c1.TotalRequests != 4 {
		t.Errorf("expected 4 total requests, got %d", c1.TotalRequests)
	}

	ep2, ok := c1.Endpoints["ep2"]
	if !ok {
		t.Fatal("endpoint ep2 not found")
	}

	if ep2.ErrorRate != 0.5 {
		t.Errorf("expected 50%% error rate, got %f", ep2.ErrorRate)
	}
}

func TestOptimizerWeightAdjustment(t *testing.T) {
	config := DefaultEngineConfig()
	config.ConvergenceThreshold = 0.01
	opt := NewOptimizer(config)

	snapshot := ClusterSnapshot{
		TotalRequests: 200,
		ErrorRate:     0.05,
		Endpoints: map[string]EndpointSnapshot{
			"ep1": {Requests: 100, ErrorRate: 0.01, P50Latency: 5 * time.Millisecond, AvgLatency: 5 * time.Millisecond},
			"ep2": {Requests: 100, ErrorRate: 0.09, P50Latency: 50 * time.Millisecond, AvgLatency: 50 * time.Millisecond},
		},
	}

	recs := opt.Optimize("test-cluster", snapshot)
	if len(recs) == 0 {
		t.Fatal("expected recommendations")
	}

	hasWeight := false
	for _, rec := range recs {
		if rec.Type == RecommendationWeightAdjust {
			hasWeight = true
			wa, ok := rec.Detail.(WeightAdjustment)
			if !ok {
				t.Fatal("expected WeightAdjustment detail")
			}
			// ep1 should have higher weight (better performance)
			if wa.NewWeights["ep1"] <= wa.NewWeights["ep2"] {
				t.Errorf("ep1 should have higher weight: ep1=%d ep2=%d", wa.NewWeights["ep1"], wa.NewWeights["ep2"])
			}
		}
	}
	if !hasWeight {
		t.Error("expected weight adjustment recommendation")
	}
}

func TestOptimizerCircuitBreaker(t *testing.T) {
	opt := NewOptimizer(DefaultEngineConfig())

	// Low error rate: no recommendation
	snapshot := ClusterSnapshot{TotalRequests: 1000, ErrorRate: 0.005}
	rec, ok := opt.optimizeCircuitBreaker("test", snapshot)
	if ok {
		t.Errorf("unexpected recommendation for low error rate: %+v", rec)
	}

	// High error rate: should recommend
	snapshot.ErrorRate = 0.15
	rec, ok = opt.optimizeCircuitBreaker("test", snapshot)
	if !ok {
		t.Fatal("expected circuit breaker recommendation")
	}
	cb := rec.Detail.(CircuitBreakerTuning)
	if cb.MaxPendingRequests != 50 {
		t.Errorf("expected maxPending=50 for high error rate, got %d", cb.MaxPendingRequests)
	}
}

func TestOptimizerRetryPolicy(t *testing.T) {
	opt := NewOptimizer(DefaultEngineConfig())

	snapshot := ClusterSnapshot{
		TotalRequests: 1000,
		Endpoints: map[string]EndpointSnapshot{
			"ep1": {Requests: 500, ErrorRate: 0.06, P99Latency: 200 * time.Millisecond},
			"ep2": {Requests: 500, ErrorRate: 0.04, P99Latency: 150 * time.Millisecond},
		},
	}

	rec, ok := opt.optimizeRetries("test", snapshot)
	if !ok {
		t.Fatal("expected retry recommendation")
	}

	rt := rec.Detail.(RetryTuning)
	if rt.NumRetries < 2 {
		t.Errorf("expected at least 2 retries, got %d", rt.NumRetries)
	}
}

func TestRecordRequestCallback(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig(), nil)

	var received []Recommendation
	engine.OnRecommendation(func(r Recommendation) {
		received = append(received, r)
	})

	engine.RecordRequest(RequestObservation{
		Cluster:    "c1",
		Endpoint:   "ep1",
		Latency:    10 * time.Millisecond,
		StatusCode: 200,
	})

	if engine.GetStats().TotalObservations != 1 {
		t.Error("expected 1 observation")
	}
}

func TestRLOptimizerSelectAction(t *testing.T) {
	rl := NewRLOptimizer(DefaultRLConfig())

	state := RLState{
		ClusterName:  "test-cluster",
		AvgLatencyMs: 25,
		P99LatencyMs: 80,
		ErrorRate:    0.03,
		RequestRate:  1000,
		EndpointStates: []EndpointRLState{
			{Name: "ep1", LatencyMs: 20, ErrorRate: 0.01, Weight: 50, Healthy: true},
			{Name: "ep2", LatencyMs: 30, ErrorRate: 0.05, Weight: 50, Healthy: true},
		},
		Timestamp: time.Now(),
	}

	action := rl.SelectAction(state)
	if action.Type < ActionAdjustWeights || action.Type > ActionNoOp {
		t.Errorf("invalid action type: %d", action.Type)
	}

	// Seed the Q-table so exploitation path is taken
	rl.config.ExplorationRate = 0.0 // force exploitation
	stateKey := rl.stateKey(state)
	rl.mu.Lock()
	rl.qTable[stateKey] = map[string]float64{
		"tune_circuit_breaker": 10.0,
		"adjust_weights":       1.0,
	}
	rl.mu.Unlock()

	action = rl.SelectAction(state)
	if action.Type != ActionTuneCircuitBreaker {
		t.Errorf("expected exploit to choose tune_circuit_breaker (highest Q), got %s", action.Type)
	}
}

func TestRLOptimizerCalculateReward(t *testing.T) {
	tests := []struct {
		name     string
		prev     RLState
		next     RLState
		wantSign int // 1=positive, -1=negative, 0=use baseline check
		baseline *BaselineMetrics
	}{
		{
			name:     "latency improved",
			prev:     RLState{ClusterName: "c1", P99LatencyMs: 100, ErrorRate: 0.05, RequestRate: 1000},
			next:     RLState{ClusterName: "c1", P99LatencyMs: 50, ErrorRate: 0.05, RequestRate: 1000},
			baseline: &BaselineMetrics{P99LatencyMs: 100, ErrorRate: 0.05, RequestRate: 1000},
			wantSign: 1,
		},
		{
			name:     "error rate reduced",
			prev:     RLState{ClusterName: "c2", P99LatencyMs: 50, ErrorRate: 0.1, RequestRate: 1000},
			next:     RLState{ClusterName: "c2", P99LatencyMs: 50, ErrorRate: 0.02, RequestRate: 1000},
			baseline: &BaselineMetrics{P99LatencyMs: 50, ErrorRate: 0.1, RequestRate: 1000},
			wantSign: 1,
		},
		{
			name:     "both degraded",
			prev:     RLState{ClusterName: "c3", P99LatencyMs: 50, ErrorRate: 0.01, RequestRate: 1000},
			next:     RLState{ClusterName: "c3", P99LatencyMs: 200, ErrorRate: 0.2, RequestRate: 1000},
			baseline: &BaselineMetrics{P99LatencyMs: 50, ErrorRate: 0.01, RequestRate: 1000},
			wantSign: -1,
		},
		{
			name:     "zero baseline uses prevState",
			prev:     RLState{ClusterName: "c4", P99LatencyMs: 100, ErrorRate: 0.1, RequestRate: 500},
			next:     RLState{ClusterName: "c4", P99LatencyMs: 50, ErrorRate: 0.05, RequestRate: 500},
			baseline: nil,
			wantSign: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rl := NewRLOptimizer(DefaultRLConfig())
			if tt.baseline != nil {
				rl.mu.Lock()
				rl.baseline[tt.prev.ClusterName] = tt.baseline
				rl.mu.Unlock()
			}

			reward := rl.CalculateReward(tt.prev, tt.next)
			if tt.wantSign > 0 && reward <= 0 {
				t.Errorf("expected positive reward, got %f", reward)
			}
			if tt.wantSign < 0 && reward >= 0 {
				t.Errorf("expected negative reward, got %f", reward)
			}
		})
	}
}

func TestRLOptimizerUpdateQTable(t *testing.T) {
	cfg := DefaultRLConfig()
	initialExploration := cfg.ExplorationRate
	rl := NewRLOptimizer(cfg)

	state := RLState{ClusterName: "c1", AvgLatencyMs: 20, ErrorRate: 0.02, EndpointStates: []EndpointRLState{{Name: "ep1"}}}
	nextState := RLState{ClusterName: "c1", AvgLatencyMs: 15, ErrorRate: 0.01, EndpointStates: []EndpointRLState{{Name: "ep1"}}}
	action := RLAction{Type: ActionAdjustWeights, WeightDeltas: map[string]float64{"ep1": 5.0}}

	episode := RLEpisode{
		State:     state,
		Action:    action,
		Reward:    0.5,
		NextState: nextState,
		Timestamp: time.Now(),
	}

	rl.UpdateQTable(episode)

	stateKey := rl.stateKey(state)
	actionKey := rl.actionKey(action)

	rl.mu.RLock()
	qVal, ok := rl.qTable[stateKey][actionKey]
	rl.mu.RUnlock()

	if !ok {
		t.Fatal("Q-table entry not found")
	}

	// Q-learning: Q = 0 + 0.1 * (0.5 + 0.95*0 - 0) = 0.05
	expectedQ := cfg.LearningRate * (episode.Reward + cfg.DiscountFactor*0 - 0)
	if math.Abs(qVal-expectedQ) > 1e-9 {
		t.Errorf("expected Q=%.6f, got %.6f", expectedQ, qVal)
	}

	if rl.config.ExplorationRate >= initialExploration {
		t.Error("exploration rate should have decayed")
	}

	episodes := rl.GetEpisodes()
	if len(episodes) != 1 {
		t.Errorf("expected 1 episode, got %d", len(episodes))
	}
}

func TestRLOptimizerApplyGuardrails(t *testing.T) {
	cfg := DefaultRLConfig()
	rl := NewRLOptimizer(cfg)

	healthyState := RLState{
		EndpointStates: []EndpointRLState{
			{Name: "ep1", Healthy: true},
			{Name: "ep2", Healthy: true},
		},
	}

	tests := []struct {
		name       string
		action     RLAction
		state      RLState
		wantType   RLActionType
		wantSafe   bool
		checkDelta bool
		maxDelta   float64
	}{
		{
			name: "weight deltas clamped",
			action: RLAction{
				Type:         ActionAdjustWeights,
				WeightDeltas: map[string]float64{"ep1": 50.0, "ep2": -50.0},
			},
			state:      healthyState,
			wantType:   ActionAdjustWeights,
			wantSafe:   true,
			checkDelta: true,
			maxDelta:   cfg.GuardrailMaxChange,
		},
		{
			name: "unhealthy ratio returns NoOp",
			action: RLAction{
				Type:         ActionAdjustWeights,
				WeightDeltas: map[string]float64{"ep1": 5.0},
			},
			state: RLState{
				EndpointStates: []EndpointRLState{
					{Name: "ep1", Healthy: false},
					{Name: "ep2", Healthy: false},
				},
			},
			wantType: ActionNoOp,
			wantSafe: false,
		},
		{
			name:     "CB threshold zero clamped",
			action:   RLAction{Type: ActionTuneCircuitBreaker, CBThreshold: 0},
			state:    healthyState,
			wantType: ActionTuneCircuitBreaker,
			wantSafe: true,
		},
		{
			name:     "retry budget negative set to 0",
			action:   RLAction{Type: ActionTuneRetryBudget, RetryBudget: -3},
			state:    healthyState,
			wantType: ActionTuneRetryBudget,
			wantSafe: true,
		},
		{
			name:     "retry budget capped at 5",
			action:   RLAction{Type: ActionTuneRetryBudget, RetryBudget: 10},
			state:    healthyState,
			wantType: ActionTuneRetryBudget,
			wantSafe: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, safe := rl.ApplyGuardrails(tt.action, tt.state)
			if safe != tt.wantSafe {
				t.Errorf("safe: got %v, want %v", safe, tt.wantSafe)
			}
			if result.Type != tt.wantType {
				t.Errorf("type: got %s, want %s", result.Type, tt.wantType)
			}
			if tt.checkDelta {
				for name, delta := range result.WeightDeltas {
					if math.Abs(delta) > tt.maxDelta {
						t.Errorf("delta for %s = %f exceeds max %f", name, delta, tt.maxDelta)
					}
				}
			}
			if tt.name == "CB threshold zero clamped" {
				if result.CBThreshold < 0.01 || result.CBThreshold > 0.5 {
					t.Errorf("CBThreshold %f not in [0.01, 0.5]", result.CBThreshold)
				}
			}
			if tt.name == "retry budget negative set to 0" && result.RetryBudget != 0 {
				t.Errorf("expected RetryBudget=0, got %d", result.RetryBudget)
			}
			if tt.name == "retry budget capped at 5" && result.RetryBudget != 5 {
				t.Errorf("expected RetryBudget=5, got %d", result.RetryBudget)
			}
		})
	}
}

func TestRLOptimizerToRecommendations(t *testing.T) {
	rl := NewRLOptimizer(DefaultRLConfig())

	state := RLState{
		ClusterName: "test",
		EndpointStates: []EndpointRLState{
			{Name: "ep1", Weight: 50},
			{Name: "ep2", Weight: 50},
		},
	}

	tests := []struct {
		name     string
		action   RLAction
		wantType RecommendationType
		wantLen  int
	}{
		{
			name:     "adjust weights",
			action:   RLAction{Type: ActionAdjustWeights, WeightDeltas: map[string]float64{"ep1": 5, "ep2": -5}},
			wantType: RecommendationWeightAdjust,
			wantLen:  1,
		},
		{
			name:     "tune circuit breaker",
			action:   RLAction{Type: ActionTuneCircuitBreaker, CBThreshold: 0.1},
			wantType: RecommendationCircuitBreaker,
			wantLen:  1,
		},
		{
			name:     "tune retry budget",
			action:   RLAction{Type: ActionTuneRetryBudget, RetryBudget: 3},
			wantType: RecommendationRetryPolicy,
			wantLen:  1,
		},
		{
			name:    "no-op",
			action:  RLAction{Type: ActionNoOp},
			wantLen: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recs := rl.ToRecommendations(tt.action, state)
			if len(recs) != tt.wantLen {
				t.Fatalf("expected %d recs, got %d", tt.wantLen, len(recs))
			}
			if tt.wantLen > 0 && recs[0].Type != tt.wantType {
				t.Errorf("expected type %s, got %s", tt.wantType, recs[0].Type)
			}
		})
	}
}

func TestTimeSeriesStoreRecord(t *testing.T) {
	cfg := &TimeSeriesConfig{
		RetentionPeriod: 1 * time.Hour,
		Resolution:      1 * time.Millisecond, // very short for testing
		MaxDataPoints:   1000,
	}
	store := NewTimeSeriesStore(cfg)

	snapshot := ClusterSnapshot{
		TotalRequests: 100,
		ErrorRate:     0.02,
		Endpoints: map[string]EndpointSnapshot{
			"ep1": {Requests: 50, AvgLatency: 10 * time.Millisecond, P50Latency: 8 * time.Millisecond, P99Latency: 20 * time.Millisecond},
			"ep2": {Requests: 50, AvgLatency: 15 * time.Millisecond, P50Latency: 12 * time.Millisecond, P99Latency: 30 * time.Millisecond},
		},
	}

	store.Record("c1", snapshot)
	time.Sleep(2 * time.Millisecond)
	store.Record("c1", snapshot)

	store.mu.RLock()
	series, ok := store.clusters["c1"]
	store.mu.RUnlock()

	if !ok {
		t.Fatal("cluster c1 not found in store")
	}

	series.mu.Lock()
	pointCount := len(series.Points)
	epCount := len(series.Endpoints)
	series.mu.Unlock()

	if pointCount < 1 {
		t.Errorf("expected at least 1 point, got %d", pointCount)
	}
	if epCount != 2 {
		t.Errorf("expected 2 endpoints, got %d", epCount)
	}
}

func TestTimeSeriesStoreQuery(t *testing.T) {
	cfg := &TimeSeriesConfig{
		RetentionPeriod: 1 * time.Hour,
		Resolution:      1 * time.Millisecond,
		MaxDataPoints:   1000,
	}
	store := NewTimeSeriesStore(cfg)

	snapshot := ClusterSnapshot{
		TotalRequests: 50,
		ErrorRate:     0.01,
		Endpoints: map[string]EndpointSnapshot{
			"ep1": {Requests: 50, AvgLatency: 10 * time.Millisecond, P50Latency: 8 * time.Millisecond, P99Latency: 20 * time.Millisecond},
		},
	}

	before := time.Now()
	store.Record("c1", snapshot)
	time.Sleep(5 * time.Millisecond)
	store.Record("c1", snapshot)
	after := time.Now().Add(time.Second)

	points := store.Query("c1", before, after)
	if len(points) < 1 {
		t.Errorf("expected at least 1 point in range, got %d", len(points))
	}

	// Nonexistent cluster
	nilPoints := store.Query("nonexistent", before, after)
	if nilPoints != nil {
		t.Errorf("expected nil for nonexistent cluster, got %v", nilPoints)
	}
}

func TestTimeSeriesStoreComputeTrend(t *testing.T) {
	cfg := &TimeSeriesConfig{
		RetentionPeriod: 1 * time.Hour,
		Resolution:      1 * time.Millisecond,
		MaxDataPoints:   1000,
	}

	t.Run("degrading latency", func(t *testing.T) {
		store := NewTimeSeriesStore(cfg)
		for i := 0; i < 5; i++ {
			snapshot := ClusterSnapshot{
				TotalRequests: 100,
				Endpoints: map[string]EndpointSnapshot{
					"ep1": {
						Requests:   100,
						AvgLatency: time.Duration(10+i*20) * time.Millisecond,
						P50Latency: time.Duration(10+i*20) * time.Millisecond,
						P99Latency: time.Duration(50+i*40) * time.Millisecond,
					},
				},
			}
			store.Record("c1", snapshot)
			time.Sleep(2 * time.Millisecond)
		}

		trend := store.ComputeTrend("c1", 1*time.Hour)
		if trend == nil {
			t.Fatal("expected trend, got nil")
		}
		if trend.LatencyTrend != TrendDegrading {
			t.Errorf("expected degrading, got %s", trend.LatencyTrend)
		}
	})

	t.Run("improving latency", func(t *testing.T) {
		store := NewTimeSeriesStore(cfg)
		for i := 0; i < 5; i++ {
			snapshot := ClusterSnapshot{
				TotalRequests: 100,
				Endpoints: map[string]EndpointSnapshot{
					"ep1": {
						Requests:   100,
						AvgLatency: time.Duration(100-i*20) * time.Millisecond,
						P50Latency: time.Duration(100-i*20) * time.Millisecond,
						P99Latency: time.Duration(200-i*40) * time.Millisecond,
					},
				},
			}
			store.Record("c1", snapshot)
			time.Sleep(2 * time.Millisecond)
		}

		trend := store.ComputeTrend("c1", 1*time.Hour)
		if trend == nil {
			t.Fatal("expected trend, got nil")
		}
		if trend.LatencyTrend != TrendImproving {
			t.Errorf("expected improving, got %s", trend.LatencyTrend)
		}
	})

	t.Run("fewer than 2 points", func(t *testing.T) {
		store := NewTimeSeriesStore(cfg)
		trend := store.ComputeTrend("empty", 1*time.Hour)
		if trend != nil {
			t.Errorf("expected nil for fewer than 2 points, got %+v", trend)
		}
	})
}

func TestTimeSeriesGetLatestPoint(t *testing.T) {
	cfg := &TimeSeriesConfig{
		RetentionPeriod: 1 * time.Hour,
		Resolution:      1 * time.Millisecond,
		MaxDataPoints:   1000,
	}
	store := NewTimeSeriesStore(cfg)

	// Empty store
	_, ok := store.GetLatestPoint("c1")
	if ok {
		t.Error("expected false for empty store")
	}

	snapshot := ClusterSnapshot{
		TotalRequests: 100,
		ErrorRate:     0.05,
		Endpoints: map[string]EndpointSnapshot{
			"ep1": {Requests: 100, AvgLatency: 10 * time.Millisecond, P50Latency: 8 * time.Millisecond, P99Latency: 20 * time.Millisecond},
		},
	}
	store.Record("c1", snapshot)

	point, ok := store.GetLatestPoint("c1")
	if !ok {
		t.Fatal("expected true after recording")
	}
	if point.ErrorRate != 0.05 {
		t.Errorf("expected error rate 0.05, got %f", point.ErrorRate)
	}
}

func TestEnginePauseResume(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig(), nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := engine.Start(ctx); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	if engine.State() != EngineStateLearning {
		t.Errorf("expected learning, got %s", engine.State())
	}

	// Transition to running so we can pause
	engine.mu.Lock()
	engine.state = EngineStateRunning
	engine.mu.Unlock()

	engine.Pause()
	if engine.State() != EngineStatePaused {
		t.Errorf("expected paused, got %s", engine.State())
	}

	engine.Resume()
	if engine.State() != EngineStateRunning {
		t.Errorf("expected running, got %s", engine.State())
	}

	// Pause from non-running state (learning) should not change
	engine.mu.Lock()
	engine.state = EngineStateLearning
	engine.mu.Unlock()

	engine.Pause()
	if engine.State() != EngineStateLearning {
		t.Errorf("expected learning unchanged, got %s", engine.State())
	}

	engine.Stop()
}

func TestEngineSetRLEnabled(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig(), nil)

	engine.SetRLEnabled(true)
	stats := engine.GetRLStats()
	// Just verify it doesn't panic and returns valid stats
	if stats.TotalEpisodes != 0 {
		t.Errorf("expected 0 episodes initially, got %d", stats.TotalEpisodes)
	}

	engine.SetRLEnabled(false)
	engine.mu.RLock()
	enabled := engine.enableRL
	engine.mu.RUnlock()
	if enabled {
		t.Error("expected RL disabled")
	}
}

func TestEngineGetRecommendations(t *testing.T) {
	engine := NewEngine(DefaultEngineConfig(), nil)

	recs := engine.GetRecommendations()
	if len(recs) != 0 {
		t.Errorf("expected empty recommendations, got %d", len(recs))
	}
}

func TestMetricsGetClusterStats(t *testing.T) {
	mc := NewMetricsCollector()

	mc.Record(RequestObservation{Cluster: "c1", Endpoint: "ep1", Latency: 5 * time.Millisecond, StatusCode: 200})
	mc.Record(RequestObservation{Cluster: "c1", Endpoint: "ep2", Latency: 10 * time.Millisecond, StatusCode: 200})
	mc.Record(RequestObservation{Cluster: "c2", Endpoint: "ep1", Latency: 8 * time.Millisecond, StatusCode: 500, Error: true})

	stats := mc.GetClusterStats()
	if len(stats) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(stats))
	}
	if _, ok := stats["c1"]; !ok {
		t.Error("cluster c1 not found")
	}
	if _, ok := stats["c2"]; !ok {
		t.Error("cluster c2 not found")
	}
}

func TestRLOptimizerGetStatsAndEpisodes(t *testing.T) {
	rl := NewRLOptimizer(DefaultRLConfig())

	state1 := RLState{ClusterName: "c1", AvgLatencyMs: 20, ErrorRate: 0.02, EndpointStates: []EndpointRLState{{Name: "ep1"}}}
	state2 := RLState{ClusterName: "c1", AvgLatencyMs: 15, ErrorRate: 0.01, EndpointStates: []EndpointRLState{{Name: "ep1"}}}
	action := RLAction{Type: ActionAdjustWeights, WeightDeltas: map[string]float64{"ep1": 5.0}}

	rl.UpdateQTable(RLEpisode{State: state1, Action: action, Reward: 0.5, NextState: state2, Timestamp: time.Now()})
	rl.UpdateQTable(RLEpisode{State: state2, Action: action, Reward: 0.3, NextState: state1, Timestamp: time.Now()})

	stats := rl.GetStats()
	if stats.TotalEpisodes != 2 {
		t.Errorf("expected 2 episodes, got %d", stats.TotalEpisodes)
	}
	if stats.QTableSize == 0 {
		t.Error("expected non-zero Q-table size")
	}
	expectedAvg := (0.5 + 0.3) / 2.0
	if math.Abs(stats.AvgReward-expectedAvg) > 1e-9 {
		t.Errorf("expected avg reward %.4f, got %.4f", expectedAvg, stats.AvgReward)
	}

	episodes := rl.GetEpisodes()
	if len(episodes) != 2 {
		t.Errorf("expected 2 episodes, got %d", len(episodes))
	}
}

func TestRLOptimizerUpdateBaseline(t *testing.T) {
	rl := NewRLOptimizer(DefaultRLConfig())

	baseline := RLState{
		ClusterName:  "c1",
		AvgLatencyMs: 80,
		P99LatencyMs: 150,
		ErrorRate:    0.1,
		RequestRate:  500,
	}
	rl.UpdateBaseline("c1", baseline)

	// New state with improvements relative to updated baseline
	newState := RLState{
		ClusterName:  "c1",
		P99LatencyMs: 75,
		ErrorRate:    0.05,
		RequestRate:  500,
	}

	reward := rl.CalculateReward(baseline, newState)
	if reward <= 0 {
		t.Errorf("expected positive reward after improvement from updated baseline, got %f", reward)
	}
}
