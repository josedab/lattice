package autopilot

import (
	"context"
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
