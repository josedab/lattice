package collector

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestCollectorLifecycle(t *testing.T) {
	config := DefaultCollectorConfig()
	c, err := NewCollector(config)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	exp := NewNoopExporter()
	c.AddExporter(exp)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := c.Start(ctx); err != nil {
		t.Fatalf("failed to start collector: %v", err)
	}

	// Duplicate start should fail
	if err := c.Start(ctx); err == nil {
		t.Error("expected error on duplicate start")
	}

	if err := c.Stop(ctx); err != nil {
		t.Fatalf("failed to stop collector: %v", err)
	}
}

func TestSpanIngestion(t *testing.T) {
	config := DefaultCollectorConfig()
	c, err := NewCollector(config)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	exp := NewNoopExporter()
	c.AddExporter(exp)

	ctx := context.Background()
	c.Start(ctx)
	defer c.Stop(ctx)

	spans := []*Span{
		{TraceID: "t1", SpanID: "s1", OperationName: "GET /api", Duration: 10 * time.Millisecond, StatusCode: 200},
		{TraceID: "t1", SpanID: "s2", OperationName: "db.query", Duration: 5 * time.Millisecond, StatusCode: 200},
		{TraceID: "t2", SpanID: "s3", OperationName: "GET /health", Duration: 1 * time.Millisecond, StatusCode: 200},
	}

	c.IngestSpans(spans)

	stats := c.GetStats()
	if stats["spans_received"] != 3 {
		t.Errorf("expected 3 spans received, got %d", stats["spans_received"])
	}
	if stats["spans_sampled"] != 3 {
		t.Errorf("expected 3 spans sampled, got %d", stats["spans_sampled"])
	}
}

func TestTailSampling(t *testing.T) {
	tests := []struct {
		name     string
		span     *Span
		policies []SamplingPolicy
		rate     float64
		want     SampleDecision
	}{
		{
			name: "always_on policy",
			span: &Span{StatusCode: 200, Duration: 1 * time.Millisecond},
			policies: []SamplingPolicy{
				{Type: SamplingAlwaysOn},
			},
			want: SampleKeep,
		},
		{
			name: "always_off policy",
			span: &Span{StatusCode: 200, Duration: 1 * time.Millisecond},
			policies: []SamplingPolicy{
				{Type: SamplingAlwaysOff},
			},
			want: SampleDrop,
		},
		{
			name:     "error spans always kept",
			span:     &Span{StatusCode: 500, IsError: true, Duration: 1 * time.Millisecond},
			policies: nil,
			rate:     1.0,
			want:     SampleKeep,
		},
		{
			name:     "slow spans always kept",
			span:     &Span{StatusCode: 200, Duration: 2 * time.Second},
			policies: nil,
			rate:     1.0,
			want:     SampleKeep,
		},
		{
			name: "status code match",
			span: &Span{StatusCode: 429, Duration: 1 * time.Millisecond},
			policies: []SamplingPolicy{
				{Type: SamplingStatusCode, StatusCodes: []int{429, 503}},
			},
			want: SampleKeep,
		},
		{
			name: "latency threshold",
			span: &Span{StatusCode: 200, Duration: 500 * time.Millisecond},
			policies: []SamplingPolicy{
				{Type: SamplingLatency, MinDuration: 100 * time.Millisecond},
			},
			want: SampleKeep,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rate := tt.rate
			if rate == 0 {
				rate = 1.0
			}
			sampler := NewTailSampler(&SamplingConfig{
				DefaultSampleRate: rate,
				DecisionWait:      10 * time.Second,
				MaxTraces:         1000,
				Policies:          tt.policies,
			})
			got := sampler.ShouldSample(tt.span)
			if got != tt.want {
				t.Errorf("ShouldSample() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCostAwareBatcher(t *testing.T) {
	batcher := NewCostAwareBatcher(&BatchConfig{
		MaxBatchSize:  2,
		MaxBatchBytes: 10 * 1024 * 1024,
		FlushInterval: 5 * time.Second,
	})

	batcher.Add(&Span{TraceID: "t1", SpanID: "s1"})
	batcher.Add(&Span{TraceID: "t1", SpanID: "s2"})
	batcher.Add(&Span{TraceID: "t2", SpanID: "s3"})

	if batcher.BufferSize() != 3 {
		t.Errorf("expected buffer size 3, got %d", batcher.BufferSize())
	}

	batches := batcher.Flush()
	if len(batches) != 2 { // 2 spans + 1 span = 2 batches
		t.Errorf("expected 2 batches, got %d", len(batches))
	}

	if batcher.BufferSize() != 0 {
		t.Errorf("expected empty buffer after flush, got %d", batcher.BufferSize())
	}
}

func TestCostBudget(t *testing.T) {
	batcher := NewCostAwareBatcher(&BatchConfig{
		MaxBatchSize: 100,
		CostBudget: &CostBudget{
			MaxSpansPerHour: 2,
		},
	})

	ok1 := batcher.Add(&Span{TraceID: "t1", SpanID: "s1"})
	ok2 := batcher.Add(&Span{TraceID: "t1", SpanID: "s2"})
	ok3 := batcher.Add(&Span{TraceID: "t1", SpanID: "s3"})

	if !ok1 || !ok2 {
		t.Error("first two spans should be accepted")
	}
	if ok3 {
		t.Error("third span should be rejected (budget exceeded)")
	}
}

func TestAdaptiveSamplerErrorsAlwaysSampled(t *testing.T) {
	sampler := NewAdaptiveSampler(DefaultAdaptiveSamplerConfig())
	span := &Span{
		TraceID:     "err-trace-1",
		SpanID:      "err-span-1",
		ServiceName: "error-svc",
		IsError:     true,
		Duration:    10 * time.Millisecond,
	}

	decision := sampler.ShouldSample(span)
	if decision != SampleKeep {
		t.Errorf("expected SampleKeep for error span, got %v", decision)
	}

	stats := sampler.GetStats()
	if stats["error_boosted"] != 1 {
		t.Errorf("expected error_boosted=1, got %d", stats["error_boosted"])
	}
}

func TestAdaptiveSamplerSlowSpansBoosted(t *testing.T) {
	sampler := NewAdaptiveSampler(DefaultAdaptiveSamplerConfig())
	span := &Span{
		TraceID:     "slow-trace-1",
		SpanID:      "slow-span-1",
		ServiceName: "slow-svc",
		Duration:    600 * time.Millisecond, // > 500ms threshold
	}

	decision := sampler.ShouldSample(span)
	if decision != SampleKeep {
		t.Errorf("expected SampleKeep for slow span, got %v", decision)
	}

	stats := sampler.GetStats()
	if stats["latency_boosted"] != 1 {
		t.Errorf("expected latency_boosted=1, got %d", stats["latency_boosted"])
	}
}

func TestAdaptiveSamplerBudgetEnforcement(t *testing.T) {
	config := DefaultAdaptiveSamplerConfig()
	config.ServiceBudgets = map[string]int64{"svc1": 2}
	config.TargetSampleRate = 1.0 // ensure rate sampling passes
	sampler := NewAdaptiveSampler(config)

	// Sample 2 spans that pass rate check (use high rate to ensure keep)
	for i := 0; i < 2; i++ {
		sampler.ShouldSample(&Span{
			TraceID:     fmt.Sprintf("budget-trace-%d", i),
			SpanID:      fmt.Sprintf("budget-span-%d", i),
			ServiceName: "svc1",
			Duration:    1 * time.Millisecond,
		})
	}

	// Third span should be dropped due to budget
	decision := sampler.ShouldSample(&Span{
		TraceID:     "budget-trace-2",
		SpanID:      "budget-span-2",
		ServiceName: "svc1",
		Duration:    1 * time.Millisecond,
	})
	if decision != SampleDrop {
		t.Errorf("expected SampleDrop for budget-exceeded span, got %v", decision)
	}
}

func TestAdaptiveSamplerAdjustRates(t *testing.T) {
	config := DefaultAdaptiveSamplerConfig()
	config.TargetSampleRate = 0.5
	sampler := NewAdaptiveSampler(config)

	// Sample spans from svc-errors (all errors) and svc-normal
	for i := 0; i < 20; i++ {
		sampler.ShouldSample(&Span{
			TraceID:     fmt.Sprintf("err-%d", i),
			SpanID:      fmt.Sprintf("es-%d", i),
			ServiceName: "svc-errors",
			IsError:     true,
			Duration:    1 * time.Millisecond,
		})
	}
	for i := 0; i < 20; i++ {
		sampler.ShouldSample(&Span{
			TraceID:     fmt.Sprintf("norm-%d", i),
			SpanID:      fmt.Sprintf("ns-%d", i),
			ServiceName: "svc-normal",
			Duration:    1 * time.Millisecond,
		})
	}

	sampler.AdjustRates()

	stats := sampler.GetStats()
	if stats["rate_adjustments"] < 1 {
		t.Error("expected at least 1 rate adjustment")
	}

	// Error service should have boosted rate (currentRate=1.0 moved toward target*errorBoost)
	errorRate := sampler.GetServiceRate("svc-errors")
	normalRate := sampler.GetServiceRate("svc-normal")
	if errorRate < normalRate {
		t.Errorf("expected error service rate (%f) >= normal service rate (%f)", errorRate, normalRate)
	}

	// After AdjustRates, counters should be reset (sample a span to verify fresh counters)
	sampler.ShouldSample(&Span{
		TraceID:     "post-adjust",
		SpanID:      "pa-1",
		ServiceName: "svc-errors",
		IsError:     true,
		Duration:    1 * time.Millisecond,
	})
	// The error_boosted counter should still be incrementing on the global stats
	if sampler.GetStats()["error_boosted"] <= stats["error_boosted"] {
		t.Error("expected error_boosted to increment after AdjustRates")
	}
}

func TestAdaptiveSamplerGetServiceRate(t *testing.T) {
	config := DefaultAdaptiveSamplerConfig()
	sampler := NewAdaptiveSampler(config)

	// Unknown service should return TargetSampleRate
	rate := sampler.GetServiceRate("unknown")
	if rate != config.TargetSampleRate {
		t.Errorf("expected default rate %f for unknown service, got %f", config.TargetSampleRate, rate)
	}

	// After sampling, rate should be set
	sampler.ShouldSample(&Span{
		TraceID:     "rate-trace",
		SpanID:      "rate-span",
		ServiceName: "known-svc",
		Duration:    1 * time.Millisecond,
	})
	rate = sampler.GetServiceRate("known-svc")
	if rate != config.TargetSampleRate {
		t.Errorf("expected rate %f for known service, got %f", config.TargetSampleRate, rate)
	}
}

func TestPriorityBatcherClassification(t *testing.T) {
	batcher := NewPriorityBatcher(nil)

	// Error span → high
	batcher.Add(&Span{TraceID: "t1", SpanID: "s1", IsError: true, Duration: 10 * time.Millisecond})
	// Slow span → high
	batcher.Add(&Span{TraceID: "t2", SpanID: "s2", Duration: 2 * time.Second})
	// Root span → normal
	batcher.Add(&Span{TraceID: "t3", SpanID: "s3", IsRoot: true, Duration: 10 * time.Millisecond})
	// Normal span → normal
	batcher.Add(&Span{TraceID: "t4", SpanID: "s4", Duration: 10 * time.Millisecond})

	high := batcher.stats.HighPrioritySpans.Load()
	normal := batcher.stats.NormalPrioritySpans.Load()

	if high != 2 {
		t.Errorf("expected 2 high priority spans, got %d", high)
	}
	if normal != 2 {
		t.Errorf("expected 2 normal priority spans, got %d", normal)
	}
}

func TestPriorityBatcherFlush(t *testing.T) {
	batcher := NewPriorityBatcher(&PriorityBatchConfig{
		MaxBatchSize:      100,
		HighPriorityRatio: 0.3,
		FlushInterval:     5 * time.Second,
	})

	// Add high, normal, and low priority spans
	batcher.Add(&Span{TraceID: "h1", SpanID: "h1", IsError: true})
	batcher.Add(&Span{TraceID: "n1", SpanID: "n1", Duration: 10 * time.Millisecond})
	batcher.Add(&Span{TraceID: "l1", SpanID: "l1", Duration: 10 * time.Millisecond, Attributes: map[string]string{"priority": "low"}})

	batches := batcher.Flush()
	if len(batches) == 0 {
		t.Fatal("expected at least 1 batch")
	}

	// High priority span should come first
	if !batches[0].Spans[0].IsError {
		t.Error("expected high priority (error) span first in batch")
	}

	// Second flush should return nil
	batches2 := batcher.Flush()
	if batches2 != nil {
		t.Errorf("expected nil on second flush, got %d batches", len(batches2))
	}
}

func TestPriorityBatcherBatchSize(t *testing.T) {
	batcher := NewPriorityBatcher(&PriorityBatchConfig{
		MaxBatchSize:      2,
		HighPriorityRatio: 0.3,
		FlushInterval:     5 * time.Second,
	})

	for i := 0; i < 5; i++ {
		batcher.Add(&Span{
			TraceID:  fmt.Sprintf("t%d", i),
			SpanID:   fmt.Sprintf("s%d", i),
			Duration: 10 * time.Millisecond,
		})
	}

	batches := batcher.Flush()
	if len(batches) != 3 {
		t.Errorf("expected 3 batches (2+2+1), got %d", len(batches))
	}
	if len(batches[0].Spans) != 2 {
		t.Errorf("expected first batch size 2, got %d", len(batches[0].Spans))
	}
	if len(batches[2].Spans) != 1 {
		t.Errorf("expected last batch size 1, got %d", len(batches[2].Spans))
	}
}

func TestDirectExporterCreation(t *testing.T) {
	// nil config → error
	_, err := NewDirectExporter(nil)
	if err == nil {
		t.Error("expected error for nil config")
	}

	// empty endpoint → error
	_, err = NewDirectExporter(&DirectExporterConfig{
		Type:     ExporterOTLP,
		Endpoint: "",
	})
	if err == nil {
		t.Error("expected error for empty endpoint")
	}

	// valid config → success
	de, err := NewDirectExporter(&DirectExporterConfig{
		Type:     ExporterOTLP,
		Endpoint: "http://localhost:4318",
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if de.Name() != string(ExporterOTLP) {
		t.Errorf("expected name %q, got %q", ExporterOTLP, de.Name())
	}
}

func TestCreateExporters(t *testing.T) {
	// Two exporters: OTLP + stdout
	exporters, err := CreateExporters([]ExporterConfig{
		{Type: ExporterOTLP, Endpoint: "http://localhost:4318"},
		{Type: ExporterStdout},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(exporters) != 2 {
		t.Errorf("expected 2 exporters, got %d", len(exporters))
	}

	// Empty list → empty result
	exporters, err = CreateExporters([]ExporterConfig{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(exporters) != 0 {
		t.Errorf("expected 0 exporters, got %d", len(exporters))
	}

	// Invalid endpoint → error
	_, err = CreateExporters([]ExporterConfig{
		{Type: ExporterOTLP, Endpoint: ""},
	})
	if err == nil {
		t.Error("expected error for empty endpoint in OTLP exporter")
	}
}

func TestCollectorFlush(t *testing.T) {
	config := DefaultCollectorConfig()
	config.Batching.FlushInterval = 100 * time.Millisecond
	c, _ := NewCollector(config)

	exp := NewNoopExporter()
	c.AddExporter(exp)

	ctx := context.Background()
	c.Start(ctx)

	c.IngestSpan(&Span{TraceID: "t1", SpanID: "s1", OperationName: "test"})
	c.IngestSpan(&Span{TraceID: "t2", SpanID: "s2", OperationName: "test"})

	// Wait for flush
	time.Sleep(300 * time.Millisecond)

	c.Stop(ctx)

	if exp.Exported() < 2 {
		t.Errorf("expected at least 2 exported spans, got %d", exp.Exported())
	}
}
