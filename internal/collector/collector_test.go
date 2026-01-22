package collector

import (
	"context"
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
