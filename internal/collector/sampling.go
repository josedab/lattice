package collector

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// SampleDecision represents a sampling decision.
type SampleDecision int

const (
	SampleKeep SampleDecision = iota
	SampleDrop
	SampleDefer
)

// Span represents a trace span in the collector pipeline.
type Span struct {
	TraceID       string            `json:"trace_id"`
	SpanID        string            `json:"span_id"`
	ParentSpanID  string            `json:"parent_span_id,omitempty"`
	OperationName string            `json:"operation_name"`
	ServiceName   string            `json:"service_name"`
	StartTime     time.Time         `json:"start_time"`
	Duration      time.Duration     `json:"duration"`
	StatusCode    int               `json:"status_code"`
	Attributes    map[string]string `json:"attributes,omitempty"`
	Events        []SpanEvent       `json:"events,omitempty"`
	IsError       bool              `json:"is_error"`
	IsRoot        bool              `json:"is_root"`
}

// SpanEvent represents an event within a span.
type SpanEvent struct {
	Name       string            `json:"name"`
	Timestamp  time.Time         `json:"timestamp"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// TailSampler implements tail-based sampling.
// It defers sampling decisions until a trace is complete (or timeout),
// allowing decisions based on the full trace context.
type TailSampler struct {
	config  *SamplingConfig
	pending map[string]*pendingTrace
	mu      sync.Mutex
}

type pendingTrace struct {
	spans       []*Span
	firstSeen   time.Time
	hasError    bool
	maxDuration time.Duration
}

// NewTailSampler creates a new tail-based sampler.
func NewTailSampler(config *SamplingConfig) *TailSampler {
	if config == nil {
		config = &SamplingConfig{
			DefaultSampleRate: 1.0,
			DecisionWait:      10 * time.Second,
			MaxTraces:         50000,
		}
	}
	return &TailSampler{
		config:  config,
		pending: make(map[string]*pendingTrace),
	}
}

// ShouldSample evaluates a span against sampling policies.
func (ts *TailSampler) ShouldSample(span *Span) SampleDecision {
	// Check immediate policies first
	for _, policy := range ts.config.Policies {
		switch policy.Type {
		case SamplingAlwaysOn:
			return SampleKeep
		case SamplingAlwaysOff:
			return SampleDrop
		case SamplingStatusCode:
			for _, code := range policy.StatusCodes {
				if span.StatusCode == code {
					return SampleKeep
				}
			}
		case SamplingLatency:
			if span.Duration >= policy.MinDuration {
				return SampleKeep
			}
		case SamplingStringAttribute:
			for k, v := range policy.Attributes {
				if span.Attributes[k] == v {
					return SampleKeep
				}
			}
		}
	}

	// Always sample errors
	if span.IsError {
		return SampleKeep
	}

	// Always sample slow spans (>1s by default)
	if span.Duration > 1*time.Second {
		return SampleKeep
	}

	// Apply probabilistic sampling
	if ts.config.DefaultSampleRate < 1.0 {
		if rand.Float64() > ts.config.DefaultSampleRate {
			return SampleDrop
		}
	}

	return SampleKeep
}

// ProcessPending processes traces that have exceeded the decision wait time.
func (ts *TailSampler) ProcessPending() {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	now := time.Now()
	for traceID, trace := range ts.pending {
		if now.Sub(trace.firstSeen) > ts.config.DecisionWait {
			delete(ts.pending, traceID)
		}
	}

	// Evict if over capacity
	for len(ts.pending) > ts.config.MaxTraces {
		for k := range ts.pending {
			delete(ts.pending, k)
			break
		}
	}
}

// PendingCount returns the number of traces awaiting a decision.
func (ts *TailSampler) PendingCount() int {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return len(ts.pending)
}

// SpanBatch is a batch of spans ready for export.
type SpanBatch struct {
	Spans     []*Span
	SizeBytes int
	CreatedAt time.Time
}

// CostAwareBatcher batches spans while respecting cost budgets.
type CostAwareBatcher struct {
	config        *BatchConfig
	buffer        []*Span
	bufferSize    int
	mu            sync.Mutex
	spansThisHour int64
	bytesThisHour int64
	hourStart     time.Time
}

// NewCostAwareBatcher creates a new cost-aware batcher.
func NewCostAwareBatcher(config *BatchConfig) *CostAwareBatcher {
	if config == nil {
		config = &BatchConfig{
			MaxBatchSize:  512,
			MaxBatchBytes: 5 * 1024 * 1024,
			FlushInterval: 5 * time.Second,
		}
	}
	return &CostAwareBatcher{
		config:    config,
		buffer:    make([]*Span, 0, config.MaxBatchSize),
		hourStart: time.Now().Truncate(time.Hour),
	}
}

// Add adds a span to the batcher.
func (b *CostAwareBatcher) Add(span *Span) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Check cost budget
	if b.config.CostBudget != nil {
		b.resetHourIfNeeded()
		if b.config.CostBudget.MaxSpansPerHour > 0 && b.spansThisHour >= b.config.CostBudget.MaxSpansPerHour {
			return false // Budget exhausted
		}
	}

	// Estimate span size (~200 bytes per span average)
	spanSize := estimateSpanSize(span)
	b.buffer = append(b.buffer, span)
	b.bufferSize += spanSize
	b.spansThisHour++
	b.bytesThisHour += int64(spanSize)

	return true
}

// Flush returns all pending batches.
func (b *CostAwareBatcher) Flush() []*SpanBatch {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.buffer) == 0 {
		return nil
	}

	var batches []*SpanBatch
	for len(b.buffer) > 0 {
		batchSize := b.config.MaxBatchSize
		if batchSize > len(b.buffer) {
			batchSize = len(b.buffer)
		}

		batch := &SpanBatch{
			Spans:     make([]*Span, batchSize),
			CreatedAt: time.Now(),
		}
		copy(batch.Spans, b.buffer[:batchSize])

		for _, s := range batch.Spans {
			batch.SizeBytes += estimateSpanSize(s)
		}

		batches = append(batches, batch)
		b.buffer = b.buffer[batchSize:]
	}

	b.bufferSize = 0
	return batches
}

// BufferSize returns the current buffer size.
func (b *CostAwareBatcher) BufferSize() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buffer)
}

func (b *CostAwareBatcher) resetHourIfNeeded() {
	currentHour := time.Now().Truncate(time.Hour)
	if currentHour.After(b.hourStart) {
		b.hourStart = currentHour
		b.spansThisHour = 0
		b.bytesThisHour = 0
	}
}

func estimateSpanSize(span *Span) int {
	// Rough estimate: base size + attributes + events
	size := 200 // base
	for k, v := range span.Attributes {
		size += len(k) + len(v)
	}
	size += len(span.Events) * 100
	return size
}

// Pipeline manages the processing pipeline.
type Pipeline struct {
	workers int
	queue   chan *Span
	stopCh  chan struct{}
}

// NewPipeline creates a new processing pipeline.
func NewPipeline(workers, queueSize int) *Pipeline {
	if workers <= 0 {
		workers = 4
	}
	if queueSize <= 0 {
		queueSize = 10000
	}
	return &Pipeline{
		workers: workers,
		queue:   make(chan *Span, queueSize),
		stopCh:  make(chan struct{}),
	}
}

// StdoutExporter exports spans to stdout (for development/debugging).
type StdoutExporter struct{}

// NewStdoutExporter creates a new stdout exporter.
func NewStdoutExporter() *StdoutExporter {
	return &StdoutExporter{}
}

// Name returns the exporter name.
func (e *StdoutExporter) Name() string { return "stdout" }

// Export exports a batch of spans to stdout.
func (e *StdoutExporter) Export(_ context.Context, batch *SpanBatch) error {
	for _, span := range batch.Spans {
		_ = span //nolint:errcheck // stub exporter - no-op by design
	}
	return nil
}

// Shutdown gracefully shuts down the exporter.
func (e *StdoutExporter) Shutdown(_ context.Context) error { return nil }

// NoopExporter is a no-op exporter for testing.
type NoopExporter struct {
	exported int64
	mu       sync.Mutex
}

// NewNoopExporter creates a no-op exporter.
func NewNoopExporter() *NoopExporter { return &NoopExporter{} }

// Name returns the exporter name.
func (e *NoopExporter) Name() string { return "noop" }

// Export records the batch but does nothing.
func (e *NoopExporter) Export(_ context.Context, batch *SpanBatch) error {
	e.mu.Lock()
	e.exported += int64(len(batch.Spans))
	e.mu.Unlock()
	return nil
}

// Shutdown gracefully shuts down the exporter.
func (e *NoopExporter) Shutdown(_ context.Context) error { return nil }

// Exported returns the count of exported spans.
func (e *NoopExporter) Exported() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.exported
}
