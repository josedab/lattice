package collector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ExporterType defines supported export destinations.
type ExporterType string

const (
	ExporterOTLP       ExporterType = "otlp"
	ExporterPrometheus ExporterType = "prometheus"
	ExporterJaeger     ExporterType = "jaeger"
	ExporterZipkin     ExporterType = "zipkin"
	ExporterStdout     ExporterType = "stdout"
)

// CollectorConfig configures the embedded OTel collector.
type CollectorConfig struct {
	// ServiceName identifies this collector instance.
	ServiceName string
	// Exporters configures export destinations.
	Exporters []ExporterConfig
	// Sampling configures tail-based sampling.
	Sampling *SamplingConfig
	// Batching configures cost-aware batching.
	Batching *BatchConfig
	// MaxQueueSize limits the internal queue.
	MaxQueueSize int
	// ProcessorWorkers is the number of concurrent processors.
	ProcessorWorkers int
}

// ExporterConfig configures an export destination.
type ExporterConfig struct {
	Type     ExporterType
	Endpoint string
	Headers  map[string]string
	// Compression enables gzip compression.
	Compression bool
	// Insecure disables TLS.
	Insecure bool
	// Timeout for export requests.
	Timeout time.Duration
}

// SamplingConfig configures tail-based sampling.
type SamplingConfig struct {
	// DefaultSampleRate is the base sampling rate (0.0-1.0).
	DefaultSampleRate float64
	// DecisionWait is how long to wait before making a sampling decision.
	DecisionWait time.Duration
	// MaxTraces is the maximum number of traces to hold pending decision.
	MaxTraces int
	// Policies define sampling rules.
	Policies []SamplingPolicy
}

// SamplingPolicy defines a rule for tail-based sampling.
type SamplingPolicy struct {
	Name string
	Type SamplingPolicyType
	// Rate for probabilistic sampling (0.0-1.0).
	Rate float64
	// MinDuration keeps traces longer than this duration.
	MinDuration time.Duration
	// StatusCodes to always sample.
	StatusCodes []int
	// Attributes to match for sampling.
	Attributes map[string]string
}

// SamplingPolicyType defines the type of sampling policy.
type SamplingPolicyType string

const (
	SamplingAlwaysOn      SamplingPolicyType = "always_on"
	SamplingAlwaysOff     SamplingPolicyType = "always_off"
	SamplingProbabilistic SamplingPolicyType = "probabilistic"
	SamplingRateLimited   SamplingPolicyType = "rate_limited"
	SamplingStatusCode    SamplingPolicyType = "status_code"
	SamplingLatency       SamplingPolicyType = "latency"
	SamplingStringAttribute SamplingPolicyType = "string_attribute"
)

// BatchConfig configures cost-aware batching.
type BatchConfig struct {
	// MaxBatchSize is the max number of spans per batch.
	MaxBatchSize int
	// MaxBatchBytes is the max bytes per batch.
	MaxBatchBytes int
	// FlushInterval is the maximum time between flushes.
	FlushInterval time.Duration
	// CostBudget defines the per-hour cost budget for exports.
	CostBudget *CostBudget
}

// CostBudget configures cost-aware export limiting.
type CostBudget struct {
	// MaxSpansPerHour limits total exported spans.
	MaxSpansPerHour int64
	// MaxBytesPerHour limits total exported bytes.
	MaxBytesPerHour int64
	// PriorityField determines span priority from attributes.
	PriorityField string
}

// DefaultCollectorConfig returns default configuration.
func DefaultCollectorConfig() *CollectorConfig {
	return &CollectorConfig{
		ServiceName:      "lattice",
		MaxQueueSize:     10000,
		ProcessorWorkers: 4,
		Sampling: &SamplingConfig{
			DefaultSampleRate: 1.0,
			DecisionWait:      10 * time.Second,
			MaxTraces:         50000,
		},
		Batching: &BatchConfig{
			MaxBatchSize:  512,
			MaxBatchBytes: 5 * 1024 * 1024, // 5MB
			FlushInterval: 5 * time.Second,
		},
	}
}

// Collector is the embedded OpenTelemetry collector.
type Collector struct {
	config    *CollectorConfig
	pipeline  *Pipeline
	sampler   *TailSampler
	batcher   *CostAwareBatcher
	exporters []Exporter
	stats     *CollectorStats
	running   atomic.Bool
	stopCh    chan struct{}
	mu        sync.RWMutex
}

// CollectorStats tracks collector performance.
type CollectorStats struct {
	SpansReceived   atomic.Int64
	SpansSampled    atomic.Int64
	SpansDropped    atomic.Int64
	SpansExported   atomic.Int64
	ExportErrors    atomic.Int64
	BatchesFlushed  atomic.Int64
	BytesExported   atomic.Int64
	CostBudgetUsed  atomic.Int64
}

// Exporter sends telemetry data to a backend.
type Exporter interface {
	Export(ctx context.Context, batch *SpanBatch) error
	Shutdown(ctx context.Context) error
	Name() string
}

// NewCollector creates a new embedded OTel collector.
func NewCollector(config *CollectorConfig) (*Collector, error) {
	if config == nil {
		config = DefaultCollectorConfig()
	}

	c := &Collector{
		config: config,
		stats:  &CollectorStats{},
		stopCh: make(chan struct{}),
	}

	c.sampler = NewTailSampler(config.Sampling)
	c.batcher = NewCostAwareBatcher(config.Batching)
	c.pipeline = NewPipeline(config.ProcessorWorkers, config.MaxQueueSize)

	return c, nil
}

// AddExporter adds an export destination.
func (c *Collector) AddExporter(exporter Exporter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.exporters = append(c.exporters, exporter)
}

// Start starts the collector pipeline.
func (c *Collector) Start(ctx context.Context) error {
	if c.running.Swap(true) {
		return errors.New("collector already running")
	}

	go c.processLoop(ctx)
	go c.flushLoop(ctx)

	return nil
}

// Stop stops the collector and flushes remaining data.
func (c *Collector) Stop(ctx context.Context) error {
	if !c.running.Swap(false) {
		return nil
	}

	close(c.stopCh)

	// Flush remaining spans
	c.flush(ctx)

	// Shutdown exporters
	var errs []error
	for _, exp := range c.exporters {
		if err := exp.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("shutdown errors: %v", errs)
	}
	return nil
}

// IngestSpan ingests a span into the collector pipeline.
func (c *Collector) IngestSpan(span *Span) {
	c.stats.SpansReceived.Add(1)

	// Apply tail-based sampling
	decision := c.sampler.ShouldSample(span)
	if decision == SampleDrop {
		c.stats.SpansDropped.Add(1)
		return
	}

	c.stats.SpansSampled.Add(1)
	c.batcher.Add(span)
}

// IngestSpans ingests multiple spans.
func (c *Collector) IngestSpans(spans []*Span) {
	for _, span := range spans {
		c.IngestSpan(span)
	}
}

// GetStats returns collector statistics.
func (c *Collector) GetStats() map[string]int64 {
	return map[string]int64{
		"spans_received":    c.stats.SpansReceived.Load(),
		"spans_sampled":     c.stats.SpansSampled.Load(),
		"spans_dropped":     c.stats.SpansDropped.Load(),
		"spans_exported":    c.stats.SpansExported.Load(),
		"export_errors":     c.stats.ExportErrors.Load(),
		"batches_flushed":   c.stats.BatchesFlushed.Load(),
		"bytes_exported":    c.stats.BytesExported.Load(),
		"cost_budget_used":  c.stats.CostBudgetUsed.Load(),
	}
}

func (c *Collector) processLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		default:
			// Process pending sampling decisions
			c.sampler.ProcessPending()
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (c *Collector) flushLoop(ctx context.Context) {
	interval := c.config.Batching.FlushInterval
	if interval == 0 {
		interval = 5 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.flush(ctx)
		}
	}
}

func (c *Collector) flush(ctx context.Context) {
	batches := c.batcher.Flush()
	if len(batches) == 0 {
		return
	}

	c.mu.RLock()
	exporters := make([]Exporter, len(c.exporters))
	copy(exporters, c.exporters)
	c.mu.RUnlock()

	for _, batch := range batches {
		c.stats.BatchesFlushed.Add(1)
		c.stats.SpansExported.Add(int64(len(batch.Spans)))

		for _, exp := range exporters {
			if err := exp.Export(ctx, batch); err != nil {
				c.stats.ExportErrors.Add(1)
			}
		}
	}
}
