package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// AdaptiveSamplerConfig configures the adaptive sampler.
type AdaptiveSamplerConfig struct {
	// TargetSampleRate is the desired overall sampling rate.
	TargetSampleRate float64
	// AdjustmentInterval is how often rates are recalculated.
	AdjustmentInterval time.Duration
	// ErrorBoostFactor increases sampling for error spans.
	ErrorBoostFactor float64
	// LatencyThresholdMs boosts sampling for slow spans.
	LatencyThresholdMs float64
	// LatencyBoostFactor increases sampling for slow spans.
	LatencyBoostFactor float64
	// MinSampleRate is the floor for any service's rate.
	MinSampleRate float64
	// MaxSampleRate is the ceiling for any service's rate.
	MaxSampleRate float64
	// ServiceBudgets allows per-service span budgets per hour.
	ServiceBudgets map[string]int64
}

// DefaultAdaptiveSamplerConfig returns default adaptive sampler config.
func DefaultAdaptiveSamplerConfig() *AdaptiveSamplerConfig {
	return &AdaptiveSamplerConfig{
		TargetSampleRate:   0.1,
		AdjustmentInterval: 30 * time.Second,
		ErrorBoostFactor:   10.0,
		LatencyThresholdMs: 500,
		LatencyBoostFactor: 5.0,
		MinSampleRate:      0.001,
		MaxSampleRate:      1.0,
		ServiceBudgets:     make(map[string]int64),
	}
}

// AdaptiveSampler learns from traffic patterns to optimize sampling.
type AdaptiveSampler struct {
	config       *AdaptiveSamplerConfig
	serviceRates sync.Map // serviceName -> *serviceRate
	stats        *AdaptiveSamplerStats
}

type serviceRate struct {
	rate           float64
	spansSeen      atomic.Int64
	errorsSeen     atomic.Int64
	slowSpansSeen  atomic.Int64
	spansSampled   atomic.Int64
	budgetUsed     atomic.Int64
	lastAdjustment time.Time
	mu             sync.Mutex
}

// AdaptiveSamplerStats tracks adaptive sampling statistics.
type AdaptiveSamplerStats struct {
	TotalSpansSeen    atomic.Int64
	TotalSpansSampled atomic.Int64
	TotalSpansDropped atomic.Int64
	RateAdjustments   atomic.Int64
	ErrorBoosted      atomic.Int64
	LatencyBoosted    atomic.Int64
}

// NewAdaptiveSampler creates a new adaptive sampler.
func NewAdaptiveSampler(config *AdaptiveSamplerConfig) *AdaptiveSampler {
	if config == nil {
		config = DefaultAdaptiveSamplerConfig()
	}
	return &AdaptiveSampler{
		config: config,
		stats:  &AdaptiveSamplerStats{},
	}
}

// ShouldSample determines if a span should be sampled using adaptive logic.
func (as *AdaptiveSampler) ShouldSample(span *Span) SampleDecision {
	as.stats.TotalSpansSeen.Add(1)

	sr := as.getOrCreateRate(span.ServiceName)
	sr.spansSeen.Add(1)

	// Always sample errors
	if span.IsError {
		sr.errorsSeen.Add(1)
		as.stats.ErrorBoosted.Add(1)
		sr.spansSampled.Add(1)
		as.stats.TotalSpansSampled.Add(1)
		return SampleKeep
	}

	// Boost sampling for slow spans
	if float64(span.Duration.Milliseconds()) > as.config.LatencyThresholdMs {
		sr.slowSpansSeen.Add(1)
		as.stats.LatencyBoosted.Add(1)
		sr.spansSampled.Add(1)
		as.stats.TotalSpansSampled.Add(1)
		return SampleKeep
	}

	// Check per-service budget
	if budget, ok := as.config.ServiceBudgets[span.ServiceName]; ok {
		if sr.budgetUsed.Load() >= budget {
			as.stats.TotalSpansDropped.Add(1)
			return SampleDrop
		}
	}

	// Apply adaptive rate
	sr.mu.Lock()
	rate := sr.rate
	sr.mu.Unlock()

	if rate <= 0 {
		rate = as.config.TargetSampleRate
	}

	// Use span trace ID for deterministic sampling
	hash := hashTraceID(span.TraceID)
	if float64(hash%10000)/10000.0 < rate {
		sr.spansSampled.Add(1)
		sr.budgetUsed.Add(1)
		as.stats.TotalSpansSampled.Add(1)
		return SampleKeep
	}

	as.stats.TotalSpansDropped.Add(1)
	return SampleDrop
}

// AdjustRates recalculates sampling rates based on traffic patterns.
func (as *AdaptiveSampler) AdjustRates() {
	as.serviceRates.Range(func(key, value any) bool {
		name := key.(string)
		sr := value.(*serviceRate)

		sr.mu.Lock()
		defer sr.mu.Unlock()

		seen := sr.spansSeen.Load()
		sampled := sr.spansSampled.Load()
		errors := sr.errorsSeen.Load()

		if seen == 0 {
			return true
		}

		currentRate := float64(sampled) / float64(seen)
		targetRate := as.config.TargetSampleRate

		// Adjust target based on error rate
		errorRate := float64(errors) / float64(seen)
		if errorRate > 0.05 {
			targetRate = math.Min(targetRate*as.config.ErrorBoostFactor, as.config.MaxSampleRate)
		}

		// Adjust based on per-service budget
		if budget, ok := as.config.ServiceBudgets[name]; ok && budget > 0 {
			budgetRate := float64(budget) / float64(seen)
			if budgetRate < targetRate {
				targetRate = budgetRate
			}
		}

		// Smooth adjustment: move 20% toward target
		newRate := currentRate + 0.2*(targetRate-currentRate)
		newRate = math.Max(as.config.MinSampleRate, math.Min(as.config.MaxSampleRate, newRate))

		sr.rate = newRate
		sr.lastAdjustment = time.Now()

		// Reset counters for next window
		sr.spansSeen.Store(0)
		sr.spansSampled.Store(0)
		sr.errorsSeen.Store(0)
		sr.slowSpansSeen.Store(0)
		sr.budgetUsed.Store(0)

		as.stats.RateAdjustments.Add(1)
		return true
	})
}

// GetServiceRate returns the current sampling rate for a service.
func (as *AdaptiveSampler) GetServiceRate(serviceName string) float64 {
	v, ok := as.serviceRates.Load(serviceName)
	if !ok {
		return as.config.TargetSampleRate
	}
	sr := v.(*serviceRate)
	sr.mu.Lock()
	defer sr.mu.Unlock()
	return sr.rate
}

// GetStats returns adaptive sampler statistics.
func (as *AdaptiveSampler) GetStats() map[string]int64 {
	return map[string]int64{
		"total_spans_seen":    as.stats.TotalSpansSeen.Load(),
		"total_spans_sampled": as.stats.TotalSpansSampled.Load(),
		"total_spans_dropped": as.stats.TotalSpansDropped.Load(),
		"rate_adjustments":    as.stats.RateAdjustments.Load(),
		"error_boosted":       as.stats.ErrorBoosted.Load(),
		"latency_boosted":     as.stats.LatencyBoosted.Load(),
	}
}

func (as *AdaptiveSampler) getOrCreateRate(serviceName string) *serviceRate {
	v, ok := as.serviceRates.Load(serviceName)
	if ok {
		return v.(*serviceRate)
	}
	sr := &serviceRate{rate: as.config.TargetSampleRate}
	actual, _ := as.serviceRates.LoadOrStore(serviceName, sr)
	return actual.(*serviceRate)
}

func hashTraceID(traceID string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(traceID); i++ {
		h ^= uint64(traceID[i])
		h *= 1099511628211
	}
	return h
}

// PriorityBatcher batches spans with priority queue support.
type PriorityBatcher struct {
	config *PriorityBatchConfig
	high   []*Span
	normal []*Span
	low    []*Span
	mu     sync.Mutex
	stats  *PriorityBatchStats
}

// PriorityBatchConfig configures the priority batcher.
type PriorityBatchConfig struct {
	MaxBatchSize      int
	HighPriorityRatio float64 // Fraction of batch reserved for high priority
	FlushInterval     time.Duration
}

// PriorityBatchStats tracks priority batching statistics.
type PriorityBatchStats struct {
	HighPrioritySpans   atomic.Int64
	NormalPrioritySpans atomic.Int64
	LowPrioritySpans    atomic.Int64
	BatchesFlushed      atomic.Int64
}

// NewPriorityBatcher creates a new priority batcher.
func NewPriorityBatcher(config *PriorityBatchConfig) *PriorityBatcher {
	if config == nil {
		config = &PriorityBatchConfig{
			MaxBatchSize:      512,
			HighPriorityRatio: 0.3,
			FlushInterval:     5 * time.Second,
		}
	}
	return &PriorityBatcher{
		config: config,
		high:   make([]*Span, 0, 100),
		normal: make([]*Span, 0, 300),
		low:    make([]*Span, 0, 100),
		stats:  &PriorityBatchStats{},
	}
}

// Add adds a span with priority classification.
func (pb *PriorityBatcher) Add(span *Span) {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	priority := classifyPriority(span)
	switch priority {
	case "high":
		pb.high = append(pb.high, span)
		pb.stats.HighPrioritySpans.Add(1)
	case "low":
		pb.low = append(pb.low, span)
		pb.stats.LowPrioritySpans.Add(1)
	default:
		pb.normal = append(pb.normal, span)
		pb.stats.NormalPrioritySpans.Add(1)
	}
}

// Flush returns batches ordered by priority.
func (pb *PriorityBatcher) Flush() []*SpanBatch {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	if len(pb.high)+len(pb.normal)+len(pb.low) == 0 {
		return nil
	}

	// Merge with high priority first
	var merged []*Span
	merged = append(merged, pb.high...)
	merged = append(merged, pb.normal...)
	merged = append(merged, pb.low...)

	pb.high = pb.high[:0]
	pb.normal = pb.normal[:0]
	pb.low = pb.low[:0]

	// Create batches
	var batches []*SpanBatch
	for i := 0; i < len(merged); i += pb.config.MaxBatchSize {
		end := i + pb.config.MaxBatchSize
		if end > len(merged) {
			end = len(merged)
		}
		batch := &SpanBatch{
			Spans:     make([]*Span, end-i),
			CreatedAt: time.Now(),
		}
		copy(batch.Spans, merged[i:end])
		for _, s := range batch.Spans {
			batch.SizeBytes += estimateSpanSize(s)
		}
		batches = append(batches, batch)
	}

	pb.stats.BatchesFlushed.Add(int64(len(batches)))
	return batches
}

func classifyPriority(span *Span) string {
	if span.IsError || span.StatusCode >= 500 {
		return "high"
	}
	if span.Duration > 1*time.Second {
		return "high"
	}
	if span.IsRoot {
		return "normal"
	}
	priority, ok := span.Attributes["priority"]
	if ok {
		return priority
	}
	return "normal"
}

// DirectExporter exports spans directly to various backends without sidecar.
type DirectExporter struct {
	name   string
	config *DirectExporterConfig
	client *http.Client
	stats  *DirectExporterStats
}

// DirectExporterConfig configures a direct exporter.
type DirectExporterConfig struct {
	Type        ExporterType
	Endpoint    string
	APIKey      string
	Headers     map[string]string
	Timeout     time.Duration
	Compression bool
	BatchSize   int
}

// DirectExporterStats tracks exporter statistics.
type DirectExporterStats struct {
	SpansExported atomic.Int64
	Errors        atomic.Int64
	BytesSent     atomic.Int64
}

// NewDirectExporter creates a direct exporter for a backend.
func NewDirectExporter(config *DirectExporterConfig) (*DirectExporter, error) {
	if config == nil || config.Endpoint == "" {
		return nil, fmt.Errorf("endpoint is required")
	}
	return &DirectExporter{
		name:   string(config.Type),
		config: config,
		client: &http.Client{Timeout: config.Timeout},
		stats:  &DirectExporterStats{},
	}, nil
}

// Name returns the exporter name.
func (de *DirectExporter) Name() string { return de.name }

// Export exports a batch of spans to the backend.
func (de *DirectExporter) Export(ctx context.Context, batch *SpanBatch) error {
	if len(batch.Spans) == 0 {
		return nil
	}

	// Format spans based on exporter type
	data, err := de.formatBatch(batch)
	if err != nil {
		de.stats.Errors.Add(1)
		return fmt.Errorf("formatting batch: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", de.config.Endpoint, data)
	if err != nil {
		de.stats.Errors.Add(1)
		return fmt.Errorf("creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if de.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+de.config.APIKey)
	}
	for k, v := range de.config.Headers {
		req.Header.Set(k, v)
	}

	resp, err := de.client.Do(req)
	if err != nil {
		de.stats.Errors.Add(1)
		return fmt.Errorf("sending batch: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		de.stats.Errors.Add(1)
		return fmt.Errorf("export failed: status %d", resp.StatusCode)
	}

	de.stats.SpansExported.Add(int64(len(batch.Spans)))
	de.stats.BytesSent.Add(int64(batch.SizeBytes))
	return nil
}

// Shutdown gracefully shuts down the exporter.
func (de *DirectExporter) Shutdown(_ context.Context) error { return nil }

func (de *DirectExporter) formatBatch(batch *SpanBatch) (io.Reader, error) {
	data, err := json.Marshal(batch.Spans)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(data), nil
}

// CreateExporters creates exporters for common backends.
func CreateExporters(configs []ExporterConfig) ([]Exporter, error) {
	var exporters []Exporter
	for _, cfg := range configs {
		switch cfg.Type {
		case ExporterOTLP, ExporterJaeger, ExporterZipkin:
			timeout := cfg.Timeout
			if timeout == 0 {
				timeout = 10 * time.Second
			}
			de, err := NewDirectExporter(&DirectExporterConfig{
				Type:        cfg.Type,
				Endpoint:    cfg.Endpoint,
				Headers:     cfg.Headers,
				Timeout:     timeout,
				Compression: cfg.Compression,
			})
			if err != nil {
				return nil, fmt.Errorf("creating %s exporter: %w", cfg.Type, err)
			}
			exporters = append(exporters, de)
		case ExporterStdout:
			exporters = append(exporters, NewStdoutExporter())
		default:
			exporters = append(exporters, NewNoopExporter())
		}
	}
	return exporters, nil
}

// ExporterDatadog exports to Datadog.
type ExporterDatadog struct {
	DirectExporter
}

// NewExporterDatadog creates a new Datadog exporter.
func NewExporterDatadog(apiKey, endpoint string) *ExporterDatadog {
	if endpoint == "" {
		endpoint = "https://trace.agent.datadoghq.com/api/v0.2/traces"
	}
	return &ExporterDatadog{
		DirectExporter: DirectExporter{
			name: "datadog",
			config: &DirectExporterConfig{
				Type:     "datadog",
				Endpoint: endpoint,
				APIKey:   apiKey,
				Headers:  map[string]string{"DD-API-KEY": apiKey},
				Timeout:  10 * time.Second,
			},
			client: &http.Client{Timeout: 10 * time.Second},
			stats:  &DirectExporterStats{},
		},
	}
}

// ExporterNewRelic exports to New Relic.
type ExporterNewRelic struct {
	DirectExporter
}

// NewExporterNewRelic creates a new New Relic exporter.
func NewExporterNewRelic(licenseKey, endpoint string) *ExporterNewRelic {
	if endpoint == "" {
		endpoint = "https://trace-api.newrelic.com/trace/v1"
	}
	return &ExporterNewRelic{
		DirectExporter: DirectExporter{
			name: "newrelic",
			config: &DirectExporterConfig{
				Type:     "newrelic",
				Endpoint: endpoint,
				Headers: map[string]string{
					"Api-Key":             licenseKey,
					"Data-Format":         "newrelic",
					"Data-Format-Version": "1",
				},
				Timeout: 10 * time.Second,
			},
			client: &http.Client{Timeout: 10 * time.Second},
			stats:  &DirectExporterStats{},
		},
	}
}
