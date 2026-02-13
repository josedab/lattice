package llm

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// StreamMeter tracks token usage during SSE streaming responses.
type StreamMeter struct {
	config       *StreamMeterConfig
	activeMeters sync.Map // requestID -> *ActiveMeter
	stats        *StreamMeterStats
}

// StreamMeterConfig configures the stream meter.
type StreamMeterConfig struct {
	// TokenEstimateRatio is chars-per-token for estimation during streaming.
	TokenEstimateRatio float64
	// FlushInterval controls how often partial counts are flushed.
	FlushInterval time.Duration
	// MaxStreamDuration caps streaming duration.
	MaxStreamDuration time.Duration
}

// DefaultStreamMeterConfig returns default stream meter config.
func DefaultStreamMeterConfig() *StreamMeterConfig {
	return &StreamMeterConfig{
		TokenEstimateRatio: 4.0,
		FlushInterval:      1 * time.Second,
		MaxStreamDuration:  5 * time.Minute,
	}
}

// ActiveMeter tracks an active streaming session.
type ActiveMeter struct {
	RequestID      string    `json:"request_id"`
	Provider       Provider  `json:"provider"`
	Model          string    `json:"model"`
	StartTime      time.Time `json:"start_time"`
	ChunksReceived int64     `json:"chunks_received"`
	TokensEstimate int64     `json:"tokens_estimate"`
	BytesReceived  int64     `json:"bytes_received"`
	ContentBuffer  strings.Builder
	mu             sync.Mutex
}

// StreamMeterStats tracks streaming statistics.
type StreamMeterStats struct {
	ActiveStreams  atomic.Int64
	TotalStreams   atomic.Int64
	TotalTokens    atomic.Int64
	TotalChunks    atomic.Int64
	TimeoutStreams atomic.Int64
}

// NewStreamMeter creates a new stream meter.
func NewStreamMeter(config *StreamMeterConfig) *StreamMeter {
	if config == nil {
		config = DefaultStreamMeterConfig()
	}
	return &StreamMeter{
		config: config,
		stats:  &StreamMeterStats{},
	}
}

// StartStream begins metering a streaming response.
func (sm *StreamMeter) StartStream(requestID string, provider Provider, model string) *ActiveMeter {
	meter := &ActiveMeter{
		RequestID: requestID,
		Provider:  provider,
		Model:     model,
		StartTime: time.Now(),
	}
	sm.activeMeters.Store(requestID, meter)
	sm.stats.ActiveStreams.Add(1)
	sm.stats.TotalStreams.Add(1)
	return meter
}

// RecordChunk records an SSE chunk received during streaming.
func (sm *StreamMeter) RecordChunk(requestID string, data []byte) {
	v, ok := sm.activeMeters.Load(requestID)
	if !ok {
		return
	}

	meter := v.(*ActiveMeter)
	meter.mu.Lock()
	defer meter.mu.Unlock()

	meter.ChunksReceived++
	meter.BytesReceived += int64(len(data))

	// Parse SSE data to extract content
	content := extractSSEContent(data)
	if content != "" {
		meter.ContentBuffer.WriteString(content)
		meter.TokensEstimate = int64(float64(meter.ContentBuffer.Len()) / sm.config.TokenEstimateRatio)
	}

	sm.stats.TotalChunks.Add(1)
}

// EndStream completes metering for a stream.
func (sm *StreamMeter) EndStream(requestID string) *StreamResult {
	v, ok := sm.activeMeters.LoadAndDelete(requestID)
	if !ok {
		return nil
	}

	meter := v.(*ActiveMeter)
	meter.mu.Lock()
	defer meter.mu.Unlock()

	sm.stats.ActiveStreams.Add(-1)
	sm.stats.TotalTokens.Add(meter.TokensEstimate)

	return &StreamResult{
		RequestID:      requestID,
		Provider:       meter.Provider,
		Model:          meter.Model,
		Duration:       time.Since(meter.StartTime),
		ChunksReceived: meter.ChunksReceived,
		TokensEstimate: meter.TokensEstimate,
		BytesReceived:  meter.BytesReceived,
		Content:        meter.ContentBuffer.String(),
	}
}

// StreamResult contains the final result of a streamed response.
type StreamResult struct {
	RequestID      string        `json:"request_id"`
	Provider       Provider      `json:"provider"`
	Model          string        `json:"model"`
	Duration       time.Duration `json:"duration"`
	ChunksReceived int64         `json:"chunks_received"`
	TokensEstimate int64         `json:"tokens_estimate"`
	BytesReceived  int64         `json:"bytes_received"`
	Content        string        `json:"content"`
}

// GetStats returns stream meter statistics.
func (sm *StreamMeter) GetStats() map[string]int64 {
	return map[string]int64{
		"active_streams":  sm.stats.ActiveStreams.Load(),
		"total_streams":   sm.stats.TotalStreams.Load(),
		"total_tokens":    sm.stats.TotalTokens.Load(),
		"total_chunks":    sm.stats.TotalChunks.Load(),
		"timeout_streams": sm.stats.TimeoutStreams.Load(),
	}
}

// ProxySSEStream proxies an SSE stream while metering tokens.
func (sm *StreamMeter) ProxySSEStream(ctx context.Context, requestID string, provider Provider, model string, upstream io.ReadCloser, downstream http.ResponseWriter) error {
	meter := sm.StartStream(requestID, provider, model)
	defer sm.EndStream(requestID)

	// Set SSE headers
	downstream.Header().Set("Content-Type", "text/event-stream")
	downstream.Header().Set("Cache-Control", "no-cache")
	downstream.Header().Set("Connection", "keep-alive")
	downstream.Header().Set("X-Stream-Metered", "true")

	flusher, ok := downstream.(http.Flusher)
	if !ok {
		return fmt.Errorf("streaming not supported")
	}

	scanner := bufio.NewScanner(upstream)
	timeout := time.After(sm.config.MaxStreamDuration)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
			sm.stats.TimeoutStreams.Add(1)
			return fmt.Errorf("stream timeout after %s", sm.config.MaxStreamDuration)
		default:
			if !scanner.Scan() {
				return scanner.Err()
			}

			line := scanner.Bytes()
			sm.RecordChunk(requestID, line)

			_, _ = downstream.Write(line)
			_, _ = downstream.Write([]byte("\n"))
			flusher.Flush()

			_ = meter // keep reference for linter
		}
	}
}

// extractSSEContent extracts content from SSE data lines.
func extractSSEContent(data []byte) string {
	line := string(data)

	if !strings.HasPrefix(line, "data: ") {
		return ""
	}

	jsonData := strings.TrimPrefix(line, "data: ")
	if jsonData == "[DONE]" {
		return ""
	}

	// Try OpenAI format
	var openAIChunk struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(jsonData), &openAIChunk); err == nil {
		if len(openAIChunk.Choices) > 0 {
			return openAIChunk.Choices[0].Delta.Content
		}
	}

	// Try Anthropic format
	var anthropicChunk struct {
		Type  string `json:"type"`
		Delta struct {
			Text string `json:"text"`
		} `json:"delta"`
	}
	if err := json.Unmarshal([]byte(jsonData), &anthropicChunk); err == nil {
		return anthropicChunk.Delta.Text
	}

	return ""
}

// ModelABTest manages A/B testing between LLM models.
type ModelABTest struct {
	tests sync.Map // testID -> *ABTestConfig
	stats sync.Map // testID -> *ABTestStats
}

// ABTestConfig configures a model A/B test.
type ABTestConfig struct {
	ID           string       `json:"id"`
	Name         string       `json:"name"`
	ModelA       ModelVariant `json:"model_a"`
	ModelB       ModelVariant `json:"model_b"`
	TrafficSplit float64      `json:"traffic_split"` // 0-1, fraction going to model B
	Enabled      bool         `json:"enabled"`
	StartTime    time.Time    `json:"start_time"`
	EndTime      *time.Time   `json:"end_time,omitempty"`
	Metrics      []string     `json:"metrics"` // metrics to compare
}

// ModelVariant represents one side of an A/B test.
type ModelVariant struct {
	Provider Provider `json:"provider"`
	Model    string   `json:"model"`
	Label    string   `json:"label"`
}

// ABTestStats tracks A/B test statistics.
type ABTestStats struct {
	ModelARequests   atomic.Int64
	ModelBRequests   atomic.Int64
	ModelATokens     atomic.Int64
	ModelBTokens     atomic.Int64
	ModelALatencySum atomic.Int64
	ModelBLatencySum atomic.Int64
	ModelAErrors     atomic.Int64
	ModelBErrors     atomic.Int64
	ModelACost       atomic.Int64 // microdollars
	ModelBCost       atomic.Int64 // microdollars
}

// NewModelABTest creates a new A/B test manager.
func NewModelABTest() *ModelABTest {
	return &ModelABTest{}
}

// CreateTest creates a new A/B test.
func (ab *ModelABTest) CreateTest(config *ABTestConfig) error {
	if config.ID == "" {
		return fmt.Errorf("test ID is required")
	}
	config.StartTime = time.Now()
	ab.tests.Store(config.ID, config)
	ab.stats.Store(config.ID, &ABTestStats{})
	return nil
}

// RouteRequest determines which model variant to use for a request.
func (ab *ModelABTest) RouteRequest(testID string, requestHash uint64) (*ModelVariant, string) {
	v, ok := ab.tests.Load(testID)
	if !ok {
		return nil, ""
	}

	config := v.(*ABTestConfig)
	if !config.Enabled {
		return &config.ModelA, "a"
	}

	bucket := float64(requestHash%10000) / 10000.0
	if bucket < config.TrafficSplit {
		return &config.ModelB, "b"
	}
	return &config.ModelA, "a"
}

// RecordResult records the result of an A/B test request.
func (ab *ModelABTest) RecordResult(testID, variant string, tokens int, latencyMs int64, cost float64, isError bool) {
	v, ok := ab.stats.Load(testID)
	if !ok {
		return
	}
	stats := v.(*ABTestStats)

	switch variant {
	case "a":
		stats.ModelARequests.Add(1)
		stats.ModelATokens.Add(int64(tokens))
		stats.ModelALatencySum.Add(latencyMs)
		stats.ModelACost.Add(int64(cost * 1_000_000))
		if isError {
			stats.ModelAErrors.Add(1)
		}
	case "b":
		stats.ModelBRequests.Add(1)
		stats.ModelBTokens.Add(int64(tokens))
		stats.ModelBLatencySum.Add(latencyMs)
		stats.ModelBCost.Add(int64(cost * 1_000_000))
		if isError {
			stats.ModelBErrors.Add(1)
		}
	}
}

// GetTestResults returns current results for an A/B test.
func (ab *ModelABTest) GetTestResults(testID string) (*ABTestResults, error) {
	tv, ok := ab.tests.Load(testID)
	if !ok {
		return nil, fmt.Errorf("test %s not found", testID)
	}
	config := tv.(*ABTestConfig)

	sv, ok := ab.stats.Load(testID)
	if !ok {
		return nil, fmt.Errorf("stats for test %s not found", testID)
	}
	stats := sv.(*ABTestStats)

	results := &ABTestResults{
		TestID: testID,
		Name:   config.Name,
	}

	aReqs := stats.ModelARequests.Load()
	bReqs := stats.ModelBRequests.Load()

	results.ModelA = VariantResults{
		Label:     config.ModelA.Label,
		Requests:  aReqs,
		Tokens:    stats.ModelATokens.Load(),
		Errors:    stats.ModelAErrors.Load(),
		TotalCost: float64(stats.ModelACost.Load()) / 1_000_000,
	}
	if aReqs > 0 {
		results.ModelA.AvgLatencyMs = float64(stats.ModelALatencySum.Load()) / float64(aReqs)
		results.ModelA.ErrorRate = float64(results.ModelA.Errors) / float64(aReqs)
	}

	results.ModelB = VariantResults{
		Label:     config.ModelB.Label,
		Requests:  bReqs,
		Tokens:    stats.ModelBTokens.Load(),
		Errors:    stats.ModelBErrors.Load(),
		TotalCost: float64(stats.ModelBCost.Load()) / 1_000_000,
	}
	if bReqs > 0 {
		results.ModelB.AvgLatencyMs = float64(stats.ModelBLatencySum.Load()) / float64(bReqs)
		results.ModelB.ErrorRate = float64(results.ModelB.Errors) / float64(bReqs)
	}

	return results, nil
}

// ABTestResults contains results for a completed A/B test.
type ABTestResults struct {
	TestID string         `json:"test_id"`
	Name   string         `json:"name"`
	ModelA VariantResults `json:"model_a"`
	ModelB VariantResults `json:"model_b"`
}

// VariantResults contains results for one model variant.
type VariantResults struct {
	Label        string  `json:"label"`
	Requests     int64   `json:"requests"`
	Tokens       int64   `json:"tokens"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
	ErrorRate    float64 `json:"error_rate"`
	Errors       int64   `json:"errors"`
	TotalCost    float64 `json:"total_cost"`
}

// BillingWebhook sends cost events to external billing systems.
type BillingWebhook struct {
	config *BillingConfig
	events chan *BillingEvent
	stats  *BillingStats
}

// BillingConfig configures billing webhook.
type BillingConfig struct {
	WebhookURL    string        `json:"webhook_url"`
	APIKey        string        `json:"-"`
	BatchSize     int           `json:"batch_size"`
	FlushInterval time.Duration `json:"flush_interval"`
	RetryAttempts int           `json:"retry_attempts"`
}

// BillingEvent represents a billable event.
type BillingEvent struct {
	EventID      string            `json:"event_id"`
	RequestID    string            `json:"request_id"`
	Provider     Provider          `json:"provider"`
	Model        string            `json:"model"`
	InputTokens  int               `json:"input_tokens"`
	OutputTokens int               `json:"output_tokens"`
	CostUSD      float64           `json:"cost_usd"`
	Timestamp    time.Time         `json:"timestamp"`
	UserID       string            `json:"user_id,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// BillingStats tracks billing statistics.
type BillingStats struct {
	EventsSent   atomic.Int64
	EventsFailed atomic.Int64
	TotalCost    atomic.Int64 // microdollars
}

// NewBillingWebhook creates a new billing webhook.
func NewBillingWebhook(config *BillingConfig) *BillingWebhook {
	if config == nil {
		config = &BillingConfig{
			BatchSize:     100,
			FlushInterval: 10 * time.Second,
			RetryAttempts: 3,
		}
	}
	return &BillingWebhook{
		config: config,
		events: make(chan *BillingEvent, 10000),
		stats:  &BillingStats{},
	}
}

// RecordBillingEvent records a billing event.
func (bw *BillingWebhook) RecordBillingEvent(event *BillingEvent) {
	event.Timestamp = time.Now()
	bw.stats.TotalCost.Add(int64(event.CostUSD * 1_000_000))

	select {
	case bw.events <- event:
		bw.stats.EventsSent.Add(1)
	default:
		bw.stats.EventsFailed.Add(1)
	}
}

// GetStats returns billing statistics.
func (bw *BillingWebhook) GetStats() map[string]interface{} {
	return map[string]interface{}{
		"events_sent":      bw.stats.EventsSent.Load(),
		"events_failed":    bw.stats.EventsFailed.Load(),
		"total_cost_micro": bw.stats.TotalCost.Load(),
	}
}
