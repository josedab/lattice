package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Provider represents an LLM provider.
type Provider string

const (
	ProviderOpenAI    Provider = "openai"
	ProviderAnthropic Provider = "anthropic"
	ProviderGoogle    Provider = "google"
	ProviderCohere    Provider = "cohere"
	ProviderCustom    Provider = "custom"
)

// Gateway handles LLM API proxying with smart features.
type Gateway struct {
	config       *GatewayConfig
	cache        *SemanticCache
	tokenCounter *TokenCounter
	costTracker  *CostTracker
	rateLimiter  *LLMRateLimiter
	loadBalancer *ProviderLoadBalancer
	metrics      *LLMMetrics
	mu           sync.RWMutex
}

// GatewayConfig configures the LLM gateway.
type GatewayConfig struct {
	// Providers is a map of provider name to configuration.
	Providers map[Provider]*ProviderConfig

	// SemanticCache enables semantic caching of similar prompts.
	SemanticCacheEnabled bool
	SemanticCacheConfig  *SemanticCacheConfig

	// RateLimiting configuration per provider/model.
	RateLimits map[string]*RateLimitConfig

	// CostTracking enables cost tracking and budgets.
	CostTrackingEnabled bool
	CostBudget          float64 // Monthly budget in USD

	// Fallback enables automatic fallback to other providers on failure.
	FallbackEnabled bool
	FallbackOrder   []Provider

	// DefaultProvider is the default provider if not specified.
	DefaultProvider Provider

	// RequestTimeout for upstream LLM calls.
	RequestTimeout time.Duration
}

// ProviderConfig configures an LLM provider.
type ProviderConfig struct {
	Name     Provider
	Endpoint string
	APIKey   string
	Models   []string
	Priority int     // Lower = higher priority
	Weight   float64 // For weighted load balancing
	Enabled  bool
}

// RateLimitConfig for LLM rate limiting.
type RateLimitConfig struct {
	RequestsPerMinute int
	TokensPerMinute   int
	RequestsPerDay    int
	TokensPerDay      int
}

// NewGateway creates a new LLM gateway.
func NewGateway(config *GatewayConfig) (*Gateway, error) {
	if config == nil {
		config = DefaultGatewayConfig()
	}

	g := &Gateway{
		config:       config,
		tokenCounter: NewTokenCounter(),
		costTracker:  NewCostTracker(),
		rateLimiter:  NewLLMRateLimiter(config.RateLimits),
		loadBalancer: NewProviderLoadBalancer(config.Providers),
		metrics:      NewLLMMetrics(),
	}

	if config.SemanticCacheEnabled {
		var err error
		g.cache, err = NewSemanticCache(config.SemanticCacheConfig)
		if err != nil {
			return nil, fmt.Errorf("creating semantic cache: %w", err)
		}
	}

	return g, nil
}

// DefaultGatewayConfig returns default gateway configuration.
func DefaultGatewayConfig() *GatewayConfig {
	return &GatewayConfig{
		Providers:            make(map[Provider]*ProviderConfig),
		SemanticCacheEnabled: true,
		SemanticCacheConfig:  DefaultSemanticCacheConfig(),
		RateLimits:           make(map[string]*RateLimitConfig),
		CostTrackingEnabled:  true,
		FallbackEnabled:      true,
		DefaultProvider:      ProviderOpenAI,
		RequestTimeout:       60 * time.Second,
	}
}

// LLMRequest represents a normalized LLM request.
type LLMRequest struct {
	Provider    Provider
	Model       string
	Messages    []Message
	MaxTokens   int
	Temperature float64
	Stream      bool
	Raw         json.RawMessage // Original request body
}

// Message represents a chat message.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// LLMResponse represents a normalized LLM response.
type LLMResponse struct {
	Provider      Provider
	Model         string
	Content       string
	FinishReason  string
	PromptTokens  int
	OutputTokens  int
	TotalTokens   int
	Latency       time.Duration
	Cached        bool
	CacheKey      string
	EstimatedCost float64
	Raw           json.RawMessage
}

// HandleRequest processes an LLM request through the gateway.
func (g *Gateway) HandleRequest(ctx context.Context, req *http.Request) (*LLMResponse, error) {
	startTime := time.Now()

	// Parse the request
	llmReq, err := g.parseRequest(req)
	if err != nil {
		return nil, fmt.Errorf("parsing request: %w", err)
	}

	// Check rate limits
	if !g.rateLimiter.Allow(llmReq.Provider, llmReq.Model) {
		g.metrics.RecordRateLimited(llmReq.Provider, llmReq.Model)
		return nil, &RateLimitError{
			Provider: llmReq.Provider,
			Model:    llmReq.Model,
		}
	}

	// Check semantic cache
	if g.cache != nil && !llmReq.Stream {
		if cached, found := g.cache.Get(llmReq); found {
			g.metrics.RecordCacheHit(llmReq.Provider, llmReq.Model)
			cached.Cached = true
			cached.Latency = time.Since(startTime)
			return cached, nil
		}
		g.metrics.RecordCacheMiss(llmReq.Provider, llmReq.Model)
	}

	// Estimate tokens for cost tracking
	estimatedTokens := g.tokenCounter.EstimatePromptTokens(llmReq)

	// Check cost budget
	if g.config.CostTrackingEnabled {
		estimatedCost := g.costTracker.EstimateCost(llmReq.Provider, llmReq.Model, estimatedTokens, llmReq.MaxTokens)
		if !g.costTracker.CheckBudget(estimatedCost) {
			return nil, &BudgetExceededError{
				Budget:    g.config.CostBudget,
				Current:   g.costTracker.CurrentSpend(),
				Estimated: estimatedCost,
			}
		}
	}

	// Forward to provider (with fallback if enabled)
	resp, err := g.forwardRequest(ctx, llmReq)
	if err != nil {
		g.metrics.RecordError(llmReq.Provider, llmReq.Model, err)
		return nil, err
	}

	resp.Latency = time.Since(startTime)

	// Update cost tracking
	if g.config.CostTrackingEnabled {
		cost := g.costTracker.CalculateCost(resp.Provider, resp.Model, resp.PromptTokens, resp.OutputTokens)
		g.costTracker.RecordSpend(cost)
		resp.EstimatedCost = cost
	}

	// Store in semantic cache
	if g.cache != nil && !llmReq.Stream {
		g.cache.Set(llmReq, resp)
	}

	// Record metrics
	g.metrics.RecordRequest(resp.Provider, resp.Model, resp.Latency, resp.TotalTokens)

	return resp, nil
}

// parseRequest extracts LLM request from HTTP request.
func (g *Gateway) parseRequest(req *http.Request) (*LLMRequest, error) {
	body, err := io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return nil, fmt.Errorf("reading body: %w", err)
	}
	req.Body = io.NopCloser(bytes.NewReader(body))

	// Detect provider from path or header
	provider := g.detectProvider(req)

	llmReq := &LLMRequest{
		Provider: provider,
		Raw:      body,
	}

	// Parse based on provider format
	switch provider {
	case ProviderOpenAI:
		if err := g.parseOpenAIRequest(body, llmReq); err != nil {
			return nil, err
		}
	case ProviderAnthropic:
		if err := g.parseAnthropicRequest(body, llmReq); err != nil {
			return nil, err
		}
	default:
		// Try OpenAI format as default
		if err := g.parseOpenAIRequest(body, llmReq); err != nil {
			return nil, err
		}
	}

	return llmReq, nil
}

// detectProvider detects the LLM provider from request.
func (g *Gateway) detectProvider(req *http.Request) Provider {
	// Check header first
	if provider := req.Header.Get("X-LLM-Provider"); provider != "" {
		return Provider(strings.ToLower(provider))
	}

	// Check path
	path := req.URL.Path
	if strings.Contains(path, "openai") || strings.Contains(path, "/v1/chat/completions") {
		return ProviderOpenAI
	}
	if strings.Contains(path, "anthropic") || strings.Contains(path, "/v1/messages") {
		return ProviderAnthropic
	}
	if strings.Contains(path, "google") || strings.Contains(path, "generativelanguage") {
		return ProviderGoogle
	}

	return g.config.DefaultProvider
}

// parseOpenAIRequest parses OpenAI format request.
func (g *Gateway) parseOpenAIRequest(body []byte, req *LLMRequest) error {
	var openAIReq struct {
		Model       string    `json:"model"`
		Messages    []Message `json:"messages"`
		MaxTokens   int       `json:"max_tokens"`
		Temperature float64   `json:"temperature"`
		Stream      bool      `json:"stream"`
	}

	if err := json.Unmarshal(body, &openAIReq); err != nil {
		return fmt.Errorf("parsing OpenAI request: %w", err)
	}

	req.Model = openAIReq.Model
	req.Messages = openAIReq.Messages
	req.MaxTokens = openAIReq.MaxTokens
	req.Temperature = openAIReq.Temperature
	req.Stream = openAIReq.Stream

	return nil
}

// parseAnthropicRequest parses Anthropic format request.
func (g *Gateway) parseAnthropicRequest(body []byte, req *LLMRequest) error {
	var anthropicReq struct {
		Model     string    `json:"model"`
		Messages  []Message `json:"messages"`
		MaxTokens int       `json:"max_tokens"`
		Stream    bool      `json:"stream"`
	}

	if err := json.Unmarshal(body, &anthropicReq); err != nil {
		return fmt.Errorf("parsing Anthropic request: %w", err)
	}

	req.Model = anthropicReq.Model
	req.Messages = anthropicReq.Messages
	req.MaxTokens = anthropicReq.MaxTokens
	req.Stream = anthropicReq.Stream

	return nil
}

// forwardRequest forwards the request to the provider.
func (g *Gateway) forwardRequest(ctx context.Context, req *LLMRequest) (*LLMResponse, error) {
	providers := []Provider{req.Provider}
	if g.config.FallbackEnabled {
		providers = append(providers, g.config.FallbackOrder...)
	}

	var lastErr error
	for _, provider := range providers {
		providerConfig, ok := g.config.Providers[provider]
		if !ok || !providerConfig.Enabled {
			continue
		}

		resp, err := g.callProvider(ctx, provider, providerConfig, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		g.metrics.RecordFallback(provider, req.Provider)
	}

	if lastErr != nil {
		return nil, fmt.Errorf("all providers failed: %w", lastErr)
	}
	return nil, fmt.Errorf("no available providers")
}

// callProvider makes the actual call to an LLM provider.
func (g *Gateway) callProvider(ctx context.Context, provider Provider, config *ProviderConfig, req *LLMRequest) (*LLMResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, g.config.RequestTimeout)
	defer cancel()

	// Build provider-specific request
	httpReq, err := g.buildProviderRequest(ctx, provider, config, req)
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}

	// Make the request
	client := &http.Client{Timeout: 60 * time.Second}
	httpResp, err := client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("calling provider: %w", err)
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(httpResp.Body, 1*1024*1024)) // 1MB limit for error bodies
		return nil, fmt.Errorf("provider error: status=%d body=%s", httpResp.StatusCode, string(body))
	}

	// Parse response
	return g.parseProviderResponse(provider, httpResp)
}

// buildProviderRequest builds an HTTP request for a provider.
func (g *Gateway) buildProviderRequest(ctx context.Context, provider Provider, config *ProviderConfig, req *LLMRequest) (*http.Request, error) {
	var endpoint string
	var headers map[string]string

	switch provider {
	case ProviderOpenAI:
		endpoint = config.Endpoint
		if endpoint == "" {
			endpoint = "https://api.openai.com/v1/chat/completions"
		}
		headers = map[string]string{
			"Authorization": "Bearer " + config.APIKey,
			"Content-Type":  "application/json",
		}
	case ProviderAnthropic:
		endpoint = config.Endpoint
		if endpoint == "" {
			endpoint = "https://api.anthropic.com/v1/messages"
		}
		headers = map[string]string{
			"x-api-key":         config.APIKey,
			"Content-Type":      "application/json",
			"anthropic-version": "2023-06-01",
		}
	default:
		endpoint = config.Endpoint
		headers = map[string]string{
			"Authorization": "Bearer " + config.APIKey,
			"Content-Type":  "application/json",
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(req.Raw))
	if err != nil {
		return nil, err
	}

	for k, v := range headers {
		httpReq.Header.Set(k, v)
	}

	return httpReq, nil
}

// parseProviderResponse parses the provider response.
func (g *Gateway) parseProviderResponse(provider Provider, resp *http.Response) (*LLMResponse, error) {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return nil, fmt.Errorf("reading response: %w", err)
	}

	llmResp := &LLMResponse{
		Provider: provider,
		Raw:      body,
	}

	switch provider {
	case ProviderOpenAI:
		var openAIResp struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Model string `json:"model"`
			Usage struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
				TotalTokens      int `json:"total_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(body, &openAIResp); err != nil {
			return nil, fmt.Errorf("parsing OpenAI response: %w", err)
		}
		if len(openAIResp.Choices) > 0 {
			llmResp.Content = openAIResp.Choices[0].Message.Content
			llmResp.FinishReason = openAIResp.Choices[0].FinishReason
		}
		llmResp.Model = openAIResp.Model
		llmResp.PromptTokens = openAIResp.Usage.PromptTokens
		llmResp.OutputTokens = openAIResp.Usage.CompletionTokens
		llmResp.TotalTokens = openAIResp.Usage.TotalTokens

	case ProviderAnthropic:
		var anthropicResp struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			Model      string `json:"model"`
			StopReason string `json:"stop_reason"`
			Usage      struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(body, &anthropicResp); err != nil {
			return nil, fmt.Errorf("parsing Anthropic response: %w", err)
		}
		if len(anthropicResp.Content) > 0 {
			llmResp.Content = anthropicResp.Content[0].Text
		}
		llmResp.Model = anthropicResp.Model
		llmResp.FinishReason = anthropicResp.StopReason
		llmResp.PromptTokens = anthropicResp.Usage.InputTokens
		llmResp.OutputTokens = anthropicResp.Usage.OutputTokens
		llmResp.TotalTokens = anthropicResp.Usage.InputTokens + anthropicResp.Usage.OutputTokens
	}

	return llmResp, nil
}

// CreateFilter creates an LLM gateway filter for the filter chain.
func (g *Gateway) CreateFilter() types.Filter {
	return &LLMGatewayFilter{gateway: g}
}

// LLMGatewayFilter implements types.Filter for LLM requests.
type LLMGatewayFilter struct {
	gateway *Gateway
}

// Name returns the filter name.
func (f *LLMGatewayFilter) Name() string {
	return "llm_gateway"
}

// OnRequest handles LLM requests.
func (f *LLMGatewayFilter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	// Only process LLM requests
	if !isLLMRequest(reqCtx.Request) {
		return types.FilterContinue
	}

	resp, err := f.gateway.HandleRequest(ctx, reqCtx.Request)
	if err != nil {
		// Handle error
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusBadGateway,
			Header:     make(http.Header),
		}
		if _, ok := err.(*RateLimitError); ok {
			reqCtx.Response.StatusCode = http.StatusTooManyRequests
		}
		if _, ok := err.(*BudgetExceededError); ok {
			reqCtx.Response.StatusCode = http.StatusPaymentRequired
		}
		return types.FilterStop
	}

	// Build response
	reqCtx.Response = &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
	}
	reqCtx.Response.Header.Set("Content-Type", "application/json")
	if resp.Cached {
		reqCtx.Response.Header.Set("X-Cache", "HIT")
		reqCtx.Response.Header.Set("X-Cache-Key", resp.CacheKey)
	}
	reqCtx.Response.Header.Set("X-LLM-Provider", string(resp.Provider))
	reqCtx.Response.Header.Set("X-LLM-Model", resp.Model)
	reqCtx.Response.Header.Set("X-LLM-Tokens", fmt.Sprintf("%d", resp.TotalTokens))
	reqCtx.Response.Header.Set("X-LLM-Latency-Ms", fmt.Sprintf("%d", resp.Latency.Milliseconds()))

	// Store response for body
	reqCtx.Metadata["llm_response"] = resp

	return types.FilterStop
}

// OnResponse is a no-op for LLM filter.
func (f *LLMGatewayFilter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// isLLMRequest checks if a request is an LLM API call.
func isLLMRequest(req *http.Request) bool {
	path := req.URL.Path
	return strings.Contains(path, "/chat/completions") ||
		strings.Contains(path, "/messages") ||
		strings.Contains(path, "/completions") ||
		strings.Contains(path, "/v1/engines") ||
		req.Header.Get("X-LLM-Gateway") == "true"
}

// RateLimitError indicates that a request was rejected due to exceeding rate limits.
type RateLimitError struct {
	Provider Provider
	Model    string
}

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("rate limit exceeded for %s/%s", e.Provider, e.Model)
}

// BudgetExceededError indicates that a request was rejected because the estimated cost would exceed the configured budget.
type BudgetExceededError struct {
	Budget    float64
	Current   float64
	Estimated float64
}

func (e *BudgetExceededError) Error() string {
	return fmt.Sprintf("budget exceeded: current=%.2f, estimated=%.2f, budget=%.2f", e.Current, e.Estimated, e.Budget)
}

// GetMetrics returns current LLM metrics.
func (g *Gateway) GetMetrics() *LLMMetricsSnapshot {
	return g.metrics.Snapshot()
}

// GetCostSummary returns current cost summary.
func (g *Gateway) GetCostSummary() *CostSummary {
	return g.costTracker.Summary()
}

// LLMMetrics tracks LLM gateway metrics.
type LLMMetrics struct {
	requests     map[string]*atomic.Int64
	tokens       map[string]*atomic.Int64
	cacheHits    *atomic.Int64
	cacheMisses  *atomic.Int64
	rateLimited  *atomic.Int64
	errors       *atomic.Int64
	fallbacks    *atomic.Int64
	totalLatency *atomic.Int64
	mu           sync.RWMutex
}

// NewLLMMetrics creates new LLM metrics.
func NewLLMMetrics() *LLMMetrics {
	return &LLMMetrics{
		requests:     make(map[string]*atomic.Int64),
		tokens:       make(map[string]*atomic.Int64),
		cacheHits:    &atomic.Int64{},
		cacheMisses:  &atomic.Int64{},
		rateLimited:  &atomic.Int64{},
		errors:       &atomic.Int64{},
		fallbacks:    &atomic.Int64{},
		totalLatency: &atomic.Int64{},
	}
}

func (m *LLMMetrics) getOrCreateCounter(counters map[string]*atomic.Int64, key string) *atomic.Int64 {
	m.mu.RLock()
	counter, ok := counters[key]
	m.mu.RUnlock()
	if ok {
		return counter
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if counter, ok = counters[key]; ok {
		return counter
	}
	counter = &atomic.Int64{}
	counters[key] = counter
	return counter
}

// RecordRequest records a completed LLM request with its provider, model, latency, and token count.
func (m *LLMMetrics) RecordRequest(provider Provider, model string, latency time.Duration, tokens int) {
	key := fmt.Sprintf("%s/%s", provider, model)
	m.getOrCreateCounter(m.requests, key).Add(1)
	m.getOrCreateCounter(m.tokens, key).Add(int64(tokens))
	m.totalLatency.Add(latency.Milliseconds())
}

// RecordCacheHit increments the cache hit counter for semantic cache lookups.
func (m *LLMMetrics) RecordCacheHit(provider Provider, model string) {
	m.cacheHits.Add(1)
}

// RecordCacheMiss increments the cache miss counter for semantic cache lookups.
func (m *LLMMetrics) RecordCacheMiss(provider Provider, model string) {
	m.cacheMisses.Add(1)
}

// RecordRateLimited increments the counter for requests rejected by rate limiting.
func (m *LLMMetrics) RecordRateLimited(provider Provider, model string) {
	m.rateLimited.Add(1)
}

// RecordError increments the error counter for failed LLM requests.
func (m *LLMMetrics) RecordError(provider Provider, model string, err error) {
	m.errors.Add(1)
}

// RecordFallback increments the counter for requests that fell back to an alternate provider.
func (m *LLMMetrics) RecordFallback(from, to Provider) {
	m.fallbacks.Add(1)
}

// LLMMetricsSnapshot is a point-in-time snapshot of metrics.
type LLMMetricsSnapshot struct {
	TotalRequests int64            `json:"total_requests"`
	TotalTokens   int64            `json:"total_tokens"`
	CacheHits     int64            `json:"cache_hits"`
	CacheMisses   int64            `json:"cache_misses"`
	CacheHitRate  float64          `json:"cache_hit_rate"`
	RateLimited   int64            `json:"rate_limited"`
	Errors        int64            `json:"errors"`
	Fallbacks     int64            `json:"fallbacks"`
	AvgLatencyMs  float64          `json:"avg_latency_ms"`
	ByModel       map[string]int64 `json:"by_model"`
}

// Snapshot returns a point-in-time copy of all LLM metrics.
func (m *LLMMetrics) Snapshot() *LLMMetricsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()

	totalRequests := int64(0)
	totalTokens := int64(0)
	byModel := make(map[string]int64)

	for key, counter := range m.requests {
		count := counter.Load()
		totalRequests += count
		byModel[key] = count
	}

	for _, counter := range m.tokens {
		totalTokens += counter.Load()
	}

	cacheHits := m.cacheHits.Load()
	cacheMisses := m.cacheMisses.Load()
	cacheHitRate := float64(0)
	if cacheHits+cacheMisses > 0 {
		cacheHitRate = float64(cacheHits) / float64(cacheHits+cacheMisses)
	}

	avgLatency := float64(0)
	if totalRequests > 0 {
		avgLatency = float64(m.totalLatency.Load()) / float64(totalRequests)
	}

	return &LLMMetricsSnapshot{
		TotalRequests: totalRequests,
		TotalTokens:   totalTokens,
		CacheHits:     cacheHits,
		CacheMisses:   cacheMisses,
		CacheHitRate:  cacheHitRate,
		RateLimited:   m.rateLimited.Load(),
		Errors:        m.errors.Load(),
		Fallbacks:     m.fallbacks.Load(),
		AvgLatencyMs:  avgLatency,
		ByModel:       byModel,
	}
}
