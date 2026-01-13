package llm

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// TokenCounter estimates token counts for LLM requests.
type TokenCounter struct {
	// Approximate tokens per character ratio
	charsPerToken float64
}

// NewTokenCounter creates a new token counter.
func NewTokenCounter() *TokenCounter {
	return &TokenCounter{
		charsPerToken: 4.0, // Average for English text
	}
}

// EstimatePromptTokens estimates the number of tokens in a prompt.
func (tc *TokenCounter) EstimatePromptTokens(req *LLMRequest) int {
	var totalChars int
	for _, msg := range req.Messages {
		// Add overhead for message structure
		totalChars += 4 // role tokens
		totalChars += len(msg.Content)
	}
	return int(float64(totalChars) / tc.charsPerToken)
}

// EstimateTokens estimates tokens for a string.
func (tc *TokenCounter) EstimateTokens(text string) int {
	return int(float64(len(text)) / tc.charsPerToken)
}

// CostTracker tracks LLM usage costs.
type CostTracker struct {
	costs         map[string]*ModelCost
	currentSpend  atomic.Int64 // In millicents (1/1000 of a cent)
	monthlyBudget int64        // In millicents
	records       []*CostRecord
	mu            sync.RWMutex
}

// ModelCost defines pricing for a model.
type ModelCost struct {
	Provider         Provider
	Model            string
	InputCostPer1K   float64 // USD per 1K input tokens
	OutputCostPer1K  float64 // USD per 1K output tokens
}

// CostRecord tracks individual cost events.
type CostRecord struct {
	Provider     Provider
	Model        string
	InputTokens  int
	OutputTokens int
	Cost         float64
	Timestamp    time.Time
}

// CostSummary provides a summary of costs.
type CostSummary struct {
	TotalSpend     float64                 `json:"total_spend"`
	Budget         float64                 `json:"budget"`
	RemainingBudget float64                `json:"remaining_budget"`
	ByProvider     map[string]float64      `json:"by_provider"`
	ByModel        map[string]float64      `json:"by_model"`
	TodaySpend     float64                 `json:"today_spend"`
	WeekSpend      float64                 `json:"week_spend"`
	MonthSpend     float64                 `json:"month_spend"`
}

// NewCostTracker creates a new cost tracker.
func NewCostTracker() *CostTracker {
	ct := &CostTracker{
		costs:   make(map[string]*ModelCost),
		records: make([]*CostRecord, 0),
	}

	// Initialize default model costs (as of 2024)
	ct.initDefaultCosts()

	return ct
}

// initDefaultCosts sets up default pricing for common models.
func (ct *CostTracker) initDefaultCosts() {
	// OpenAI pricing
	ct.costs["openai/gpt-4o"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "gpt-4o",
		InputCostPer1K: 0.0025, OutputCostPer1K: 0.01,
	}
	ct.costs["openai/gpt-4o-mini"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "gpt-4o-mini",
		InputCostPer1K: 0.00015, OutputCostPer1K: 0.0006,
	}
	ct.costs["openai/gpt-4-turbo"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "gpt-4-turbo",
		InputCostPer1K: 0.01, OutputCostPer1K: 0.03,
	}
	ct.costs["openai/gpt-3.5-turbo"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "gpt-3.5-turbo",
		InputCostPer1K: 0.0005, OutputCostPer1K: 0.0015,
	}
	ct.costs["openai/o1"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "o1",
		InputCostPer1K: 0.015, OutputCostPer1K: 0.06,
	}
	ct.costs["openai/o1-mini"] = &ModelCost{
		Provider: ProviderOpenAI, Model: "o1-mini",
		InputCostPer1K: 0.003, OutputCostPer1K: 0.012,
	}

	// Anthropic pricing
	ct.costs["anthropic/claude-3-5-sonnet-20241022"] = &ModelCost{
		Provider: ProviderAnthropic, Model: "claude-3-5-sonnet-20241022",
		InputCostPer1K: 0.003, OutputCostPer1K: 0.015,
	}
	ct.costs["anthropic/claude-3-opus-20240229"] = &ModelCost{
		Provider: ProviderAnthropic, Model: "claude-3-opus-20240229",
		InputCostPer1K: 0.015, OutputCostPer1K: 0.075,
	}
	ct.costs["anthropic/claude-3-haiku-20240307"] = &ModelCost{
		Provider: ProviderAnthropic, Model: "claude-3-haiku-20240307",
		InputCostPer1K: 0.00025, OutputCostPer1K: 0.00125,
	}
	ct.costs["anthropic/claude-3-5-haiku-20241022"] = &ModelCost{
		Provider: ProviderAnthropic, Model: "claude-3-5-haiku-20241022",
		InputCostPer1K: 0.001, OutputCostPer1K: 0.005,
	}

	// Mistral pricing
	ct.costs["mistral/mistral-large-latest"] = &ModelCost{
		Provider: ProviderMistral, Model: "mistral-large-latest",
		InputCostPer1K: 0.002, OutputCostPer1K: 0.006,
	}
	ct.costs["mistral/mistral-medium-latest"] = &ModelCost{
		Provider: ProviderMistral, Model: "mistral-medium-latest",
		InputCostPer1K: 0.00275, OutputCostPer1K: 0.0081,
	}
	ct.costs["mistral/mistral-small-latest"] = &ModelCost{
		Provider: ProviderMistral, Model: "mistral-small-latest",
		InputCostPer1K: 0.0002, OutputCostPer1K: 0.0006,
	}
	ct.costs["mistral/open-mixtral-8x22b"] = &ModelCost{
		Provider: ProviderMistral, Model: "open-mixtral-8x22b",
		InputCostPer1K: 0.002, OutputCostPer1K: 0.006,
	}

	// Groq pricing (inference optimized, lower costs)
	ct.costs["groq/llama-3.3-70b-versatile"] = &ModelCost{
		Provider: ProviderGroq, Model: "llama-3.3-70b-versatile",
		InputCostPer1K: 0.00059, OutputCostPer1K: 0.00079,
	}
	ct.costs["groq/llama-3.1-8b-instant"] = &ModelCost{
		Provider: ProviderGroq, Model: "llama-3.1-8b-instant",
		InputCostPer1K: 0.00005, OutputCostPer1K: 0.00008,
	}
	ct.costs["groq/mixtral-8x7b-32768"] = &ModelCost{
		Provider: ProviderGroq, Model: "mixtral-8x7b-32768",
		InputCostPer1K: 0.00024, OutputCostPer1K: 0.00024,
	}

	// Together AI pricing
	ct.costs["together/meta-llama/Llama-3.3-70B-Instruct-Turbo"] = &ModelCost{
		Provider: ProviderTogether, Model: "meta-llama/Llama-3.3-70B-Instruct-Turbo",
		InputCostPer1K: 0.00088, OutputCostPer1K: 0.00088,
	}
	ct.costs["together/mistralai/Mixtral-8x7B-Instruct-v0.1"] = &ModelCost{
		Provider: ProviderTogether, Model: "mistralai/Mixtral-8x7B-Instruct-v0.1",
		InputCostPer1K: 0.0006, OutputCostPer1K: 0.0006,
	}

	// Google Gemini pricing
	ct.costs["google/gemini-1.5-pro"] = &ModelCost{
		Provider: ProviderGoogle, Model: "gemini-1.5-pro",
		InputCostPer1K: 0.00125, OutputCostPer1K: 0.005,
	}
	ct.costs["google/gemini-1.5-flash"] = &ModelCost{
		Provider: ProviderGoogle, Model: "gemini-1.5-flash",
		InputCostPer1K: 0.000075, OutputCostPer1K: 0.0003,
	}
	ct.costs["google/gemini-2.0-flash-exp"] = &ModelCost{
		Provider: ProviderGoogle, Model: "gemini-2.0-flash-exp",
		InputCostPer1K: 0.0, OutputCostPer1K: 0.0, // Free during preview
	}

	// DeepSeek pricing (very competitive)
	ct.costs["deepseek/deepseek-chat"] = &ModelCost{
		Provider: ProviderDeepSeek, Model: "deepseek-chat",
		InputCostPer1K: 0.00014, OutputCostPer1K: 0.00028,
	}
	ct.costs["deepseek/deepseek-coder"] = &ModelCost{
		Provider: ProviderDeepSeek, Model: "deepseek-coder",
		InputCostPer1K: 0.00014, OutputCostPer1K: 0.00028,
	}

	// Cohere pricing
	ct.costs["cohere/command-r-plus"] = &ModelCost{
		Provider: ProviderCohere, Model: "command-r-plus",
		InputCostPer1K: 0.0025, OutputCostPer1K: 0.01,
	}
	ct.costs["cohere/command-r"] = &ModelCost{
		Provider: ProviderCohere, Model: "command-r",
		InputCostPer1K: 0.00015, OutputCostPer1K: 0.0006,
	}

	// Fireworks AI pricing
	ct.costs["fireworks/accounts/fireworks/models/llama-v3p3-70b-instruct"] = &ModelCost{
		Provider: ProviderFireworks, Model: "llama-v3p3-70b-instruct",
		InputCostPer1K: 0.0009, OutputCostPer1K: 0.0009,
	}

	// Ollama pricing (local, no cost)
	ct.costs["ollama/llama3.3"] = &ModelCost{
		Provider: ProviderOllama, Model: "llama3.3",
		InputCostPer1K: 0.0, OutputCostPer1K: 0.0,
	}
	ct.costs["ollama/mistral"] = &ModelCost{
		Provider: ProviderOllama, Model: "mistral",
		InputCostPer1K: 0.0, OutputCostPer1K: 0.0,
	}
}

// SetBudget sets the monthly budget in USD.
func (ct *CostTracker) SetBudget(budget float64) {
	ct.monthlyBudget = int64(budget * 100000) // Convert to millicents
}

// EstimateCost estimates the cost for a request.
func (ct *CostTracker) EstimateCost(provider Provider, model string, inputTokens, maxOutputTokens int) float64 {
	key := ct.modelKey(provider, model)

	ct.mu.RLock()
	cost, ok := ct.costs[key]
	ct.mu.RUnlock()

	if !ok {
		// Use default cost
		return float64(inputTokens+maxOutputTokens) * 0.00001
	}

	inputCost := float64(inputTokens) / 1000.0 * cost.InputCostPer1K
	outputCost := float64(maxOutputTokens) / 1000.0 * cost.OutputCostPer1K

	return inputCost + outputCost
}

// CalculateCost calculates the actual cost for a completed request.
func (ct *CostTracker) CalculateCost(provider Provider, model string, inputTokens, outputTokens int) float64 {
	key := ct.modelKey(provider, model)

	ct.mu.RLock()
	cost, ok := ct.costs[key]
	ct.mu.RUnlock()

	if !ok {
		// Use generic estimate
		return float64(inputTokens+outputTokens) * 0.00001
	}

	inputCost := float64(inputTokens) / 1000.0 * cost.InputCostPer1K
	outputCost := float64(outputTokens) / 1000.0 * cost.OutputCostPer1K

	return inputCost + outputCost
}

// RecordSpend records a spending event.
func (ct *CostTracker) RecordSpend(amount float64) {
	millicents := int64(amount * 100000)
	ct.currentSpend.Add(millicents)
}

// CheckBudget checks if the estimated spend is within budget.
func (ct *CostTracker) CheckBudget(estimatedCost float64) bool {
	if ct.monthlyBudget == 0 {
		return true // No budget set
	}

	current := ct.currentSpend.Load()
	estimated := int64(estimatedCost * 100000)

	return current+estimated <= ct.monthlyBudget
}

// CurrentSpend returns the current spend in USD.
func (ct *CostTracker) CurrentSpend() float64 {
	return float64(ct.currentSpend.Load()) / 100000.0
}

// Summary returns a cost summary.
func (ct *CostTracker) Summary() *CostSummary {
	ct.mu.RLock()
	defer ct.mu.RUnlock()

	now := time.Now()
	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	weekStart := todayStart.AddDate(0, 0, -int(now.Weekday()))
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())

	byProvider := make(map[string]float64)
	byModel := make(map[string]float64)
	var todaySpend, weekSpend, monthSpend float64

	for _, record := range ct.records {
		providerKey := string(record.Provider)
		modelKey := record.Model

		byProvider[providerKey] += record.Cost
		byModel[modelKey] += record.Cost

		if record.Timestamp.After(todayStart) {
			todaySpend += record.Cost
		}
		if record.Timestamp.After(weekStart) {
			weekSpend += record.Cost
		}
		if record.Timestamp.After(monthStart) {
			monthSpend += record.Cost
		}
	}

	totalSpend := ct.CurrentSpend()
	budget := float64(ct.monthlyBudget) / 100000.0

	return &CostSummary{
		TotalSpend:      totalSpend,
		Budget:          budget,
		RemainingBudget: budget - totalSpend,
		ByProvider:      byProvider,
		ByModel:         byModel,
		TodaySpend:      todaySpend,
		WeekSpend:       weekSpend,
		MonthSpend:      monthSpend,
	}
}

// AddRecord adds a cost record.
func (ct *CostTracker) AddRecord(record *CostRecord) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	ct.records = append(ct.records, record)
}

// modelKey generates a key for model lookup.
func (ct *CostTracker) modelKey(provider Provider, model string) string {
	// Normalize model name
	model = strings.ToLower(model)
	return string(provider) + "/" + model
}

// RegisterModel registers a custom model cost.
func (ct *CostTracker) RegisterModel(provider Provider, model string, inputCostPer1K, outputCostPer1K float64) {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	key := ct.modelKey(provider, model)
	ct.costs[key] = &ModelCost{
		Provider:        provider,
		Model:           model,
		InputCostPer1K:  inputCostPer1K,
		OutputCostPer1K: outputCostPer1K,
	}
}

// LLMRateLimiter implements rate limiting for LLM requests.
type LLMRateLimiter struct {
	configs  map[string]*RateLimitConfig
	states   map[string]*rateLimitState
	mu       sync.RWMutex
}

type rateLimitState struct {
	requestsThisMinute int
	tokensThisMinute   int
	requestsToday      int
	tokensToday        int
	lastMinuteReset    time.Time
	lastDayReset       time.Time
}

// NewLLMRateLimiter creates a new rate limiter.
func NewLLMRateLimiter(configs map[string]*RateLimitConfig) *LLMRateLimiter {
	return &LLMRateLimiter{
		configs: configs,
		states:  make(map[string]*rateLimitState),
	}
}

// Allow checks if a request is allowed.
func (rl *LLMRateLimiter) Allow(provider Provider, model string) bool {
	key := string(provider) + "/" + model

	rl.mu.Lock()
	defer rl.mu.Unlock()

	config := rl.configs[key]
	if config == nil {
		return true // No rate limit configured
	}

	state := rl.getOrCreateState(key)
	now := time.Now()

	// Reset counters if needed
	if now.Sub(state.lastMinuteReset) >= time.Minute {
		state.requestsThisMinute = 0
		state.tokensThisMinute = 0
		state.lastMinuteReset = now
	}

	if now.Sub(state.lastDayReset) >= 24*time.Hour {
		state.requestsToday = 0
		state.tokensToday = 0
		state.lastDayReset = now
	}

	// Check limits
	if config.RequestsPerMinute > 0 && state.requestsThisMinute >= config.RequestsPerMinute {
		return false
	}
	if config.RequestsPerDay > 0 && state.requestsToday >= config.RequestsPerDay {
		return false
	}

	// Allow and increment
	state.requestsThisMinute++
	state.requestsToday++

	return true
}

// RecordTokens records token usage for rate limiting.
func (rl *LLMRateLimiter) RecordTokens(provider Provider, model string, tokens int) {
	key := string(provider) + "/" + model

	rl.mu.Lock()
	defer rl.mu.Unlock()

	state := rl.getOrCreateState(key)
	state.tokensThisMinute += tokens
	state.tokensToday += tokens
}

func (rl *LLMRateLimiter) getOrCreateState(key string) *rateLimitState {
	state, ok := rl.states[key]
	if !ok {
		state = &rateLimitState{
			lastMinuteReset: time.Now(),
			lastDayReset:    time.Now(),
		}
		rl.states[key] = state
	}
	return state
}

// ProviderLoadBalancer balances load across providers.
type ProviderLoadBalancer struct {
	providers []*ProviderConfig
	current   atomic.Uint64
	mu        sync.RWMutex
}

// NewProviderLoadBalancer creates a new provider load balancer.
func NewProviderLoadBalancer(providers map[Provider]*ProviderConfig) *ProviderLoadBalancer {
	lb := &ProviderLoadBalancer{
		providers: make([]*ProviderConfig, 0),
	}

	for _, p := range providers {
		if p.Enabled {
			lb.providers = append(lb.providers, p)
		}
	}

	return lb
}

// Select selects the next provider.
func (lb *ProviderLoadBalancer) Select() *ProviderConfig {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.providers) == 0 {
		return nil
	}

	idx := lb.current.Add(1) % uint64(len(lb.providers))
	return lb.providers[idx]
}
