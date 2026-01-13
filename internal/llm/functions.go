// Package llm provides AI/LLM Gateway functionality for Lattice.
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// FunctionDefinition describes a callable function for LLMs.
type FunctionDefinition struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description"`
	Parameters  *FunctionParameters    `json:"parameters,omitempty"`
	Strict      bool                   `json:"strict,omitempty"`
	Handler     FunctionHandler        `json:"-"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
}

// FunctionParameters defines the parameters schema for a function.
type FunctionParameters struct {
	Type       string                        `json:"type"`
	Properties map[string]*ParameterProperty `json:"properties,omitempty"`
	Required   []string                      `json:"required,omitempty"`
}

// ParameterProperty defines a single parameter.
type ParameterProperty struct {
	Type        string   `json:"type"`
	Description string   `json:"description,omitempty"`
	Enum        []string `json:"enum,omitempty"`
	Default     any      `json:"default,omitempty"`
}

// FunctionHandler is the signature for function implementations.
type FunctionHandler func(ctx context.Context, args map[string]interface{}) (interface{}, error)

// FunctionCall represents a function call from the LLM.
type FunctionCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// FunctionCallResult represents the result of a function execution.
type FunctionCallResult struct {
	ID      string      `json:"id"`
	Name    string      `json:"name"`
	Result  interface{} `json:"result,omitempty"`
	Error   string      `json:"error,omitempty"`
	Latency time.Duration `json:"latency"`
}

// ToolChoice specifies how the model should use tools.
type ToolChoice string

const (
	ToolChoiceAuto     ToolChoice = "auto"
	ToolChoiceNone     ToolChoice = "none"
	ToolChoiceRequired ToolChoice = "required"
	ToolChoiceFunction ToolChoice = "function"
)

// FunctionRouter routes function calls to appropriate handlers.
type FunctionRouter struct {
	registry      *FunctionRegistry
	executor      *FunctionExecutor
	config        *FunctionRouterConfig
	metrics       *FunctionMetrics
	mu            sync.RWMutex
}

// FunctionRouterConfig configures the function router.
type FunctionRouterConfig struct {
	// MaxConcurrentCalls limits concurrent function executions
	MaxConcurrentCalls int

	// ExecutionTimeout per function call
	ExecutionTimeout time.Duration

	// RetryConfig for failed function calls
	RetryConfig *FunctionRetryConfig

	// AllowedFunctions whitelist (empty = all allowed)
	AllowedFunctions []string

	// DeniedFunctions blacklist
	DeniedFunctions []string

	// ValidateArguments enables JSON schema validation
	ValidateArguments bool

	// ParallelExecution enables parallel function execution
	ParallelExecution bool
}

// FunctionRetryConfig configures retry behavior.
type FunctionRetryConfig struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// NewFunctionRouter creates a new function router.
func NewFunctionRouter(config *FunctionRouterConfig) *FunctionRouter {
	if config == nil {
		config = DefaultFunctionRouterConfig()
	}

	return &FunctionRouter{
		registry: NewFunctionRegistry(),
		executor: NewFunctionExecutor(config),
		config:   config,
		metrics:  NewFunctionMetrics(),
	}
}

// DefaultFunctionRouterConfig returns default configuration.
func DefaultFunctionRouterConfig() *FunctionRouterConfig {
	return &FunctionRouterConfig{
		MaxConcurrentCalls: 10,
		ExecutionTimeout:   30 * time.Second,
		RetryConfig: &FunctionRetryConfig{
			MaxRetries:     3,
			InitialBackoff: 100 * time.Millisecond,
			MaxBackoff:     5 * time.Second,
		},
		ValidateArguments: true,
		ParallelExecution: true,
	}
}

// RegisterFunction adds a function to the router.
func (r *FunctionRouter) RegisterFunction(fn *FunctionDefinition) error {
	if fn.Name == "" {
		return fmt.Errorf("function name is required")
	}
	return r.registry.Register(fn)
}

// UnregisterFunction removes a function from the router.
func (r *FunctionRouter) UnregisterFunction(name string) {
	r.registry.Unregister(name)
}

// GetFunction returns a function by name.
func (r *FunctionRouter) GetFunction(name string) (*FunctionDefinition, bool) {
	return r.registry.Get(name)
}

// ListFunctions returns all registered functions.
func (r *FunctionRouter) ListFunctions() []*FunctionDefinition {
	return r.registry.List()
}

// GetToolDefinitions returns OpenAI-compatible tool definitions.
func (r *FunctionRouter) GetToolDefinitions() []map[string]interface{} {
	functions := r.ListFunctions()
	tools := make([]map[string]interface{}, 0, len(functions))

	for _, fn := range functions {
		if !r.isAllowed(fn.Name) {
			continue
		}

		tool := map[string]interface{}{
			"type": "function",
			"function": map[string]interface{}{
				"name":        fn.Name,
				"description": fn.Description,
			},
		}

		if fn.Parameters != nil {
			tool["function"].(map[string]interface{})["parameters"] = fn.Parameters
		}

		if fn.Strict {
			tool["function"].(map[string]interface{})["strict"] = true
		}

		tools = append(tools, tool)
	}

	return tools
}

// ExecuteFunctionCalls executes a list of function calls.
func (r *FunctionRouter) ExecuteFunctionCalls(ctx context.Context, calls []*FunctionCall) []*FunctionCallResult {
	results := make([]*FunctionCallResult, len(calls))

	if r.config.ParallelExecution && len(calls) > 1 {
		r.executeParallel(ctx, calls, results)
	} else {
		r.executeSequential(ctx, calls, results)
	}

	return results
}

// executeParallel executes function calls in parallel.
func (r *FunctionRouter) executeParallel(ctx context.Context, calls []*FunctionCall, results []*FunctionCallResult) {
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, r.config.MaxConcurrentCalls)

	for i, call := range calls {
		wg.Add(1)
		go func(idx int, fc *FunctionCall) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			results[idx] = r.executeSingleCall(ctx, fc)
		}(i, call)
	}

	wg.Wait()
}

// executeSequential executes function calls sequentially.
func (r *FunctionRouter) executeSequential(ctx context.Context, calls []*FunctionCall, results []*FunctionCallResult) {
	for i, call := range calls {
		results[i] = r.executeSingleCall(ctx, call)
	}
}

// executeSingleCall executes a single function call with retry.
func (r *FunctionRouter) executeSingleCall(ctx context.Context, call *FunctionCall) *FunctionCallResult {
	start := time.Now()
	r.metrics.RecordCall(call.Name)

	// Check if function is allowed
	if !r.isAllowed(call.Name) {
		return &FunctionCallResult{
			ID:      call.ID,
			Name:    call.Name,
			Error:   "function not allowed",
			Latency: time.Since(start),
		}
	}

	// Get function
	fn, ok := r.registry.Get(call.Name)
	if !ok {
		r.metrics.RecordError(call.Name, "not_found")
		return &FunctionCallResult{
			ID:      call.ID,
			Name:    call.Name,
			Error:   fmt.Sprintf("function %s not found", call.Name),
			Latency: time.Since(start),
		}
	}

	// Parse arguments
	var args map[string]interface{}
	if err := json.Unmarshal(call.Arguments, &args); err != nil {
		r.metrics.RecordError(call.Name, "invalid_args")
		return &FunctionCallResult{
			ID:      call.ID,
			Name:    call.Name,
			Error:   fmt.Sprintf("invalid arguments: %v", err),
			Latency: time.Since(start),
		}
	}

	// Validate arguments if enabled
	if r.config.ValidateArguments && fn.Parameters != nil {
		if err := r.validateArguments(args, fn.Parameters); err != nil {
			r.metrics.RecordError(call.Name, "validation_failed")
			return &FunctionCallResult{
				ID:      call.ID,
				Name:    call.Name,
				Error:   fmt.Sprintf("argument validation failed: %v", err),
				Latency: time.Since(start),
			}
		}
	}

	// Execute with retry
	result, err := r.executeWithRetry(ctx, fn, args)
	latency := time.Since(start)

	if err != nil {
		r.metrics.RecordError(call.Name, "execution_failed")
		return &FunctionCallResult{
			ID:      call.ID,
			Name:    call.Name,
			Error:   err.Error(),
			Latency: latency,
		}
	}

	r.metrics.RecordSuccess(call.Name, latency)
	return &FunctionCallResult{
		ID:      call.ID,
		Name:    call.Name,
		Result:  result,
		Latency: latency,
	}
}

// executeWithRetry executes a function with retry logic.
func (r *FunctionRouter) executeWithRetry(ctx context.Context, fn *FunctionDefinition, args map[string]interface{}) (interface{}, error) {
	if fn.Handler == nil {
		return nil, fmt.Errorf("function %s has no handler", fn.Name)
	}

	var lastErr error
	backoff := r.config.RetryConfig.InitialBackoff

	for attempt := 0; attempt <= r.config.RetryConfig.MaxRetries; attempt++ {
		execCtx, cancel := context.WithTimeout(ctx, r.config.ExecutionTimeout)

		result, err := fn.Handler(execCtx, args)
		cancel()

		if err == nil {
			return result, nil
		}

		lastErr = err

		// Don't retry on context cancellation
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		// Wait before retry
		if attempt < r.config.RetryConfig.MaxRetries {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
			}

			backoff = time.Duration(float64(backoff) * 2)
			if backoff > r.config.RetryConfig.MaxBackoff {
				backoff = r.config.RetryConfig.MaxBackoff
			}
		}
	}

	return nil, lastErr
}

// validateArguments validates function arguments against schema.
func (r *FunctionRouter) validateArguments(args map[string]interface{}, params *FunctionParameters) error {
	// Check required parameters
	for _, req := range params.Required {
		if _, ok := args[req]; !ok {
			return fmt.Errorf("missing required parameter: %s", req)
		}
	}

	// Type check each parameter
	for name, prop := range params.Properties {
		val, ok := args[name]
		if !ok {
			continue
		}

		if err := validateType(val, prop.Type); err != nil {
			return fmt.Errorf("parameter %s: %w", name, err)
		}

		// Check enum if specified
		if len(prop.Enum) > 0 {
			strVal := fmt.Sprintf("%v", val)
			found := false
			for _, e := range prop.Enum {
				if e == strVal {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("parameter %s: value must be one of %v", name, prop.Enum)
			}
		}
	}

	return nil
}

// validateType checks if a value matches the expected type.
func validateType(val interface{}, expectedType string) error {
	switch expectedType {
	case "string":
		if _, ok := val.(string); !ok {
			return fmt.Errorf("expected string, got %T", val)
		}
	case "number", "integer":
		switch val.(type) {
		case float64, int, int64, float32:
			// OK
		default:
			return fmt.Errorf("expected number, got %T", val)
		}
	case "boolean":
		if _, ok := val.(bool); !ok {
			return fmt.Errorf("expected boolean, got %T", val)
		}
	case "array":
		if _, ok := val.([]interface{}); !ok {
			return fmt.Errorf("expected array, got %T", val)
		}
	case "object":
		if _, ok := val.(map[string]interface{}); !ok {
			return fmt.Errorf("expected object, got %T", val)
		}
	}
	return nil
}

// isAllowed checks if a function is allowed to be called.
func (r *FunctionRouter) isAllowed(name string) bool {
	// Check denied list first
	for _, denied := range r.config.DeniedFunctions {
		if matchFunctionPattern(name, denied) {
			return false
		}
	}

	// If allowed list is empty, allow all (that aren't denied)
	if len(r.config.AllowedFunctions) == 0 {
		return true
	}

	// Check allowed list
	for _, allowed := range r.config.AllowedFunctions {
		if matchFunctionPattern(name, allowed) {
			return true
		}
	}

	return false
}

// matchFunctionPattern matches function name against a pattern (supports wildcards).
func matchFunctionPattern(name, pattern string) bool {
	if pattern == "*" {
		return true
	}
	if strings.Contains(pattern, "*") {
		regexPattern := "^" + strings.ReplaceAll(regexp.QuoteMeta(pattern), `\*`, ".*") + "$"
		matched, _ := regexp.MatchString(regexPattern, name)
		return matched
	}
	return name == pattern
}

// FunctionRegistry stores function definitions.
type FunctionRegistry struct {
	functions map[string]*FunctionDefinition
	mu        sync.RWMutex
}

// NewFunctionRegistry creates a new function registry.
func NewFunctionRegistry() *FunctionRegistry {
	return &FunctionRegistry{
		functions: make(map[string]*FunctionDefinition),
	}
}

// Register adds a function to the registry.
func (r *FunctionRegistry) Register(fn *FunctionDefinition) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.functions[fn.Name]; exists {
		return fmt.Errorf("function %s already registered", fn.Name)
	}

	r.functions[fn.Name] = fn
	return nil
}

// Unregister removes a function from the registry.
func (r *FunctionRegistry) Unregister(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.functions, name)
}

// Get returns a function by name.
func (r *FunctionRegistry) Get(name string) (*FunctionDefinition, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn, ok := r.functions[name]
	return fn, ok
}

// List returns all registered functions.
func (r *FunctionRegistry) List() []*FunctionDefinition {
	r.mu.RLock()
	defer r.mu.RUnlock()

	fns := make([]*FunctionDefinition, 0, len(r.functions))
	for _, fn := range r.functions {
		fns = append(fns, fn)
	}

	// Sort by name for consistent ordering
	sort.Slice(fns, func(i, j int) bool {
		return fns[i].Name < fns[j].Name
	})

	return fns
}

// FunctionExecutor handles function execution.
type FunctionExecutor struct {
	config    *FunctionRouterConfig
	semaphore chan struct{}
}

// NewFunctionExecutor creates a new function executor.
func NewFunctionExecutor(config *FunctionRouterConfig) *FunctionExecutor {
	return &FunctionExecutor{
		config:    config,
		semaphore: make(chan struct{}, config.MaxConcurrentCalls),
	}
}

// FunctionMetrics tracks function call metrics.
type FunctionMetrics struct {
	calls    map[string]int64
	errors   map[string]map[string]int64
	latency  map[string][]time.Duration
	mu       sync.RWMutex
}

// NewFunctionMetrics creates new function metrics.
func NewFunctionMetrics() *FunctionMetrics {
	return &FunctionMetrics{
		calls:   make(map[string]int64),
		errors:  make(map[string]map[string]int64),
		latency: make(map[string][]time.Duration),
	}
}

// RecordCall records a function call.
func (m *FunctionMetrics) RecordCall(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls[name]++
}

// RecordError records an error.
func (m *FunctionMetrics) RecordError(name, errorType string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.errors[name] == nil {
		m.errors[name] = make(map[string]int64)
	}
	m.errors[name][errorType]++
}

// RecordSuccess records a successful execution.
func (m *FunctionMetrics) RecordSuccess(name string, latency time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.latency[name] = append(m.latency[name], latency)

	// Keep only last 1000 latencies
	if len(m.latency[name]) > 1000 {
		m.latency[name] = m.latency[name][500:]
	}
}

// GetStats returns function statistics.
func (m *FunctionMetrics) GetStats() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	stats := map[string]interface{}{
		"functions": make(map[string]interface{}),
	}

	for name, calls := range m.calls {
		fnStats := map[string]interface{}{
			"calls": calls,
		}

		if errs, ok := m.errors[name]; ok {
			fnStats["errors"] = errs
		}

		if latencies, ok := m.latency[name]; ok && len(latencies) > 0 {
			var total time.Duration
			for _, l := range latencies {
				total += l
			}
			fnStats["avg_latency_ms"] = float64(total.Milliseconds()) / float64(len(latencies))
		}

		stats["functions"].(map[string]interface{})[name] = fnStats
	}

	return stats
}

// CapabilityBasedRouter routes requests based on model capabilities.
type CapabilityBasedRouter struct {
	registry *ProviderRegistry
	config   *CapabilityRouterConfig
}

// CapabilityRouterConfig configures capability-based routing.
type CapabilityRouterConfig struct {
	// PreferredProviders for specific capabilities
	PreferredProviders map[string][]Provider

	// FallbackProvider when no match
	FallbackProvider Provider

	// CostOptimization enables choosing cheaper options
	CostOptimization bool

	// LatencyOptimization enables choosing faster options
	LatencyOptimization bool
}

// NewCapabilityBasedRouter creates a capability-based router.
func NewCapabilityBasedRouter(config *CapabilityRouterConfig) *CapabilityBasedRouter {
	if config == nil {
		config = &CapabilityRouterConfig{
			FallbackProvider:    ProviderOpenAI,
			CostOptimization:    true,
			LatencyOptimization: false,
		}
	}

	return &CapabilityBasedRouter{
		registry: NewProviderRegistry(),
		config:   config,
	}
}

// SelectProvider selects the best provider for a request.
func (r *CapabilityBasedRouter) SelectProvider(req *LLMRequest, requiredCapabilities []string) Provider {
	// Check preferred providers for capabilities
	for _, cap := range requiredCapabilities {
		if preferred, ok := r.config.PreferredProviders[cap]; ok {
			for _, p := range preferred {
				if r.providerSupports(p, requiredCapabilities) {
					return p
				}
			}
		}
	}

	// Find any provider that supports all capabilities
	for _, p := range r.registry.ListProviders() {
		if r.providerSupports(p, requiredCapabilities) {
			return p
		}
	}

	return r.config.FallbackProvider
}

// providerSupports checks if a provider supports all capabilities.
func (r *CapabilityBasedRouter) providerSupports(provider Provider, capabilities []string) bool {
	caps := r.registry.GetCapabilities(provider)

	for _, cap := range capabilities {
		switch cap {
		case "streaming":
			if !caps.Streaming {
				return false
			}
		case "function_calling":
			if !caps.FunctionCalling {
				return false
			}
		case "vision":
			if !caps.Vision {
				return false
			}
		case "embeddings":
			if !caps.Embeddings {
				return false
			}
		}
	}

	return true
}

// EnhancedLLMRequest extends LLMRequest with function calling support.
type EnhancedLLMRequest struct {
	*LLMRequest

	// Tools available for this request
	Tools []map[string]interface{} `json:"tools,omitempty"`

	// ToolChoice specifies how to use tools
	ToolChoice interface{} `json:"tool_choice,omitempty"`

	// FunctionCalls parsed from response
	FunctionCalls []*FunctionCall `json:"-"`

	// RequiredCapabilities for routing
	RequiredCapabilities []string `json:"-"`
}

// ParseFunctionCalls extracts function calls from a response.
func ParseFunctionCalls(provider Provider, responseBody []byte) ([]*FunctionCall, error) {
	switch provider {
	case ProviderOpenAI, ProviderMistral, ProviderGroq, ProviderTogether, ProviderAzure, ProviderDeepSeek, ProviderFireworks:
		return parseOpenAIFunctionCalls(responseBody)
	case ProviderAnthropic:
		return parseAnthropicToolCalls(responseBody)
	case ProviderGoogle:
		return parseGoogleFunctionCalls(responseBody)
	default:
		return parseOpenAIFunctionCalls(responseBody)
	}
}

// parseOpenAIFunctionCalls parses OpenAI format function calls.
func parseOpenAIFunctionCalls(data []byte) ([]*FunctionCall, error) {
	var resp struct {
		Choices []struct {
			Message struct {
				ToolCalls []struct {
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}

	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, err
	}

	var calls []*FunctionCall
	if len(resp.Choices) > 0 {
		for _, tc := range resp.Choices[0].Message.ToolCalls {
			if tc.Type == "function" {
				calls = append(calls, &FunctionCall{
					ID:        tc.ID,
					Name:      tc.Function.Name,
					Arguments: json.RawMessage(tc.Function.Arguments),
				})
			}
		}
	}

	return calls, nil
}

// parseAnthropicToolCalls parses Anthropic format tool calls.
func parseAnthropicToolCalls(data []byte) ([]*FunctionCall, error) {
	var resp struct {
		Content []struct {
			Type  string `json:"type"`
			ID    string `json:"id"`
			Name  string `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
	}

	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, err
	}

	var calls []*FunctionCall
	for _, content := range resp.Content {
		if content.Type == "tool_use" {
			calls = append(calls, &FunctionCall{
				ID:        content.ID,
				Name:      content.Name,
				Arguments: content.Input,
			})
		}
	}

	return calls, nil
}

// parseGoogleFunctionCalls parses Google Gemini format function calls.
func parseGoogleFunctionCalls(data []byte) ([]*FunctionCall, error) {
	var resp struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					FunctionCall *struct {
						Name string          `json:"name"`
						Args json.RawMessage `json:"args"`
					} `json:"functionCall,omitempty"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}

	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, err
	}

	var calls []*FunctionCall
	if len(resp.Candidates) > 0 {
		for i, part := range resp.Candidates[0].Content.Parts {
			if part.FunctionCall != nil {
				calls = append(calls, &FunctionCall{
					ID:        fmt.Sprintf("call_%d", i),
					Name:      part.FunctionCall.Name,
					Arguments: part.FunctionCall.Args,
				})
			}
		}
	}

	return calls, nil
}

// BuildToolResultMessage builds a message containing function results.
func BuildToolResultMessage(provider Provider, results []*FunctionCallResult) (Message, error) {
	switch provider {
	case ProviderAnthropic:
		return buildAnthropicToolResult(results)
	default:
		return buildOpenAIToolResult(results)
	}
}

// buildOpenAIToolResult builds OpenAI format tool result.
func buildOpenAIToolResult(results []*FunctionCallResult) (Message, error) {
	// OpenAI expects tool results as separate messages, handled differently
	// Return a combined content for simplicity
	var parts []string
	for _, r := range results {
		if r.Error != "" {
			parts = append(parts, fmt.Sprintf("Function %s error: %s", r.Name, r.Error))
		} else {
			content, _ := json.Marshal(r.Result)
			parts = append(parts, fmt.Sprintf("Function %s result: %s", r.Name, string(content)))
		}
	}

	return Message{
		Role:    "tool",
		Content: strings.Join(parts, "\n"),
	}, nil
}

// buildAnthropicToolResult builds Anthropic format tool result.
func buildAnthropicToolResult(results []*FunctionCallResult) (Message, error) {
	var parts []string
	for _, r := range results {
		if r.Error != "" {
			parts = append(parts, fmt.Sprintf("Tool %s error: %s", r.Name, r.Error))
		} else {
			content, _ := json.Marshal(r.Result)
			parts = append(parts, fmt.Sprintf("Tool %s result: %s", r.Name, string(content)))
		}
	}

	return Message{
		Role:    "user",
		Content: strings.Join(parts, "\n"),
	}, nil
}
