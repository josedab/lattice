// Package llm provides AI/LLM Gateway functionality for Lattice.
package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Extended Provider constants for additional LLM providers.
const (
	ProviderMistral   Provider = "mistral"
	ProviderGroq      Provider = "groq"
	ProviderTogether  Provider = "together"
	ProviderOllama    Provider = "ollama"
	ProviderAzure     Provider = "azure"
	ProviderBedrock   Provider = "bedrock"
	ProviderVertexAI  Provider = "vertexai"
	ProviderDeepSeek  Provider = "deepseek"
	ProviderFireworks Provider = "fireworks"
)

// ProviderCapabilities describes what a provider supports.
type ProviderCapabilities struct {
	Streaming       bool     `json:"streaming"`
	FunctionCalling bool     `json:"function_calling"`
	Vision          bool     `json:"vision"`
	Embeddings      bool     `json:"embeddings"`
	MaxContextSize  int      `json:"max_context_size"`
	SupportedModels []string `json:"supported_models"`
}

// ProviderRegistry manages provider configurations and capabilities.
type ProviderRegistry struct {
	providers    map[Provider]*ProviderInfo
	capabilities map[Provider]*ProviderCapabilities
}

// ProviderInfo contains detailed provider information.
type ProviderInfo struct {
	Name          Provider
	DisplayName   string
	DefaultURL    string
	AuthHeader    string
	AuthPrefix    string
	APIVersion    string
	RateLimits    *ProviderRateLimits
	Capabilities  *ProviderCapabilities
	RequestFormat RequestFormat
}

// RequestFormat indicates the API format used by the provider.
type RequestFormat string

const (
	FormatOpenAI    RequestFormat = "openai"
	FormatAnthropic RequestFormat = "anthropic"
	FormatGoogle    RequestFormat = "google"
	FormatCustom    RequestFormat = "custom"
)

// ProviderRateLimits defines rate limits for a provider.
type ProviderRateLimits struct {
	RequestsPerMinute int
	TokensPerMinute   int
	RequestsPerDay    int
}

// NewProviderRegistry creates a new provider registry with default providers.
func NewProviderRegistry() *ProviderRegistry {
	r := &ProviderRegistry{
		providers:    make(map[Provider]*ProviderInfo),
		capabilities: make(map[Provider]*ProviderCapabilities),
	}
	r.initDefaultProviders()
	return r
}

// initDefaultProviders initializes all supported providers.
func (r *ProviderRegistry) initDefaultProviders() {
	// OpenAI
	r.providers[ProviderOpenAI] = &ProviderInfo{
		Name:          ProviderOpenAI,
		DisplayName:   "OpenAI",
		DefaultURL:    "https://api.openai.com/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  128000,
			SupportedModels: []string{"gpt-4o", "gpt-4o-mini", "gpt-4-turbo", "gpt-3.5-turbo", "o1", "o1-mini"},
		},
	}

	// Anthropic
	r.providers[ProviderAnthropic] = &ProviderInfo{
		Name:          ProviderAnthropic,
		DisplayName:   "Anthropic",
		DefaultURL:    "https://api.anthropic.com/v1/messages",
		AuthHeader:    "x-api-key",
		AuthPrefix:    "",
		APIVersion:    "2023-06-01",
		RequestFormat: FormatAnthropic,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      false,
			MaxContextSize:  200000,
			SupportedModels: []string{"claude-3-5-sonnet-20241022", "claude-3-opus-20240229", "claude-3-haiku-20240307", "claude-3-5-haiku-20241022"},
		},
	}

	// Mistral
	r.providers[ProviderMistral] = &ProviderInfo{
		Name:          ProviderMistral,
		DisplayName:   "Mistral AI",
		DefaultURL:    "https://api.mistral.ai/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI, // Mistral uses OpenAI-compatible format
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  32000,
			SupportedModels: []string{"mistral-large-latest", "mistral-medium-latest", "mistral-small-latest", "open-mixtral-8x22b", "open-mistral-7b"},
		},
	}

	// Groq
	r.providers[ProviderGroq] = &ProviderInfo{
		Name:          ProviderGroq,
		DisplayName:   "Groq",
		DefaultURL:    "https://api.groq.com/openai/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          false,
			Embeddings:      false,
			MaxContextSize:  32768,
			SupportedModels: []string{"llama-3.3-70b-versatile", "llama-3.1-8b-instant", "mixtral-8x7b-32768", "gemma2-9b-it"},
		},
	}

	// Together AI
	r.providers[ProviderTogether] = &ProviderInfo{
		Name:          ProviderTogether,
		DisplayName:   "Together AI",
		DefaultURL:    "https://api.together.xyz/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  32768,
			SupportedModels: []string{"meta-llama/Llama-3.3-70B-Instruct-Turbo", "mistralai/Mixtral-8x7B-Instruct-v0.1", "Qwen/Qwen2.5-72B-Instruct-Turbo"},
		},
	}

	// Ollama (local)
	r.providers[ProviderOllama] = &ProviderInfo{
		Name:          ProviderOllama,
		DisplayName:   "Ollama (Local)",
		DefaultURL:    "http://localhost:11434/api/chat",
		AuthHeader:    "",
		AuthPrefix:    "",
		RequestFormat: FormatCustom, // Ollama has its own format
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: false,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  128000,
			SupportedModels: []string{"llama3.3", "llama3.2", "mistral", "mixtral", "qwen2.5"},
		},
	}

	// Google (Gemini)
	r.providers[ProviderGoogle] = &ProviderInfo{
		Name:          ProviderGoogle,
		DisplayName:   "Google Gemini",
		DefaultURL:    "https://generativelanguage.googleapis.com/v1beta/models",
		AuthHeader:    "x-goog-api-key",
		AuthPrefix:    "",
		RequestFormat: FormatGoogle,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  2000000,
			SupportedModels: []string{"gemini-2.0-flash-exp", "gemini-1.5-pro", "gemini-1.5-flash"},
		},
	}

	// Azure OpenAI
	r.providers[ProviderAzure] = &ProviderInfo{
		Name:          ProviderAzure,
		DisplayName:   "Azure OpenAI",
		DefaultURL:    "", // Must be configured per deployment
		AuthHeader:    "api-key",
		AuthPrefix:    "",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  128000,
			SupportedModels: []string{"gpt-4o", "gpt-4-turbo", "gpt-35-turbo"},
		},
	}

	// DeepSeek
	r.providers[ProviderDeepSeek] = &ProviderInfo{
		Name:          ProviderDeepSeek,
		DisplayName:   "DeepSeek",
		DefaultURL:    "https://api.deepseek.com/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          false,
			Embeddings:      false,
			MaxContextSize:  64000,
			SupportedModels: []string{"deepseek-chat", "deepseek-coder"},
		},
	}

	// Fireworks AI
	r.providers[ProviderFireworks] = &ProviderInfo{
		Name:          ProviderFireworks,
		DisplayName:   "Fireworks AI",
		DefaultURL:    "https://api.fireworks.ai/inference/v1/chat/completions",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatOpenAI,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          true,
			Embeddings:      true,
			MaxContextSize:  131072,
			SupportedModels: []string{"accounts/fireworks/models/llama-v3p3-70b-instruct", "accounts/fireworks/models/mixtral-8x22b-instruct"},
		},
	}

	// Cohere
	r.providers[ProviderCohere] = &ProviderInfo{
		Name:          ProviderCohere,
		DisplayName:   "Cohere",
		DefaultURL:    "https://api.cohere.ai/v1/chat",
		AuthHeader:    "Authorization",
		AuthPrefix:    "Bearer ",
		RequestFormat: FormatCustom,
		Capabilities: &ProviderCapabilities{
			Streaming:       true,
			FunctionCalling: true,
			Vision:          false,
			Embeddings:      true,
			MaxContextSize:  128000,
			SupportedModels: []string{"command-r-plus", "command-r", "command"},
		},
	}
}

// GetProvider returns provider information.
func (r *ProviderRegistry) GetProvider(name Provider) (*ProviderInfo, bool) {
	info, ok := r.providers[name]
	return info, ok
}

// GetCapabilities returns provider capabilities.
func (r *ProviderRegistry) GetCapabilities(name Provider) *ProviderCapabilities {
	if info, ok := r.providers[name]; ok && info.Capabilities != nil {
		return info.Capabilities
	}
	return &ProviderCapabilities{}
}

// ListProviders returns all registered providers.
func (r *ProviderRegistry) ListProviders() []Provider {
	providers := make([]Provider, 0, len(r.providers))
	for p := range r.providers {
		providers = append(providers, p)
	}
	return providers
}

// SupportsStreaming checks if a provider supports streaming.
func (r *ProviderRegistry) SupportsStreaming(name Provider) bool {
	caps := r.GetCapabilities(name)
	return caps.Streaming
}

// SupportsFunctionCalling checks if a provider supports function calling.
func (r *ProviderRegistry) SupportsFunctionCalling(name Provider) bool {
	caps := r.GetCapabilities(name)
	return caps.FunctionCalling
}

// StreamingResponse represents a streaming response from an LLM.
type StreamingResponse struct {
	Provider     Provider
	Model        string
	Delta        string        // Incremental content
	FinishReason string        // Set when stream completes
	Usage        *TokenUsage   // Set when stream completes
	Error        error         // Set if an error occurs
	Done         bool          // True when stream is complete
}

// TokenUsage represents token usage information.
type TokenUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// HandleStreamingRequest processes a streaming LLM request.
func (g *Gateway) HandleStreamingRequest(ctx context.Context, req *http.Request) (<-chan *StreamingResponse, error) {
	llmReq, err := g.parseRequest(req)
	if err != nil {
		return nil, fmt.Errorf("parsing request: %w", err)
	}

	if !llmReq.Stream {
		return nil, fmt.Errorf("request is not a streaming request")
	}

	// Check rate limits
	if !g.rateLimiter.Allow(llmReq.Provider, llmReq.Model) {
		g.metrics.RecordRateLimited(llmReq.Provider, llmReq.Model)
		return nil, &RateLimitError{Provider: llmReq.Provider, Model: llmReq.Model}
	}

	responseChan := make(chan *StreamingResponse, 100)

	go func() {
		defer close(responseChan)
		g.streamFromProvider(ctx, llmReq, responseChan)
	}()

	return responseChan, nil
}

// streamFromProvider handles the actual streaming from a provider.
func (g *Gateway) streamFromProvider(ctx context.Context, req *LLMRequest, out chan<- *StreamingResponse) {
	providers := []Provider{req.Provider}
	if g.config.FallbackEnabled {
		providers = append(providers, g.config.FallbackOrder...)
	}

	for _, provider := range providers {
		providerConfig, ok := g.config.Providers[provider]
		if !ok || !providerConfig.Enabled {
			continue
		}

		err := g.streamFromSingleProvider(ctx, provider, providerConfig, req, out)
		if err == nil {
			return
		}
		// Try next provider on failure
		g.metrics.RecordFallback(provider, req.Provider)
	}

	out <- &StreamingResponse{Error: fmt.Errorf("all providers failed"), Done: true}
}

// streamFromSingleProvider streams from a single provider.
func (g *Gateway) streamFromSingleProvider(ctx context.Context, provider Provider, config *ProviderConfig, req *LLMRequest, out chan<- *StreamingResponse) error {
	httpReq, err := g.buildProviderRequest(ctx, provider, config, req)
	if err != nil {
		return err
	}

	client := &http.Client{Timeout: g.config.RequestTimeout}
	resp, err := client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1*1024*1024)) // 1MB limit for error bodies
		return fmt.Errorf("provider error: status=%d body=%s", resp.StatusCode, string(body))
	}

	return g.parseStreamingResponse(ctx, provider, resp.Body, out)
}

// parseStreamingResponse parses SSE streaming response.
func (g *Gateway) parseStreamingResponse(ctx context.Context, provider Provider, body io.Reader, out chan<- *StreamingResponse) error {
	scanner := bufio.NewScanner(body)
	var totalTokens int

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		line := scanner.Text()
		if line == "" {
			continue
		}

		// Handle SSE format
		if !strings.HasPrefix(line, "data: ") {
			continue
		}

		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			out <- &StreamingResponse{
				Provider: provider,
				Done:     true,
				Usage:    &TokenUsage{TotalTokens: totalTokens},
			}
			return nil
		}

		chunk, err := g.parseStreamChunk(provider, []byte(data))
		if err != nil {
			continue
		}

		chunk.Provider = provider
		if chunk.Delta != "" {
			totalTokens++
		}
		out <- chunk
	}

	return scanner.Err()
}

// parseStreamChunk parses a single streaming chunk.
func (g *Gateway) parseStreamChunk(provider Provider, data []byte) (*StreamingResponse, error) {
	switch provider {
	case ProviderOpenAI, ProviderMistral, ProviderGroq, ProviderTogether, ProviderAzure, ProviderDeepSeek, ProviderFireworks:
		return g.parseOpenAIStreamChunk(data)
	case ProviderAnthropic:
		return g.parseAnthropicStreamChunk(data)
	default:
		return g.parseOpenAIStreamChunk(data)
	}
}

// parseOpenAIStreamChunk parses OpenAI-format streaming chunk.
func (g *Gateway) parseOpenAIStreamChunk(data []byte) (*StreamingResponse, error) {
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Model string `json:"model"`
	}

	if err := json.Unmarshal(data, &chunk); err != nil {
		return nil, err
	}

	resp := &StreamingResponse{Model: chunk.Model}
	if len(chunk.Choices) > 0 {
		resp.Delta = chunk.Choices[0].Delta.Content
		resp.FinishReason = chunk.Choices[0].FinishReason
		resp.Done = chunk.Choices[0].FinishReason != ""
	}

	return resp, nil
}

// parseAnthropicStreamChunk parses Anthropic-format streaming chunk.
func (g *Gateway) parseAnthropicStreamChunk(data []byte) (*StreamingResponse, error) {
	var event struct {
		Type  string `json:"type"`
		Index int    `json:"index"`
		Delta struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"delta"`
		Message struct {
			StopReason string `json:"stop_reason"`
			Model      string `json:"model"`
		} `json:"message"`
	}

	if err := json.Unmarshal(data, &event); err != nil {
		return nil, err
	}

	resp := &StreamingResponse{}

	switch event.Type {
	case "content_block_delta":
		resp.Delta = event.Delta.Text
	case "message_delta":
		resp.FinishReason = event.Message.StopReason
	case "message_stop":
		resp.Done = true
	}

	return resp, nil
}

// parseOllamaRequest converts LLMRequest to Ollama format.
func (g *Gateway) parseOllamaRequest(req *LLMRequest) ([]byte, error) {
	ollamaReq := map[string]interface{}{
		"model":  req.Model,
		"stream": req.Stream,
	}

	// Convert messages to Ollama format
	messages := make([]map[string]string, len(req.Messages))
	for i, msg := range req.Messages {
		messages[i] = map[string]string{
			"role":    msg.Role,
			"content": msg.Content,
		}
	}
	ollamaReq["messages"] = messages

	if req.MaxTokens > 0 {
		ollamaReq["options"] = map[string]interface{}{
			"num_predict": req.MaxTokens,
		}
	}

	return json.Marshal(ollamaReq)
}

// parseGoogleRequest converts LLMRequest to Google Gemini format.
func (g *Gateway) parseGoogleRequest(req *LLMRequest) ([]byte, error) {
	contents := make([]map[string]interface{}, 0)

	for _, msg := range req.Messages {
		role := msg.Role
		if role == "assistant" {
			role = "model"
		}
		contents = append(contents, map[string]interface{}{
			"role": role,
			"parts": []map[string]string{
				{"text": msg.Content},
			},
		})
	}

	googleReq := map[string]interface{}{
		"contents": contents,
	}

	if req.MaxTokens > 0 {
		googleReq["generationConfig"] = map[string]interface{}{
			"maxOutputTokens": req.MaxTokens,
			"temperature":     req.Temperature,
		}
	}

	return json.Marshal(googleReq)
}

// parseCohereRequest converts LLMRequest to Cohere format.
func (g *Gateway) parseCohereRequest(req *LLMRequest) ([]byte, error) {
	// Extract the last user message as the main message
	var message string
	chatHistory := make([]map[string]string, 0)

	for i, msg := range req.Messages {
		if i == len(req.Messages)-1 && msg.Role == "user" {
			message = msg.Content
		} else {
			role := msg.Role
			if role == "assistant" {
				role = "CHATBOT"
			} else if role == "user" {
				role = "USER"
			} else if role == "system" {
				role = "SYSTEM"
			}
			chatHistory = append(chatHistory, map[string]string{
				"role":    role,
				"message": msg.Content,
			})
		}
	}

	cohereReq := map[string]interface{}{
		"message":      message,
		"chat_history": chatHistory,
		"stream":       req.Stream,
	}

	if req.MaxTokens > 0 {
		cohereReq["max_tokens"] = req.MaxTokens
	}

	return json.Marshal(cohereReq)
}

// buildProviderRequestBody creates the request body for a specific provider.
func (g *Gateway) buildProviderRequestBody(provider Provider, req *LLMRequest) ([]byte, error) {
	registry := NewProviderRegistry()
	info, ok := registry.GetProvider(provider)
	if !ok {
		return req.Raw, nil
	}

	switch info.RequestFormat {
	case FormatOpenAI:
		return req.Raw, nil // Already in OpenAI format
	case FormatAnthropic:
		return req.Raw, nil // Already parsed
	case FormatGoogle:
		return g.parseGoogleRequest(req)
	case FormatCustom:
		switch provider {
		case ProviderOllama:
			return g.parseOllamaRequest(req)
		case ProviderCohere:
			return g.parseCohereRequest(req)
		default:
			return req.Raw, nil
		}
	default:
		return req.Raw, nil
	}
}

// ExtendedProviderConfig extends ProviderConfig with additional fields.
type ExtendedProviderConfig struct {
	*ProviderConfig

	// Deployment name for Azure
	AzureDeployment string

	// Region for cloud providers
	Region string

	// Project ID for GCP
	ProjectID string

	// Custom headers
	CustomHeaders map[string]string

	// Retry configuration
	RetryConfig *ProviderRetryConfig
}

// ProviderRetryConfig configures retry behavior for a provider.
type ProviderRetryConfig struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	BackoffFactor  float64
}

// buildExtendedProviderRequest builds request with extended config support.
func (g *Gateway) buildExtendedProviderRequest(ctx context.Context, provider Provider, config *ExtendedProviderConfig, req *LLMRequest) (*http.Request, error) {
	registry := NewProviderRegistry()
	info, _ := registry.GetProvider(provider)

	var endpoint string
	if config.Endpoint != "" {
		endpoint = config.Endpoint
	} else if info != nil {
		endpoint = info.DefaultURL
	}

	// Handle special endpoint construction for certain providers
	switch provider {
	case ProviderAzure:
		if config.AzureDeployment != "" {
			endpoint = fmt.Sprintf("%s/openai/deployments/%s/chat/completions?api-version=2024-02-01",
				config.Endpoint, config.AzureDeployment)
		}
	case ProviderGoogle:
		endpoint = fmt.Sprintf("%s/%s:generateContent", info.DefaultURL, req.Model)
	}

	body, err := g.buildProviderRequestBody(provider, req)
	if err != nil {
		return nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// Set authentication
	if info != nil && info.AuthHeader != "" && config.APIKey != "" {
		httpReq.Header.Set(info.AuthHeader, info.AuthPrefix+config.APIKey)
	}

	// Set content type
	httpReq.Header.Set("Content-Type", "application/json")

	// Set provider-specific headers
	if provider == ProviderAnthropic {
		httpReq.Header.Set("anthropic-version", "2023-06-01")
	}

	// Set custom headers
	for k, v := range config.CustomHeaders {
		httpReq.Header.Set(k, v)
	}

	return httpReq, nil
}

// RegisterCustomProvider allows registering a custom provider.
func (r *ProviderRegistry) RegisterCustomProvider(info *ProviderInfo) {
	r.providers[info.Name] = info
}

// ModelInfo contains information about a specific model.
type ModelInfo struct {
	ID              string   `json:"id"`
	Provider        Provider `json:"provider"`
	DisplayName     string   `json:"display_name"`
	MaxContextSize  int      `json:"max_context_size"`
	InputCostPer1K  float64  `json:"input_cost_per_1k"`
	OutputCostPer1K float64  `json:"output_cost_per_1k"`
	Capabilities    []string `json:"capabilities"`
}

// GetModelInfo returns information about a specific model.
func (r *ProviderRegistry) GetModelInfo(provider Provider, modelID string) *ModelInfo {
	info, ok := r.providers[provider]
	if !ok {
		return nil
	}

	// Check if model is supported
	supported := false
	for _, m := range info.Capabilities.SupportedModels {
		if m == modelID || strings.Contains(modelID, m) {
			supported = true
			break
		}
	}

	if !supported {
		return nil
	}

	capabilities := make([]string, 0)
	if info.Capabilities.Streaming {
		capabilities = append(capabilities, "streaming")
	}
	if info.Capabilities.FunctionCalling {
		capabilities = append(capabilities, "function_calling")
	}
	if info.Capabilities.Vision {
		capabilities = append(capabilities, "vision")
	}
	if info.Capabilities.Embeddings {
		capabilities = append(capabilities, "embeddings")
	}

	return &ModelInfo{
		ID:             modelID,
		Provider:       provider,
		DisplayName:    info.DisplayName + " - " + modelID,
		MaxContextSize: info.Capabilities.MaxContextSize,
		Capabilities:   capabilities,
	}
}
