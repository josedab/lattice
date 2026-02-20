package llm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// HTTPEmbeddingProvider calls an external API to compute embeddings.
// Compatible with OpenAI, Ollama, and any API that accepts
// {"input": "text", "model": "model-name"} and returns {"data": [{"embedding": [...]}]}.
type HTTPEmbeddingProvider struct {
	Endpoint   string // e.g., "https://api.openai.com/v1/embeddings"
	APIKey     string
	Model      string // e.g., "text-embedding-3-small"
	httpClient *http.Client
}

// NewHTTPEmbeddingProvider creates an embedding provider that calls an HTTP API.
func NewHTTPEmbeddingProvider(endpoint, apiKey, model string) *HTTPEmbeddingProvider {
	return &HTTPEmbeddingProvider{
		Endpoint: endpoint,
		APIKey:   apiKey,
		Model:    model,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

type embeddingRequest struct {
	Input string `json:"input"`
	Model string `json:"model"`
}

type embeddingResponse struct {
	Data []struct {
		Embedding []float64 `json:"embedding"`
	} `json:"data"`
}

// Embed computes a vector embedding for the given text via HTTP API.
func (p *HTTPEmbeddingProvider) Embed(text string) ([]float64, error) {
	reqBody, err := json.Marshal(embeddingRequest{
		Input: text,
		Model: p.Model,
	})
	if err != nil {
		return nil, fmt.Errorf("marshaling embedding request: %w", err)
	}

	req, err := http.NewRequest(http.MethodPost, p.Endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("creating embedding request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if p.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.APIKey)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("calling embedding endpoint: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("embedding API error (status %d): %s", resp.StatusCode, body)
	}

	var result embeddingResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decoding embedding response: %w", err)
	}

	if len(result.Data) == 0 || len(result.Data[0].Embedding) == 0 {
		return nil, fmt.Errorf("empty embedding response")
	}

	return result.Data[0].Embedding, nil
}
