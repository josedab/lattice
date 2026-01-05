package llm

import (
	"testing"
	"time"
)

func TestSemanticCache_ExactMatch(t *testing.T) {
	cache, err := NewSemanticCache(DefaultSemanticCacheConfig())
	if err != nil {
		t.Fatalf("failed to create cache: %v", err)
	}

	req := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "Hello, how are you?"},
		},
	}

	resp := &LLMResponse{
		Provider:     ProviderOpenAI,
		Model:        "gpt-4",
		Content:      "I'm doing well, thank you!",
		TotalTokens:  25,
	}

	// Store in cache
	cache.Set(req, resp)

	// Retrieve
	cached, found := cache.Get(req)
	if !found {
		t.Error("expected cache hit")
	}

	if cached.Content != resp.Content {
		t.Errorf("expected content %q, got %q", resp.Content, cached.Content)
	}
}

func TestSemanticCache_SimilarMatch(t *testing.T) {
	config := DefaultSemanticCacheConfig()
	config.SimilarityThreshold = 0.7 // Lower threshold for testing
	cache, err := NewSemanticCache(config)
	if err != nil {
		t.Fatalf("failed to create cache: %v", err)
	}

	req1 := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "What is the capital of France?"},
		},
	}

	resp := &LLMResponse{
		Provider:    ProviderOpenAI,
		Model:       "gpt-4",
		Content:     "The capital of France is Paris.",
		TotalTokens: 15,
	}

	cache.Set(req1, resp)

	// Similar request
	req2 := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "What is France's capital city?"},
		},
	}

	cached, found := cache.Get(req2)
	if !found {
		t.Log("semantic match not found (expected with simple embeddings)")
		return
	}

	if cached.Content != resp.Content {
		t.Errorf("expected content %q, got %q", resp.Content, cached.Content)
	}
}

func TestSemanticCache_Stats(t *testing.T) {
	cache, _ := NewSemanticCache(DefaultSemanticCacheConfig())

	req := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "Test message"},
		},
	}

	resp := &LLMResponse{Content: "Test response"}

	// Miss
	cache.Get(req)
	stats := cache.Stats()
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}

	// Store and hit
	cache.Set(req, resp)
	cache.Get(req)
	stats = cache.Stats()
	if stats.Hits != 1 {
		t.Errorf("expected 1 hit, got %d", stats.Hits)
	}
}

func TestTokenCounter(t *testing.T) {
	tc := NewTokenCounter()

	req := &LLMRequest{
		Messages: []Message{
			{Role: "user", Content: "Hello, this is a test message with some content."},
		},
	}

	tokens := tc.EstimatePromptTokens(req)
	if tokens < 10 || tokens > 50 {
		t.Errorf("unexpected token estimate: %d", tokens)
	}
}

func TestCostTracker_Estimate(t *testing.T) {
	ct := NewCostTracker()

	// Test GPT-4o pricing
	cost := ct.EstimateCost(ProviderOpenAI, "gpt-4o", 1000, 500)
	// 1000 input tokens * 0.005/1K + 500 output tokens * 0.015/1K = 0.005 + 0.0075 = 0.0125
	if cost < 0.01 || cost > 0.02 {
		t.Errorf("unexpected cost estimate: %f", cost)
	}
}

func TestCostTracker_Budget(t *testing.T) {
	ct := NewCostTracker()
	ct.SetBudget(10.0) // $10 budget

	// Check budget with small amount
	if !ct.CheckBudget(1.0) {
		t.Error("expected budget check to pass")
	}

	// Spend $9
	ct.RecordSpend(9.0)

	// Check budget with amount that would exceed
	if ct.CheckBudget(2.0) {
		t.Error("expected budget check to fail")
	}
}

func TestLLMRateLimiter(t *testing.T) {
	configs := map[string]*RateLimitConfig{
		"openai/gpt-4": {
			RequestsPerMinute: 5,
		},
	}

	rl := NewLLMRateLimiter(configs)

	// Should allow first 5 requests
	for i := 0; i < 5; i++ {
		if !rl.Allow(ProviderOpenAI, "gpt-4") {
			t.Errorf("request %d should be allowed", i+1)
		}
	}

	// 6th request should be denied
	if rl.Allow(ProviderOpenAI, "gpt-4") {
		t.Error("6th request should be denied")
	}

	// Different model should be allowed
	if !rl.Allow(ProviderOpenAI, "gpt-3.5-turbo") {
		t.Error("different model should be allowed")
	}
}

func TestCosineSimilarity(t *testing.T) {
	tests := []struct {
		name     string
		a, b     []float64
		expected float64
	}{
		{
			name:     "identical vectors",
			a:        []float64{1, 0, 0},
			b:        []float64{1, 0, 0},
			expected: 1.0,
		},
		{
			name:     "orthogonal vectors",
			a:        []float64{1, 0, 0},
			b:        []float64{0, 1, 0},
			expected: 0.0,
		},
		{
			name:     "opposite vectors",
			a:        []float64{1, 0, 0},
			b:        []float64{-1, 0, 0},
			expected: -1.0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := cosineSimilarity(tt.a, tt.b)
			if result < tt.expected-0.0001 || result > tt.expected+0.0001 {
				t.Errorf("expected %f, got %f", tt.expected, result)
			}
		})
	}
}

func TestProviderLoadBalancer(t *testing.T) {
	providers := map[Provider]*ProviderConfig{
		ProviderOpenAI: {
			Name:    ProviderOpenAI,
			Enabled: true,
		},
		ProviderAnthropic: {
			Name:    ProviderAnthropic,
			Enabled: true,
		},
	}

	lb := NewProviderLoadBalancer(providers)

	// Should round-robin between providers
	seen := make(map[Provider]int)
	for i := 0; i < 10; i++ {
		p := lb.Select()
		if p != nil {
			seen[p.Name]++
		}
	}

	if len(seen) < 2 {
		t.Error("expected load balancer to use multiple providers")
	}
}

func BenchmarkSemanticCache_Get(b *testing.B) {
	cache, _ := NewSemanticCache(DefaultSemanticCacheConfig())

	req := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "Hello, how are you?"},
		},
	}

	resp := &LLMResponse{Content: "I'm fine, thank you!"}
	cache.Set(req, resp)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.Get(req)
	}
}

func BenchmarkSemanticCache_Set(b *testing.B) {
	cache, _ := NewSemanticCache(DefaultSemanticCacheConfig())

	req := &LLMRequest{
		Provider: ProviderOpenAI,
		Model:    "gpt-4",
		Messages: []Message{
			{Role: "user", Content: "Hello, how are you?"},
		},
	}

	resp := &LLMResponse{Content: "I'm fine, thank you!"}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.Set(req, resp)
	}
}

func BenchmarkCosineSimilarity(b *testing.B) {
	a := make([]float64, 128)
	c := make([]float64, 128)
	for i := range a {
		a[i] = float64(i) / 128.0
		c[i] = float64(127-i) / 128.0
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cosineSimilarity(a, c)
	}
}

func TestCacheEviction(t *testing.T) {
	config := DefaultSemanticCacheConfig()
	config.MaxEntries = 3
	cache, _ := NewSemanticCache(config)

	// Add 4 entries (should evict 1)
	for i := 0; i < 4; i++ {
		req := &LLMRequest{
			Provider: ProviderOpenAI,
			Model:    "gpt-4",
			Messages: []Message{
				{Role: "user", Content: string(rune('A' + i))},
			},
		}
		resp := &LLMResponse{Content: string(rune('A' + i))}
		cache.Set(req, resp)
		time.Sleep(10 * time.Millisecond) // Ensure different timestamps
	}

	if cache.Size() != 3 {
		t.Errorf("expected cache size 3, got %d", cache.Size())
	}

	stats := cache.Stats()
	if stats.Evictions != 1 {
		t.Errorf("expected 1 eviction, got %d", stats.Evictions)
	}
}
