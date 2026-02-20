package llm

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// SemanticCache provides semantic similarity-based caching for LLM responses.
type SemanticCache struct {
	config  *SemanticCacheConfig
	entries map[string]*CacheEntry
	index   *EmbeddingIndex
	mu      sync.RWMutex
	stats   CacheStats
}

// SemanticCacheConfig configures the semantic cache.
type SemanticCacheConfig struct {
	// MaxEntries is the maximum number of cache entries.
	MaxEntries int

	// TTL is how long entries remain valid.
	TTL time.Duration

	// SimilarityThreshold is the minimum cosine similarity for a cache hit.
	// Range: 0.0 to 1.0, higher = more strict matching.
	SimilarityThreshold float64

	// EmbeddingDimension is the dimension of text embeddings.
	EmbeddingDimension int

	// UseExactMatch falls back to exact hash matching if embedding fails.
	UseExactMatch bool

	// EmbeddingProvider computes embeddings for text. If nil, uses built-in
	// n-gram hashing (fast but not semantically meaningful).
	EmbeddingProvider EmbeddingProvider
}

// EmbeddingProvider computes vector embeddings for text.
// Implementations may call external APIs (OpenAI, Ollama, etc.)
// or use local models.
type EmbeddingProvider interface {
	Embed(text string) ([]float64, error)
}

// DefaultSemanticCacheConfig returns default cache configuration.
func DefaultSemanticCacheConfig() *SemanticCacheConfig {
	return &SemanticCacheConfig{
		MaxEntries:          10000,
		TTL:                 24 * time.Hour,
		SimilarityThreshold: 0.92, // High similarity required
		EmbeddingDimension:  128,  // Lightweight embeddings
		UseExactMatch:       true,
	}
}

// CacheEntry represents a cached LLM response.
type CacheEntry struct {
	Key        string
	Request    *LLMRequest
	Response   *LLMResponse
	Embedding  []float64
	Hash       string
	CreatedAt  time.Time
	LastAccess time.Time
	HitCount   int
}

// CacheStats tracks cache statistics.
type CacheStats struct {
	Hits         int64
	Misses       int64
	Evictions    int64
	SemanticHits int64
	ExactHits    int64
}

// EmbeddingIndex provides fast approximate nearest neighbor search.
type EmbeddingIndex struct {
	entries []*IndexEntry
	mu      sync.RWMutex
}

// IndexEntry is an entry in the embedding index.
type IndexEntry struct {
	Key       string
	Embedding []float64
}

// NewSemanticCache creates a new semantic cache.
func NewSemanticCache(config *SemanticCacheConfig) (*SemanticCache, error) {
	if config == nil {
		config = DefaultSemanticCacheConfig()
	}

	return &SemanticCache{
		config:  config,
		entries: make(map[string]*CacheEntry),
		index:   &EmbeddingIndex{entries: make([]*IndexEntry, 0)},
	}, nil
}

// Get retrieves a cached response for a request.
func (c *SemanticCache) Get(req *LLMRequest) (*LLMResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// First, try exact match
	hash := c.hashRequest(req)
	if entry, ok := c.entries[hash]; ok {
		if time.Since(entry.CreatedAt) < c.config.TTL {
			entry.LastAccess = time.Now()
			entry.HitCount++
			c.stats.Hits++
			c.stats.ExactHits++
			return entry.Response, true
		}
		// Expired, remove it
		delete(c.entries, hash)
	}

	// Try semantic similarity match
	embedding := c.computeEmbedding(req)
	if embedding != nil {
		bestMatch, similarity := c.findSimilar(embedding)
		if bestMatch != nil && similarity >= c.config.SimilarityThreshold {
			if entry, ok := c.entries[bestMatch.Key]; ok {
				if time.Since(entry.CreatedAt) < c.config.TTL {
					entry.LastAccess = time.Now()
					entry.HitCount++
					c.stats.Hits++
					c.stats.SemanticHits++

					// Clone response with cache key info
					resp := *entry.Response
					resp.CacheKey = entry.Key
					return &resp, true
				}
			}
		}
	}

	c.stats.Misses++
	return nil, false
}

// Set stores a response in the cache.
func (c *SemanticCache) Set(req *LLMRequest, resp *LLMResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Evict if at capacity
	if len(c.entries) >= c.config.MaxEntries {
		c.evictLRU()
	}

	hash := c.hashRequest(req)
	embedding := c.computeEmbedding(req)

	entry := &CacheEntry{
		Key:        hash,
		Request:    req,
		Response:   resp,
		Embedding:  embedding,
		Hash:       hash,
		CreatedAt:  time.Now(),
		LastAccess: time.Now(),
		HitCount:   0,
	}

	c.entries[hash] = entry

	// Add to embedding index
	if embedding != nil {
		c.index.mu.Lock()
		c.index.entries = append(c.index.entries, &IndexEntry{
			Key:       hash,
			Embedding: embedding,
		})
		c.index.mu.Unlock()
	}
}

// hashRequest creates a hash of the request for exact matching.
func (c *SemanticCache) hashRequest(req *LLMRequest) string {
	var sb strings.Builder
	sb.WriteString(string(req.Provider))
	sb.WriteString("|")
	sb.WriteString(req.Model)
	sb.WriteString("|")

	for _, msg := range req.Messages {
		sb.WriteString(msg.Role)
		sb.WriteString(":")
		sb.WriteString(msg.Content)
		sb.WriteString("|")
	}

	hash := sha256.Sum256([]byte(sb.String()))
	return hex.EncodeToString(hash[:])
}

// computeEmbedding creates an embedding for semantic matching.
// Uses EmbeddingProvider if configured, otherwise falls back to n-gram hashing.
func (c *SemanticCache) computeEmbedding(req *LLMRequest) []float64 {
	var text strings.Builder
	for _, msg := range req.Messages {
		text.WriteString(msg.Content)
		text.WriteString(" ")
	}

	// Use external embedding provider if configured
	if c.config.EmbeddingProvider != nil {
		if embedding, err := c.config.EmbeddingProvider.Embed(text.String()); err == nil {
			return embedding
		}
		// Fall through to built-in on error
	}

	return c.simpleEmbedding(text.String())
}

// simpleEmbedding creates a lightweight embedding using character n-grams.
// Used as fallback when no EmbeddingProvider is configured.
// For semantic matching, configure an EmbeddingProvider (e.g., HTTPEmbeddingProvider).
func (c *SemanticCache) simpleEmbedding(text string) []float64 {
	dim := c.config.EmbeddingDimension
	embedding := make([]float64, dim)

	text = strings.ToLower(text)
	words := strings.Fields(text)

	// Use hash-based feature extraction
	for _, word := range words {
		for i := 0; i < len(word)-2; i++ {
			ngram := word[i : i+3]
			hash := hashString(ngram)
			idx := hash % uint64(dim)
			embedding[idx] += 1.0
		}
	}

	// Normalize to unit vector
	var norm float64
	for _, v := range embedding {
		norm += v * v
	}
	norm = math.Sqrt(norm)
	if norm > 0 {
		for i := range embedding {
			embedding[i] /= norm
		}
	}

	return embedding
}

// hashString computes a simple hash for a string.
func hashString(s string) uint64 {
	var h uint64 = 5381
	for i := 0; i < len(s); i++ {
		h = ((h << 5) + h) + uint64(s[i])
	}
	return h
}

// findSimilar finds the most similar entry in the index.
func (c *SemanticCache) findSimilar(embedding []float64) (*IndexEntry, float64) {
	c.index.mu.RLock()
	defer c.index.mu.RUnlock()

	var bestEntry *IndexEntry
	var bestSimilarity float64 = -1

	for _, entry := range c.index.entries {
		similarity := cosineSimilarity(embedding, entry.Embedding)
		if similarity > bestSimilarity {
			bestSimilarity = similarity
			bestEntry = entry
		}
	}

	return bestEntry, bestSimilarity
}

// cosineSimilarity computes cosine similarity between two vectors.
func cosineSimilarity(a, b []float64) float64 {
	if len(a) != len(b) {
		return 0
	}

	var dot, normA, normB float64
	for i := range a {
		dot += a[i] * b[i]
		normA += a[i] * a[i]
		normB += b[i] * b[i]
	}

	if normA == 0 || normB == 0 {
		return 0
	}

	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}

// evictLRU removes the least recently used entry.
func (c *SemanticCache) evictLRU() {
	if len(c.entries) == 0 {
		return
	}

	// Find LRU entry
	var lruKey string
	var lruTime time.Time
	first := true

	for key, entry := range c.entries {
		if first || entry.LastAccess.Before(lruTime) {
			lruKey = key
			lruTime = entry.LastAccess
			first = false
		}
	}

	if lruKey != "" {
		delete(c.entries, lruKey)
		c.stats.Evictions++

		// Remove from index
		c.index.mu.Lock()
		for i, e := range c.index.entries {
			if e.Key == lruKey {
				c.index.entries = append(c.index.entries[:i], c.index.entries[i+1:]...)
				break
			}
		}
		c.index.mu.Unlock()
	}
}

// Clear clears the cache.
func (c *SemanticCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.entries = make(map[string]*CacheEntry)
	c.index.mu.Lock()
	c.index.entries = make([]*IndexEntry, 0)
	c.index.mu.Unlock()
}

// Stats returns cache statistics.
func (c *SemanticCache) Stats() CacheStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

// Size returns the current cache size.
func (c *SemanticCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}

// Entries returns all cache entries (for debugging/admin).
func (c *SemanticCache) Entries() []CacheEntryInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entries := make([]CacheEntryInfo, 0, len(c.entries))
	for _, e := range c.entries {
		entries = append(entries, CacheEntryInfo{
			Key:        e.Key,
			Provider:   string(e.Request.Provider),
			Model:      e.Request.Model,
			CreatedAt:  e.CreatedAt,
			LastAccess: e.LastAccess,
			HitCount:   e.HitCount,
			Age:        time.Since(e.CreatedAt),
		})
	}

	// Sort by hit count descending
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].HitCount > entries[j].HitCount
	})

	return entries
}

// CacheEntryInfo provides information about a cache entry.
type CacheEntryInfo struct {
	Key        string        `json:"key"`
	Provider   string        `json:"provider"`
	Model      string        `json:"model"`
	CreatedAt  time.Time     `json:"created_at"`
	LastAccess time.Time     `json:"last_access"`
	HitCount   int           `json:"hit_count"`
	Age        time.Duration `json:"age"`
}
