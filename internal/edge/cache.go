package edge

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// Cache provides intelligent edge caching with support for
// cache invalidation, stale-while-revalidate, and cache tags.
type Cache struct {
	config       *CacheConfig
	store        CacheStore
	rules        []*CacheRule
	stats        *CacheStats
	promMetrics  *observability.NextGenMetrics
	cacheName    string
	mu           sync.RWMutex
	revalidating sync.Map // map[string]bool
}

// CacheConfig configures the edge cache.
type CacheConfig struct {
	// Default TTL for cached responses
	DefaultTTL time.Duration

	// Maximum cache size in bytes
	MaxSize int64

	// Maximum number of entries
	MaxEntries int

	// Stale-while-revalidate window
	StaleWhileRevalidate time.Duration

	// Stale-if-error window
	StaleIfError time.Duration

	// Enable cache compression
	EnableCompression bool

	// Compression threshold (bytes)
	CompressionThreshold int

	// Enable cache warming
	EnableWarm bool

	// Vary header support
	VaryHeaders []string

	// Cache key prefix
	KeyPrefix string

	// Enable request coalescing
	EnableCoalescing bool
}

// CacheStore defines the interface for cache storage backends.
type CacheStore interface {
	Get(ctx context.Context, key string) (*CacheEntry, error)
	Set(ctx context.Context, key string, entry *CacheEntry) error
	Delete(ctx context.Context, key string) error
	DeleteByTag(ctx context.Context, tag string) error
	Clear(ctx context.Context) error
	Size() int64
	Count() int
}

// CacheEntry represents a cached response.
type CacheEntry struct {
	Key          string            `json:"key"`
	StatusCode   int               `json:"status_code"`
	Headers      http.Header       `json:"headers"`
	Body         []byte            `json:"body"`
	Compressed   bool              `json:"compressed"`
	Tags         []string          `json:"tags,omitempty"`
	VaryKey      string            `json:"vary_key,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	ExpiresAt    time.Time         `json:"expires_at"`
	StaleAt      time.Time         `json:"stale_at"`
	LastAccess   time.Time         `json:"last_access"`
	HitCount     int64             `json:"hit_count"`
	Size         int64             `json:"size"`
	ETag         string            `json:"etag,omitempty"`
	LastModified string            `json:"last_modified,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// CacheRule defines caching behavior for specific patterns.
type CacheRule struct {
	Name         string        `json:"name"`
	PathPattern  string        `json:"path_pattern"`
	Methods      []string      `json:"methods,omitempty"`
	ContentTypes []string      `json:"content_types,omitempty"`
	TTL          time.Duration `json:"ttl"`
	SWR          time.Duration `json:"swr,omitempty"` // Stale-while-revalidate
	SIE          time.Duration `json:"sie,omitempty"` // Stale-if-error
	CachePrivate bool          `json:"cache_private,omitempty"`
	VaryHeaders  []string      `json:"vary_headers,omitempty"`
	Tags         []string      `json:"tags,omitempty"`
	Priority     int           `json:"priority"`
	Enabled      bool          `json:"enabled"`
	compiled     bool
}

// CacheStats tracks cache statistics.
type CacheStats struct {
	Hits              atomic.Int64
	Misses            atomic.Int64
	Stale             atomic.Int64
	Revalidations     atomic.Int64
	Evictions         atomic.Int64
	Writes            atomic.Int64
	Deletes           atomic.Int64
	BytesServed       atomic.Int64
	BytesSaved        atomic.Int64
	Errors            atomic.Int64
	CoalescedRequests atomic.Int64
}

// NewCache creates a new edge cache.
func NewCache(config *CacheConfig, store CacheStore) *Cache {
	if config == nil {
		config = &CacheConfig{
			DefaultTTL:           5 * time.Minute,
			MaxSize:              100 * 1024 * 1024, // 100MB
			MaxEntries:           10000,
			StaleWhileRevalidate: 60 * time.Second,
			StaleIfError:         5 * time.Minute,
			EnableCompression:    true,
			CompressionThreshold: 1024,
			VaryHeaders:          []string{"Accept-Encoding", "Accept-Language"},
			EnableCoalescing:     true,
		}
	}

	if store == nil {
		store = NewMemoryCacheStore(config.MaxSize, config.MaxEntries)
	}

	return &Cache{
		config:    config,
		store:     store,
		rules:     make([]*CacheRule, 0),
		stats:     &CacheStats{},
		cacheName: "default",
	}
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (c *Cache) SetMetricsCollector(m *observability.NextGenMetrics, cacheName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.promMetrics = m
	if cacheName != "" {
		c.cacheName = cacheName
	}
}

// AddRule adds a caching rule.
func (c *Cache) AddRule(rule *CacheRule) {
	c.mu.Lock()
	defer c.mu.Unlock()

	rule.compiled = true
	rule.Enabled = true
	c.rules = append(c.rules, rule)

	// Sort by priority
	sort.Slice(c.rules, func(i, j int) bool {
		return c.rules[i].Priority > c.rules[j].Priority
	})
}

// Get retrieves a cached response.
func (c *Cache) Get(ctx context.Context, req *http.Request) (*CacheEntry, CacheStatus) {
	key := c.buildCacheKey(req)
	pathPrefix := extractPathPrefix(req.URL.Path)

	entry, err := c.store.Get(ctx, key)
	if err != nil || entry == nil {
		c.stats.Misses.Add(1)
		if c.promMetrics != nil {
			c.promMetrics.RecordEdgeCacheMiss(c.cacheName, pathPrefix)
		}
		return nil, CacheStatusMiss
	}

	now := time.Now()

	// Check if expired
	if now.After(entry.ExpiresAt) {
		// Check stale-while-revalidate
		if now.Before(entry.StaleAt) {
			c.stats.Stale.Add(1)
			// Trigger background revalidation
			go c.revalidate(ctx, req, key)
			return entry, CacheStatusStale
		}
		c.stats.Misses.Add(1)
		if c.promMetrics != nil {
			c.promMetrics.RecordEdgeCacheMiss(c.cacheName, pathPrefix)
		}
		return nil, CacheStatusExpired
	}

	// Update access stats
	entry.LastAccess = now
	entry.HitCount++
	c.stats.Hits.Add(1)
	c.stats.BytesServed.Add(entry.Size)

	// Record Prometheus metrics
	if c.promMetrics != nil {
		c.promMetrics.RecordEdgeCacheHit(c.cacheName, pathPrefix)
		c.promMetrics.SetEdgeCacheSize(c.cacheName, c.store.Size())
	}

	return entry, CacheStatusHit
}

// Set stores a response in the cache.
func (c *Cache) Set(ctx context.Context, req *http.Request, resp *http.Response, body []byte) error {
	// Check if response is cacheable
	if !c.isCacheable(req, resp) {
		return nil
	}

	// Find matching rule
	rule := c.findRule(req, resp)
	ttl := c.config.DefaultTTL
	swr := c.config.StaleWhileRevalidate
	var tags []string

	if rule != nil {
		ttl = rule.TTL
		if rule.SWR > 0 {
			swr = rule.SWR
		}
		tags = rule.Tags
	}

	// Parse cache-control header for TTL override
	if ccTTL := parseCacheControlMaxAge(resp.Header.Get("Cache-Control")); ccTTL > 0 {
		ttl = ccTTL
	}

	// Compress if enabled
	compressed := false
	storedBody := body
	if c.config.EnableCompression && len(body) > c.config.CompressionThreshold {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(body); err == nil {
			gz.Close()
			if buf.Len() < len(body) {
				storedBody = buf.Bytes()
				compressed = true
			}
		}
	}

	now := time.Now()
	entry := &CacheEntry{
		Key:          c.buildCacheKey(req),
		StatusCode:   resp.StatusCode,
		Headers:      resp.Header.Clone(),
		Body:         storedBody,
		Compressed:   compressed,
		Tags:         tags,
		VaryKey:      c.buildVaryKey(req, resp),
		CreatedAt:    now,
		ExpiresAt:    now.Add(ttl),
		StaleAt:      now.Add(ttl + swr),
		LastAccess:   now,
		Size:         int64(len(storedBody)),
		ETag:         resp.Header.Get("ETag"),
		LastModified: resp.Header.Get("Last-Modified"),
		Metadata:     make(map[string]string),
	}

	if err := c.store.Set(ctx, entry.Key, entry); err != nil {
		c.stats.Errors.Add(1)
		return err
	}

	c.stats.Writes.Add(1)
	c.stats.BytesSaved.Add(int64(len(body) - len(storedBody)))

	return nil
}

// Invalidate invalidates cache entries by key pattern.
func (c *Cache) Invalidate(ctx context.Context, pattern string) error {
	// Simple key deletion
	if err := c.store.Delete(ctx, pattern); err != nil {
		return err
	}
	c.stats.Deletes.Add(1)
	return nil
}

// InvalidateByTag invalidates cache entries by tag.
func (c *Cache) InvalidateByTag(ctx context.Context, tag string) error {
	if err := c.store.DeleteByTag(ctx, tag); err != nil {
		return err
	}
	c.stats.Deletes.Add(1)
	return nil
}

// Clear clears all cache entries.
func (c *Cache) Clear(ctx context.Context) error {
	return c.store.Clear(ctx)
}

func (c *Cache) buildCacheKey(req *http.Request) string {
	h := sha256.New()

	// Method
	h.Write([]byte(req.Method))

	// Host + Path
	h.Write([]byte(req.Host))
	h.Write([]byte(req.URL.Path))

	// Query string (sorted)
	keys := make([]string, 0, len(req.URL.Query()))
	for k := range req.URL.Query() {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte(req.URL.Query().Get(k)))
	}

	// Vary headers
	for _, header := range c.config.VaryHeaders {
		h.Write([]byte(req.Header.Get(header)))
	}

	key := hex.EncodeToString(h.Sum(nil))
	if c.config.KeyPrefix != "" {
		key = c.config.KeyPrefix + ":" + key
	}

	return key
}

func (c *Cache) buildVaryKey(req *http.Request, resp *http.Response) string {
	vary := resp.Header.Get("Vary")
	if vary == "" {
		return ""
	}

	h := sha256.New()
	headers := strings.Split(vary, ",")
	for _, header := range headers {
		header = strings.TrimSpace(header)
		h.Write([]byte(req.Header.Get(header)))
	}

	return hex.EncodeToString(h.Sum(nil))[:8]
}

func (c *Cache) isCacheable(req *http.Request, resp *http.Response) bool {
	// Only cache GET and HEAD requests
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return false
	}

	// Check status code
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNonAuthoritativeInfo, http.StatusNoContent,
		http.StatusPartialContent, http.StatusMultipleChoices, http.StatusMovedPermanently,
		http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusGone,
		http.StatusRequestURITooLong, http.StatusNotImplemented:
		// Cacheable
	default:
		return false
	}

	// Check Cache-Control header
	cc := resp.Header.Get("Cache-Control")
	if strings.Contains(cc, "no-store") || strings.Contains(cc, "private") {
		return false
	}

	// Check for Set-Cookie header
	if resp.Header.Get("Set-Cookie") != "" {
		return false
	}

	return true
}

func (c *Cache) findRule(req *http.Request, resp *http.Response) *CacheRule {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, rule := range c.rules {
		if !rule.Enabled {
			continue
		}

		// Match path pattern
		if rule.PathPattern != "" && !matchPathPattern(req.URL.Path, rule.PathPattern) {
			continue
		}

		// Match methods
		if len(rule.Methods) > 0 && !containsString(rule.Methods, req.Method) {
			continue
		}

		// Match content types
		if len(rule.ContentTypes) > 0 {
			ct := resp.Header.Get("Content-Type")
			matched := false
			for _, allowedCT := range rule.ContentTypes {
				if strings.HasPrefix(ct, allowedCT) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		return rule
	}

	return nil
}

func (c *Cache) revalidate(ctx context.Context, req *http.Request, key string) {
	// Prevent duplicate revalidations
	if _, loaded := c.revalidating.LoadOrStore(key, true); loaded {
		return
	}
	defer c.revalidating.Delete(key)

	c.stats.Revalidations.Add(1)

	// This would trigger an actual request to the origin
	// Implementation depends on the HTTP client setup
}

// Middleware returns an HTTP middleware for caching.
func (c *Cache) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		// Try to get from cache
		entry, status := c.Get(ctx, r)

		if status == CacheStatusHit || status == CacheStatusStale {
			// Serve from cache
			c.serveFromCache(w, entry)
			return
		}

		// Record response
		rec := &responseRecorder{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
			body:           &bytes.Buffer{},
		}

		next.ServeHTTP(rec, r)

		// Store in cache
		resp := &http.Response{
			StatusCode: rec.statusCode,
			Header:     rec.Header(),
		}
		c.Set(ctx, r, resp, rec.body.Bytes())
	})
}

func (c *Cache) serveFromCache(w http.ResponseWriter, entry *CacheEntry) {
	// Copy headers
	for k, v := range entry.Headers {
		for _, val := range v {
			w.Header().Add(k, val)
		}
	}

	// Add cache status header
	w.Header().Set("X-Cache", "HIT")
	w.Header().Set("X-Cache-Age", fmt.Sprintf("%d", int(time.Since(entry.CreatedAt).Seconds())))

	w.WriteHeader(entry.StatusCode)

	// Decompress if needed
	body := entry.Body
	if entry.Compressed {
		reader, err := gzip.NewReader(bytes.NewReader(entry.Body))
		if err == nil {
			decompressed, readErr := io.ReadAll(io.LimitReader(reader, 10*1024*1024)) // 10MB limit
			if readErr == nil {
				body = decompressed
			}
			reader.Close()
		}
	}

	w.Write(body)
}

// GetStats returns cache statistics.
func (c *Cache) GetStats() map[string]interface{} {
	hits := c.stats.Hits.Load()
	misses := c.stats.Misses.Load()
	total := hits + misses
	hitRate := float64(0)
	if total > 0 {
		hitRate = float64(hits) / float64(total) * 100
	}

	return map[string]interface{}{
		"hits":               hits,
		"misses":             misses,
		"stale":              c.stats.Stale.Load(),
		"revalidations":      c.stats.Revalidations.Load(),
		"evictions":          c.stats.Evictions.Load(),
		"writes":             c.stats.Writes.Load(),
		"deletes":            c.stats.Deletes.Load(),
		"bytes_served":       c.stats.BytesServed.Load(),
		"bytes_saved":        c.stats.BytesSaved.Load(),
		"errors":             c.stats.Errors.Load(),
		"coalesced_requests": c.stats.CoalescedRequests.Load(),
		"hit_rate":           hitRate,
		"store_size":         c.store.Size(),
		"store_count":        c.store.Count(),
	}
}

// CacheStatus represents the status of a cache lookup.
type CacheStatus string

const (
	// CacheStatusHit indicates the response was served from a valid cache entry.
	CacheStatusHit CacheStatus = "hit"
	// CacheStatusMiss indicates no cache entry was found for the request.
	CacheStatusMiss CacheStatus = "miss"
	// CacheStatusStale indicates the cache entry is expired but within the stale-while-revalidate window.
	CacheStatusStale CacheStatus = "stale"
	// CacheStatusExpired indicates the cache entry has fully expired.
	CacheStatusExpired CacheStatus = "expired"
	// CacheStatusBypass indicates the cache was intentionally bypassed.
	CacheStatusBypass CacheStatus = "bypass"
)

// MemoryCacheStore implements in-memory cache storage.
type MemoryCacheStore struct {
	entries    sync.Map // map[string]*CacheEntry
	tagIndex   sync.Map // map[string][]string - tag to keys
	maxSize    int64
	maxEntries int
	size       atomic.Int64
	count      atomic.Int32
	mu         sync.RWMutex
}

// NewMemoryCacheStore creates a new memory cache store.
func NewMemoryCacheStore(maxSize int64, maxEntries int) *MemoryCacheStore {
	return &MemoryCacheStore{
		maxSize:    maxSize,
		maxEntries: maxEntries,
	}
}

// Get retrieves an entry from the store.
func (s *MemoryCacheStore) Get(ctx context.Context, key string) (*CacheEntry, error) {
	if v, ok := s.entries.Load(key); ok {
		return v.(*CacheEntry), nil
	}
	return nil, nil
}

// Set stores an entry.
func (s *MemoryCacheStore) Set(ctx context.Context, key string, entry *CacheEntry) error {
	// Check if we need to evict
	for s.count.Load() >= int32(s.maxEntries) || s.size.Load()+entry.Size > s.maxSize {
		s.evictOne()
	}

	// Store entry
	if old, loaded := s.entries.Swap(key, entry); loaded {
		oldEntry := old.(*CacheEntry)
		s.size.Add(-oldEntry.Size)
	} else {
		s.count.Add(1)
	}
	s.size.Add(entry.Size)

	// Update tag index
	for _, tag := range entry.Tags {
		s.addToTagIndex(tag, key)
	}

	return nil
}

// Delete removes an entry.
func (s *MemoryCacheStore) Delete(ctx context.Context, key string) error {
	if v, loaded := s.entries.LoadAndDelete(key); loaded {
		entry := v.(*CacheEntry)
		s.size.Add(-entry.Size)
		s.count.Add(-1)

		// Remove from tag index
		for _, tag := range entry.Tags {
			s.removeFromTagIndex(tag, key)
		}
	}
	return nil
}

// DeleteByTag removes entries by tag.
func (s *MemoryCacheStore) DeleteByTag(ctx context.Context, tag string) error {
	if v, ok := s.tagIndex.Load(tag); ok {
		keys := v.([]string)
		for _, key := range keys {
			s.Delete(ctx, key)
		}
		s.tagIndex.Delete(tag)
	}
	return nil
}

// Clear removes all entries.
func (s *MemoryCacheStore) Clear(ctx context.Context) error {
	s.entries = sync.Map{}
	s.tagIndex = sync.Map{}
	s.size.Store(0)
	s.count.Store(0)
	return nil
}

// Size returns the current size in bytes.
func (s *MemoryCacheStore) Size() int64 {
	return s.size.Load()
}

// Count returns the number of entries.
func (s *MemoryCacheStore) Count() int {
	return int(s.count.Load())
}

func (s *MemoryCacheStore) evictOne() {
	// Simple LRU-like eviction: find oldest entry
	var oldestKey string
	var oldestTime time.Time

	s.entries.Range(func(key, value interface{}) bool {
		entry := value.(*CacheEntry)
		if oldestKey == "" || entry.LastAccess.Before(oldestTime) {
			oldestKey = key.(string)
			oldestTime = entry.LastAccess
		}
		return true
	})

	if oldestKey != "" {
		s.Delete(context.Background(), oldestKey)
	}
}

func (s *MemoryCacheStore) addToTagIndex(tag, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var keys []string
	if v, ok := s.tagIndex.Load(tag); ok {
		keys = v.([]string)
	}
	keys = append(keys, key)
	s.tagIndex.Store(tag, keys)
}

func (s *MemoryCacheStore) removeFromTagIndex(tag, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if v, ok := s.tagIndex.Load(tag); ok {
		keys := v.([]string)
		for i, k := range keys {
			if k == key {
				keys = append(keys[:i], keys[i+1:]...)
				break
			}
		}
		if len(keys) == 0 {
			s.tagIndex.Delete(tag)
		} else {
			s.tagIndex.Store(tag, keys)
		}
	}
}

// responseRecorder records HTTP responses.
type responseRecorder struct {
	http.ResponseWriter
	statusCode int
	body       *bytes.Buffer
}

func (r *responseRecorder) WriteHeader(statusCode int) {
	r.statusCode = statusCode
	r.ResponseWriter.WriteHeader(statusCode)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	r.body.Write(b)
	return r.ResponseWriter.Write(b)
}

// Helper functions

func matchPathPattern(path, pattern string) bool {
	if pattern == "*" {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(path, strings.TrimSuffix(pattern, "*"))
	}
	return path == pattern
}

func containsString(slice []string, s string) bool {
	for _, item := range slice {
		if item == s {
			return true
		}
	}
	return false
}

func parseCacheControlMaxAge(cc string) time.Duration {
	if cc == "" {
		return 0
	}

	parts := strings.Split(cc, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "max-age=") {
			var seconds int
			if _, err := fmt.Sscanf(part, "max-age=%d", &seconds); err == nil {
				return time.Duration(seconds) * time.Second
			}
		}
		if strings.HasPrefix(part, "s-maxage=") {
			var seconds int
			if _, err := fmt.Sscanf(part, "s-maxage=%d", &seconds); err == nil {
				return time.Duration(seconds) * time.Second
			}
		}
	}

	return 0
}

func extractPathPrefix(path string) string {
	// Extract first path segment as prefix for metrics grouping
	if path == "" || path == "/" {
		return "/"
	}
	parts := strings.SplitN(strings.TrimPrefix(path, "/"), "/", 2)
	if len(parts) > 0 && parts[0] != "" {
		return "/" + parts[0]
	}
	return "/"
}

// CacheWarmRequest represents a cache warm request.
type CacheWarmRequest struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	TTL     time.Duration     `json:"ttl,omitempty"`
	Tags    []string          `json:"tags,omitempty"`
}

// CacheWarmer warms the cache with pre-fetched content.
type CacheWarmer struct {
	cache   *Cache
	client  *http.Client
	workers int
	queue   chan *CacheWarmRequest
	stats   *CacheWarmerStats
}

// CacheWarmerStats tracks cache warmer statistics.
type CacheWarmerStats struct {
	Requested atomic.Int64
	Succeeded atomic.Int64
	Failed    atomic.Int64
}

// NewCacheWarmer creates a new cache warmer.
func NewCacheWarmer(cache *Cache, workers int) *CacheWarmer {
	if workers <= 0 {
		workers = 4
	}

	cw := &CacheWarmer{
		cache:   cache,
		client:  &http.Client{Timeout: 30 * time.Second},
		workers: workers,
		queue:   make(chan *CacheWarmRequest, 1000),
		stats:   &CacheWarmerStats{},
	}

	// Start workers
	for i := 0; i < workers; i++ {
		go cw.worker()
	}

	return cw
}

// Warm adds a request to the warming queue.
func (cw *CacheWarmer) Warm(req *CacheWarmRequest) {
	select {
	case cw.queue <- req:
		cw.stats.Requested.Add(1)
	default:
		// Queue full, drop request
	}
}

// WarmBatch warms multiple URLs.
func (cw *CacheWarmer) WarmBatch(requests []*CacheWarmRequest) {
	for _, req := range requests {
		cw.Warm(req)
	}
}

func (cw *CacheWarmer) worker() {
	for req := range cw.queue {
		cw.processWarmRequest(req)
	}
}

func (cw *CacheWarmer) processWarmRequest(warmReq *CacheWarmRequest) {
	method := warmReq.Method
	if method == "" {
		method = http.MethodGet
	}

	req, err := http.NewRequest(method, warmReq.URL, nil)
	if err != nil {
		cw.stats.Failed.Add(1)
		return
	}

	for k, v := range warmReq.Headers {
		req.Header.Set(k, v)
	}

	resp, err := cw.client.Do(req)
	if err != nil {
		cw.stats.Failed.Add(1)
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		cw.stats.Failed.Add(1)
		return
	}

	// Store in cache
	if err := cw.cache.Set(context.Background(), req, resp, body); err != nil {
		cw.stats.Failed.Add(1)
		return
	}

	cw.stats.Succeeded.Add(1)
}

// GetStats returns warmer statistics.
func (cw *CacheWarmer) GetStats() map[string]int64 {
	return map[string]int64{
		"requested": cw.stats.Requested.Load(),
		"succeeded": cw.stats.Succeeded.Load(),
		"failed":    cw.stats.Failed.Load(),
	}
}

// CachePurger handles cache purge requests.
type CachePurger struct {
	cache *Cache
}

// NewCachePurger creates a new cache purger.
func NewCachePurger(cache *Cache) *CachePurger {
	return &CachePurger{cache: cache}
}

// PurgeRequest represents a purge request.
type PurgeRequest struct {
	Keys []string `json:"keys,omitempty"`
	Tags []string `json:"tags,omitempty"`
	All  bool     `json:"all,omitempty"`
}

// PurgeResponse represents a purge response.
type PurgeResponse struct {
	Purged int    `json:"purged"`
	Error  string `json:"error,omitempty"`
}

// Purge handles cache purge requests.
func (p *CachePurger) Purge(ctx context.Context, req *PurgeRequest) *PurgeResponse {
	resp := &PurgeResponse{}

	if req.All {
		if err := p.cache.Clear(ctx); err != nil {
			resp.Error = err.Error()
		}
		return resp
	}

	// Purge by keys
	for _, key := range req.Keys {
		if err := p.cache.Invalidate(ctx, key); err == nil {
			resp.Purged++
		}
	}

	// Purge by tags
	for _, tag := range req.Tags {
		if err := p.cache.InvalidateByTag(ctx, tag); err == nil {
			resp.Purged++
		}
	}

	return resp
}

// ServeHTTP implements http.Handler for purge API.
func (p *CachePurger) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != "PURGE" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req PurgeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request", http.StatusBadRequest)
		return
	}

	resp := p.Purge(r.Context(), &req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}
