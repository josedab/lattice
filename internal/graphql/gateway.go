package graphql

import (
	"bytes"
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

// Logger defines the structured logging interface for the GraphQL gateway.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopLogger struct{}

func (noopLogger) Info(_ string, _ ...map[string]any)  {}
func (noopLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopLogger) Error(_ string, _ ...map[string]any) {}

// Gateway is a GraphQL gateway that routes queries to upstream services.
type Gateway struct {
	config      *GatewayConfig
	upstreams   map[string]*Upstream
	schema      *StitchedSchema
	cache       *QueryCache
	batcher     *QueryBatcher
	persisted   *PersistedQueries
	stats       *GatewayStats
	promMetrics *observability.NextGenMetrics
	logger      Logger
	mu          sync.RWMutex
}

// GatewayConfig configures the GraphQL gateway.
type GatewayConfig struct {
	// Upstreams are the GraphQL services to federate
	Upstreams []UpstreamConfig `json:"upstreams"`

	// EnableCaching enables query result caching
	EnableCaching bool `json:"enable_caching"`

	// CacheTTL is the default cache TTL
	CacheTTL time.Duration `json:"cache_ttl"`

	// EnableBatching enables query batching
	EnableBatching bool `json:"enable_batching"`

	// BatchWindow is the time window for collecting queries
	BatchWindow time.Duration `json:"batch_window"`

	// MaxBatchSize is the maximum queries per batch
	MaxBatchSize int `json:"max_batch_size"`

	// EnablePersistedQueries enables APQ (Automatic Persisted Queries)
	EnablePersistedQueries bool `json:"enable_persisted_queries"`

	// EnableIntrospection allows introspection queries
	EnableIntrospection bool `json:"enable_introspection"`

	// MaxQueryDepth limits query nesting depth
	MaxQueryDepth int `json:"max_query_depth"`

	// MaxQueryComplexity limits query complexity
	MaxQueryComplexity int `json:"max_query_complexity"`

	// Timeout for upstream requests
	Timeout time.Duration `json:"timeout"`
}

// DefaultGatewayConfig returns default configuration.
func DefaultGatewayConfig() *GatewayConfig {
	return &GatewayConfig{
		EnableCaching:          true,
		CacheTTL:               5 * time.Minute,
		EnableBatching:         true,
		BatchWindow:            10 * time.Millisecond,
		MaxBatchSize:           10,
		EnablePersistedQueries: true,
		EnableIntrospection:    true,
		MaxQueryDepth:          10,
		MaxQueryComplexity:     1000,
		Timeout:                30 * time.Second,
	}
}

// UpstreamConfig configures an upstream GraphQL service.
type UpstreamConfig struct {
	// Name is the upstream identifier
	Name string `json:"name"`

	// URL is the GraphQL endpoint
	URL string `json:"url"`

	// Headers to include in requests
	Headers map[string]string `json:"headers,omitempty"`

	// Types this upstream provides (for federation)
	Types []string `json:"types,omitempty"`

	// Weight for load balancing
	Weight int `json:"weight"`

	// Timeout overrides global timeout
	Timeout time.Duration `json:"timeout,omitempty"`
}

// Upstream represents a GraphQL upstream service.
type Upstream struct {
	config  UpstreamConfig
	client  *http.Client
	healthy atomic.Bool
	stats   UpstreamStats
}

// UpstreamStats tracks upstream statistics.
type UpstreamStats struct {
	TotalRequests   atomic.Int64
	SuccessRequests atomic.Int64
	FailedRequests  atomic.Int64
	TotalLatency    atomic.Int64
	CacheHits       atomic.Int64
}

// GatewayStats tracks gateway statistics.
type GatewayStats struct {
	TotalQueries     atomic.Int64
	CacheHits        atomic.Int64
	CacheMisses      atomic.Int64
	BatchedQueries   atomic.Int64
	PersistedHits    atomic.Int64
	ValidationErrors atomic.Int64
	UpstreamErrors   atomic.Int64
}

// Extensions contains GraphQL extensions (APQ support).
type Extensions struct {
	PersistedQuery *PersistedQueryExtension `json:"persistedQuery,omitempty"`
}

// PersistedQueryExtension for APQ.
type PersistedQueryExtension struct {
	Version    int    `json:"version"`
	SHA256Hash string `json:"sha256Hash"`
}

// parsePersistedQueryExtension extracts APQ data from extensions map.
func parsePersistedQueryExtension(data interface{}) *PersistedQueryExtension {
	m, ok := data.(map[string]interface{})
	if !ok {
		return nil
	}

	pq := &PersistedQueryExtension{}

	if v, ok := m["version"].(float64); ok {
		pq.Version = int(v)
	}
	if hash, ok := m["sha256Hash"].(string); ok {
		pq.SHA256Hash = hash
	}

	if pq.SHA256Hash == "" {
		return nil
	}

	return pq
}

// NewGateway creates a new GraphQL gateway.
func NewGateway(config *GatewayConfig) (*Gateway, error) {
	if config == nil {
		config = DefaultGatewayConfig()
	}

	g := &Gateway{
		config:    config,
		upstreams: make(map[string]*Upstream),
		stats:     &GatewayStats{},
		logger:    noopLogger{},
	}

	// Initialize upstreams
	for _, cfg := range config.Upstreams {
		upstream := &Upstream{
			config: cfg,
			client: &http.Client{
				Timeout: cfg.Timeout,
			},
		}
		if cfg.Timeout == 0 {
			upstream.client.Timeout = config.Timeout
		}
		upstream.healthy.Store(true)
		g.upstreams[cfg.Name] = upstream
	}

	// Initialize cache
	if config.EnableCaching {
		g.cache = NewQueryCache(config.CacheTTL)
	}

	// Initialize batcher
	if config.EnableBatching {
		g.batcher = NewQueryBatcher(config.BatchWindow, config.MaxBatchSize)
	}

	// Initialize persisted queries
	if config.EnablePersistedQueries {
		g.persisted = NewPersistedQueries()
	}

	return g, nil
}

// SetLogger sets the structured logger for the gateway.
func (g *Gateway) SetLogger(l Logger) {
	if l != nil {
		g.logger = l
	}
}

// ServeHTTP handles GraphQL requests.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	start := time.Now()

	// Parse request
	var req GraphQLRequest
	if r.Method == http.MethodGet {
		req.Query = r.URL.Query().Get("query")
		req.OperationName = r.URL.Query().Get("operationName")
		if vars := r.URL.Query().Get("variables"); vars != "" {
			json.Unmarshal([]byte(vars), &req.Variables)
		}
	} else {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024)) // 10MB limit
		if err != nil {
			g.recordRequestMetrics("unknown", req.OperationName, "error", time.Since(start))
			g.recordErrorMetric("unknown", "parse_error")
			g.writeError(w, "Failed to read request body", http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &req); err != nil {
			g.recordRequestMetrics("unknown", req.OperationName, "error", time.Since(start))
			g.recordErrorMetric("unknown", "parse_error")
			g.writeError(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
	}

	operationType := g.extractOperationType(req.Query)
	g.stats.TotalQueries.Add(1)

	// Handle persisted queries (APQ)
	if g.persisted != nil && req.Extensions != nil {
		if pqData, ok := req.Extensions["persistedQuery"]; ok {
			pq := parsePersistedQueryExtension(pqData)
			if pq != nil {
				if req.Query == "" {
					// Try to get from cache
					query, found := g.persisted.Get(pq.SHA256Hash)
					if !found {
						g.writePersistedQueryNotFound(w)
						return
					}
					req.Query = query
					g.stats.PersistedHits.Add(1)
				} else {
					// Store for future use
					g.persisted.Set(pq.SHA256Hash, req.Query)
				}
			}
		}
	}

	if req.Query == "" {
		g.recordRequestMetrics(operationType, req.OperationName, "error", time.Since(start))
		g.recordErrorMetric(operationType, "missing_query")
		g.writeError(w, "Query is required", http.StatusBadRequest)
		return
	}

	// Validate query
	if err := g.validateQuery(&req); err != nil {
		g.stats.ValidationErrors.Add(1)
		g.recordRequestMetrics(operationType, req.OperationName, "error", time.Since(start))
		g.recordErrorMetric(operationType, "validation")
		g.logger.Error("query validation failed", map[string]any{"error": err.Error()})
		g.writeError(w, "Query validation failed", http.StatusBadRequest)
		return
	}

	// Record query metrics (depth and complexity)
	depth := calculateQueryDepth(req.Query)
	complexity := estimateQueryComplexity(req.Query)
	g.recordQueryMetrics(operationType, depth, complexity)

	// Check cache
	if g.cache != nil {
		cacheKey := g.cacheKey(&req)
		if cached, found := g.cache.Get(cacheKey); found {
			g.stats.CacheHits.Add(1)
			g.recordCacheHit(operationType)
			g.recordRequestMetrics(operationType, req.OperationName, "success", time.Since(start))
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			w.Write(cached)
			return
		}
		g.stats.CacheMisses.Add(1)
		g.recordCacheMiss(operationType)
	}

	// Execute query
	resp, err := g.executeQuery(ctx, &req)
	if err != nil {
		g.stats.UpstreamErrors.Add(1)
		g.recordRequestMetrics(operationType, req.OperationName, "error", time.Since(start))
		g.recordErrorMetric(operationType, "upstream")
		g.logger.Error("upstream query failed", map[string]any{"error": err.Error()})
		g.writeError(w, "Query execution failed", http.StatusBadGateway)
		return
	}

	// Serialize response
	respBytes, err := json.Marshal(resp)
	if err != nil {
		g.recordRequestMetrics(operationType, req.OperationName, "error", time.Since(start))
		g.recordErrorMetric(operationType, "serialization")
		g.writeError(w, "Failed to serialize response", http.StatusInternalServerError)
		return
	}

	// Cache successful responses
	if g.cache != nil && len(resp.Errors) == 0 {
		cacheKey := g.cacheKey(&req)
		g.cache.Set(cacheKey, respBytes)
	}

	// Record successful request
	g.recordRequestMetrics(operationType, req.OperationName, "success", time.Since(start))

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", "MISS")
	w.Write(respBytes)
}

// extractOperationType extracts the operation type from a query.
func (g *Gateway) extractOperationType(query string) string {
	query = strings.TrimSpace(query)
	if strings.HasPrefix(query, "mutation") {
		return "mutation"
	}
	if strings.HasPrefix(query, "subscription") {
		return "subscription"
	}
	return "query"
}

// recordRequestMetrics records Prometheus metrics for a request.
func (g *Gateway) recordRequestMetrics(operationType, operationName, status string, duration time.Duration) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLRequest(operationType, operationName, status, duration)
	}
}

// recordQueryMetrics records query depth and complexity.
func (g *Gateway) recordQueryMetrics(operationType string, depth, complexity int) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLQueryMetrics(operationType, depth, complexity)
	}
}

// recordCacheHit records a cache hit.
func (g *Gateway) recordCacheHit(operationType string) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLCacheHit(operationType)
	}
}

// recordCacheMiss records a cache miss.
func (g *Gateway) recordCacheMiss(operationType string) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLCacheMiss(operationType)
	}
}

// recordErrorMetric records an error metric.
func (g *Gateway) recordErrorMetric(operationType, errorType string) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLError(operationType, errorType)
	}
}

// validateQuery validates a GraphQL query.
func (g *Gateway) validateQuery(req *GraphQLRequest) error {
	// Check introspection
	if !g.config.EnableIntrospection {
		if strings.Contains(req.Query, "__schema") || strings.Contains(req.Query, "__type") {
			return fmt.Errorf("introspection is disabled")
		}
	}

	// Check query depth
	depth := calculateQueryDepth(req.Query)
	if depth > g.config.MaxQueryDepth {
		return fmt.Errorf("query depth %d exceeds maximum %d", depth, g.config.MaxQueryDepth)
	}

	// Check query complexity (simplified)
	complexity := estimateQueryComplexity(req.Query)
	if complexity > g.config.MaxQueryComplexity {
		return fmt.Errorf("query complexity %d exceeds maximum %d", complexity, g.config.MaxQueryComplexity)
	}

	return nil
}

// calculateQueryDepth calculates the nesting depth of a query.
func calculateQueryDepth(query string) int {
	maxDepth := 0
	currentDepth := 0

	for _, c := range query {
		if c == '{' {
			currentDepth++
			if currentDepth > maxDepth {
				maxDepth = currentDepth
			}
		} else if c == '}' {
			currentDepth--
		}
	}

	return maxDepth
}

// estimateQueryComplexity estimates query complexity.
func estimateQueryComplexity(query string) int {
	// Simple heuristic: count field selections
	complexity := 0
	inField := false

	for _, c := range query {
		if c == '{' {
			complexity += 1
		} else if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			if !inField {
				inField = true
				complexity += 1
			}
		} else if c == ' ' || c == '\n' || c == '\t' || c == ',' {
			inField = false
		}
	}

	return complexity
}

// executeQuery executes a GraphQL query.
func (g *Gateway) executeQuery(ctx context.Context, req *GraphQLRequest) (*GraphQLResponse, error) {
	// Determine which upstream to use based on query analysis
	upstream := g.selectUpstream(req)
	if upstream == nil {
		return nil, fmt.Errorf("no healthy upstream available")
	}

	return g.executeOnUpstream(ctx, upstream, req)
}

// selectUpstream selects an upstream for the query.
func (g *Gateway) selectUpstream(req *GraphQLRequest) *Upstream {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Simple selection: first healthy upstream
	// In a real implementation, this would analyze the query
	// and route to the appropriate upstream based on types
	for _, up := range g.upstreams {
		if up.healthy.Load() {
			return up
		}
	}
	return nil
}

// executeOnUpstream executes a query on a specific upstream.
func (g *Gateway) executeOnUpstream(ctx context.Context, up *Upstream, req *GraphQLRequest) (*GraphQLResponse, error) {
	up.stats.TotalRequests.Add(1)
	start := time.Now()

	// Serialize request
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize request: %w", err)
	}

	// Create HTTP request
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, up.config.URL, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	for k, v := range up.config.Headers {
		httpReq.Header.Set(k, v)
	}

	// Execute request
	httpResp, err := up.client.Do(httpReq)
	if err != nil {
		up.stats.FailedRequests.Add(1)
		up.healthy.Store(false)
		g.recordUpstreamRequest(up.config.Name, "error", time.Since(start))
		return nil, fmt.Errorf("upstream request failed: %w", err)
	}
	defer httpResp.Body.Close()

	duration := time.Since(start)
	up.stats.TotalLatency.Add(duration.Milliseconds())

	// Parse response
	body, err := io.ReadAll(io.LimitReader(httpResp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		up.stats.FailedRequests.Add(1)
		g.recordUpstreamRequest(up.config.Name, "error", duration)
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	var resp GraphQLResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		up.stats.FailedRequests.Add(1)
		g.recordUpstreamRequest(up.config.Name, "error", duration)
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	up.stats.SuccessRequests.Add(1)
	g.recordUpstreamRequest(up.config.Name, "success", duration)
	return &resp, nil
}

// recordUpstreamRequest records upstream request metrics.
func (g *Gateway) recordUpstreamRequest(upstream, status string, duration time.Duration) {
	g.mu.RLock()
	promMetrics := g.promMetrics
	g.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLUpstreamRequest(upstream, status, duration)
	}
}

// cacheKey generates a cache key for a request.
func (g *Gateway) cacheKey(req *GraphQLRequest) string {
	h := sha256.New()
	h.Write([]byte(req.Query))
	h.Write([]byte(req.OperationName))
	if req.Variables != nil {
		vars, _ := json.Marshal(req.Variables)
		h.Write(vars)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// writeError writes an error response.
func (g *Gateway) writeError(w http.ResponseWriter, message string, status int) {
	resp := GraphQLResponse{
		Errors: []GraphQLError{
			{Message: message},
		},
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(resp)
}

// writePersistedQueryNotFound writes APQ not found error.
func (g *Gateway) writePersistedQueryNotFound(w http.ResponseWriter) {
	resp := GraphQLResponse{
		Errors: []GraphQLError{
			{
				Message: "PersistedQueryNotFound",
				Extensions: map[string]interface{}{
					"code": "PERSISTED_QUERY_NOT_FOUND",
				},
			},
		},
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK) // APQ uses 200 for not found
	json.NewEncoder(w).Encode(resp)
}

// GetStats returns gateway statistics.
func (g *Gateway) GetStats() GatewayStatsSnapshot {
	return GatewayStatsSnapshot{
		TotalQueries:     g.stats.TotalQueries.Load(),
		CacheHits:        g.stats.CacheHits.Load(),
		CacheMisses:      g.stats.CacheMisses.Load(),
		BatchedQueries:   g.stats.BatchedQueries.Load(),
		PersistedHits:    g.stats.PersistedHits.Load(),
		ValidationErrors: g.stats.ValidationErrors.Load(),
		UpstreamErrors:   g.stats.UpstreamErrors.Load(),
	}
}

// GatewayStatsSnapshot is a point-in-time snapshot.
type GatewayStatsSnapshot struct {
	TotalQueries     int64
	CacheHits        int64
	CacheMisses      int64
	BatchedQueries   int64
	PersistedHits    int64
	ValidationErrors int64
	UpstreamErrors   int64
}

// AddUpstream adds an upstream dynamically.
func (g *Gateway) AddUpstream(cfg UpstreamConfig) {
	g.mu.Lock()
	defer g.mu.Unlock()

	upstream := &Upstream{
		config: cfg,
		client: &http.Client{
			Timeout: cfg.Timeout,
		},
	}
	if cfg.Timeout == 0 {
		upstream.client.Timeout = g.config.Timeout
	}
	upstream.healthy.Store(true)
	g.upstreams[cfg.Name] = upstream
}

// RemoveUpstream removes an upstream.
func (g *Gateway) RemoveUpstream(name string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.upstreams, name)
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (g *Gateway) SetMetricsCollector(m *observability.NextGenMetrics) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.promMetrics = m
}

// QueryCache caches GraphQL query results.
type QueryCache struct {
	entries map[string]*cacheEntry
	ttl     time.Duration
	mu      sync.RWMutex
}

type cacheEntry struct {
	data      []byte
	expiresAt time.Time
}

// NewQueryCache creates a new query cache.
func NewQueryCache(ttl time.Duration) *QueryCache {
	c := &QueryCache{
		entries: make(map[string]*cacheEntry),
		ttl:     ttl,
	}
	go c.cleanupLoop()
	return c
}

// Get retrieves a cached response.
func (c *QueryCache) Get(key string) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.entries[key]
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.data, true
}

// Set caches a response.
func (c *QueryCache) Set(key string, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.entries[key] = &cacheEntry{
		data:      data,
		expiresAt: time.Now().Add(c.ttl),
	}
}

// cleanupLoop removes expired entries.
func (c *QueryCache) cleanupLoop() {
	ticker := time.NewTicker(time.Minute)
	for range ticker.C {
		c.mu.Lock()
		now := time.Now()
		for key, entry := range c.entries {
			if now.After(entry.expiresAt) {
				delete(c.entries, key)
			}
		}
		c.mu.Unlock()
	}
}

// QueryBatcher batches multiple queries for efficiency.
type QueryBatcher struct {
	window  time.Duration
	maxSize int
	pending []*batchedQuery
	mu      sync.Mutex
	timer   *time.Timer
}

type batchedQuery struct {
	request  *GraphQLRequest
	response chan *GraphQLResponse
	err      chan error
}

// NewQueryBatcher creates a new query batcher.
func NewQueryBatcher(window time.Duration, maxSize int) *QueryBatcher {
	return &QueryBatcher{
		window:  window,
		maxSize: maxSize,
		pending: make([]*batchedQuery, 0),
	}
}

// PersistedQueries manages persisted queries (APQ).
type PersistedQueries struct {
	queries map[string]string
	mu      sync.RWMutex
}

// NewPersistedQueries creates a new persisted queries store.
func NewPersistedQueries() *PersistedQueries {
	return &PersistedQueries{
		queries: make(map[string]string),
	}
}

// Get retrieves a persisted query.
func (p *PersistedQueries) Get(hash string) (string, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	query, ok := p.queries[hash]
	return query, ok
}

// Set stores a persisted query.
func (p *PersistedQueries) Set(hash, query string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queries[hash] = query
}

// StitchedSchema represents a stitched GraphQL schema.
type StitchedSchema struct {
	Types         map[string]*StitchedType
	Queries       map[string]*StitchedField
	Mutations     map[string]*StitchedField
	Subscriptions map[string]*StitchedField
}

// StitchedType defines a GraphQL type for schema stitching.
type StitchedType struct {
	Name     string
	Fields   map[string]*StitchedField
	Upstream string // Which upstream provides this type
}

// StitchedField defines a GraphQL field for schema stitching.
type StitchedField struct {
	Name       string
	Type       string
	Args       map[string]string
	Resolver   string
	Upstream   string
	Complexity int
}

// SchemaStitcher stitches multiple schemas together.
type SchemaStitcher struct {
	schemas  map[string]*RemoteSchema
	stitched *StitchedSchema
	mu       sync.RWMutex
}

// RemoteSchema represents a remote GraphQL schema.
type RemoteSchema struct {
	Name   string
	URL    string
	Schema string
	Types  []string
}

// NewSchemaStitcher creates a new schema stitcher.
func NewSchemaStitcher() *SchemaStitcher {
	return &SchemaStitcher{
		schemas: make(map[string]*RemoteSchema),
		stitched: &StitchedSchema{
			Types:         make(map[string]*StitchedType),
			Queries:       make(map[string]*StitchedField),
			Mutations:     make(map[string]*StitchedField),
			Subscriptions: make(map[string]*StitchedField),
		},
	}
}

// AddSchema adds a remote schema for stitching.
func (s *SchemaStitcher) AddSchema(schema *RemoteSchema) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.schemas[schema.Name] = schema
}

// Stitch combines all schemas into one.
func (s *SchemaStitcher) Stitch() (*StitchedSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// In a real implementation, this would parse SDL and merge
	// For now, just track which types come from which upstream
	for name, schema := range s.schemas {
		for _, typeName := range schema.Types {
			s.stitched.Types[typeName] = &StitchedType{
				Name:     typeName,
				Fields:   make(map[string]*StitchedField),
				Upstream: name,
			}
		}
	}

	return s.stitched, nil
}

// DataLoader provides batched data loading to solve N+1 problems.
type DataLoader struct {
	batchFn   BatchFunc
	cache     map[string]interface{}
	pending   []string
	mu        sync.Mutex
	batchSize int
	wait      time.Duration
}

// BatchFunc loads multiple items at once.
type BatchFunc func(keys []string) (map[string]interface{}, error)

// NewDataLoader creates a new data loader.
func NewDataLoader(batchFn BatchFunc, batchSize int, wait time.Duration) *DataLoader {
	return &DataLoader{
		batchFn:   batchFn,
		cache:     make(map[string]interface{}),
		pending:   make([]string, 0),
		batchSize: batchSize,
		wait:      wait,
	}
}

// Load loads a single item, batching with other concurrent requests.
func (d *DataLoader) Load(key string) (interface{}, error) {
	d.mu.Lock()

	// Check cache first
	if val, ok := d.cache[key]; ok {
		d.mu.Unlock()
		return val, nil
	}

	// Add to pending
	d.pending = append(d.pending, key)

	// If batch is full, execute immediately
	if len(d.pending) >= d.batchSize {
		keys := d.pending
		d.pending = make([]string, 0)
		d.mu.Unlock()

		results, err := d.batchFn(keys)
		if err != nil {
			return nil, err
		}

		d.mu.Lock()
		for k, v := range results {
			d.cache[k] = v
		}
		d.mu.Unlock()

		return results[key], nil
	}

	d.mu.Unlock()

	// Wait for more requests or timeout
	time.Sleep(d.wait)

	d.mu.Lock()
	if len(d.pending) > 0 {
		keys := d.pending
		d.pending = make([]string, 0)
		d.mu.Unlock()

		results, err := d.batchFn(keys)
		if err != nil {
			return nil, err
		}

		d.mu.Lock()
		for k, v := range results {
			d.cache[k] = v
		}
		d.mu.Unlock()

		return results[key], nil
	}
	d.mu.Unlock()

	// Already loaded by another goroutine
	d.mu.Lock()
	val := d.cache[key]
	d.mu.Unlock()
	return val, nil
}

// LoadMany loads multiple items.
func (d *DataLoader) LoadMany(keys []string) (map[string]interface{}, error) {
	results := make(map[string]interface{})
	var missing []string

	d.mu.Lock()
	for _, key := range keys {
		if val, ok := d.cache[key]; ok {
			results[key] = val
		} else {
			missing = append(missing, key)
		}
	}
	d.mu.Unlock()

	if len(missing) > 0 {
		loaded, err := d.batchFn(missing)
		if err != nil {
			return nil, err
		}

		d.mu.Lock()
		for k, v := range loaded {
			d.cache[k] = v
			results[k] = v
		}
		d.mu.Unlock()
	}

	return results, nil
}

// Clear clears the cache.
func (d *DataLoader) Clear(key string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.cache, key)
}

// ClearAll clears all cached data.
func (d *DataLoader) ClearAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cache = make(map[string]interface{})
}

// StitchingQueryPlan represents an execution plan for a stitched query.
type StitchingQueryPlan struct {
	Steps []StitchingPlanStep
}

// StitchingPlanStep represents a step in the stitching query plan.
type StitchingPlanStep struct {
	Type      string   // "fetch", "parallel", "sequence"
	Upstream  string   // For fetch steps
	Fields    []string // Fields to fetch
	DependsOn []int    // Step indices this depends on
}

// StitchingQueryPlanner creates optimized query plans for stitched schemas.
type StitchingQueryPlanner struct {
	stitched *StitchedSchema
}

// NewStitchingQueryPlanner creates a new stitching query planner.
func NewStitchingQueryPlanner(schema *StitchedSchema) *StitchingQueryPlanner {
	return &StitchingQueryPlanner{stitched: schema}
}

// Plan creates an execution plan for a query.
func (p *StitchingQueryPlanner) Plan(query string) (*StitchingQueryPlan, error) {
	// Parse query and determine which upstreams to call
	plan := &StitchingQueryPlan{
		Steps: make([]StitchingPlanStep, 0),
	}

	// Group fields by upstream
	fieldsByUpstream := make(map[string][]string)

	// Simplified: in real implementation, would parse the query
	// and determine field to upstream mapping
	for typeName, typeDef := range p.stitched.Types {
		for fieldName := range typeDef.Fields {
			upstream := typeDef.Upstream
			fieldsByUpstream[upstream] = append(fieldsByUpstream[upstream], typeName+"."+fieldName)
		}
	}

	// Create parallel fetch steps for independent upstreams
	for upstream, fields := range fieldsByUpstream {
		plan.Steps = append(plan.Steps, StitchingPlanStep{
			Type:     "fetch",
			Upstream: upstream,
			Fields:   fields,
		})
	}

	// Sort for deterministic plans
	sort.Slice(plan.Steps, func(i, j int) bool {
		return plan.Steps[i].Upstream < plan.Steps[j].Upstream
	})

	return plan, nil
}
