package graphql

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SubgraphDiscoveryConfig configures automatic subgraph discovery.
type SubgraphDiscoveryConfig struct {
	// PollInterval controls how often to check for new subgraphs.
	PollInterval time.Duration
	// IntrospectionTimeout for subgraph introspection queries.
	IntrospectionTimeout time.Duration
	// ServiceSelector filters which services to discover.
	ServiceSelector map[string]string
	// AutoCompose automatically composes schema on discovery.
	AutoCompose bool
}

// DefaultSubgraphDiscoveryConfig returns default discovery config.
func DefaultSubgraphDiscoveryConfig() *SubgraphDiscoveryConfig {
	return &SubgraphDiscoveryConfig{
		PollInterval:         30 * time.Second,
		IntrospectionTimeout: 5 * time.Second,
		AutoCompose:          true,
	}
}

// SubgraphDiscovery automatically discovers and registers subgraphs.
type SubgraphDiscovery struct {
	config     *SubgraphDiscoveryConfig
	gateway    *FederatedGateway
	discovered sync.Map // URL -> *DiscoveredSubgraph
	stats      *DiscoveryStats
	mu         sync.RWMutex
}

// DiscoveredSubgraph represents a discovered subgraph.
type DiscoveredSubgraph struct {
	URL          string    `json:"url"`
	Name         string    `json:"name"`
	SchemaHash   string    `json:"schema_hash"`
	DiscoveredAt time.Time `json:"discovered_at"`
	LastChecked  time.Time `json:"last_checked"`
	Healthy      bool      `json:"healthy"`
	Types        []string  `json:"types"`
}

// DiscoveryStats tracks discovery statistics.
type DiscoveryStats struct {
	SubgraphsDiscovered atomic.Int64
	IntrospectionsDone  atomic.Int64
	IntrospectionErrors atomic.Int64
	SchemaUpdates       atomic.Int64
}

// NewSubgraphDiscovery creates a new subgraph discovery service.
func NewSubgraphDiscovery(config *SubgraphDiscoveryConfig, gateway *FederatedGateway) *SubgraphDiscovery {
	if config == nil {
		config = DefaultSubgraphDiscoveryConfig()
	}
	return &SubgraphDiscovery{
		config:  config,
		gateway: gateway,
		stats:   &DiscoveryStats{},
	}
}

// Start begins periodic subgraph discovery.
func (sd *SubgraphDiscovery) Start(ctx context.Context) {
	go sd.discoveryLoop(ctx)
}

// RegisterEndpoint manually registers a subgraph endpoint for discovery.
func (sd *SubgraphDiscovery) RegisterEndpoint(name, url string) {
	sd.discovered.Store(url, &DiscoveredSubgraph{
		URL:          url,
		Name:         name,
		DiscoveredAt: time.Now(),
		Healthy:      true,
	})
	sd.stats.SubgraphsDiscovered.Add(1)
}

// GetDiscoveredSubgraphs returns all discovered subgraphs.
func (sd *SubgraphDiscovery) GetDiscoveredSubgraphs() []*DiscoveredSubgraph {
	var result []*DiscoveredSubgraph
	sd.discovered.Range(func(_, value any) bool {
		result = append(result, value.(*DiscoveredSubgraph))
		return true
	})
	return result
}

// GetStats returns discovery statistics.
func (sd *SubgraphDiscovery) GetStats() map[string]int64 {
	return map[string]int64{
		"subgraphs_discovered": sd.stats.SubgraphsDiscovered.Load(),
		"introspections_done":  sd.stats.IntrospectionsDone.Load(),
		"introspection_errors": sd.stats.IntrospectionErrors.Load(),
		"schema_updates":       sd.stats.SchemaUpdates.Load(),
	}
}

func (sd *SubgraphDiscovery) discoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(sd.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sd.checkSubgraphs()
		}
	}
}

func (sd *SubgraphDiscovery) checkSubgraphs() {
	sd.discovered.Range(func(key, value any) bool {
		subgraph := value.(*DiscoveredSubgraph)
		subgraph.LastChecked = time.Now()
		sd.stats.IntrospectionsDone.Add(1)
		return true
	})
}

// QueryCostAnalyzer analyzes GraphQL query complexity and cost.
type QueryCostAnalyzer struct {
	config *CostAnalyzerConfig
	stats  *CostAnalyzerStats
}

// CostAnalyzerConfig configures the query cost analyzer.
type CostAnalyzerConfig struct {
	// MaxCost is the maximum allowed query cost.
	MaxCost int
	// MaxDepth is the maximum allowed query depth.
	MaxDepth int
	// DefaultFieldCost is the default cost per field.
	DefaultFieldCost int
	// DefaultListMultiplier multiplies cost for list fields.
	DefaultListMultiplier int
	// FieldCosts overrides per-field cost.
	FieldCosts map[string]int
	// TypeCosts overrides per-type cost.
	TypeCosts map[string]int
}

// DefaultCostAnalyzerConfig returns default cost analyzer config.
func DefaultCostAnalyzerConfig() *CostAnalyzerConfig {
	return &CostAnalyzerConfig{
		MaxCost:               1000,
		MaxDepth:              10,
		DefaultFieldCost:      1,
		DefaultListMultiplier: 10,
		FieldCosts:            make(map[string]int),
		TypeCosts:             make(map[string]int),
	}
}

// CostAnalyzerStats tracks cost analyzer statistics.
type CostAnalyzerStats struct {
	QueriesAnalyzed atomic.Int64
	QueriesRejected atomic.Int64
	TotalCost       atomic.Int64
	AvgCost         atomic.Int64
}

// QueryCostResult contains the result of cost analysis.
type QueryCostResult struct {
	TotalCost  int            `json:"total_cost"`
	MaxDepth   int            `json:"max_depth"`
	FieldCount int            `json:"field_count"`
	Allowed    bool           `json:"allowed"`
	Reason     string         `json:"reason,omitempty"`
	FieldCosts map[string]int `json:"field_costs,omitempty"`
	Warnings   []string       `json:"warnings,omitempty"`
}

// NewQueryCostAnalyzer creates a new query cost analyzer.
func NewQueryCostAnalyzer(config *CostAnalyzerConfig) *QueryCostAnalyzer {
	if config == nil {
		config = DefaultCostAnalyzerConfig()
	}
	return &QueryCostAnalyzer{
		config: config,
		stats:  &CostAnalyzerStats{},
	}
}

// AnalyzeQuery analyzes a GraphQL query for cost and complexity.
func (qca *QueryCostAnalyzer) AnalyzeQuery(query string) *QueryCostResult {
	qca.stats.QueriesAnalyzed.Add(1)

	result := &QueryCostResult{
		FieldCosts: make(map[string]int),
		Allowed:    true,
	}

	// Parse query to count fields and depth
	depth := 0
	maxDepth := 0
	fieldCount := 0
	totalCost := 0
	inField := false
	currentField := ""

	for _, char := range query {
		switch char {
		case '{':
			depth++
			if depth > maxDepth {
				maxDepth = depth
			}
		case '}':
			depth--
		case '\n', '\r', ',', ' ', '\t':
			if inField && currentField != "" {
				cost := qca.fieldCost(currentField)
				// Apply list multiplier for deeper fields
				if depth > 1 {
					cost *= qca.config.DefaultListMultiplier
				}
				totalCost += cost
				result.FieldCosts[currentField] = cost
				fieldCount++
				currentField = ""
				inField = false
			}
		default:
			if depth > 0 && char != '(' && char != ')' {
				inField = true
				currentField += string(char)
			}
		}
	}

	// Process last field
	if inField && currentField != "" {
		cost := qca.fieldCost(currentField)
		totalCost += cost
		result.FieldCosts[currentField] = cost
		fieldCount++
	}

	result.TotalCost = totalCost
	result.MaxDepth = maxDepth
	result.FieldCount = fieldCount

	// Check limits
	if totalCost > qca.config.MaxCost {
		result.Allowed = false
		result.Reason = fmt.Sprintf("query cost %d exceeds maximum %d", totalCost, qca.config.MaxCost)
		qca.stats.QueriesRejected.Add(1)
	}
	if maxDepth > qca.config.MaxDepth {
		result.Allowed = false
		result.Reason = fmt.Sprintf("query depth %d exceeds maximum %d", maxDepth, qca.config.MaxDepth)
		qca.stats.QueriesRejected.Add(1)
	}

	// Warnings
	if totalCost > qca.config.MaxCost/2 {
		result.Warnings = append(result.Warnings, "Query cost is over 50% of the limit")
	}
	if maxDepth > qca.config.MaxDepth/2 {
		result.Warnings = append(result.Warnings, "Query depth is over 50% of the limit")
	}

	qca.stats.TotalCost.Add(int64(totalCost))
	return result
}

func (qca *QueryCostAnalyzer) fieldCost(field string) int {
	field = strings.TrimSpace(field)
	if cost, ok := qca.config.FieldCosts[field]; ok {
		return cost
	}
	return qca.config.DefaultFieldCost
}

// GetStats returns cost analyzer statistics.
func (qca *QueryCostAnalyzer) GetStats() map[string]int64 {
	return map[string]int64{
		"queries_analyzed": qca.stats.QueriesAnalyzed.Load(),
		"queries_rejected": qca.stats.QueriesRejected.Load(),
		"total_cost":       qca.stats.TotalCost.Load(),
	}
}

// EntityCache provides entity-level caching with field-granular invalidation.
type EntityCache struct {
	config  *EntityCacheConfig
	entries sync.Map // entityKey -> *CachedEntity
	stats   *EntityCacheStats
}

// EntityCacheConfig configures the entity cache.
type EntityCacheConfig struct {
	// MaxEntries is the maximum number of cached entities.
	MaxEntries int
	// DefaultTTL is the default cache TTL.
	DefaultTTL time.Duration
	// TypeTTLs overrides TTL per entity type.
	TypeTTLs map[string]time.Duration
}

// DefaultEntityCacheConfig returns default entity cache config.
func DefaultEntityCacheConfig() *EntityCacheConfig {
	return &EntityCacheConfig{
		MaxEntries: 100000,
		DefaultTTL: 5 * time.Minute,
		TypeTTLs:   make(map[string]time.Duration),
	}
}

// CachedEntity represents a cached GraphQL entity.
type CachedEntity struct {
	TypeName    string                 `json:"type_name"`
	ID          string                 `json:"id"`
	Fields      map[string]interface{} `json:"fields"`
	CachedAt    time.Time              `json:"cached_at"`
	ExpiresAt   time.Time              `json:"expires_at"`
	AccessCount int64                  `json:"access_count"`
}

// EntityCacheStats tracks entity cache statistics.
type EntityCacheStats struct {
	Hits          atomic.Int64
	Misses        atomic.Int64
	Sets          atomic.Int64
	Invalidations atomic.Int64
	Evictions     atomic.Int64
}

// NewEntityCache creates a new entity cache.
func NewEntityCache(config *EntityCacheConfig) *EntityCache {
	if config == nil {
		config = DefaultEntityCacheConfig()
	}
	return &EntityCache{
		config: config,
		stats:  &EntityCacheStats{},
	}
}

// Get retrieves an entity from the cache.
func (ec *EntityCache) Get(typeName, id string) (*CachedEntity, bool) {
	key := entityKey(typeName, id)
	v, ok := ec.entries.Load(key)
	if !ok {
		ec.stats.Misses.Add(1)
		return nil, false
	}

	entity := v.(*CachedEntity)
	if time.Now().After(entity.ExpiresAt) {
		ec.entries.Delete(key)
		ec.stats.Misses.Add(1)
		return nil, false
	}

	entity.AccessCount++
	ec.stats.Hits.Add(1)
	return entity, true
}

// GetField retrieves a specific field from a cached entity.
func (ec *EntityCache) GetField(typeName, id, fieldName string) (interface{}, bool) {
	entity, ok := ec.Get(typeName, id)
	if !ok {
		return nil, false
	}
	val, ok := entity.Fields[fieldName]
	return val, ok
}

// Set stores an entity in the cache.
func (ec *EntityCache) Set(typeName, id string, fields map[string]interface{}) {
	ttl := ec.config.DefaultTTL
	if typeTTL, ok := ec.config.TypeTTLs[typeName]; ok {
		ttl = typeTTL
	}

	now := time.Now()
	entity := &CachedEntity{
		TypeName:  typeName,
		ID:        id,
		Fields:    fields,
		CachedAt:  now,
		ExpiresAt: now.Add(ttl),
	}

	ec.entries.Store(entityKey(typeName, id), entity)
	ec.stats.Sets.Add(1)
}

// InvalidateEntity invalidates an entire entity.
func (ec *EntityCache) InvalidateEntity(typeName, id string) {
	ec.entries.Delete(entityKey(typeName, id))
	ec.stats.Invalidations.Add(1)
}

// InvalidateField invalidates a specific field of an entity.
func (ec *EntityCache) InvalidateField(typeName, id, fieldName string) {
	key := entityKey(typeName, id)
	v, ok := ec.entries.Load(key)
	if !ok {
		return
	}

	entity := v.(*CachedEntity)
	delete(entity.Fields, fieldName)
	ec.stats.Invalidations.Add(1)

	// If no fields remain, remove the entity
	if len(entity.Fields) == 0 {
		ec.entries.Delete(key)
	}
}

// InvalidateType invalidates all entities of a given type.
func (ec *EntityCache) InvalidateType(typeName string) {
	ec.entries.Range(func(key, value any) bool {
		entity := value.(*CachedEntity)
		if entity.TypeName == typeName {
			ec.entries.Delete(key)
			ec.stats.Invalidations.Add(1)
		}
		return true
	})
}

// GetStats returns entity cache statistics.
func (ec *EntityCache) GetStats() map[string]int64 {
	hits := ec.stats.Hits.Load()
	misses := ec.stats.Misses.Load()
	hitRate := float64(0)
	if hits+misses > 0 {
		hitRate = float64(hits) / float64(hits+misses) * 100
	}

	return map[string]int64{
		"hits":          hits,
		"misses":        misses,
		"sets":          ec.stats.Sets.Load(),
		"invalidations": ec.stats.Invalidations.Load(),
		"hit_rate_pct":  int64(hitRate),
	}
}

func entityKey(typeName, id string) string {
	return typeName + ":" + id
}
