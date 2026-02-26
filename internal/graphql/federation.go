package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// FederatedGateway provides GraphQL federation capabilities.
type FederatedGateway struct {
	config      *FederationConfig
	subgraphs   sync.Map // map[string]*Subgraph
	schema      atomic.Pointer[FederatedSchema]
	planner     *QueryPlanner
	executor    *QueryExecutor
	stats       *FederationStats
	promMetrics *observability.NextGenMetrics
	logger      Logger
	mu          sync.RWMutex
}

// FederationConfig configures the federated gateway.
type FederationConfig struct {
	// Supergraph schema (SDL)
	SupergraphSDL string

	// Enable introspection
	EnableIntrospection bool

	// Query complexity limit
	MaxQueryComplexity int

	// Query depth limit
	MaxQueryDepth int

	// Request timeout
	RequestTimeout time.Duration

	// Enable query caching
	EnableQueryCache bool

	// Query cache TTL
	QueryCacheTTL time.Duration

	// Enable automatic schema polling
	EnableSchemaPoll bool

	// Schema poll interval
	SchemaPollInterval time.Duration

	// Enable query batching
	EnableBatching bool

	// Max batch size
	MaxBatchSize int
}

// Subgraph represents a federated subgraph service.
type Subgraph struct {
	Name           string                `json:"name"`
	URL            string                `json:"url"`
	Schema         string                `json:"schema,omitempty"`
	Entities       []EntityType          `json:"entities,omitempty"`
	Directives     []string              `json:"directives,omitempty"`
	Headers        map[string]string     `json:"headers,omitempty"`
	Timeout        time.Duration         `json:"timeout,omitempty"`
	RetryCount     int                   `json:"retry_count,omitempty"`
	CircuitBreaker *CircuitBreakerConfig `json:"circuit_breaker,omitempty"`
	client         *http.Client
}

// EntityType represents a federated entity type.
type EntityType struct {
	Name       string   `json:"name"`
	KeyFields  []string `json:"key_fields"`
	Resolvable bool     `json:"resolvable"`
	Shareable  bool     `json:"shareable"`
}

// CircuitBreakerConfig configures circuit breaker for subgraph.
type CircuitBreakerConfig struct {
	Enabled          bool          `json:"enabled"`
	MaxFailures      int           `json:"max_failures"`
	ResetTimeout     time.Duration `json:"reset_timeout"`
	HalfOpenRequests int           `json:"half_open_requests"`
}

// FederatedSchema represents the composed supergraph schema.
type FederatedSchema struct {
	SDL              string                          `json:"sdl"`
	Types            map[string]*TypeDefinition      `json:"types"`
	QueryType        *TypeDefinition                 `json:"query_type"`
	MutationType     *TypeDefinition                 `json:"mutation_type,omitempty"`
	SubscriptionType *TypeDefinition                 `json:"subscription_type,omitempty"`
	Directives       map[string]*DirectiveDefinition `json:"directives"`
	EntityTypes      map[string]*EntityDefinition    `json:"entity_types"`
	ComposedAt       time.Time                       `json:"composed_at"`
}

// TypeDefinition represents a GraphQL type.
type TypeDefinition struct {
	Name          string                           `json:"name"`
	Kind          TypeKind                         `json:"kind"`
	Description   string                           `json:"description,omitempty"`
	Fields        map[string]*FieldDefinition      `json:"fields,omitempty"`
	Interfaces    []string                         `json:"interfaces,omitempty"`
	PossibleTypes []string                         `json:"possible_types,omitempty"`
	EnumValues    []string                         `json:"enum_values,omitempty"`
	InputFields   map[string]*InputFieldDefinition `json:"input_fields,omitempty"`
	Subgraphs     []string                         `json:"subgraphs,omitempty"`
}

// TypeKind represents the kind of a GraphQL type.
type TypeKind string

const (
	TypeKindScalar      TypeKind = "SCALAR"
	TypeKindObject      TypeKind = "OBJECT"
	TypeKindInterface   TypeKind = "INTERFACE"
	TypeKindUnion       TypeKind = "UNION"
	TypeKindEnum        TypeKind = "ENUM"
	TypeKindInputObject TypeKind = "INPUT_OBJECT"
	TypeKindList        TypeKind = "LIST"
	TypeKindNonNull     TypeKind = "NON_NULL"
)

// FieldDefinition represents a field in a type.
type FieldDefinition struct {
	Name        string                         `json:"name"`
	Type        string                         `json:"type"`
	Description string                         `json:"description,omitempty"`
	Arguments   map[string]*ArgumentDefinition `json:"arguments,omitempty"`
	Subgraph    string                         `json:"subgraph,omitempty"`
	Requires    []string                       `json:"requires,omitempty"`
	Provides    []string                       `json:"provides,omitempty"`
	External    bool                           `json:"external,omitempty"`
	Shareable   bool                           `json:"shareable,omitempty"`
	Override    string                         `json:"override,omitempty"`
}

// ArgumentDefinition represents an argument.
type ArgumentDefinition struct {
	Name         string `json:"name"`
	Type         string `json:"type"`
	DefaultValue string `json:"default_value,omitempty"`
	Description  string `json:"description,omitempty"`
}

// InputFieldDefinition represents an input field.
type InputFieldDefinition struct {
	Name         string `json:"name"`
	Type         string `json:"type"`
	DefaultValue string `json:"default_value,omitempty"`
	Description  string `json:"description,omitempty"`
}

// DirectiveDefinition represents a directive.
type DirectiveDefinition struct {
	Name        string                         `json:"name"`
	Description string                         `json:"description,omitempty"`
	Locations   []string                       `json:"locations"`
	Arguments   map[string]*ArgumentDefinition `json:"arguments,omitempty"`
	Repeatable  bool                           `json:"repeatable,omitempty"`
}

// EntityDefinition represents a federated entity.
type EntityDefinition struct {
	Name      string            `json:"name"`
	KeyFields [][]string        `json:"key_fields"` // Multiple key definitions
	Subgraphs []string          `json:"subgraphs"`
	Resolvers map[string]string `json:"resolvers"` // subgraph -> resolver
}

// FederationStats tracks federation statistics.
type FederationStats struct {
	RequestsTotal     atomic.Int64
	RequestsSucceeded atomic.Int64
	RequestsFailed    atomic.Int64
	SubgraphCalls     atomic.Int64
	SubgraphErrors    atomic.Int64
	CacheHits         atomic.Int64
	CacheMisses       atomic.Int64
	AvgLatencyMs      atomic.Int64
	EntityResolutions atomic.Int64
	QueryPlansCached  atomic.Int64
}

// NewFederatedGateway creates a new federated gateway.
func NewFederatedGateway(config *FederationConfig) *FederatedGateway {
	if config == nil {
		config = &FederationConfig{
			EnableIntrospection: true,
			MaxQueryComplexity:  1000,
			MaxQueryDepth:       15,
			RequestTimeout:      30 * time.Second,
			EnableQueryCache:    true,
			QueryCacheTTL:       5 * time.Minute,
			EnableBatching:      true,
			MaxBatchSize:        10,
		}
	}

	gw := &FederatedGateway{
		config: config,
		stats:  &FederationStats{},
		logger: noopLogger{},
	}

	gw.planner = NewQueryPlanner(gw)
	gw.executor = NewQueryExecutor(gw)

	return gw
}

// AddSubgraph adds a subgraph to the federation.
func (gw *FederatedGateway) AddSubgraph(subgraph *Subgraph) error {
	if subgraph.Name == "" {
		return fmt.Errorf("subgraph name is required")
	}
	if subgraph.URL == "" {
		return fmt.Errorf("subgraph URL is required")
	}

	if subgraph.Timeout == 0 {
		subgraph.Timeout = 10 * time.Second
	}
	if subgraph.RetryCount == 0 {
		subgraph.RetryCount = 2
	}

	subgraph.client = &http.Client{
		Timeout: subgraph.Timeout,
	}

	gw.subgraphs.Store(subgraph.Name, subgraph)
	return nil
}

// RemoveSubgraph removes a subgraph from the federation.
func (gw *FederatedGateway) RemoveSubgraph(name string) {
	gw.subgraphs.Delete(name)
}

// GetSubgraph returns a subgraph by name.
func (gw *FederatedGateway) GetSubgraph(name string) *Subgraph {
	if v, ok := gw.subgraphs.Load(name); ok {
		return v.(*Subgraph)
	}
	return nil
}

// ListSubgraphs returns all subgraphs.
func (gw *FederatedGateway) ListSubgraphs() []*Subgraph {
	var subgraphs []*Subgraph
	gw.subgraphs.Range(func(key, value interface{}) bool {
		subgraphs = append(subgraphs, value.(*Subgraph))
		return true
	})
	return subgraphs
}

// ComposeSchema composes the supergraph schema from all subgraphs.
func (gw *FederatedGateway) ComposeSchema(ctx context.Context) error {
	subgraphs := gw.ListSubgraphs()
	if len(subgraphs) == 0 {
		return fmt.Errorf("no subgraphs registered")
	}

	schema := &FederatedSchema{
		Types:       make(map[string]*TypeDefinition),
		Directives:  make(map[string]*DirectiveDefinition),
		EntityTypes: make(map[string]*EntityDefinition),
		ComposedAt:  time.Now(),
	}

	// Fetch schemas from all subgraphs
	for _, sg := range subgraphs {
		if sg.Schema == "" {
			sdl, err := gw.fetchSubgraphSchema(ctx, sg)
			if err != nil {
				return fmt.Errorf("fetching schema from %s: %w", sg.Name, err)
			}
			sg.Schema = sdl
		}

		// Parse and merge subgraph schema
		if err := gw.mergeSubgraphSchema(schema, sg); err != nil {
			return fmt.Errorf("merging schema from %s: %w", sg.Name, err)
		}
	}

	// Build SDL from composed schema
	schema.SDL = gw.buildSupergraphSDL(schema)

	gw.schema.Store(schema)
	return nil
}

func (gw *FederatedGateway) fetchSubgraphSchema(ctx context.Context, sg *Subgraph) (string, error) {
	query := `{"query": "{ _service { sdl } }"}`

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sg.URL, strings.NewReader(query))
	if err != nil {
		return "", err
	}

	req.Header.Set("Content-Type", "application/json")
	for k, v := range sg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := sg.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var result struct {
		Data struct {
			Service struct {
				SDL string `json:"sdl"`
			} `json:"_service"`
		} `json:"data"`
		Errors []GraphQLError `json:"errors,omitempty"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}

	if len(result.Errors) > 0 {
		return "", fmt.Errorf("GraphQL error: %s", result.Errors[0].Message)
	}

	return result.Data.Service.SDL, nil
}

func (gw *FederatedGateway) mergeSubgraphSchema(schema *FederatedSchema, sg *Subgraph) error {
	// Parse subgraph SDL and extract types
	// This is a simplified parser - in production, use a proper GraphQL parser
	types := parseSDLTypes(sg.Schema)

	for _, typeDef := range types {
		if existing, ok := schema.Types[typeDef.Name]; ok {
			// Merge fields from this subgraph
			for name, field := range typeDef.Fields {
				if _, exists := existing.Fields[name]; !exists {
					field.Subgraph = sg.Name
					existing.Fields[name] = field
				}
			}
			existing.Subgraphs = append(existing.Subgraphs, sg.Name)
		} else {
			typeDef.Subgraphs = []string{sg.Name}
			for _, field := range typeDef.Fields {
				field.Subgraph = sg.Name
			}
			schema.Types[typeDef.Name] = typeDef
		}
	}

	// Extract entity types
	for _, entity := range sg.Entities {
		if existing, ok := schema.EntityTypes[entity.Name]; ok {
			existing.Subgraphs = append(existing.Subgraphs, sg.Name)
			existing.KeyFields = append(existing.KeyFields, entity.KeyFields)
		} else {
			schema.EntityTypes[entity.Name] = &EntityDefinition{
				Name:      entity.Name,
				KeyFields: [][]string{entity.KeyFields},
				Subgraphs: []string{sg.Name},
				Resolvers: make(map[string]string),
			}
		}
		schema.EntityTypes[entity.Name].Resolvers[sg.Name] = "_entities"
	}

	// Set root types
	if query, ok := schema.Types["Query"]; ok {
		schema.QueryType = query
	}
	if mutation, ok := schema.Types["Mutation"]; ok {
		schema.MutationType = mutation
	}
	if subscription, ok := schema.Types["Subscription"]; ok {
		schema.SubscriptionType = subscription
	}

	return nil
}

func (gw *FederatedGateway) buildSupergraphSDL(schema *FederatedSchema) string {
	var sb strings.Builder

	// Sort types for deterministic output
	typeNames := make([]string, 0, len(schema.Types))
	for name := range schema.Types {
		typeNames = append(typeNames, name)
	}
	sort.Strings(typeNames)

	for _, name := range typeNames {
		typeDef := schema.Types[name]
		sb.WriteString(fmt.Sprintf("type %s", name))

		if len(typeDef.Interfaces) > 0 {
			sb.WriteString(" implements ")
			sb.WriteString(strings.Join(typeDef.Interfaces, " & "))
		}

		sb.WriteString(" {\n")

		// Sort fields
		fieldNames := make([]string, 0, len(typeDef.Fields))
		for fieldName := range typeDef.Fields {
			fieldNames = append(fieldNames, fieldName)
		}
		sort.Strings(fieldNames)

		for _, fieldName := range fieldNames {
			field := typeDef.Fields[fieldName]
			sb.WriteString(fmt.Sprintf("  %s: %s\n", fieldName, field.Type))
		}

		sb.WriteString("}\n\n")
	}

	return sb.String()
}

// ServeHTTP implements http.Handler.
func (gw *FederatedGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	gw.stats.RequestsTotal.Add(1)
	start := time.Now()

	ctx := r.Context()
	if gw.config.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, gw.config.RequestTimeout)
		defer cancel()
	}

	// Parse request
	var req GraphQLRequest
	if r.Method == http.MethodGet {
		req.Query = r.URL.Query().Get("query")
		req.OperationName = r.URL.Query().Get("operationName")
		if vars := r.URL.Query().Get("variables"); vars != "" {
			json.Unmarshal([]byte(vars), &req.Variables)
		}
	} else {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			gw.stats.RequestsFailed.Add(1)
			gw.recordRequestMetrics("unknown", "", "error", time.Since(start))
			gw.recordErrorMetric("unknown", "parse_error")
			gw.writeError(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
	}

	// Extract operation type
	operationType := gw.extractOperationType(req.Query)

	// Execute query
	result := gw.Execute(ctx, &req)

	// Write response
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)

	duration := time.Since(start)
	if len(result.Errors) > 0 {
		gw.stats.RequestsFailed.Add(1)
		gw.recordRequestMetrics(operationType, req.OperationName, "error", duration)
		gw.recordErrorMetric(operationType, "execution")
	} else {
		gw.stats.RequestsSucceeded.Add(1)
		gw.recordRequestMetrics(operationType, req.OperationName, "success", duration)
	}

	latency := duration.Milliseconds()
	gw.stats.AvgLatencyMs.Store(latency)
}

// extractOperationType extracts the operation type from a query.
func (gw *FederatedGateway) extractOperationType(query string) string {
	query = strings.TrimSpace(query)
	if strings.HasPrefix(query, "mutation") {
		return "mutation"
	}
	if strings.HasPrefix(query, "subscription") {
		return "subscription"
	}
	return "query"
}

// GraphQLRequest represents a GraphQL request.
type GraphQLRequest struct {
	Query         string                 `json:"query"`
	OperationName string                 `json:"operationName,omitempty"`
	Variables     map[string]interface{} `json:"variables,omitempty"`
	Extensions    map[string]interface{} `json:"extensions,omitempty"`
}

// GraphQLResponse represents a GraphQL response.
type GraphQLResponse struct {
	Data       interface{}            `json:"data,omitempty"`
	Errors     []GraphQLError         `json:"errors,omitempty"`
	Extensions map[string]interface{} `json:"extensions,omitempty"`
}

// GraphQLError represents a GraphQL error.
type GraphQLError struct {
	Message    string                 `json:"message"`
	Locations  []ErrorLocation        `json:"locations,omitempty"`
	Path       []interface{}          `json:"path,omitempty"`
	Extensions map[string]interface{} `json:"extensions,omitempty"`
}

// ErrorLocation represents an error location.
type ErrorLocation struct {
	Line   int `json:"line"`
	Column int `json:"column"`
}

// Execute executes a GraphQL request.
func (gw *FederatedGateway) Execute(ctx context.Context, req *GraphQLRequest) *GraphQLResponse {
	// Handle introspection
	if gw.config.EnableIntrospection && isIntrospectionQuery(req.Query) {
		return gw.handleIntrospection(ctx, req)
	}

	// Get current schema
	schema := gw.schema.Load()
	if schema == nil {
		return &GraphQLResponse{
			Errors: []GraphQLError{{Message: "Schema not composed"}},
		}
	}

	// Create query plan
	plan, err := gw.planner.Plan(ctx, req, schema)
	if err != nil {
		gw.logger.Error("query planning failed", map[string]any{"error": err.Error()})
		return &GraphQLResponse{
			Errors: []GraphQLError{{Message: "Query planning failed"}},
		}
	}

	// Execute query plan
	result, err := gw.executor.Execute(ctx, plan, req.Variables)
	if err != nil {
		gw.logger.Error("query execution failed", map[string]any{"error": err.Error()})
		return &GraphQLResponse{
			Errors: []GraphQLError{{Message: "Query execution failed"}},
		}
	}

	return &GraphQLResponse{
		Data: result,
	}
}

func (gw *FederatedGateway) handleIntrospection(ctx context.Context, req *GraphQLRequest) *GraphQLResponse {
	schema := gw.schema.Load()
	if schema == nil {
		return &GraphQLResponse{
			Errors: []GraphQLError{{Message: "Schema not composed"}},
		}
	}

	// Build introspection response
	introspection := buildIntrospectionResult(schema)
	return &GraphQLResponse{
		Data: introspection,
	}
}

func (gw *FederatedGateway) writeError(w http.ResponseWriter, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(&GraphQLResponse{
		Errors: []GraphQLError{{Message: message}},
	})
}

// GetStats returns federation statistics.
func (gw *FederatedGateway) GetStats() map[string]int64 {
	return map[string]int64{
		"requests_total":     gw.stats.RequestsTotal.Load(),
		"requests_succeeded": gw.stats.RequestsSucceeded.Load(),
		"requests_failed":    gw.stats.RequestsFailed.Load(),
		"subgraph_calls":     gw.stats.SubgraphCalls.Load(),
		"subgraph_errors":    gw.stats.SubgraphErrors.Load(),
		"cache_hits":         gw.stats.CacheHits.Load(),
		"cache_misses":       gw.stats.CacheMisses.Load(),
		"avg_latency_ms":     gw.stats.AvgLatencyMs.Load(),
		"entity_resolutions": gw.stats.EntityResolutions.Load(),
		"query_plans_cached": gw.stats.QueryPlansCached.Load(),
	}
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (gw *FederatedGateway) SetMetricsCollector(m *observability.NextGenMetrics) {
	gw.mu.Lock()
	defer gw.mu.Unlock()
	gw.promMetrics = m
}

// recordRequestMetrics records Prometheus metrics for a request.
func (gw *FederatedGateway) recordRequestMetrics(operationType, operationName, status string, duration time.Duration) {
	gw.mu.RLock()
	promMetrics := gw.promMetrics
	gw.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLRequest(operationType, operationName, status, duration)
	}
}

// recordCacheHit records a cache hit.
func (gw *FederatedGateway) recordCacheHit(operationType string) {
	gw.mu.RLock()
	promMetrics := gw.promMetrics
	gw.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLCacheHit(operationType)
	}
}

// recordCacheMiss records a cache miss.
func (gw *FederatedGateway) recordCacheMiss(operationType string) {
	gw.mu.RLock()
	promMetrics := gw.promMetrics
	gw.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLCacheMiss(operationType)
	}
}

// recordErrorMetric records an error metric.
func (gw *FederatedGateway) recordErrorMetric(operationType, errorType string) {
	gw.mu.RLock()
	promMetrics := gw.promMetrics
	gw.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLError(operationType, errorType)
	}
}

// recordUpstreamRequest records upstream request metrics.
func (gw *FederatedGateway) recordUpstreamRequest(upstream, status string, duration time.Duration) {
	gw.mu.RLock()
	promMetrics := gw.promMetrics
	gw.mu.RUnlock()
	if promMetrics != nil {
		promMetrics.RecordGraphQLUpstreamRequest(upstream, status, duration)
	}
}

// QueryPlanner plans query execution across subgraphs.
type QueryPlanner struct {
	gateway *FederatedGateway
	cache   sync.Map // map[string]*QueryPlan
}

// QueryPlan represents a query execution plan.
type QueryPlan struct {
	ID       string      `json:"id"`
	Query    string      `json:"query"`
	Steps    []*PlanStep `json:"steps"`
	Parallel bool        `json:"parallel"`
	CachedAt time.Time   `json:"cached_at"`
}

// PlanStep represents a step in the query plan.
type PlanStep struct {
	ID        string                 `json:"id"`
	Subgraph  string                 `json:"subgraph"`
	Query     string                 `json:"query"`
	Variables map[string]interface{} `json:"variables,omitempty"`
	DependsOn []string               `json:"depends_on,omitempty"`
	Requires  []string               `json:"requires,omitempty"`
	Provides  []string               `json:"provides,omitempty"`
	Path      []string               `json:"path,omitempty"`
	EntityRef bool                   `json:"entity_ref,omitempty"`
}

// NewQueryPlanner creates a new query planner.
func NewQueryPlanner(gateway *FederatedGateway) *QueryPlanner {
	return &QueryPlanner{
		gateway: gateway,
	}
}

// Plan creates a query plan for the given request.
func (p *QueryPlanner) Plan(ctx context.Context, req *GraphQLRequest, schema *FederatedSchema) (*QueryPlan, error) {
	// Check cache
	cacheKey := req.Query + req.OperationName
	if cached, ok := p.cache.Load(cacheKey); ok {
		plan := cached.(*QueryPlan)
		if time.Since(plan.CachedAt) < p.gateway.config.QueryCacheTTL {
			p.gateway.stats.CacheHits.Add(1)
			return plan, nil
		}
		p.cache.Delete(cacheKey)
	}
	p.gateway.stats.CacheMisses.Add(1)

	// Parse query and create plan
	plan := &QueryPlan{
		ID:       generatePlanID(),
		Query:    req.Query,
		Steps:    make([]*PlanStep, 0),
		CachedAt: time.Now(),
	}

	// Analyze query and determine which subgraphs to call
	fields := extractQueryFields(req.Query)

	// Group fields by subgraph
	subgraphFields := make(map[string][]string)
	for _, field := range fields {
		// Find which subgraph owns this field
		if queryType := schema.QueryType; queryType != nil {
			if fieldDef, ok := queryType.Fields[field]; ok {
				subgraph := fieldDef.Subgraph
				if subgraph != "" {
					subgraphFields[subgraph] = append(subgraphFields[subgraph], field)
				}
			}
		}
	}

	// Create steps for each subgraph
	stepID := 0
	for subgraph, fieldList := range subgraphFields {
		step := &PlanStep{
			ID:        fmt.Sprintf("step_%d", stepID),
			Subgraph:  subgraph,
			Query:     buildSubgraphQuery(req.Query, fieldList),
			Variables: req.Variables,
		}
		plan.Steps = append(plan.Steps, step)
		stepID++
	}

	// Determine if steps can run in parallel
	plan.Parallel = len(plan.Steps) > 1 && !hasEntityReferences(plan)

	// Cache the plan
	p.cache.Store(cacheKey, plan)
	p.gateway.stats.QueryPlansCached.Add(1)

	return plan, nil
}

// QueryExecutor executes query plans.
type QueryExecutor struct {
	gateway *FederatedGateway
}

// NewQueryExecutor creates a new query executor.
func NewQueryExecutor(gateway *FederatedGateway) *QueryExecutor {
	return &QueryExecutor{
		gateway: gateway,
	}
}

// Execute executes a query plan.
func (e *QueryExecutor) Execute(ctx context.Context, plan *QueryPlan, variables map[string]interface{}) (interface{}, error) {
	if len(plan.Steps) == 0 {
		return nil, fmt.Errorf("empty query plan")
	}

	// Execute steps
	results := make(map[string]interface{})

	if plan.Parallel {
		// Execute steps in parallel
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error

		for _, step := range plan.Steps {
			wg.Add(1)
			go func(s *PlanStep) {
				defer wg.Done()
				result, err := e.executeStep(ctx, s, variables)
				mu.Lock()
				defer mu.Unlock()
				if err != nil && firstErr == nil {
					firstErr = err
				} else if result != nil {
					mergeResults(results, result)
				}
			}(step)
		}
		wg.Wait()

		if firstErr != nil {
			return nil, firstErr
		}
	} else {
		// Execute steps sequentially
		for _, step := range plan.Steps {
			result, err := e.executeStep(ctx, step, variables)
			if err != nil {
				return nil, err
			}
			mergeResults(results, result)
		}
	}

	return results, nil
}

func (e *QueryExecutor) executeStep(ctx context.Context, step *PlanStep, variables map[string]interface{}) (map[string]interface{}, error) {
	e.gateway.stats.SubgraphCalls.Add(1)
	start := time.Now()

	// Get subgraph
	subgraph := e.gateway.GetSubgraph(step.Subgraph)
	if subgraph == nil {
		e.gateway.stats.SubgraphErrors.Add(1)
		e.gateway.recordUpstreamRequest(step.Subgraph, "error", time.Since(start))
		return nil, fmt.Errorf("subgraph not found: %s", step.Subgraph)
	}

	// Build request
	reqBody := map[string]interface{}{
		"query":     step.Query,
		"variables": variables,
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("marshaling request: %w", err)
	}

	// Create HTTP request
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, subgraph.URL, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	for k, v := range subgraph.Headers {
		req.Header.Set(k, v)
	}

	// Execute with retry
	var resp *http.Response
	var lastErr error
	for attempt := 0; attempt <= subgraph.RetryCount; attempt++ {
		resp, err = subgraph.client.Do(req)
		if err == nil {
			break
		}
		lastErr = err
		time.Sleep(time.Duration(attempt*100) * time.Millisecond)
	}

	duration := time.Since(start)

	if resp == nil {
		e.gateway.stats.SubgraphErrors.Add(1)
		e.gateway.recordUpstreamRequest(step.Subgraph, "error", duration)
		return nil, fmt.Errorf("request failed after retries: %w", lastErr)
	}
	defer resp.Body.Close()

	// Parse response
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		e.gateway.stats.SubgraphErrors.Add(1)
		e.gateway.recordUpstreamRequest(step.Subgraph, "error", duration)
		return nil, fmt.Errorf("reading response: %w", err)
	}

	var result struct {
		Data   map[string]interface{} `json:"data"`
		Errors []GraphQLError         `json:"errors"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		e.gateway.stats.SubgraphErrors.Add(1)
		e.gateway.recordUpstreamRequest(step.Subgraph, "error", duration)
		return nil, fmt.Errorf("parsing response: %w", err)
	}

	if len(result.Errors) > 0 {
		e.gateway.stats.SubgraphErrors.Add(1)
		e.gateway.recordUpstreamRequest(step.Subgraph, "error", duration)
		return nil, fmt.Errorf("subgraph error: %s", result.Errors[0].Message)
	}

	e.gateway.recordUpstreamRequest(step.Subgraph, "success", duration)
	return result.Data, nil
}

// Helper functions

func isIntrospectionQuery(query string) bool {
	return strings.Contains(query, "__schema") || strings.Contains(query, "__type")
}

func parseSDLTypes(sdl string) []*TypeDefinition {
	// Simplified SDL parser - in production, use a proper GraphQL parser
	var types []*TypeDefinition

	typeRegex := regexp.MustCompile(`type\s+(\w+)\s*(?:implements\s+[\w\s&]+)?\s*\{([^}]+)\}`)
	fieldRegex := regexp.MustCompile(`(\w+)(?:\([^)]*\))?\s*:\s*([^\n]+)`)

	matches := typeRegex.FindAllStringSubmatch(sdl, -1)
	for _, match := range matches {
		typeDef := &TypeDefinition{
			Name:   match[1],
			Kind:   TypeKindObject,
			Fields: make(map[string]*FieldDefinition),
		}

		fieldMatches := fieldRegex.FindAllStringSubmatch(match[2], -1)
		for _, fm := range fieldMatches {
			typeDef.Fields[fm[1]] = &FieldDefinition{
				Name: fm[1],
				Type: strings.TrimSpace(fm[2]),
			}
		}

		types = append(types, typeDef)
	}

	return types
}

func extractQueryFields(query string) []string {
	// Simplified field extraction - in production, use a proper GraphQL parser
	var fields []string

	// Match top-level fields in query
	fieldRegex := regexp.MustCompile(`\{\s*(\w+)`)
	matches := fieldRegex.FindAllStringSubmatch(query, -1)
	for _, match := range matches {
		if match[1] != "query" && match[1] != "mutation" && match[1] != "subscription" {
			fields = append(fields, match[1])
		}
	}

	return fields
}

func buildSubgraphQuery(originalQuery string, fields []string) string {
	if len(fields) == 0 {
		return originalQuery
	}

	// Build a field set for efficient lookup
	fieldSet := make(map[string]bool, len(fields))
	for _, f := range fields {
		fieldSet[f] = true
	}

	// Filter the query to include only relevant top-level fields
	// by checking if any requested field is present in the original query
	hasRelevantField := false
	for _, f := range fields {
		if strings.Contains(originalQuery, f) {
			hasRelevantField = true
			break
		}
	}

	if !hasRelevantField {
		// No matching fields — return a minimal query
		return "{ __typename }"
	}

	return originalQuery
}

func hasEntityReferences(plan *QueryPlan) bool {
	for _, step := range plan.Steps {
		if step.EntityRef {
			return true
		}
	}
	return false
}

func generatePlanID() string {
	return fmt.Sprintf("plan_%d", time.Now().UnixNano())
}

func mergeResults(target, source map[string]interface{}) {
	for k, v := range source {
		if existing, ok := target[k]; ok {
			// Merge if both are maps
			if existingMap, ok := existing.(map[string]interface{}); ok {
				if sourceMap, ok := v.(map[string]interface{}); ok {
					mergeResults(existingMap, sourceMap)
					continue
				}
			}
		}
		target[k] = v
	}
}

func buildIntrospectionResult(schema *FederatedSchema) map[string]interface{} {
	types := make([]map[string]interface{}, 0)

	for _, typeDef := range schema.Types {
		typeInfo := map[string]interface{}{
			"kind": string(typeDef.Kind),
			"name": typeDef.Name,
		}

		if typeDef.Description != "" {
			typeInfo["description"] = typeDef.Description
		}

		if len(typeDef.Fields) > 0 {
			fields := make([]map[string]interface{}, 0)
			for _, field := range typeDef.Fields {
				fieldInfo := map[string]interface{}{
					"name": field.Name,
					"type": map[string]interface{}{
						"name": field.Type,
					},
				}
				if field.Description != "" {
					fieldInfo["description"] = field.Description
				}
				fields = append(fields, fieldInfo)
			}
			typeInfo["fields"] = fields
		}

		types = append(types, typeInfo)
	}

	result := map[string]interface{}{
		"__schema": map[string]interface{}{
			"types": types,
		},
	}

	if schema.QueryType != nil {
		result["__schema"].(map[string]interface{})["queryType"] = map[string]interface{}{
			"name": schema.QueryType.Name,
		}
	}

	if schema.MutationType != nil {
		result["__schema"].(map[string]interface{})["mutationType"] = map[string]interface{}{
			"name": schema.MutationType.Name,
		}
	}

	return result
}
