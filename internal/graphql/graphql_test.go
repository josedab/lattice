package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewGateway(t *testing.T) {
	config := DefaultGatewayConfig()
	config.Upstreams = []UpstreamConfig{
		{Name: "users", URL: "http://users-service/graphql"},
		{Name: "posts", URL: "http://posts-service/graphql"},
	}

	gw, err := NewGateway(config)
	if err != nil {
		t.Fatalf("failed to create gateway: %v", err)
	}

	if len(gw.upstreams) != 2 {
		t.Errorf("expected 2 upstreams, got %d", len(gw.upstreams))
	}

	if gw.cache == nil {
		t.Error("cache should be enabled")
	}

	if gw.batcher == nil {
		t.Error("batcher should be enabled")
	}

	if gw.persisted == nil {
		t.Error("persisted queries should be enabled")
	}
}

func TestGateway_ValidateQuery(t *testing.T) {
	config := DefaultGatewayConfig()
	config.MaxQueryDepth = 5
	config.MaxQueryComplexity = 50
	config.EnableIntrospection = false

	gw, _ := NewGateway(config)

	tests := []struct {
		name    string
		query   string
		wantErr bool
	}{
		{
			name:    "simple valid query",
			query:   "{ users { id name } }",
			wantErr: false,
		},
		{
			name:    "too deep query",
			query:   "{ a { b { c { d { e { f { g } } } } } } }",
			wantErr: true,
		},
		{
			name:    "introspection disabled",
			query:   "{ __schema { types { name } } }",
			wantErr: true,
		},
		{
			name:    "__type introspection disabled",
			query:   "{ __type(name: \"User\") { name } }",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &GraphQLRequest{Query: tt.query}
			err := gw.validateQuery(req)
			if (err != nil) != tt.wantErr {
				t.Errorf("validateQuery() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestCalculateQueryDepth(t *testing.T) {
	tests := []struct {
		query string
		want  int
	}{
		{"{ user { id } }", 2},
		{"{ user { posts { comments { id } } } }", 4},
		{"{ a }", 1},
		{"{ a { b } c { d } }", 2},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			got := calculateQueryDepth(tt.query)
			if got != tt.want {
				t.Errorf("calculateQueryDepth() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestEstimateQueryComplexity(t *testing.T) {
	simple := "{ user { id } }"
	complex := "{ users { id name email posts { id title body comments { id text author { name } } } } }"

	simpleComplexity := estimateQueryComplexity(simple)
	complexComplexity := estimateQueryComplexity(complex)

	if complexComplexity <= simpleComplexity {
		t.Errorf("complex query should have higher complexity: simple=%d, complex=%d",
			simpleComplexity, complexComplexity)
	}
}

func TestQueryCache(t *testing.T) {
	cache := NewQueryCache(100 * time.Millisecond)

	// Set and get
	cache.Set("key1", []byte(`{"data":{"user":{"id":1}}}`))

	data, found := cache.Get("key1")
	if !found {
		t.Error("expected to find cached data")
	}
	if string(data) != `{"data":{"user":{"id":1}}}` {
		t.Errorf("unexpected cached data: %s", data)
	}

	// Not found
	_, found = cache.Get("nonexistent")
	if found {
		t.Error("should not find nonexistent key")
	}

	// Expiry
	time.Sleep(150 * time.Millisecond)
	_, found = cache.Get("key1")
	if found {
		t.Error("expired entry should not be found")
	}
}

func TestPersistedQueries(t *testing.T) {
	pq := NewPersistedQueries()

	hash := "abc123"
	query := "{ user { id } }"

	// Not found initially
	_, found := pq.Get(hash)
	if found {
		t.Error("should not find non-persisted query")
	}

	// Set and get
	pq.Set(hash, query)

	retrieved, found := pq.Get(hash)
	if !found {
		t.Error("should find persisted query")
	}
	if retrieved != query {
		t.Errorf("expected %s, got %s", query, retrieved)
	}
}

func TestDataLoader(t *testing.T) {
	batchCalls := 0
	loader := NewDataLoader(func(keys []string) (map[string]interface{}, error) {
		batchCalls++
		results := make(map[string]interface{})
		for _, key := range keys {
			results[key] = "value-" + key
		}
		return results, nil
	}, 10, 10*time.Millisecond)

	// Load single item
	val, err := loader.Load("key1")
	if err != nil {
		t.Fatalf("failed to load: %v", err)
	}
	if val != "value-key1" {
		t.Errorf("expected value-key1, got %v", val)
	}

	// Load from cache
	val, err = loader.Load("key1")
	if err != nil {
		t.Fatalf("failed to load from cache: %v", err)
	}
	if val != "value-key1" {
		t.Errorf("expected value-key1 from cache, got %v", val)
	}

	// Clear and reload
	loader.Clear("key1")
	val, err = loader.Load("key1")
	if err != nil {
		t.Fatalf("failed to reload: %v", err)
	}
	if val != "value-key1" {
		t.Errorf("expected value-key1 after clear, got %v", val)
	}
}

func TestDataLoader_LoadMany(t *testing.T) {
	loader := NewDataLoader(func(keys []string) (map[string]interface{}, error) {
		results := make(map[string]interface{})
		for _, key := range keys {
			results[key] = "value-" + key
		}
		return results, nil
	}, 10, time.Millisecond)

	results, err := loader.LoadMany([]string{"a", "b", "c"})
	if err != nil {
		t.Fatalf("failed to load many: %v", err)
	}

	if len(results) != 3 {
		t.Errorf("expected 3 results, got %d", len(results))
	}

	for _, key := range []string{"a", "b", "c"} {
		if results[key] != "value-"+key {
			t.Errorf("expected value-%s, got %v", key, results[key])
		}
	}
}

func TestSchemaStitcher(t *testing.T) {
	stitcher := NewSchemaStitcher()

	stitcher.AddSchema(&RemoteSchema{
		Name:  "users",
		URL:   "http://users/graphql",
		Types: []string{"User", "Profile"},
	})

	stitcher.AddSchema(&RemoteSchema{
		Name:  "posts",
		URL:   "http://posts/graphql",
		Types: []string{"Post", "Comment"},
	})

	schema, err := stitcher.Stitch()
	if err != nil {
		t.Fatalf("failed to stitch: %v", err)
	}

	if len(schema.Types) != 4 {
		t.Errorf("expected 4 types, got %d", len(schema.Types))
	}

	if schema.Types["User"].Upstream != "users" {
		t.Error("User should come from users upstream")
	}

	if schema.Types["Post"].Upstream != "posts" {
		t.Error("Post should come from posts upstream")
	}
}

func TestStitchingQueryPlanner(t *testing.T) {
	schema := &StitchedSchema{
		Types: map[string]*StitchedType{
			"User": {
				Name:     "User",
				Upstream: "users",
				Fields: map[string]*StitchedField{
					"id":   {Name: "id", Type: "ID"},
					"name": {Name: "name", Type: "String"},
				},
			},
			"Post": {
				Name:     "Post",
				Upstream: "posts",
				Fields: map[string]*StitchedField{
					"id":    {Name: "id", Type: "ID"},
					"title": {Name: "title", Type: "String"},
				},
			},
		},
	}

	planner := NewStitchingQueryPlanner(schema)
	plan, err := planner.Plan("{ user { id name } posts { id title } }")
	if err != nil {
		t.Fatalf("failed to plan: %v", err)
	}

	if len(plan.Steps) != 2 {
		t.Errorf("expected 2 steps, got %d", len(plan.Steps))
	}
}

func TestGateway_ServeHTTP_GET(t *testing.T) {
	// Create mock upstream
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(GraphQLResponse{
			Data: json.RawMessage(`{"user":{"id":"1","name":"Test"}}`),
		})
	}))
	defer upstream.Close()

	config := DefaultGatewayConfig()
	config.Upstreams = []UpstreamConfig{
		{Name: "test", URL: upstream.URL},
	}
	config.EnableCaching = false

	gw, _ := NewGateway(config)

	req := httptest.NewRequest("GET", "/?query={user{id,name}}", nil)
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	var resp GraphQLResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)

	if len(resp.Errors) > 0 {
		t.Errorf("unexpected errors: %v", resp.Errors)
	}
}

func TestGateway_ServeHTTP_POST(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(GraphQLResponse{
			Data: json.RawMessage(`{"users":[{"id":"1"},{"id":"2"}]}`),
		})
	}))
	defer upstream.Close()

	config := DefaultGatewayConfig()
	config.Upstreams = []UpstreamConfig{
		{Name: "test", URL: upstream.URL},
	}
	config.EnableCaching = false

	gw, _ := NewGateway(config)

	body := `{"query":"{ users { id } }","variables":{}}`
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}
}

func TestGateway_ServeHTTP_InvalidJSON(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	req := httptest.NewRequest("POST", "/", strings.NewReader("not json"))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected status 400, got %d", rec.Code)
	}
}

func TestGateway_ServeHTTP_EmptyQuery(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	body := `{"query":""}`
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected status 400, got %d", rec.Code)
	}
}

func TestGateway_Caching(t *testing.T) {
	callCount := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(GraphQLResponse{
			Data: json.RawMessage(`{"data":"cached"}`),
		})
	}))
	defer upstream.Close()

	config := DefaultGatewayConfig()
	config.Upstreams = []UpstreamConfig{
		{Name: "test", URL: upstream.URL},
	}
	config.EnableCaching = true
	config.CacheTTL = time.Minute

	gw, _ := NewGateway(config)

	body := `{"query":"{ test }"}`

	// First request
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Header().Get("X-Cache") != "MISS" {
		t.Error("first request should be cache miss")
	}

	// Second request (cached)
	req = httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Header().Get("X-Cache") != "HIT" {
		t.Error("second request should be cache hit")
	}

	if callCount != 1 {
		t.Errorf("upstream should only be called once, got %d", callCount)
	}
}

func TestGateway_AddRemoveUpstream(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	gw.AddUpstream(UpstreamConfig{
		Name: "dynamic",
		URL:  "http://dynamic/graphql",
	})

	if _, ok := gw.upstreams["dynamic"]; !ok {
		t.Error("upstream should be added")
	}

	gw.RemoveUpstream("dynamic")

	if _, ok := gw.upstreams["dynamic"]; ok {
		t.Error("upstream should be removed")
	}
}

func TestGateway_Stats(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	stats := gw.GetStats()
	if stats.TotalQueries != 0 {
		t.Errorf("expected 0 queries, got %d", stats.TotalQueries)
	}
}

func BenchmarkGateway_CacheKey(b *testing.B) {
	gw, _ := NewGateway(DefaultGatewayConfig())
	req := &GraphQLRequest{
		Query:         "{ users { id name email } }",
		OperationName: "GetUsers",
		Variables: map[string]interface{}{
			"limit":  10,
			"offset": 0,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		gw.cacheKey(req)
	}
}

func BenchmarkCalculateQueryDepth(b *testing.B) {
	query := "{ users { id name posts { id title comments { id text } } } }"

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		calculateQueryDepth(query)
	}
}

func BenchmarkQueryCache_GetSet(b *testing.B) {
	cache := NewQueryCache(time.Minute)
	data := []byte(`{"data":{"user":{"id":"1","name":"Test User","email":"test@example.com"}}}`)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := "key-" + string(rune(i%100))
		cache.Set(key, data)
		cache.Get(key)
	}
}

// --- Additional tests for missing coverage ---

func TestCalculateQueryDepth_EdgeCases(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  int
	}{
		{"empty string", "", 0},
		{"no braces", "query", 0},
		{"single level", "{ id }", 1},
		{"exactly at depth 5", "{ a { b { c { d { e } } } } }", 5},
		{"deeply nested 7", "{ a { b { c { d { e { f { g } } } } } } }", 7},
		{"sibling branches pick max", "{ a { b { c } } d { e } }", 3},
		{"fragments with braces", "{ user { ... on Admin { role } } }", 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := calculateQueryDepth(tt.query)
			if got != tt.want {
				t.Errorf("calculateQueryDepth(%q) = %d, want %d", tt.query, got, tt.want)
			}
		})
	}
}

func TestEstimateQueryComplexity_Values(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantMinGt  int // complexity should be > this
	}{
		{"empty query", "", -1},
		{"single field", "{ id }", 0},
		{"multiple fields", "{ id name email }", 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := estimateQueryComplexity(tt.query)
			if got <= tt.wantMinGt {
				t.Errorf("estimateQueryComplexity(%q) = %d, want > %d", tt.query, got, tt.wantMinGt)
			}
		})
	}
}

func TestGateway_ValidateQuery_ComplexityExceeded(t *testing.T) {
	config := DefaultGatewayConfig()
	config.MaxQueryComplexity = 3
	config.MaxQueryDepth = 100

	gw, _ := NewGateway(config)

	req := &GraphQLRequest{Query: "{ users { id name email posts { id title body comments { id text author { name } } } } }"}
	err := gw.validateQuery(req)
	if err == nil {
		t.Error("expected complexity exceeded error")
	}
	if err != nil && !strings.Contains(err.Error(), "complexity") {
		t.Errorf("expected complexity error, got: %v", err)
	}
}

func TestGateway_ValidateQuery_DepthBoundary(t *testing.T) {
	config := DefaultGatewayConfig()
	config.MaxQueryDepth = 3

	gw, _ := NewGateway(config)

	// Exactly at limit: depth 3
	req := &GraphQLRequest{Query: "{ a { b { c } } }"}
	err := gw.validateQuery(req)
	if err != nil {
		t.Errorf("depth exactly at limit should pass, got: %v", err)
	}

	// One over limit: depth 4
	req = &GraphQLRequest{Query: "{ a { b { c { d } } } }"}
	err = gw.validateQuery(req)
	if err == nil {
		t.Error("depth over limit should fail")
	}
}

func TestGateway_ValidateQuery_IntrospectionEnabled(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnableIntrospection = true

	gw, _ := NewGateway(config)

	tests := []struct {
		name  string
		query string
	}{
		{"__schema", "{ __schema { types { name } } }"},
		{"__type", `{ __type(name: "User") { name } }`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := gw.validateQuery(&GraphQLRequest{Query: tt.query})
			if err != nil {
				t.Errorf("introspection should be allowed when enabled, got: %v", err)
			}
		})
	}
}

// --- FederatedGateway tests ---

func TestFederatedGateway_NewDefault(t *testing.T) {
	gw := NewFederatedGateway(nil)
	if gw == nil {
		t.Fatal("expected non-nil gateway")
	}
	if gw.config.MaxQueryDepth != 15 {
		t.Errorf("expected default MaxQueryDepth 15, got %d", gw.config.MaxQueryDepth)
	}
	if gw.planner == nil {
		t.Error("planner should be initialized")
	}
	if gw.executor == nil {
		t.Error("executor should be initialized")
	}
}

func TestFederatedGateway_AddSubgraph(t *testing.T) {
	tests := []struct {
		name    string
		sg      *Subgraph
		wantErr bool
		errMsg  string
	}{
		{
			name:    "missing name",
			sg:      &Subgraph{URL: "http://localhost/graphql"},
			wantErr: true,
			errMsg:  "name is required",
		},
		{
			name:    "missing URL",
			sg:      &Subgraph{Name: "users"},
			wantErr: true,
			errMsg:  "URL is required",
		},
		{
			name: "valid subgraph",
			sg: &Subgraph{
				Name: "users",
				URL:  "http://users-service/graphql",
			},
			wantErr: false,
		},
		{
			name: "valid with entities",
			sg: &Subgraph{
				Name: "products",
				URL:  "http://products/graphql",
				Entities: []EntityType{
					{Name: "Product", KeyFields: []string{"id"}, Resolvable: true},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gw := NewFederatedGateway(nil)
			err := gw.AddSubgraph(tt.sg)
			if (err != nil) != tt.wantErr {
				t.Errorf("AddSubgraph() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr && err != nil && !strings.Contains(err.Error(), tt.errMsg) {
				t.Errorf("expected error containing %q, got %q", tt.errMsg, err.Error())
			}
		})
	}
}

func TestFederatedGateway_AddSubgraph_Defaults(t *testing.T) {
	gw := NewFederatedGateway(nil)
	sg := &Subgraph{Name: "svc", URL: "http://svc/graphql"}
	if err := gw.AddSubgraph(sg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sg.Timeout != 10*time.Second {
		t.Errorf("expected default timeout 10s, got %v", sg.Timeout)
	}
	if sg.RetryCount != 2 {
		t.Errorf("expected default retry count 2, got %d", sg.RetryCount)
	}
	if sg.client == nil {
		t.Error("expected client to be initialized")
	}
}

func TestFederatedGateway_RemoveAndGetSubgraph(t *testing.T) {
	gw := NewFederatedGateway(nil)
	gw.AddSubgraph(&Subgraph{Name: "a", URL: "http://a/graphql"})
	gw.AddSubgraph(&Subgraph{Name: "b", URL: "http://b/graphql"})

	if sg := gw.GetSubgraph("a"); sg == nil {
		t.Error("expected to find subgraph 'a'")
	}
	if sg := gw.GetSubgraph("nonexistent"); sg != nil {
		t.Error("expected nil for nonexistent subgraph")
	}

	gw.RemoveSubgraph("a")
	if sg := gw.GetSubgraph("a"); sg != nil {
		t.Error("expected nil after removal")
	}
}

func TestFederatedGateway_ListSubgraphs(t *testing.T) {
	gw := NewFederatedGateway(nil)
	gw.AddSubgraph(&Subgraph{Name: "a", URL: "http://a/graphql"})
	gw.AddSubgraph(&Subgraph{Name: "b", URL: "http://b/graphql"})

	list := gw.ListSubgraphs()
	if len(list) != 2 {
		t.Errorf("expected 2 subgraphs, got %d", len(list))
	}

	names := map[string]bool{}
	for _, sg := range list {
		names[sg.Name] = true
	}
	if !names["a"] || !names["b"] {
		t.Errorf("expected subgraphs a and b, got %v", names)
	}
}

func TestFederatedGateway_ComposeSchema_NoSubgraphs(t *testing.T) {
	gw := NewFederatedGateway(nil)
	err := gw.ComposeSchema(context.Background())
	if err == nil {
		t.Error("expected error when no subgraphs registered")
	}
	if !strings.Contains(err.Error(), "no subgraphs") {
		t.Errorf("expected 'no subgraphs' error, got: %v", err)
	}
}

func TestFederatedGateway_ComposeSchema_WithPresetSchema(t *testing.T) {
	gw := NewFederatedGateway(nil)
	gw.AddSubgraph(&Subgraph{
		Name:   "users",
		URL:    "http://users/graphql",
		Schema: "type Query { user(id: ID!): User }\ntype User { id: ID!\n  name: String\n}",
		Entities: []EntityType{
			{Name: "User", KeyFields: []string{"id"}, Resolvable: true},
		},
	})
	gw.AddSubgraph(&Subgraph{
		Name:   "posts",
		URL:    "http://posts/graphql",
		Schema: "type Query { posts: [Post] }\ntype Post { id: ID!\n  title: String\n}",
	})

	err := gw.ComposeSchema(context.Background())
	if err != nil {
		t.Fatalf("ComposeSchema() error: %v", err)
	}

	schema := gw.schema.Load()
	if schema == nil {
		t.Fatal("schema should be set after composition")
	}
	if len(schema.Types) == 0 {
		t.Error("expected types in composed schema")
	}
	if _, ok := schema.Types["User"]; !ok {
		t.Error("expected User type in schema")
	}
	if _, ok := schema.Types["Post"]; !ok {
		t.Error("expected Post type in schema")
	}
	if schema.QueryType == nil {
		t.Error("expected QueryType to be set")
	}
	if schema.SDL == "" {
		t.Error("expected SDL to be generated")
	}
	if len(schema.EntityTypes) == 0 {
		t.Error("expected entity types from User entity")
	}
	if entity, ok := schema.EntityTypes["User"]; ok {
		if len(entity.Subgraphs) == 0 {
			t.Error("expected User entity to have subgraphs")
		}
	}
}

func TestFederatedGateway_Execute_NoSchema(t *testing.T) {
	gw := NewFederatedGateway(nil)
	resp := gw.Execute(context.Background(), &GraphQLRequest{Query: "{ user { id } }"})
	if len(resp.Errors) == 0 {
		t.Error("expected error when schema not composed")
	}
	if resp.Errors[0].Message != "Schema not composed" {
		t.Errorf("unexpected error message: %s", resp.Errors[0].Message)
	}
}

func TestFederatedGateway_Execute_Introspection(t *testing.T) {
	gw := NewFederatedGateway(&FederationConfig{
		EnableIntrospection: true,
		MaxQueryDepth:       15,
		RequestTimeout:      30 * time.Second,
	})

	// Without schema: introspection should report no schema
	resp := gw.Execute(context.Background(), &GraphQLRequest{Query: "{ __schema { types { name } } }"})
	if len(resp.Errors) == 0 {
		t.Error("expected error for introspection with no schema")
	}

	// With schema composed
	gw.AddSubgraph(&Subgraph{
		Name:   "users",
		URL:    "http://users/graphql",
		Schema: "type Query { user: User }\ntype User { id: ID!\n  name: String\n}",
	})
	gw.ComposeSchema(context.Background())

	resp = gw.Execute(context.Background(), &GraphQLRequest{Query: "{ __schema { types { name } } }"})
	if len(resp.Errors) > 0 {
		t.Errorf("unexpected errors on introspection: %v", resp.Errors)
	}
	if resp.Data == nil {
		t.Error("expected introspection data")
	}

	data, ok := resp.Data.(map[string]interface{})
	if !ok {
		t.Fatal("expected data to be a map")
	}
	if _, ok := data["__schema"]; !ok {
		t.Error("expected __schema in introspection result")
	}
}

func TestFederatedGateway_Execute_IntrospectionDisabled(t *testing.T) {
	gw := NewFederatedGateway(&FederationConfig{
		EnableIntrospection: false,
		MaxQueryDepth:       15,
		RequestTimeout:      30 * time.Second,
	})
	gw.AddSubgraph(&Subgraph{
		Name:   "users",
		URL:    "http://users/graphql",
		Schema: "type Query { user: User }\ntype User { id: ID! }",
	})
	gw.ComposeSchema(context.Background())

	// With introspection disabled, __schema query should go through normal execution
	resp := gw.Execute(context.Background(), &GraphQLRequest{Query: "{ __schema { types { name } } }"})
	// Should not return introspection data (goes to query execution path instead)
	if resp.Data != nil {
		if data, ok := resp.Data.(map[string]interface{}); ok {
			if _, hasSchema := data["__schema"]; hasSchema {
				t.Error("introspection should be disabled")
			}
		}
	}
}

func TestFederatedGateway_ServeHTTP_POST(t *testing.T) {
	gw := NewFederatedGateway(&FederationConfig{
		EnableIntrospection: true,
		MaxQueryDepth:       15,
		RequestTimeout:      30 * time.Second,
	})
	gw.AddSubgraph(&Subgraph{
		Name:   "users",
		URL:    "http://users/graphql",
		Schema: "type Query { user: User }\ntype User { id: ID!\n  name: String\n}",
	})
	gw.ComposeSchema(context.Background())

	body := `{"query":"{ __schema { types { name } } }"}`
	req := httptest.NewRequest("POST", "/graphql", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}

	var resp GraphQLResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Errors) > 0 {
		t.Errorf("unexpected errors: %v", resp.Errors)
	}
}

func TestFederatedGateway_ServeHTTP_GET(t *testing.T) {
	gw := NewFederatedGateway(&FederationConfig{
		EnableIntrospection: true,
		MaxQueryDepth:       15,
		RequestTimeout:      30 * time.Second,
	})
	gw.AddSubgraph(&Subgraph{
		Name:   "users",
		URL:    "http://users/graphql",
		Schema: "type Query { user: User }\ntype User { id: ID! }",
	})
	gw.ComposeSchema(context.Background())

	req := httptest.NewRequest("GET", "/graphql?query={__schema{types{name}}}", nil)
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}
}

func TestFederatedGateway_ServeHTTP_InvalidJSON(t *testing.T) {
	gw := NewFederatedGateway(nil)

	req := httptest.NewRequest("POST", "/graphql", strings.NewReader("not json"))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestFederatedGateway_GetStats(t *testing.T) {
	gw := NewFederatedGateway(nil)
	stats := gw.GetStats()

	expectedKeys := []string{
		"requests_total", "requests_succeeded", "requests_failed",
		"subgraph_calls", "subgraph_errors", "cache_hits", "cache_misses",
		"avg_latency_ms", "entity_resolutions", "query_plans_cached",
	}
	for _, key := range expectedKeys {
		if _, ok := stats[key]; !ok {
			t.Errorf("missing stat key: %s", key)
		}
	}
}

func TestFederatedGateway_ExtractOperationType(t *testing.T) {
	gw := NewFederatedGateway(nil)

	tests := []struct {
		query string
		want  string
	}{
		{"{ user { id } }", "query"},
		{"query { user { id } }", "query"},
		{"mutation { createUser { id } }", "mutation"},
		{"subscription { onUser { id } }", "subscription"},
		{"  mutation { x }", "mutation"},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			got := gw.extractOperationType(tt.query)
			if got != tt.want {
				t.Errorf("extractOperationType(%q) = %q, want %q", tt.query, got, tt.want)
			}
		})
	}
}

// --- Persisted Queries APQ flow tests ---

func TestPersistedQueries_MultipleEntries(t *testing.T) {
	pq := NewPersistedQueries()

	pq.Set("hash1", "{ user { id } }")
	pq.Set("hash2", "{ posts { title } }")
	pq.Set("hash3", "{ comments { text } }")

	for _, hash := range []string{"hash1", "hash2", "hash3"} {
		if _, found := pq.Get(hash); !found {
			t.Errorf("expected to find query for hash %s", hash)
		}
	}
}

func TestPersistedQueries_Overwrite(t *testing.T) {
	pq := NewPersistedQueries()

	pq.Set("hash1", "{ old }")
	pq.Set("hash1", "{ new }")

	query, found := pq.Get("hash1")
	if !found {
		t.Fatal("expected to find query")
	}
	if query != "{ new }" {
		t.Errorf("expected overwritten query, got %q", query)
	}
}

func TestParsePersistedQueryExtension(t *testing.T) {
	tests := []struct {
		name     string
		data     interface{}
		wantNil  bool
		wantHash string
	}{
		{
			name:    "nil input",
			data:    nil,
			wantNil: true,
		},
		{
			name:    "wrong type",
			data:    "not a map",
			wantNil: true,
		},
		{
			name:    "missing hash",
			data:    map[string]interface{}{"version": float64(1)},
			wantNil: true,
		},
		{
			name:    "empty hash",
			data:    map[string]interface{}{"version": float64(1), "sha256Hash": ""},
			wantNil: true,
		},
		{
			name:     "valid",
			data:     map[string]interface{}{"version": float64(1), "sha256Hash": "abc123"},
			wantNil:  false,
			wantHash: "abc123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := parsePersistedQueryExtension(tt.data)
			if tt.wantNil && result != nil {
				t.Errorf("expected nil, got %+v", result)
			}
			if !tt.wantNil {
				if result == nil {
					t.Fatal("expected non-nil result")
				}
				if result.SHA256Hash != tt.wantHash {
					t.Errorf("expected hash %q, got %q", tt.wantHash, result.SHA256Hash)
				}
			}
		})
	}
}

func TestGateway_APQFlow_NotFound(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnablePersistedQueries = true
	config.EnableCaching = false
	gw, _ := NewGateway(config)

	// Send APQ request with hash but no query body -> should get PersistedQueryNotFound
	body := `{"query":"","extensions":{"persistedQuery":{"version":1,"sha256Hash":"somehash"}}}`
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK { // APQ returns 200 for not found
		t.Errorf("expected 200 for APQ not found, got %d", rec.Code)
	}

	var resp GraphQLResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Errors) == 0 {
		t.Fatal("expected APQ not found error")
	}
	if resp.Errors[0].Message != "PersistedQueryNotFound" {
		t.Errorf("expected PersistedQueryNotFound, got %q", resp.Errors[0].Message)
	}
}

func TestGateway_APQFlow_RegisterAndRetrieve(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(GraphQLResponse{
			Data: json.RawMessage(`{"user":{"id":"1"}}`),
		})
	}))
	defer upstream.Close()

	config := DefaultGatewayConfig()
	config.EnablePersistedQueries = true
	config.EnableCaching = false
	config.Upstreams = []UpstreamConfig{{Name: "test", URL: upstream.URL}}
	gw, _ := NewGateway(config)

	hash := "abc123hash"
	query := "{ user { id } }"

	// Step 1: Register query with hash
	body := fmt.Sprintf(`{"query":"%s","extensions":{"persistedQuery":{"version":1,"sha256Hash":"%s"}}}`, query, hash)
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("registration request failed with status %d", rec.Code)
	}

	// Step 2: Retrieve with hash only (no query body)
	body = fmt.Sprintf(`{"query":"","extensions":{"persistedQuery":{"version":1,"sha256Hash":"%s"}}}`, hash)
	req = httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for APQ retrieval, got %d", rec.Code)
	}

	var resp GraphQLResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	if len(resp.Errors) > 0 {
		t.Errorf("unexpected errors on APQ retrieval: %v", resp.Errors)
	}

	stats := gw.GetStats()
	if stats.PersistedHits == 0 {
		t.Error("expected PersistedHits > 0 after APQ retrieval")
	}
}

// --- QueryBatcher tests ---

func TestQueryBatcher_New(t *testing.T) {
	b := NewQueryBatcher(10*time.Millisecond, 5)
	if b == nil {
		t.Fatal("expected non-nil batcher")
	}
	if b.window != 10*time.Millisecond {
		t.Errorf("expected window 10ms, got %v", b.window)
	}
	if b.maxSize != 5 {
		t.Errorf("expected maxSize 5, got %d", b.maxSize)
	}
	if len(b.pending) != 0 {
		t.Errorf("expected empty pending, got %d", len(b.pending))
	}
}

func TestGateway_NewWithBatchingDisabled(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnableBatching = false
	gw, err := NewGateway(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gw.batcher != nil {
		t.Error("batcher should be nil when batching is disabled")
	}
}

func TestGateway_NewWithCachingDisabled(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnableCaching = false
	gw, err := NewGateway(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gw.cache != nil {
		t.Error("cache should be nil when caching is disabled")
	}
}

func TestGateway_NewWithPersistedDisabled(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnablePersistedQueries = false
	gw, err := NewGateway(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gw.persisted != nil {
		t.Error("persisted should be nil when persisted queries are disabled")
	}
}

// --- QueryAnalyzer tests ---

func TestNewQueryAnalyzer_Default(t *testing.T) {
	qa := NewQueryAnalyzer(nil)
	if qa == nil {
		t.Fatal("expected non-nil analyzer")
	}
	if !qa.config.EnableNPlusOneDetection {
		t.Error("N+1 detection should be enabled by default")
	}
	if qa.config.NPlusOneThreshold != 3 {
		t.Errorf("expected threshold 3, got %d", qa.config.NPlusOneThreshold)
	}
	if qa.detector == nil {
		t.Error("detector should be initialized")
	}
}

func TestNewQueryAnalyzer_CustomConfig(t *testing.T) {
	cfg := &AnalyzerConfig{
		EnableNPlusOneDetection: false,
		NPlusOneThreshold:      5,
		MaxQueryDepth:           20,
	}
	qa := NewQueryAnalyzer(cfg)
	if qa.config.NPlusOneThreshold != 5 {
		t.Errorf("expected threshold 5, got %d", qa.config.NPlusOneThreshold)
	}
	if qa.config.EnableNPlusOneDetection {
		t.Error("N+1 detection should be disabled per config")
	}
}

func TestQueryAnalyzer_Analyze_SimpleQuery(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	query := "{\n  user {\n    id\n    name\n  }\n}"
	analysis := qa.Analyze(query)

	if analysis.Query != query {
		t.Errorf("expected query to be stored")
	}
	if analysis.Depth <= 0 {
		t.Error("expected positive depth")
	}
	if analysis.FieldCount <= 0 {
		t.Error("expected positive field count")
	}
	if analysis.EstimatedCost <= 0 {
		t.Error("expected positive estimated cost")
	}
}

func TestQueryAnalyzer_Analyze_DeepQuery(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	query := `{
  users {
    id
    name
    posts {
      id
      title
      comments {
        id
        text
      }
    }
  }
}`
	analysis := qa.Analyze(query)

	if analysis.Depth < 4 {
		t.Errorf("expected depth >= 4 for deep query, got %d", analysis.Depth)
	}
	if analysis.FieldCount < 5 {
		t.Errorf("expected >= 5 fields, got %d", analysis.FieldCount)
	}
}

func TestQueryAnalyzer_Analyze_SuggestsDepthReduction(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	query := "{ a { b { c { d { e { f { g } } } } } } }"
	analysis := qa.Analyze(query)

	hasDepthOpt := false
	for _, opt := range analysis.Optimizations {
		if opt.Type == "reduce_depth" {
			hasDepthOpt = true
			break
		}
	}
	if analysis.Depth > 5 && !hasDepthOpt {
		t.Error("expected reduce_depth optimization for deep query")
	}
}

func TestQueryAnalyzer_Analyze_NPlusOneDisabled(t *testing.T) {
	cfg := DefaultAnalyzerConfig()
	cfg.EnableNPlusOneDetection = false
	qa := NewQueryAnalyzer(cfg)

	analysis := qa.Analyze("{ users { posts { comments { id } } } }")
	if len(analysis.NPlusOneRisks) > 0 {
		t.Error("N+1 risks should be empty when detection is disabled")
	}
}

func TestQueryAnalyzer_Analyze_OptimizationDisabled(t *testing.T) {
	cfg := DefaultAnalyzerConfig()
	cfg.EnableQueryOptimization = false
	qa := NewQueryAnalyzer(cfg)

	analysis := qa.Analyze("{ a { b { c { d { e { f { g } } } } } } }")
	if len(analysis.Optimizations) > 0 {
		t.Error("optimizations should be empty when disabled")
	}
}

func TestQueryAnalyzer_RecordFieldAccess(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	qa.RecordFieldAccess("User", "name", false)
	qa.RecordFieldAccess("User", "email", true)
	qa.RecordFieldAccess("User", "name", true)

	stats := qa.GetStats()
	if stats["fields_tracked"] != 3 {
		t.Errorf("expected 3 fields tracked, got %d", stats["fields_tracked"])
	}

	qa.detector.mu.Lock()
	nameLog := qa.detector.fieldAccess["User.name"]
	emailLog := qa.detector.fieldAccess["User.email"]
	qa.detector.mu.Unlock()

	if nameLog == nil {
		t.Fatal("expected User.name access log")
	}
	if nameLog.AccessCount != 2 {
		t.Errorf("expected 2 accesses for User.name, got %d", nameLog.AccessCount)
	}
	if nameLog.InListContext != 1 {
		t.Errorf("expected 1 list context for User.name, got %d", nameLog.InListContext)
	}

	if emailLog == nil {
		t.Fatal("expected User.email access log")
	}
	if emailLog.InListContext != 1 {
		t.Errorf("expected 1 list context for User.email, got %d", emailLog.InListContext)
	}
}

func TestQueryAnalyzer_GetNPlusOnePatterns(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	// Initially empty
	patterns := qa.GetNPlusOnePatterns()
	if len(patterns) != 0 {
		t.Errorf("expected 0 patterns initially, got %d", len(patterns))
	}

	// Add a pattern directly to detector
	qa.detector.mu.Lock()
	qa.detector.patterns["User.posts"] = &NPlusOnePattern{
		ParentType:  "User",
		ParentField: "posts",
		ChildType:   "Post",
		Severity:    "high",
	}
	qa.detector.mu.Unlock()

	patterns = qa.GetNPlusOnePatterns()
	if len(patterns) != 1 {
		t.Errorf("expected 1 pattern, got %d", len(patterns))
	}
	if patterns[0].ParentType != "User" {
		t.Errorf("expected ParentType 'User', got %q", patterns[0].ParentType)
	}
}

func TestQueryAnalyzer_GetStats(t *testing.T) {
	qa := NewQueryAnalyzer(DefaultAnalyzerConfig())

	qa.Analyze("{ user { id } }")
	qa.Analyze("{ posts { title } }")
	qa.RecordFieldAccess("User", "id", false)

	stats := qa.GetStats()
	if stats["queries_analyzed"] != 2 {
		t.Errorf("expected 2 queries analyzed, got %d", stats["queries_analyzed"])
	}
	if stats["fields_tracked"] != 1 {
		t.Errorf("expected 1 field tracked, got %d", stats["fields_tracked"])
	}
}

func TestAnalyzeQueryFields(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		wantCount int
	}{
		{"empty", "", 0},
		{"comment only", "# comment", 0},
		{
			"simple fields",
			"{\n  id\n  name\n}",
			2,
		},
		{
			"nested fields",
			"{\n  user {\n    id\n    name\n  }\n}",
			3,
		},
		{
			"ignores operation keyword",
			"query {\n  user {\n    id\n  }\n}",
			2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fields := analyzeQueryFields(tt.query)
			if len(fields) != tt.wantCount {
				t.Errorf("analyzeQueryFields() returned %d fields, want %d", len(fields), tt.wantCount)
			}
		})
	}
}

func TestCalculateFieldDepth(t *testing.T) {
	tests := []struct {
		query string
		want  int
	}{
		{"", 0},
		{"{ id }", 1},
		{"{ user { id } }", 2},
		{"{ a { b { c { d } } } }", 4},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			got := calculateFieldDepth(tt.query)
			if got != tt.want {
				t.Errorf("calculateFieldDepth(%q) = %d, want %d", tt.query, got, tt.want)
			}
		})
	}
}

func TestEstimateComplexity(t *testing.T) {
	tests := []struct {
		name   string
		fields []queryField
		want   int
	}{
		{"no fields", nil, 0},
		{"single field depth 0", []queryField{{name: "id", depth: 0}}, 1},
		{"two fields depth 1", []queryField{{name: "a", depth: 1}, {name: "b", depth: 1}}, 4},
		{"mixed depths", []queryField{{name: "a", depth: 0}, {name: "b", depth: 2}}, 6},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := estimateComplexity(tt.fields)
			if got != tt.want {
				t.Errorf("estimateComplexity() = %d, want %d", got, tt.want)
			}
		})
	}
}

// --- Helper function tests ---

func TestIsIntrospectionQuery(t *testing.T) {
	tests := []struct {
		query string
		want  bool
	}{
		{"{ user { id } }", false},
		{"{ __schema { types { name } } }", true},
		{`{ __type(name: "User") { name } }`, true},
		{"{ user { __typename } }", true},
		{"{ __schema { queryType { name } } }", true},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			got := isIntrospectionQuery(tt.query)
			if got != tt.want {
				t.Errorf("isIntrospectionQuery(%q) = %v, want %v", tt.query, got, tt.want)
			}
		})
	}
}

func TestParseSDLTypes(t *testing.T) {
	sdl := `type User {
  id: ID!
  name: String
  email: String
}

type Post {
  id: ID!
  title: String
}`

	types := parseSDLTypes(sdl)
	if len(types) != 2 {
		t.Fatalf("expected 2 types, got %d", len(types))
	}

	typesByName := map[string]*TypeDefinition{}
	for _, td := range types {
		typesByName[td.Name] = td
	}

	user, ok := typesByName["User"]
	if !ok {
		t.Fatal("expected User type")
	}
	if len(user.Fields) != 3 {
		t.Errorf("expected 3 fields for User, got %d", len(user.Fields))
	}
	if user.Kind != TypeKindObject {
		t.Errorf("expected OBJECT kind, got %s", user.Kind)
	}

	post, ok := typesByName["Post"]
	if !ok {
		t.Fatal("expected Post type")
	}
	if len(post.Fields) != 2 {
		t.Errorf("expected 2 fields for Post, got %d", len(post.Fields))
	}
}

func TestExtractQueryFields(t *testing.T) {
	tests := []struct {
		query     string
		wantCount int
	}{
		{"{ user { id } }", 2},
		{"query { users { name } }", 2},
		{"mutation { createUser { id } }", 2},
		{"{ }", 0},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			fields := extractQueryFields(tt.query)
			if len(fields) != tt.wantCount {
				t.Errorf("extractQueryFields(%q) returned %d fields, want %d: %v", tt.query, len(fields), tt.wantCount, fields)
			}
		})
	}
}

func TestMergeResults(t *testing.T) {
	target := map[string]interface{}{
		"user": map[string]interface{}{"id": "1"},
	}
	source := map[string]interface{}{
		"user": map[string]interface{}{"name": "Alice"},
		"post": map[string]interface{}{"id": "2"},
	}

	mergeResults(target, source)

	user, ok := target["user"].(map[string]interface{})
	if !ok {
		t.Fatal("expected user to be a map")
	}
	if user["id"] != "1" {
		t.Error("original user.id should be preserved")
	}
	if user["name"] != "Alice" {
		t.Error("user.name should be merged")
	}
	if _, ok := target["post"]; !ok {
		t.Error("post should be added")
	}
}

func TestMergeResults_OverwriteNonMap(t *testing.T) {
	target := map[string]interface{}{"key": "old"}
	source := map[string]interface{}{"key": "new"}

	mergeResults(target, source)

	if target["key"] != "new" {
		t.Errorf("expected 'new', got %v", target["key"])
	}
}

func TestHasEntityReferences(t *testing.T) {
	planNoRefs := &QueryPlan{
		Steps: []*PlanStep{
			{ID: "s1", EntityRef: false},
			{ID: "s2", EntityRef: false},
		},
	}
	if hasEntityReferences(planNoRefs) {
		t.Error("expected false with no entity refs")
	}

	planWithRefs := &QueryPlan{
		Steps: []*PlanStep{
			{ID: "s1", EntityRef: false},
			{ID: "s2", EntityRef: true},
		},
	}
	if !hasEntityReferences(planWithRefs) {
		t.Error("expected true with entity refs")
	}
}

func TestBuildIntrospectionResult(t *testing.T) {
	schema := &FederatedSchema{
		Types: map[string]*TypeDefinition{
			"User": {
				Name: "User",
				Kind: TypeKindObject,
				Fields: map[string]*FieldDefinition{
					"id":   {Name: "id", Type: "ID!"},
					"name": {Name: "name", Type: "String"},
				},
			},
		},
		QueryType: &TypeDefinition{Name: "Query"},
	}

	result := buildIntrospectionResult(schema)

	schemaData, ok := result["__schema"].(map[string]interface{})
	if !ok {
		t.Fatal("expected __schema to be a map")
	}

	types, ok := schemaData["types"].([]map[string]interface{})
	if !ok {
		t.Fatal("expected types array")
	}
	if len(types) != 1 {
		t.Errorf("expected 1 type, got %d", len(types))
	}

	queryType, ok := schemaData["queryType"].(map[string]interface{})
	if !ok {
		t.Fatal("expected queryType")
	}
	if queryType["name"] != "Query" {
		t.Errorf("expected queryType name 'Query', got %v", queryType["name"])
	}
}

func TestBuildIntrospectionResult_WithMutation(t *testing.T) {
	schema := &FederatedSchema{
		Types:        map[string]*TypeDefinition{},
		QueryType:    &TypeDefinition{Name: "Query"},
		MutationType: &TypeDefinition{Name: "Mutation"},
	}

	result := buildIntrospectionResult(schema)
	schemaData := result["__schema"].(map[string]interface{})

	if _, ok := schemaData["mutationType"]; !ok {
		t.Error("expected mutationType in introspection result")
	}
}

// --- DataLoader additional tests ---

func TestDataLoader_ClearAll(t *testing.T) {
	loader := NewDataLoader(func(keys []string) (map[string]interface{}, error) {
		results := make(map[string]interface{})
		for _, key := range keys {
			results[key] = "val-" + key
		}
		return results, nil
	}, 10, time.Millisecond)

	loader.Load("a")
	loader.Load("b")

	loader.ClearAll()

	// After ClearAll, cache should be empty
	loader.mu.Lock()
	cacheLen := len(loader.cache)
	loader.mu.Unlock()

	if cacheLen != 0 {
		t.Errorf("expected empty cache after ClearAll, got %d", cacheLen)
	}
}

func TestDataLoader_BatchFnError(t *testing.T) {
	loader := NewDataLoader(func(keys []string) (map[string]interface{}, error) {
		return nil, fmt.Errorf("batch error")
	}, 10, time.Millisecond)

	_, err := loader.Load("key1")
	if err == nil {
		t.Error("expected error from batch function")
	}
	if !strings.Contains(err.Error(), "batch error") {
		t.Errorf("expected 'batch error', got: %v", err)
	}
}

// --- Gateway cacheKey tests ---

func TestGateway_CacheKey_Deterministic(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	req := &GraphQLRequest{
		Query:         "{ user { id } }",
		OperationName: "GetUser",
		Variables:     map[string]interface{}{"id": "1"},
	}

	key1 := gw.cacheKey(req)
	key2 := gw.cacheKey(req)

	if key1 != key2 {
		t.Error("cache key should be deterministic")
	}
}

func TestGateway_CacheKey_DifferentQueries(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	req1 := &GraphQLRequest{Query: "{ user { id } }"}
	req2 := &GraphQLRequest{Query: "{ posts { title } }"}

	if gw.cacheKey(req1) == gw.cacheKey(req2) {
		t.Error("different queries should produce different cache keys")
	}
}

func TestGateway_CacheKey_NoVariables(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	req := &GraphQLRequest{Query: "{ user { id } }"}
	key := gw.cacheKey(req)
	if key == "" {
		t.Error("cache key should not be empty")
	}
}

// --- Gateway method tests ---

func TestGateway_ServeHTTP_MethodNotAllowed(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	req := httptest.NewRequest("DELETE", "/", nil)
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	// DELETE has no body to parse so should result in empty query error
	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rec.Code)
	}
}

func TestGateway_NoHealthyUpstream(t *testing.T) {
	config := DefaultGatewayConfig()
	config.EnableCaching = false
	gw, _ := NewGateway(config)
	// No upstreams configured

	body := `{"query":"{ user { id } }"}`
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Errorf("expected 502, got %d", rec.Code)
	}
}

func TestGateway_UpstreamTimeout(t *testing.T) {
	config := DefaultGatewayConfig()
	config.Upstreams = []UpstreamConfig{
		{Name: "test", URL: "http://test/graphql", Timeout: 5 * time.Second},
	}
	gw, _ := NewGateway(config)

	up := gw.upstreams["test"]
	if up.client.Timeout != 5*time.Second {
		t.Errorf("expected per-upstream timeout 5s, got %v", up.client.Timeout)
	}
}

func TestGateway_NilConfig(t *testing.T) {
	gw, err := NewGateway(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gw.config == nil {
		t.Error("expected default config when nil passed")
	}
}

func TestGateway_ExtractOperationType(t *testing.T) {
	gw, _ := NewGateway(DefaultGatewayConfig())

	tests := []struct {
		query string
		want  string
	}{
		{"{ user { id } }", "query"},
		{"mutation { x }", "mutation"},
		{"subscription { x }", "subscription"},
		{"  query GetUser { user { id } }", "query"},
	}

	for _, tt := range tests {
		got := gw.extractOperationType(tt.query)
		if got != tt.want {
			t.Errorf("extractOperationType(%q) = %q, want %q", tt.query, got, tt.want)
		}
	}
}

func TestGateway_ValidationErrorStats(t *testing.T) {
	config := DefaultGatewayConfig()
	config.MaxQueryDepth = 2
	config.EnableCaching = false
	gw, _ := NewGateway(config)

	body := `{"query":"{ a { b { c { d } } } }"}`
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	gw.ServeHTTP(rec, req)

	stats := gw.GetStats()
	if stats.ValidationErrors != 1 {
		t.Errorf("expected 1 validation error, got %d", stats.ValidationErrors)
	}
}
