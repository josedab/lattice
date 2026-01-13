package graphql

import (
	"encoding/json"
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
