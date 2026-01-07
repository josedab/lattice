package contract

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNewValidator(t *testing.T) {
	validator := NewValidator(nil)
	if validator == nil {
		t.Fatal("validator should not be nil")
	}

	stats := validator.GetStats()
	if stats.TotalValidations.Load() != 0 {
		t.Error("expected 0 total validations")
	}
}

func TestValidator_RegisterContract(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Type:     TypeOpenAPI,
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/users/{id}",
				Method: "GET",
			},
		},
	}

	err := validator.RegisterContract(contract)
	if err != nil {
		t.Fatalf("failed to register contract: %v", err)
	}

	if contract.ID == "" {
		t.Error("contract ID should be generated")
	}

	retrieved, found := validator.GetContract(contract.ID)
	if !found {
		t.Error("contract should be retrievable")
	}
	if retrieved.Name != contract.Name {
		t.Errorf("expected name %s, got %s", contract.Name, retrieved.Name)
	}
}

func TestValidator_ListContracts(t *testing.T) {
	validator := NewValidator(nil)

	for i := 0; i < 3; i++ {
		contract := &Contract{
			Name:     "API " + string(rune('A'+i)),
			Version:  "1.0.0",
			Provider: "service-" + string(rune('a'+i)),
		}
		validator.RegisterContract(contract)
	}

	contracts := validator.ListContracts()
	if len(contracts) != 3 {
		t.Errorf("expected 3 contracts, got %d", len(contracts))
	}
}

func TestValidator_ValidateRequest_HeaderValidation(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/test",
				Method: "GET",
				Headers: []HeaderSpec{
					{Name: "X-API-Key", Required: true},
					{Name: "X-Request-ID", Required: false, Pattern: "^[a-f0-9-]+$"},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()

	// Missing required header
	req := httptest.NewRequest("GET", "/api/test", nil)
	result := validator.ValidateRequest(ctx, req, nil)

	if result.Valid {
		t.Error("should fail with missing required header")
	}

	// With required header
	req = httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("X-API-Key", "my-key")
	result = validator.ValidateRequest(ctx, req, nil)

	if !result.Valid {
		t.Errorf("should pass with required header, errors: %v", result.Errors)
	}

	// With invalid pattern
	req = httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("X-API-Key", "my-key")
	req.Header.Set("X-Request-ID", "invalid!@#")
	result = validator.ValidateRequest(ctx, req, nil)

	if result.Valid {
		t.Error("should fail with invalid header pattern")
	}
}

func TestValidator_ValidateRequest_QueryParams(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/search",
				Method: "GET",
				QueryParams: []ParamSpec{
					{Name: "q", Type: "string", Required: true},
					{Name: "sort", Type: "string", Enum: []string{"asc", "desc"}},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()

	// Missing required param
	req := httptest.NewRequest("GET", "/api/search", nil)
	result := validator.ValidateRequest(ctx, req, nil)

	if result.Valid {
		t.Error("should fail with missing required param")
	}

	// With required param
	req = httptest.NewRequest("GET", "/api/search?q=test", nil)
	result = validator.ValidateRequest(ctx, req, nil)

	if !result.Valid {
		t.Errorf("should pass with required param, errors: %v", result.Errors)
	}

	// Invalid enum value
	req = httptest.NewRequest("GET", "/api/search?q=test&sort=invalid", nil)
	result = validator.ValidateRequest(ctx, req, nil)

	if result.Valid {
		t.Error("should fail with invalid enum value")
	}
}

func TestValidator_ValidateRequest_BodyValidation(t *testing.T) {
	validator := NewValidator(nil)

	minAge := float64(0)
	maxAge := float64(150)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "POST",
				RequestSchema: &SchemaSpec{
					Type: "object",
					Properties: map[string]*SchemaSpec{
						"name":  {Type: "string"},
						"email": {Type: "string", Pattern: "^[a-z]+@[a-z]+\\.[a-z]+$"},
						"age":   {Type: "number", Minimum: &minAge, Maximum: &maxAge},
					},
					Required: []string{"name", "email"},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()

	// Valid request
	body := `{"name": "John", "email": "john@example.com", "age": 30}`
	req := httptest.NewRequest("POST", "/api/users", strings.NewReader(body))
	result := validator.ValidateRequest(ctx, req, []byte(body))

	if !result.Valid {
		t.Errorf("should pass with valid body, errors: %v", result.Errors)
	}

	// Missing required field
	body = `{"name": "John"}`
	req = httptest.NewRequest("POST", "/api/users", strings.NewReader(body))
	result = validator.ValidateRequest(ctx, req, []byte(body))

	if result.Valid {
		t.Error("should fail with missing required field")
	}

	// Invalid email pattern
	body = `{"name": "John", "email": "invalid-email"}`
	req = httptest.NewRequest("POST", "/api/users", strings.NewReader(body))
	result = validator.ValidateRequest(ctx, req, []byte(body))

	if result.Valid {
		t.Error("should fail with invalid email pattern")
	}

	// Age out of range
	body = `{"name": "John", "email": "john@test.com", "age": 200}`
	req = httptest.NewRequest("POST", "/api/users", strings.NewReader(body))
	result = validator.ValidateRequest(ctx, req, []byte(body))

	if result.Valid {
		t.Error("should fail with age out of range")
	}
}

func TestValidator_ValidateRequest_TypeMismatch(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/data",
				Method: "POST",
				RequestSchema: &SchemaSpec{
					Type: "object",
					Properties: map[string]*SchemaSpec{
						"count": {Type: "number"},
					},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()

	// Type mismatch (string instead of number)
	body := `{"count": "not-a-number"}`
	req := httptest.NewRequest("POST", "/api/data", strings.NewReader(body))
	result := validator.ValidateRequest(ctx, req, []byte(body))

	if result.Valid {
		t.Error("should fail with type mismatch")
	}

	foundTypeMismatch := false
	for _, err := range result.Errors {
		if err.Code == "TYPE_MISMATCH" {
			foundTypeMismatch = true
			break
		}
	}
	if !foundTypeMismatch {
		t.Error("should have TYPE_MISMATCH error")
	}
}

func TestValidator_ValidateRequest_ArrayValidation(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/items",
				Method: "POST",
				RequestSchema: &SchemaSpec{
					Type: "object",
					Properties: map[string]*SchemaSpec{
						"items": {
							Type: "array",
							Items: &SchemaSpec{
								Type: "object",
								Properties: map[string]*SchemaSpec{
									"id":   {Type: "number"},
									"name": {Type: "string"},
								},
								Required: []string{"id"},
							},
						},
					},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()

	// Valid array
	body := `{"items": [{"id": 1, "name": "Item 1"}, {"id": 2}]}`
	req := httptest.NewRequest("POST", "/api/items", strings.NewReader(body))
	result := validator.ValidateRequest(ctx, req, []byte(body))

	if !result.Valid {
		t.Errorf("should pass with valid array, errors: %v", result.Errors)
	}

	// Missing required field in array item
	body = `{"items": [{"id": 1}, {"name": "Missing ID"}]}`
	req = httptest.NewRequest("POST", "/api/items", strings.NewReader(body))
	result = validator.ValidateRequest(ctx, req, []byte(body))

	if result.Valid {
		t.Error("should fail with missing required field in array item")
	}
}

func TestValidator_ValidateResponse(t *testing.T) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users/{id}",
				Method: "GET",
				ResponseSchema: map[int]*SchemaSpec{
					200: {
						Type: "object",
						Properties: map[string]*SchemaSpec{
							"id":   {Type: "number"},
							"name": {Type: "string"},
						},
						Required: []string{"id", "name"},
					},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/users/123", nil)

	// Valid response
	respBody := `{"id": 123, "name": "John"}`
	result := validator.ValidateResponse(ctx, req, 200, nil, []byte(respBody))

	if !result.Valid {
		t.Errorf("should pass with valid response, errors: %v", result.Errors)
	}

	// Missing required field
	respBody = `{"id": 123}`
	result = validator.ValidateResponse(ctx, req, 200, nil, []byte(respBody))

	if result.Valid {
		t.Error("should fail with missing required field")
	}
}

func TestValidator_ModeDisabled(t *testing.T) {
	config := DefaultValidatorConfig()
	config.Mode = ModeDisabled

	validator := NewValidator(config)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/test",
				Method: "GET",
				Headers: []HeaderSpec{
					{Name: "X-Required", Required: true},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/test", nil)

	result := validator.ValidateRequest(ctx, req, nil)

	if !result.Valid {
		t.Error("disabled mode should always pass")
	}
}

func TestValidator_Violations(t *testing.T) {
	config := DefaultValidatorConfig()
	config.RecordViolations = true

	validator := NewValidator(config)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/test",
				Method: "GET",
				Headers: []HeaderSpec{
					{Name: "X-Required", Required: true},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/test", nil)

	validator.ValidateRequest(ctx, req, nil)

	violations := validator.GetViolations()
	if len(violations) != 1 {
		t.Errorf("expected 1 violation, got %d", len(violations))
	}

	// Same violation should increment count
	validator.ValidateRequest(ctx, req, nil)
	violations = validator.GetViolations()
	if len(violations) != 1 {
		t.Errorf("expected still 1 violation, got %d", len(violations))
	}
	if violations[0].Count.Load() != 2 {
		t.Errorf("expected count 2, got %d", violations[0].Count.Load())
	}

	// Clear violations
	validator.ClearViolations()
	violations = validator.GetViolations()
	if len(violations) != 0 {
		t.Errorf("expected 0 violations after clear, got %d", len(violations))
	}
}

func TestContractFilter(t *testing.T) {
	config := DefaultValidatorConfig()
	config.Mode = ModeEnforce

	validator := NewValidator(config)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/test",
				Method: "GET",
				Headers: []HeaderSpec{
					{Name: "X-Required", Required: true},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	filter := NewContractFilter(validator)

	ctx := context.Background()

	// Invalid request should be blocked
	req := httptest.NewRequest("GET", "/api/test", nil)
	allowed, result := filter.ValidateRequest(ctx, req, nil)

	if allowed {
		t.Error("invalid request should be blocked in enforce mode")
	}
	if result.Valid {
		t.Error("result should be invalid")
	}

	// Valid request should pass
	req = httptest.NewRequest("GET", "/api/test", nil)
	req.Header.Set("X-Required", "value")
	allowed, result = filter.ValidateRequest(ctx, req, nil)

	if !allowed {
		t.Error("valid request should be allowed")
	}
	if !result.Valid {
		t.Error("result should be valid")
	}

	stats := filter.GetStats()
	if stats.Processed.Load() != 2 {
		t.Errorf("expected 2 processed, got %d", stats.Processed.Load())
	}
	if stats.Blocked.Load() != 1 {
		t.Errorf("expected 1 blocked, got %d", stats.Blocked.Load())
	}
}

func TestSchemaRegistry(t *testing.T) {
	registry := NewSchemaRegistry()

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
	}

	err := registry.Register(contract)
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}

	retrieved, found := registry.Get("test-service", "1.0.0")
	if !found {
		t.Error("contract should be retrievable")
	}
	if retrieved.Name != contract.Name {
		t.Errorf("expected name %s, got %s", contract.Name, retrieved.Name)
	}

	// Register another version
	contract2 := &Contract{
		Name:     "Test API",
		Version:  "2.0.0",
		Provider: "test-service",
	}
	registry.Register(contract2)

	// Get latest
	latest, found := registry.GetLatest("test-service")
	if !found {
		t.Error("latest should be found")
	}
	if latest.Version != "2.0.0" {
		t.Errorf("expected version 2.0.0, got %s", latest.Version)
	}

	// Get versions
	versions := registry.GetVersions("test-service")
	if len(versions) != 2 {
		t.Errorf("expected 2 versions, got %d", len(versions))
	}
}

func TestBreakingChangeDetector(t *testing.T) {
	detector := NewBreakingChangeDetector(nil)

	old := &Contract{
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "GET",
				ResponseSchema: map[int]*SchemaSpec{
					200: {
						Type: "object",
						Properties: map[string]*SchemaSpec{
							"id":   {Type: "number"},
							"name": {Type: "string"},
						},
					},
				},
			},
		},
	}

	new := &Contract{
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "GET",
				ResponseSchema: map[int]*SchemaSpec{
					200: {
						Type: "object",
						Properties: map[string]*SchemaSpec{
							"id": {Type: "string"}, // Type change
							// name removed
						},
						Required: []string{"id", "email"}, // New required field
					},
				},
			},
		},
	}

	changes := detector.Compare(old, new)

	if len(changes) < 2 {
		t.Errorf("expected at least 2 breaking changes, got %d", len(changes))
	}

	hasTypeChange := false
	hasFieldRemoved := false
	for _, change := range changes {
		if change.Type == "type_change" {
			hasTypeChange = true
		}
		if change.Type == "field_removed" {
			hasFieldRemoved = true
		}
	}

	if !hasTypeChange {
		t.Error("should detect type change")
	}
	if !hasFieldRemoved {
		t.Error("should detect field removal")
	}
}

func TestBreakingChangeDetector_EndpointRemoved(t *testing.T) {
	detector := NewBreakingChangeDetector(nil)

	old := &Contract{
		Endpoints: []EndpointSpec{
			{Path: "/api/users", Method: "GET"},
			{Path: "/api/users", Method: "POST"},
		},
	}

	new := &Contract{
		Endpoints: []EndpointSpec{
			{Path: "/api/users", Method: "GET"},
			// POST removed
		},
	}

	changes := detector.Compare(old, new)

	found := false
	for _, change := range changes {
		if change.Type == "endpoint_removed" {
			found = true
			break
		}
	}

	if !found {
		t.Error("should detect endpoint removal")
	}
}

func TestMatchPath(t *testing.T) {
	tests := []struct {
		pattern string
		path    string
		match   bool
	}{
		{"/api/users", "/api/users", true},
		{"/api/users", "/api/posts", false},
		{"/api/users/{id}", "/api/users/123", true},
		{"/api/users/{id}", "/api/users/abc", true},
		{"/api/users/{id}/posts", "/api/users/123/posts", true},
		{"/api/users/{id}/posts", "/api/users/123/comments", false},
		{"/api/*", "/api/anything", true},
		{"/api/*", "/api/users/123", true},
	}

	for _, tt := range tests {
		t.Run(tt.pattern+"_"+tt.path, func(t *testing.T) {
			result := matchPath(tt.pattern, tt.path)
			if result != tt.match {
				t.Errorf("matchPath(%s, %s) = %v, want %v", tt.pattern, tt.path, result, tt.match)
			}
		})
	}
}

func TestExtractPathParams(t *testing.T) {
	params := extractPathParams("/api/users/{userId}/posts/{postId}", "/api/users/123/posts/456")

	if params["userId"] != "123" {
		t.Errorf("expected userId=123, got %s", params["userId"])
	}
	if params["postId"] != "456" {
		t.Errorf("expected postId=456, got %s", params["postId"])
	}
}

func TestGetJSONType(t *testing.T) {
	tests := []struct {
		value    interface{}
		expected string
	}{
		{nil, "null"},
		{true, "boolean"},
		{false, "boolean"},
		{42.0, "number"},
		{42, "number"},
		{"hello", "string"},
		{[]interface{}{}, "array"},
		{map[string]interface{}{}, "object"},
	}

	for _, tt := range tests {
		result := getJSONType(tt.value)
		if result != tt.expected {
			t.Errorf("getJSONType(%v) = %s, want %s", tt.value, result, tt.expected)
		}
	}
}

func TestValidator_ExportViolations(t *testing.T) {
	config := DefaultValidatorConfig()
	config.RecordViolations = true

	validator := NewValidator(config)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/test",
				Method: "GET",
				Headers: []HeaderSpec{
					{Name: "X-Required", Required: true},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	ctx := context.Background()
	req := httptest.NewRequest("GET", "/api/test", nil)
	validator.ValidateRequest(ctx, req, nil)

	jsonBytes, err := validator.ExportViolations()
	if err != nil {
		t.Fatalf("failed to export: %v", err)
	}

	var exported []*Violation
	if err := json.Unmarshal(jsonBytes, &exported); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if len(exported) != 1 {
		t.Errorf("expected 1 violation, got %d", len(exported))
	}
}

func TestValidatorStats_Snapshot(t *testing.T) {
	stats := &ValidatorStats{}
	stats.TotalValidations.Store(100)
	stats.PassedValidations.Store(80)
	stats.FailedValidations.Store(20)

	snapshot := stats.Snapshot()

	if snapshot["total_validations"] != 100 {
		t.Errorf("expected 100 total, got %d", snapshot["total_validations"])
	}
	if snapshot["passed_validations"] != 80 {
		t.Errorf("expected 80 passed, got %d", snapshot["passed_validations"])
	}
}

func TestReadBody(t *testing.T) {
	body := `{"key": "value"}`
	req := httptest.NewRequest("POST", "/test", strings.NewReader(body))

	// Read once
	data, err := ReadBody(req)
	if err != nil {
		t.Fatalf("failed to read body: %v", err)
	}
	if string(data) != body {
		t.Errorf("expected %s, got %s", body, string(data))
	}

	// Read again (should work because body was restored)
	data, err = ReadBody(req)
	if err != nil {
		t.Fatalf("failed to read body again: %v", err)
	}
	if string(data) != body {
		t.Errorf("expected %s on second read, got %s", body, string(data))
	}
}

func BenchmarkValidator_ValidateRequest(b *testing.B) {
	validator := NewValidator(nil)

	contract := &Contract{
		Name:     "Test API",
		Version:  "1.0.0",
		Provider: "test-service",
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "POST",
				RequestSchema: &SchemaSpec{
					Type: "object",
					Properties: map[string]*SchemaSpec{
						"name":  {Type: "string"},
						"email": {Type: "string"},
						"age":   {Type: "number"},
					},
					Required: []string{"name", "email"},
				},
			},
		},
	}
	validator.RegisterContract(contract)

	body := []byte(`{"name": "John", "email": "john@example.com", "age": 30}`)
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest("POST", "/api/users", nil)
		validator.ValidateRequest(ctx, req, body)
	}
}

func BenchmarkMatchPath(b *testing.B) {
	pattern := "/api/users/{userId}/posts/{postId}/comments"
	path := "/api/users/123/posts/456/comments"

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		matchPath(pattern, path)
	}
}

func BenchmarkBreakingChangeDetector_Compare(b *testing.B) {
	detector := NewBreakingChangeDetector(nil)

	old := &Contract{
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "GET",
				ResponseSchema: map[int]*SchemaSpec{
					200: {
						Type: "object",
						Properties: map[string]*SchemaSpec{
							"id":    {Type: "number"},
							"name":  {Type: "string"},
							"email": {Type: "string"},
						},
					},
				},
			},
		},
	}

	new := &Contract{
		Endpoints: []EndpointSpec{
			{
				Path:   "/api/users",
				Method: "GET",
				ResponseSchema: map[int]*SchemaSpec{
					200: {
						Type: "object",
						Properties: map[string]*SchemaSpec{
							"id":   {Type: "number"},
							"name": {Type: "string"},
						},
					},
				},
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		detector.Compare(old, new)
	}
}
