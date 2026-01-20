// Package contract provides API contract testing capabilities for Lattice.
// It supports OpenAPI validation, consumer-driven contracts, and schema evolution.
package contract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
)

// ContractType defines the type of contract.
type ContractType string

const (
	TypeOpenAPI    ContractType = "openapi"
	TypeJSONSchema ContractType = "json_schema"
	TypePact       ContractType = "pact"
	TypeGraphQL    ContractType = "graphql"
	TypeProtobuf   ContractType = "protobuf"
)

// ValidationMode defines how to handle violations.
type ValidationMode string

const (
	ModeEnforce  ValidationMode = "enforce"  // Block non-compliant requests
	ModeWarn     ValidationMode = "warn"     // Log warnings but allow
	ModeAudit    ValidationMode = "audit"    // Just record violations
	ModeDisabled ValidationMode = "disabled" // No validation
)

// ValidatorConfig configures the contract validator.
type ValidatorConfig struct {
	Mode              ValidationMode
	StrictMode        bool
	AllowUnknownFields bool
	RecordViolations  bool
	MaxViolations     int
	NotifyWebhook     string
	SchemaCache       time.Duration
}

// DefaultValidatorConfig returns sensible defaults.
func DefaultValidatorConfig() *ValidatorConfig {
	return &ValidatorConfig{
		Mode:              ModeWarn,
		StrictMode:        false,
		AllowUnknownFields: true,
		RecordViolations:  true,
		MaxViolations:     1000,
		SchemaCache:       5 * time.Minute,
	}
}

// Contract represents an API contract.
type Contract struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Version     string            `json:"version"`
	Type        ContractType      `json:"type"`
	Provider    string            `json:"provider"`
	Consumer    string            `json:"consumer,omitempty"`
	Schema      json.RawMessage   `json:"schema"`
	Endpoints   []EndpointSpec    `json:"endpoints"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	Metadata    map[string]string `json:"metadata,omitempty"`

	// Parsed schema
	parsed interface{}
	mu     sync.RWMutex
}

// EndpointSpec defines a single endpoint specification.
type EndpointSpec struct {
	Path          string              `json:"path"`
	Method        string              `json:"method"`
	RequestSchema *SchemaSpec         `json:"request_schema,omitempty"`
	ResponseSchema map[int]*SchemaSpec `json:"response_schema,omitempty"`
	Headers       []HeaderSpec        `json:"headers,omitempty"`
	QueryParams   []ParamSpec         `json:"query_params,omitempty"`
	PathParams    []ParamSpec         `json:"path_params,omitempty"`
	Description   string              `json:"description,omitempty"`
}

// SchemaSpec defines a JSON schema specification.
type SchemaSpec struct {
	Type       string                 `json:"type"`
	Properties map[string]*SchemaSpec `json:"properties,omitempty"`
	Required   []string               `json:"required,omitempty"`
	Items      *SchemaSpec            `json:"items,omitempty"`
	Pattern    string                 `json:"pattern,omitempty"`
	Enum       []interface{}          `json:"enum,omitempty"`
	Minimum    *float64               `json:"minimum,omitempty"`
	Maximum    *float64               `json:"maximum,omitempty"`
	MinLength  *int                   `json:"minLength,omitempty"`
	MaxLength  *int                   `json:"maxLength,omitempty"`
	Format     string                 `json:"format,omitempty"`
}

// HeaderSpec defines a header specification.
type HeaderSpec struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Pattern  string `json:"pattern,omitempty"`
}

// ParamSpec defines a parameter specification.
type ParamSpec struct {
	Name     string      `json:"name"`
	Type     string      `json:"type"`
	Required bool        `json:"required"`
	Pattern  string      `json:"pattern,omitempty"`
	Enum     []string    `json:"enum,omitempty"`
}

// Validator validates API contracts.
type Validator struct {
	config      *ValidatorConfig
	contracts   sync.Map // map[string]*Contract
	violations  *ViolationStore
	stats       *ValidatorStats
	hooks       []ValidationHook
	mu          sync.RWMutex
}

// ValidatorStats tracks validation statistics.
type ValidatorStats struct {
	TotalValidations atomic.Int64
	PassedValidations atomic.Int64
	FailedValidations atomic.Int64
	RequestViolations atomic.Int64
	ResponseViolations atomic.Int64
	SchemaErrors      atomic.Int64
}

// ValidationHook is called on validation events.
type ValidationHook interface {
	OnValidation(result *ValidationResult)
	OnViolation(violation *Violation)
}

// NewValidator creates a new contract validator.
func NewValidator(config *ValidatorConfig) *Validator {
	if config == nil {
		config = DefaultValidatorConfig()
	}

	return &Validator{
		config: config,
		violations: &ViolationStore{
			violations: make([]*Violation, 0, config.MaxViolations),
			index:      make(map[string]int),
			maxSize:    config.MaxViolations,
		},
		stats: &ValidatorStats{},
	}
}

// RegisterContract registers a contract.
func (v *Validator) RegisterContract(contract *Contract) error {
	if contract.ID == "" {
		contract.ID = generateContractID(contract)
	}
	contract.CreatedAt = time.Now()
	contract.UpdatedAt = time.Now()

	v.contracts.Store(contract.ID, contract)
	return nil
}

// UnregisterContract removes a contract.
func (v *Validator) UnregisterContract(id string) {
	v.contracts.Delete(id)
}

// GetContract retrieves a contract by ID.
func (v *Validator) GetContract(id string) (*Contract, bool) {
	if c, ok := v.contracts.Load(id); ok {
		return c.(*Contract), true
	}
	return nil, false
}

// ListContracts returns all contracts.
func (v *Validator) ListContracts() []*Contract {
	var contracts []*Contract
	v.contracts.Range(func(key, value interface{}) bool {
		contracts = append(contracts, value.(*Contract))
		return true
	})
	return contracts
}

// AddHook adds a validation hook.
func (v *Validator) AddHook(hook ValidationHook) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.hooks = append(v.hooks, hook)
}

// ValidateRequest validates an incoming request.
func (v *Validator) ValidateRequest(ctx context.Context, req *http.Request, body []byte) *ValidationResult {
	v.stats.TotalValidations.Add(1)

	result := &ValidationResult{
		Timestamp: time.Now(),
		Direction: DirectionRequest,
		Method:    req.Method,
		Path:      req.URL.Path,
		Valid:     true,
		Errors:    make([]ValidationError, 0),
	}

	if v.config.Mode == ModeDisabled {
		v.stats.PassedValidations.Add(1)
		return result
	}

	// Find matching contracts
	contracts := v.findMatchingContracts(req.Method, req.URL.Path)
	if len(contracts) == 0 {
		// No contracts found - pass by default
		v.stats.PassedValidations.Add(1)
		return result
	}

	for _, contract := range contracts {
		endpoint := v.findEndpoint(contract, req.Method, req.URL.Path)
		if endpoint == nil {
			continue
		}

		result.ContractID = contract.ID
		result.ContractVersion = contract.Version

		// Validate headers
		for _, headerSpec := range endpoint.Headers {
			v.validateHeader(req.Header, headerSpec, result)
		}

		// Validate query params
		for _, paramSpec := range endpoint.QueryParams {
			v.validateQueryParam(req.URL.Query(), paramSpec, result)
		}

		// Validate path params
		pathParams := extractPathParams(endpoint.Path, req.URL.Path)
		for _, paramSpec := range endpoint.PathParams {
			v.validatePathParam(pathParams, paramSpec, result)
		}

		// Validate request body
		if endpoint.RequestSchema != nil && len(body) > 0 {
			v.validateBody(body, endpoint.RequestSchema, result)
		}
	}

	if result.Valid {
		v.stats.PassedValidations.Add(1)
	} else {
		v.stats.FailedValidations.Add(1)
		v.stats.RequestViolations.Add(int64(len(result.Errors)))

		// Record violations
		if v.config.RecordViolations {
			for _, err := range result.Errors {
				v.recordViolation(result, err)
			}
		}
	}

	v.notifyHooks(result)

	return result
}

// ValidateResponse validates an outgoing response.
func (v *Validator) ValidateResponse(ctx context.Context, req *http.Request, statusCode int, headers http.Header, body []byte) *ValidationResult {
	v.stats.TotalValidations.Add(1)

	result := &ValidationResult{
		Timestamp:  time.Now(),
		Direction:  DirectionResponse,
		Method:     req.Method,
		Path:       req.URL.Path,
		StatusCode: statusCode,
		Valid:      true,
		Errors:     make([]ValidationError, 0),
	}

	if v.config.Mode == ModeDisabled {
		v.stats.PassedValidations.Add(1)
		return result
	}

	contracts := v.findMatchingContracts(req.Method, req.URL.Path)
	if len(contracts) == 0 {
		v.stats.PassedValidations.Add(1)
		return result
	}

	for _, contract := range contracts {
		endpoint := v.findEndpoint(contract, req.Method, req.URL.Path)
		if endpoint == nil {
			continue
		}

		result.ContractID = contract.ID
		result.ContractVersion = contract.Version

		// Validate response body against schema for status code
		if endpoint.ResponseSchema != nil {
			if schema, ok := endpoint.ResponseSchema[statusCode]; ok {
				v.validateBody(body, schema, result)
			}
		}
	}

	if result.Valid {
		v.stats.PassedValidations.Add(1)
	} else {
		v.stats.FailedValidations.Add(1)
		v.stats.ResponseViolations.Add(int64(len(result.Errors)))

		if v.config.RecordViolations {
			for _, err := range result.Errors {
				v.recordViolation(result, err)
			}
		}
	}

	v.notifyHooks(result)

	return result
}

// ValidationDirection indicates request or response.
type ValidationDirection string

const (
	DirectionRequest  ValidationDirection = "request"
	DirectionResponse ValidationDirection = "response"
)

// ValidationResult contains validation results.
type ValidationResult struct {
	Timestamp       time.Time           `json:"timestamp"`
	Direction       ValidationDirection `json:"direction"`
	ContractID      string              `json:"contract_id,omitempty"`
	ContractVersion string              `json:"contract_version,omitempty"`
	Method          string              `json:"method"`
	Path            string              `json:"path"`
	StatusCode      int                 `json:"status_code,omitempty"`
	Valid           bool                `json:"valid"`
	Errors          []ValidationError   `json:"errors,omitempty"`
}

// ValidationError represents a single validation error.
type ValidationError struct {
	Field    string `json:"field"`
	Message  string `json:"message"`
	Expected string `json:"expected,omitempty"`
	Actual   string `json:"actual,omitempty"`
	Code     string `json:"code"`
}

// Violation represents a recorded contract violation.
type Violation struct {
	ID             string              `json:"id"`
	Timestamp      time.Time           `json:"timestamp"`
	ContractID     string              `json:"contract_id"`
	ContractVersion string             `json:"contract_version"`
	Direction      ValidationDirection `json:"direction"`
	Method         string              `json:"method"`
	Path           string              `json:"path"`
	Error          ValidationError     `json:"error"`
	Count          atomic.Int64        `json:"count"`
}

// ViolationStore stores recorded violations.
type ViolationStore struct {
	violations []*Violation
	index      map[string]int // key -> index
	maxSize    int
	mu         sync.RWMutex
}

// findMatchingContracts finds contracts for an endpoint.
func (v *Validator) findMatchingContracts(method, path string) []*Contract {
	var matches []*Contract

	v.contracts.Range(func(key, value interface{}) bool {
		contract := value.(*Contract)
		for _, endpoint := range contract.Endpoints {
			if endpoint.Method == method || endpoint.Method == "*" {
				if matchPath(endpoint.Path, path) {
					matches = append(matches, contract)
					break
				}
			}
		}
		return true
	})

	return matches
}

// findEndpoint finds the endpoint spec for a request.
func (v *Validator) findEndpoint(contract *Contract, method, path string) *EndpointSpec {
	for i := range contract.Endpoints {
		ep := &contract.Endpoints[i]
		if (ep.Method == method || ep.Method == "*") && matchPath(ep.Path, path) {
			return ep
		}
	}
	return nil
}

// validateHeader validates a header against spec.
func (v *Validator) validateHeader(headers http.Header, spec HeaderSpec, result *ValidationResult) {
	value := headers.Get(spec.Name)

	if spec.Required && value == "" {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   "header." + spec.Name,
			Message: "required header missing",
			Code:    "REQUIRED_HEADER",
		})
		return
	}

	if value != "" && spec.Pattern != "" {
		matched, _ := regexp.MatchString(spec.Pattern, value)
		if !matched {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:    "header." + spec.Name,
				Message:  "header value does not match pattern",
				Expected: spec.Pattern,
				Actual:   value,
				Code:     "PATTERN_MISMATCH",
			})
		}
	}
}

// validateQueryParam validates a query parameter.
func (v *Validator) validateQueryParam(query map[string][]string, spec ParamSpec, result *ValidationResult) {
	values, exists := query[spec.Name]

	if spec.Required && (!exists || len(values) == 0) {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   "query." + spec.Name,
			Message: "required query parameter missing",
			Code:    "REQUIRED_PARAM",
		})
		return
	}

	if exists && len(values) > 0 {
		value := values[0]

		if len(spec.Enum) > 0 {
			found := false
			for _, e := range spec.Enum {
				if e == value {
					found = true
					break
				}
			}
			if !found {
				result.Valid = false
				result.Errors = append(result.Errors, ValidationError{
					Field:    "query." + spec.Name,
					Message:  "value not in allowed enum",
					Expected: strings.Join(spec.Enum, ", "),
					Actual:   value,
					Code:     "ENUM_MISMATCH",
				})
			}
		}

		if spec.Pattern != "" {
			matched, _ := regexp.MatchString(spec.Pattern, value)
			if !matched {
				result.Valid = false
				result.Errors = append(result.Errors, ValidationError{
					Field:    "query." + spec.Name,
					Message:  "value does not match pattern",
					Expected: spec.Pattern,
					Actual:   value,
					Code:     "PATTERN_MISMATCH",
				})
			}
		}
	}
}

// validatePathParam validates a path parameter.
func (v *Validator) validatePathParam(params map[string]string, spec ParamSpec, result *ValidationResult) {
	value, exists := params[spec.Name]

	if spec.Required && !exists {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   "path." + spec.Name,
			Message: "required path parameter missing",
			Code:    "REQUIRED_PARAM",
		})
		return
	}

	if exists && spec.Pattern != "" {
		matched, _ := regexp.MatchString(spec.Pattern, value)
		if !matched {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:    "path." + spec.Name,
				Message:  "value does not match pattern",
				Expected: spec.Pattern,
				Actual:   value,
				Code:     "PATTERN_MISMATCH",
			})
		}
	}
}

// validateBody validates a request/response body.
func (v *Validator) validateBody(body []byte, schema *SchemaSpec, result *ValidationResult) {
	if len(body) == 0 {
		return
	}

	var data interface{}
	if err := json.Unmarshal(body, &data); err != nil {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   "body",
			Message: "invalid JSON: " + err.Error(),
			Code:    "INVALID_JSON",
		})
		return
	}

	v.validateValue("body", data, schema, result)
}

// validateValue recursively validates a value against schema.
func (v *Validator) validateValue(path string, value interface{}, schema *SchemaSpec, result *ValidationResult) {
	if schema == nil {
		return
	}

	// Type validation
	actualType := getJSONType(value)
	if schema.Type != "" && actualType != schema.Type {
		// Allow null for optional fields
		if actualType != "null" {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:    path,
				Message:  "type mismatch",
				Expected: schema.Type,
				Actual:   actualType,
				Code:     "TYPE_MISMATCH",
			})
			return
		}
	}

	switch schema.Type {
	case "object":
		v.validateObject(path, value, schema, result)
	case "array":
		v.validateArray(path, value, schema, result)
	case "string":
		v.validateString(path, value, schema, result)
	case "number", "integer":
		v.validateNumber(path, value, schema, result)
	}
}

// validateObject validates an object value.
func (v *Validator) validateObject(path string, value interface{}, schema *SchemaSpec, result *ValidationResult) {
	obj, ok := value.(map[string]interface{})
	if !ok {
		return
	}

	// Check required fields
	for _, required := range schema.Required {
		if _, exists := obj[required]; !exists {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:   path + "." + required,
				Message: "required field missing",
				Code:    "REQUIRED_FIELD",
			})
		}
	}

	// Validate properties
	for name, propSchema := range schema.Properties {
		if propValue, exists := obj[name]; exists {
			v.validateValue(path+"."+name, propValue, propSchema, result)
		}
	}

	// Check for unknown fields in strict mode
	if v.config.StrictMode && !v.config.AllowUnknownFields {
		for name := range obj {
			if _, defined := schema.Properties[name]; !defined {
				result.Valid = false
				result.Errors = append(result.Errors, ValidationError{
					Field:   path + "." + name,
					Message: "unknown field",
					Code:    "UNKNOWN_FIELD",
				})
			}
		}
	}
}

// validateArray validates an array value.
func (v *Validator) validateArray(path string, value interface{}, schema *SchemaSpec, result *ValidationResult) {
	arr, ok := value.([]interface{})
	if !ok {
		return
	}

	if schema.Items != nil {
		for i, item := range arr {
			v.validateValue(fmt.Sprintf("%s[%d]", path, i), item, schema.Items, result)
		}
	}
}

// validateString validates a string value.
func (v *Validator) validateString(path string, value interface{}, schema *SchemaSpec, result *ValidationResult) {
	str, ok := value.(string)
	if !ok {
		return
	}

	// Pattern validation
	if schema.Pattern != "" {
		matched, _ := regexp.MatchString(schema.Pattern, str)
		if !matched {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:    path,
				Message:  "does not match pattern",
				Expected: schema.Pattern,
				Actual:   str,
				Code:     "PATTERN_MISMATCH",
			})
		}
	}

	// Enum validation
	if len(schema.Enum) > 0 {
		found := false
		for _, e := range schema.Enum {
			if e == str {
				found = true
				break
			}
		}
		if !found {
			result.Valid = false
			result.Errors = append(result.Errors, ValidationError{
				Field:   path,
				Message: "value not in enum",
				Actual:  str,
				Code:    "ENUM_MISMATCH",
			})
		}
	}

	// Length validation
	if schema.MinLength != nil && len(str) < *schema.MinLength {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:    path,
			Message:  fmt.Sprintf("length less than minimum %d", *schema.MinLength),
			Actual:   fmt.Sprintf("%d", len(str)),
			Code:     "MIN_LENGTH",
		})
	}

	if schema.MaxLength != nil && len(str) > *schema.MaxLength {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:    path,
			Message:  fmt.Sprintf("length exceeds maximum %d", *schema.MaxLength),
			Actual:   fmt.Sprintf("%d", len(str)),
			Code:     "MAX_LENGTH",
		})
	}
}

// validateNumber validates a number value.
func (v *Validator) validateNumber(path string, value interface{}, schema *SchemaSpec, result *ValidationResult) {
	var num float64
	switch n := value.(type) {
	case float64:
		num = n
	case int:
		num = float64(n)
	default:
		return
	}

	if schema.Minimum != nil && num < *schema.Minimum {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:    path,
			Message:  fmt.Sprintf("value less than minimum %v", *schema.Minimum),
			Actual:   fmt.Sprintf("%v", num),
			Code:     "MINIMUM",
		})
	}

	if schema.Maximum != nil && num > *schema.Maximum {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:    path,
			Message:  fmt.Sprintf("value exceeds maximum %v", *schema.Maximum),
			Actual:   fmt.Sprintf("%v", num),
			Code:     "MAXIMUM",
		})
	}
}

// recordViolation records a contract violation.
func (v *Validator) recordViolation(result *ValidationResult, err ValidationError) {
	violation := &Violation{
		ID:              generateViolationID(result, err),
		Timestamp:       result.Timestamp,
		ContractID:      result.ContractID,
		ContractVersion: result.ContractVersion,
		Direction:       result.Direction,
		Method:          result.Method,
		Path:            result.Path,
		Error:           err,
	}

	v.violations.Add(violation)

	// Notify hooks
	v.mu.RLock()
	hooks := v.hooks
	v.mu.RUnlock()

	for _, hook := range hooks {
		hook.OnViolation(violation)
	}
}

// notifyHooks notifies validation hooks.
func (v *Validator) notifyHooks(result *ValidationResult) {
	v.mu.RLock()
	hooks := v.hooks
	v.mu.RUnlock()

	for _, hook := range hooks {
		hook.OnValidation(result)
	}
}

// GetViolations returns recorded violations.
func (v *Validator) GetViolations() []*Violation {
	return v.violations.GetAll()
}

// ClearViolations clears recorded violations.
func (v *Validator) ClearViolations() {
	v.violations.Clear()
}

// GetStats returns validator statistics.
func (v *Validator) GetStats() *ValidatorStats {
	return v.stats
}

// Add adds a violation.
func (vs *ViolationStore) Add(violation *Violation) {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	// Check if similar violation exists
	key := vs.violationKey(violation)
	if idx, exists := vs.index[key]; exists {
		vs.violations[idx].Count.Add(1)
		return
	}

	if len(vs.violations) >= vs.maxSize {
		// Remove oldest
		oldKey := vs.violationKey(vs.violations[0])
		delete(vs.index, oldKey)
		vs.violations = vs.violations[1:]
		// Update indices
		vs.index = make(map[string]int)
		for i, v := range vs.violations {
			vs.index[vs.violationKey(v)] = i
		}
	}

	violation.Count.Store(1)
	vs.index[key] = len(vs.violations)
	vs.violations = append(vs.violations, violation)
}

// GetAll returns all violations.
func (vs *ViolationStore) GetAll() []*Violation {
	vs.mu.RLock()
	defer vs.mu.RUnlock()

	result := make([]*Violation, len(vs.violations))
	copy(result, vs.violations)
	return result
}

// Clear clears all violations.
func (vs *ViolationStore) Clear() {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	vs.violations = vs.violations[:0]
	vs.index = make(map[string]int)
}

func (vs *ViolationStore) violationKey(v *Violation) string {
	return fmt.Sprintf("%s:%s:%s:%s:%s", v.ContractID, v.Direction, v.Method, v.Path, v.Error.Code)
}

// ContractFilter implements a filter for contract validation.
type ContractFilter struct {
	validator *Validator
	stats     *ContractFilterStats
}

// ContractFilterStats tracks filter stats.
type ContractFilterStats struct {
	Processed     atomic.Int64
	Passed        atomic.Int64
	Failed        atomic.Int64
	Blocked       atomic.Int64
}

// NewContractFilter creates a contract filter.
func NewContractFilter(validator *Validator) *ContractFilter {
	return &ContractFilter{
		validator: validator,
		stats:     &ContractFilterStats{},
	}
}

// ValidateRequest validates request and potentially blocks.
func (f *ContractFilter) ValidateRequest(ctx context.Context, req *http.Request, body []byte) (bool, *ValidationResult) {
	f.stats.Processed.Add(1)

	result := f.validator.ValidateRequest(ctx, req, body)

	if result.Valid {
		f.stats.Passed.Add(1)
		return true, result
	}

	f.stats.Failed.Add(1)

	// Check if we should block
	if f.validator.config.Mode == ModeEnforce {
		f.stats.Blocked.Add(1)
		return false, result
	}

	return true, result
}

// GetStats returns filter stats.
func (f *ContractFilter) GetStats() *ContractFilterStats {
	return f.stats
}

// SchemaRegistry manages contract schemas.
type SchemaRegistry struct {
	contracts   sync.Map // map[string]*Contract
	versions    sync.Map // map[string][]string - service -> versions
	mu          sync.RWMutex
}

// NewSchemaRegistry creates a schema registry.
func NewSchemaRegistry() *SchemaRegistry {
	return &SchemaRegistry{}
}

// Register registers a contract.
func (sr *SchemaRegistry) Register(contract *Contract) error {
	key := sr.contractKey(contract.Provider, contract.Version)
	sr.contracts.Store(key, contract)

	// Track versions
	sr.mu.Lock()
	defer sr.mu.Unlock()

	var versions []string
	if v, ok := sr.versions.Load(contract.Provider); ok {
		versions = v.([]string)
	}

	found := false
	for _, ver := range versions {
		if ver == contract.Version {
			found = true
			break
		}
	}
	if !found {
		versions = append(versions, contract.Version)
		sort.Strings(versions)
		sr.versions.Store(contract.Provider, versions)
	}

	return nil
}

// Get retrieves a contract.
func (sr *SchemaRegistry) Get(provider, version string) (*Contract, bool) {
	key := sr.contractKey(provider, version)
	if c, ok := sr.contracts.Load(key); ok {
		return c.(*Contract), true
	}
	return nil, false
}

// GetLatest gets the latest version of a contract.
func (sr *SchemaRegistry) GetLatest(provider string) (*Contract, bool) {
	if v, ok := sr.versions.Load(provider); ok {
		versions := v.([]string)
		if len(versions) > 0 {
			return sr.Get(provider, versions[len(versions)-1])
		}
	}
	return nil, false
}

// GetVersions returns all versions for a provider.
func (sr *SchemaRegistry) GetVersions(provider string) []string {
	if v, ok := sr.versions.Load(provider); ok {
		versions := v.([]string)
		result := make([]string, len(versions))
		copy(result, versions)
		return result
	}
	return nil
}

func (sr *SchemaRegistry) contractKey(provider, version string) string {
	return provider + ":" + version
}

// BreakingChangeDetector detects breaking changes between contract versions.
type BreakingChangeDetector struct {
	config *BreakingChangeConfig
}

// BreakingChangeConfig configures breaking change detection.
type BreakingChangeConfig struct {
	AllowFieldRemoval     bool
	AllowTypeChange       bool
	AllowRequiredAddition bool
}

// NewBreakingChangeDetector creates a detector.
func NewBreakingChangeDetector(config *BreakingChangeConfig) *BreakingChangeDetector {
	if config == nil {
		config = &BreakingChangeConfig{}
	}
	return &BreakingChangeDetector{config: config}
}

// BreakingChange represents a breaking change.
type BreakingChange struct {
	Path        string `json:"path"`
	Type        string `json:"type"`
	Description string `json:"description"`
	Severity    string `json:"severity"` // "error" or "warning"
}

// Compare compares two contracts for breaking changes.
func (d *BreakingChangeDetector) Compare(old, new *Contract) []BreakingChange {
	var changes []BreakingChange

	// Check for removed endpoints
	for _, oldEp := range old.Endpoints {
		found := false
		for _, newEp := range new.Endpoints {
			if oldEp.Method == newEp.Method && oldEp.Path == newEp.Path {
				found = true
				changes = append(changes, d.compareEndpoints(&oldEp, &newEp)...)
				break
			}
		}
		if !found {
			changes = append(changes, BreakingChange{
				Path:        oldEp.Method + " " + oldEp.Path,
				Type:        "endpoint_removed",
				Description: "Endpoint was removed",
				Severity:    "error",
			})
		}
	}

	return changes
}

// compareEndpoints compares two endpoints.
func (d *BreakingChangeDetector) compareEndpoints(old, new *EndpointSpec) []BreakingChange {
	var changes []BreakingChange
	basePath := old.Method + " " + old.Path

	// Compare request schema
	if old.RequestSchema != nil && new.RequestSchema != nil {
		schemaChanges := d.compareSchemas(basePath+".request", old.RequestSchema, new.RequestSchema)
		changes = append(changes, schemaChanges...)
	}

	// Compare response schemas
	for code, oldSchema := range old.ResponseSchema {
		if newSchema, ok := new.ResponseSchema[code]; ok {
			schemaChanges := d.compareSchemas(fmt.Sprintf("%s.response[%d]", basePath, code), oldSchema, newSchema)
			changes = append(changes, schemaChanges...)
		}
	}

	return changes
}

// compareSchemas compares two schemas.
func (d *BreakingChangeDetector) compareSchemas(path string, old, new *SchemaSpec) []BreakingChange {
	var changes []BreakingChange

	// Type change
	if old.Type != new.Type && !d.config.AllowTypeChange {
		changes = append(changes, BreakingChange{
			Path:        path,
			Type:        "type_change",
			Description: fmt.Sprintf("Type changed from %s to %s", old.Type, new.Type),
			Severity:    "error",
		})
	}

	// Check for removed fields
	if !d.config.AllowFieldRemoval {
		for name := range old.Properties {
			if _, exists := new.Properties[name]; !exists {
				changes = append(changes, BreakingChange{
					Path:        path + "." + name,
					Type:        "field_removed",
					Description: "Field was removed",
					Severity:    "error",
				})
			}
		}
	}

	// Check for new required fields
	if !d.config.AllowRequiredAddition {
		oldRequired := make(map[string]bool)
		for _, r := range old.Required {
			oldRequired[r] = true
		}

		for _, r := range new.Required {
			if !oldRequired[r] {
				changes = append(changes, BreakingChange{
					Path:        path + "." + r,
					Type:        "required_added",
					Description: "New required field added",
					Severity:    "error",
				})
			}
		}
	}

	// Recursively compare properties
	for name, oldProp := range old.Properties {
		if newProp, exists := new.Properties[name]; exists {
			propChanges := d.compareSchemas(path+"."+name, oldProp, newProp)
			changes = append(changes, propChanges...)
		}
	}

	return changes
}

// Helper functions

func generateContractID(contract *Contract) string {
	h := sha256.New()
	h.Write([]byte(contract.Provider))
	h.Write([]byte(contract.Version))
	h.Write([]byte(contract.Name))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func generateViolationID(result *ValidationResult, err ValidationError) string {
	h := sha256.New()
	h.Write([]byte(result.ContractID))
	h.Write([]byte(result.Path))
	h.Write([]byte(err.Field))
	h.Write([]byte(err.Code))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func matchPath(pattern, path string) bool {
	// Handle path parameters like /users/{id}
	patternParts := strings.Split(pattern, "/")
	pathParts := strings.Split(path, "/")

	if len(patternParts) != len(pathParts) {
		// Check for wildcard
		if !strings.Contains(pattern, "*") {
			return false
		}
	}

	for i, pp := range patternParts {
		if i >= len(pathParts) {
			return pp == "*"
		}

		if pp == "*" {
			return true
		}

		if strings.HasPrefix(pp, "{") && strings.HasSuffix(pp, "}") {
			continue // Path parameter, matches anything
		}

		if pp != pathParts[i] {
			return false
		}
	}

	return len(patternParts) == len(pathParts)
}

func extractPathParams(pattern, path string) map[string]string {
	params := make(map[string]string)

	patternParts := strings.Split(pattern, "/")
	pathParts := strings.Split(path, "/")

	for i, pp := range patternParts {
		if i >= len(pathParts) {
			break
		}

		if strings.HasPrefix(pp, "{") && strings.HasSuffix(pp, "}") {
			name := pp[1 : len(pp)-1]
			params[name] = pathParts[i]
		}
	}

	return params
}

func getJSONType(value interface{}) string {
	switch value.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64, int:
		return "number"
	case string:
		return "string"
	case []interface{}:
		return "array"
	case map[string]interface{}:
		return "object"
	default:
		return "unknown"
	}
}

// ExportViolations exports violations as JSON.
func (v *Validator) ExportViolations() ([]byte, error) {
	violations := v.GetViolations()
	return json.Marshal(violations)
}

// StatsSnapshot returns a snapshot of stats.
func (s *ValidatorStats) Snapshot() map[string]int64 {
	return map[string]int64{
		"total_validations":   s.TotalValidations.Load(),
		"passed_validations":  s.PassedValidations.Load(),
		"failed_validations":  s.FailedValidations.Load(),
		"request_violations":  s.RequestViolations.Load(),
		"response_violations": s.ResponseViolations.Load(),
		"schema_errors":       s.SchemaErrors.Load(),
	}
}

// ReadBody reads and returns the request body, restoring it for re-reading.
func ReadBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}

	body, err := io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return nil, err
	}

	req.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}
