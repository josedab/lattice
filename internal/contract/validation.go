package contract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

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

// ExportViolations exports violations as JSON.
func (v *Validator) ExportViolations() ([]byte, error) {
	violations := v.GetViolations()
	return json.Marshal(violations)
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
			Field:   path,
			Message: fmt.Sprintf("length less than minimum %d", *schema.MinLength),
			Actual:  fmt.Sprintf("%d", len(str)),
			Code:    "MIN_LENGTH",
		})
	}

	if schema.MaxLength != nil && len(str) > *schema.MaxLength {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   path,
			Message: fmt.Sprintf("length exceeds maximum %d", *schema.MaxLength),
			Actual:  fmt.Sprintf("%d", len(str)),
			Code:    "MAX_LENGTH",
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
			Field:   path,
			Message: fmt.Sprintf("value less than minimum %v", *schema.Minimum),
			Actual:  fmt.Sprintf("%v", num),
			Code:    "MINIMUM",
		})
	}

	if schema.Maximum != nil && num > *schema.Maximum {
		result.Valid = false
		result.Errors = append(result.Errors, ValidationError{
			Field:   path,
			Message: fmt.Sprintf("value exceeds maximum %v", *schema.Maximum),
			Actual:  fmt.Sprintf("%v", num),
			Code:    "MAXIMUM",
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
