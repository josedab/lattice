package contract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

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

// NewBreakingChangeDetector creates a detector.
func NewBreakingChangeDetector(config *BreakingChangeConfig) *BreakingChangeDetector {
	if config == nil {
		config = &BreakingChangeConfig{}
	}
	return &BreakingChangeDetector{config: config}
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
