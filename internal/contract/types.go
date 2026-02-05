package contract

import (
	"encoding/json"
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
	Mode               ValidationMode
	StrictMode         bool
	AllowUnknownFields bool
	RecordViolations   bool
	MaxViolations      int
	NotifyWebhook      string
	SchemaCache        time.Duration
}

// DefaultValidatorConfig returns sensible defaults.
func DefaultValidatorConfig() *ValidatorConfig {
	return &ValidatorConfig{
		Mode:               ModeWarn,
		StrictMode:         false,
		AllowUnknownFields: true,
		RecordViolations:   true,
		MaxViolations:      1000,
		SchemaCache:        5 * time.Minute,
	}
}

// Contract represents an API contract.
type Contract struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Version   string            `json:"version"`
	Type      ContractType      `json:"type"`
	Provider  string            `json:"provider"`
	Consumer  string            `json:"consumer,omitempty"`
	Schema    json.RawMessage   `json:"schema"`
	Endpoints []EndpointSpec    `json:"endpoints"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at"`
	Metadata  map[string]string `json:"metadata,omitempty"`

	// Parsed schema
	parsed interface{}
	mu     sync.RWMutex
}

// EndpointSpec defines a single endpoint specification.
type EndpointSpec struct {
	Path           string              `json:"path"`
	Method         string              `json:"method"`
	RequestSchema  *SchemaSpec         `json:"request_schema,omitempty"`
	ResponseSchema map[int]*SchemaSpec `json:"response_schema,omitempty"`
	Headers        []HeaderSpec        `json:"headers,omitempty"`
	QueryParams    []ParamSpec         `json:"query_params,omitempty"`
	PathParams     []ParamSpec         `json:"path_params,omitempty"`
	Description    string              `json:"description,omitempty"`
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
	Name     string   `json:"name"`
	Type     string   `json:"type"`
	Required bool     `json:"required"`
	Pattern  string   `json:"pattern,omitempty"`
	Enum     []string `json:"enum,omitempty"`
}

// Validator validates API contracts.
type Validator struct {
	config     *ValidatorConfig
	contracts  sync.Map // map[string]*Contract
	violations *ViolationStore
	stats      *ValidatorStats
	hooks      []ValidationHook
	mu         sync.RWMutex
}

// ValidatorStats tracks validation statistics.
type ValidatorStats struct {
	TotalValidations   atomic.Int64
	PassedValidations  atomic.Int64
	FailedValidations  atomic.Int64
	RequestViolations  atomic.Int64
	ResponseViolations atomic.Int64
	SchemaErrors       atomic.Int64
}

// ValidationHook is called on validation events.
type ValidationHook interface {
	OnValidation(result *ValidationResult)
	OnViolation(violation *Violation)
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
	ID              string              `json:"id"`
	Timestamp       time.Time           `json:"timestamp"`
	ContractID      string              `json:"contract_id"`
	ContractVersion string              `json:"contract_version"`
	Direction       ValidationDirection `json:"direction"`
	Method          string              `json:"method"`
	Path            string              `json:"path"`
	Error           ValidationError     `json:"error"`
	Count           atomic.Int64        `json:"count"`
}

// ViolationStore stores recorded violations.
type ViolationStore struct {
	violations []*Violation
	index      map[string]int // key -> index
	maxSize    int
	mu         sync.RWMutex
}

// ContractFilter implements a filter for contract validation.
type ContractFilter struct {
	validator *Validator
	stats     *ContractFilterStats
}

// ContractFilterStats tracks filter stats.
type ContractFilterStats struct {
	Processed atomic.Int64
	Passed    atomic.Int64
	Failed    atomic.Int64
	Blocked   atomic.Int64
}

// BreakingChangeConfig configures breaking change detection.
type BreakingChangeConfig struct {
	AllowFieldRemoval     bool
	AllowTypeChange       bool
	AllowRequiredAddition bool
}

// BreakingChange represents a breaking change.
type BreakingChange struct {
	Path        string `json:"path"`
	Type        string `json:"type"`
	Description string `json:"description"`
	Severity    string `json:"severity"` // "error" or "warning"
}

// BreakingChangeDetector detects breaking changes between contract versions.
type BreakingChangeDetector struct {
	config *BreakingChangeConfig
}

// SchemaRegistry manages contract schemas.
type SchemaRegistry struct {
	contracts sync.Map // map[string]*Contract
	versions  sync.Map // map[string][]string - service -> versions
	mu        sync.RWMutex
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
