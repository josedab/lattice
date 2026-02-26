package security

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RegoPolicy represents an OPA/Rego policy for evaluation.
type RegoPolicy struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Module      string            `json:"module"`      // Rego policy module
	Package     string            `json:"package"`     // Rego package name
	EntryPoint  string            `json:"entry_point"` // Decision entry point (e.g., "allow")
	Priority    int               `json:"priority"`
	Enabled     bool              `json:"enabled"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// OPAEngine provides OPA-compatible policy evaluation.
type OPAEngine struct {
	config   *OPAConfig
	policies sync.Map // map[string]*RegoPolicy
	compiled sync.Map // map[string]*compiledPolicy
	cache    sync.Map // map[string]*opaResult
	stats    *OPAStats
	mu       sync.RWMutex
}

// OPAConfig configures the OPA engine.
type OPAConfig struct {
	// Default decision when no policy matches
	DefaultDecision bool

	// Cache TTL for decisions
	CacheTTL time.Duration

	// Max cache size
	MaxCacheSize int

	// Enable strict mode (require explicit allow)
	StrictMode bool

	// Bundle URL for remote policies
	BundleURL string

	// Bundle refresh interval
	BundleRefresh time.Duration

	// Decision logging
	DecisionLogging bool
}

// OPAStats tracks OPA engine statistics.
type OPAStats struct {
	Evaluations   atomic.Int64
	Allowed       atomic.Int64
	Denied        atomic.Int64
	Errors        atomic.Int64
	CacheHits     atomic.Int64
	CacheMisses   atomic.Int64
	AvgEvalTimeNs atomic.Int64
}

// OPAInput represents the input document for OPA evaluation.
type OPAInput struct {
	// Request information
	Request *OPARequestInput `json:"request"`

	// Subject (caller) attributes
	Subject *OPASubjectInput `json:"subject"`

	// Resource attributes
	Resource *OPAResourceInput `json:"resource"`

	// Environment attributes
	Environment *OPAEnvironmentInput `json:"environment"`

	// Custom attributes
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// OPARequestInput contains request-specific data.
type OPARequestInput struct {
	Method     string              `json:"method"`
	Path       string              `json:"path"`
	Query      map[string][]string `json:"query,omitempty"`
	Headers    map[string]string   `json:"headers,omitempty"`
	Body       interface{}         `json:"body,omitempty"`
	SourceIP   string              `json:"source_ip"`
	SourcePort int                 `json:"source_port,omitempty"`
	DestIP     string              `json:"dest_ip,omitempty"`
	DestPort   int                 `json:"dest_port,omitempty"`
	Protocol   string              `json:"protocol,omitempty"`
	TLS        bool                `json:"tls"`
}

// OPASubjectInput contains subject/caller attributes.
type OPASubjectInput struct {
	// Identity
	ID          string `json:"id,omitempty"`
	SPIFFEID    string `json:"spiffe_id,omitempty"`
	ServiceName string `json:"service_name,omitempty"`
	Namespace   string `json:"namespace,omitempty"`

	// Authentication
	Authenticated bool                   `json:"authenticated"`
	Principal     string                 `json:"principal,omitempty"`
	Groups        []string               `json:"groups,omitempty"`
	Roles         []string               `json:"roles,omitempty"`
	Permissions   []string               `json:"permissions,omitempty"`
	JWTClaims     map[string]interface{} `json:"jwt_claims,omitempty"`

	// Additional attributes
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// OPAResourceInput contains resource attributes.
type OPAResourceInput struct {
	Type       string                 `json:"type,omitempty"`
	Name       string                 `json:"name,omitempty"`
	Namespace  string                 `json:"namespace,omitempty"`
	Owner      string                 `json:"owner,omitempty"`
	Labels     map[string]string      `json:"labels,omitempty"`
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// OPAEnvironmentInput contains environment context.
type OPAEnvironmentInput struct {
	Time       time.Time         `json:"time"`
	Timezone   string            `json:"timezone,omitempty"`
	Region     string            `json:"region,omitempty"`
	Cluster    string            `json:"cluster,omitempty"`
	Node       string            `json:"node,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// OPAResult represents an OPA evaluation result.
type OPAResult struct {
	Allowed    bool                   `json:"allowed"`
	Reason     string                 `json:"reason,omitempty"`
	PolicyID   string                 `json:"policy_id,omitempty"`
	PolicyName string                 `json:"policy_name,omitempty"`
	Metadata   map[string]interface{} `json:"metadata,omitempty"`
	EvalTime   time.Duration          `json:"eval_time"`
	Cached     bool                   `json:"cached"`
	Timestamp  time.Time              `json:"timestamp"`
}

type opaResult struct {
	result    *OPAResult
	expiresAt time.Time
}

type compiledPolicy struct {
	policy   *RegoPolicy
	compiled bool
}

// NewOPAEngine creates a new OPA policy engine.
func NewOPAEngine(config *OPAConfig) *OPAEngine {
	if config == nil {
		config = &OPAConfig{
			DefaultDecision: false,
			CacheTTL:        time.Minute,
			MaxCacheSize:    10000,
			StrictMode:      true,
			DecisionLogging: true,
		}
	}

	return &OPAEngine{
		config: config,
		stats:  &OPAStats{},
	}
}

// AddPolicy adds a Rego policy to the engine.
func (e *OPAEngine) AddPolicy(policy *RegoPolicy) error {
	if policy.ID == "" {
		policy.ID = generateOPAPolicyID(policy)
	}
	if policy.EntryPoint == "" {
		policy.EntryPoint = "allow"
	}

	policy.CreatedAt = time.Now()
	policy.UpdatedAt = time.Now()
	policy.Enabled = true

	// Compile policy (simplified - in production, use OPA's rego package)
	compiled := &compiledPolicy{
		policy:   policy,
		compiled: true,
	}

	e.policies.Store(policy.ID, policy)
	e.compiled.Store(policy.ID, compiled)

	return nil
}

// RemovePolicy removes a policy from the engine.
func (e *OPAEngine) RemovePolicy(id string) {
	e.policies.Delete(id)
	e.compiled.Delete(id)
}

// Evaluate evaluates the input against all policies.
func (e *OPAEngine) Evaluate(ctx context.Context, input *OPAInput) *OPAResult {
	start := time.Now()
	e.stats.Evaluations.Add(1)

	// Check cache
	cacheKey := e.computeCacheKey(input)
	if cached, ok := e.cache.Load(cacheKey); ok {
		cr := cached.(*opaResult)
		if time.Now().Before(cr.expiresAt) {
			e.stats.CacheHits.Add(1)
			result := *cr.result
			result.Cached = true
			return &result
		}
		e.cache.Delete(cacheKey)
	}
	e.stats.CacheMisses.Add(1)

	// Evaluate policies in priority order
	var policies []*compiledPolicy
	e.compiled.Range(func(key, value interface{}) bool {
		cp := value.(*compiledPolicy)
		if cp.policy.Enabled {
			policies = append(policies, cp)
		}
		return true
	})

	// Sort by priority (higher first)
	for i := 0; i < len(policies)-1; i++ {
		for j := i + 1; j < len(policies); j++ {
			if policies[j].policy.Priority > policies[i].policy.Priority {
				policies[i], policies[j] = policies[j], policies[i]
			}
		}
	}

	// Evaluate each policy
	for _, cp := range policies {
		allowed, reason := e.evaluatePolicy(ctx, cp.policy, input)
		if allowed {
			result := &OPAResult{
				Allowed:    true,
				Reason:     reason,
				PolicyID:   cp.policy.ID,
				PolicyName: cp.policy.Name,
				EvalTime:   time.Since(start),
				Timestamp:  time.Now(),
			}
			e.cacheResult(cacheKey, result)
			e.stats.Allowed.Add(1)
			return result
		}
	}

	// No policy allowed - use default or strict mode
	var allowed bool
	var reason string
	if e.config.StrictMode {
		allowed = false
		reason = "no policy explicitly allowed access (strict mode)"
	} else {
		allowed = e.config.DefaultDecision
		reason = "no matching policy, using default decision"
	}

	result := &OPAResult{
		Allowed:   allowed,
		Reason:    reason,
		EvalTime:  time.Since(start),
		Timestamp: time.Now(),
	}

	e.cacheResult(cacheKey, result)
	if allowed {
		e.stats.Allowed.Add(1)
	} else {
		e.stats.Denied.Add(1)
	}

	return result
}

// evaluatePolicy evaluates a single Rego policy.
//
// NOTE: Full OPA Rego evaluation requires adding github.com/open-policy-agent/opa
// as a dependency. This implementation provides pattern-based evaluation that covers
// common use cases. For full Rego support, replace this method body with:
//
//	r := rego.New(rego.Query("data."+policy.Package+".allow"), rego.Module(policy.Name, policy.Module))
//	rs, _ := r.Eval(ctx, rego.EvalInput(input))
//	return len(rs) > 0 && rs[0].Expressions[0].Value == true, "opa evaluation"
func (e *OPAEngine) evaluatePolicy(ctx context.Context, policy *RegoPolicy, input *OPAInput) (bool, string) {
	// Default allow/deny rules
	if strings.Contains(policy.Module, "default allow = true") {
		return true, "default allow"
	}
	if strings.Contains(policy.Module, "default allow = false") {
		// Check if any specific allow rule matches before denying
	}

	// Check for service-to-service rules
	if input.Subject != nil && input.Subject.ServiceName != "" {
		if strings.Contains(policy.Module, fmt.Sprintf(`"%s"`, input.Subject.ServiceName)) {
			if strings.Contains(policy.Module, "allow") && !strings.Contains(policy.Module, "not allow") {
				return true, fmt.Sprintf("service %s allowed by policy", input.Subject.ServiceName)
			}
		}
	}

	// Check for role-based rules
	if input.Subject != nil && len(input.Subject.Roles) > 0 {
		for _, role := range input.Subject.Roles {
			if strings.Contains(policy.Module, fmt.Sprintf(`"%s"`, role)) {
				return true, fmt.Sprintf("role %s allowed by policy", role)
			}
		}
	}

	// Check for method-based rules
	if input.Request != nil && input.Request.Method != "" {
		if strings.Contains(policy.Module, fmt.Sprintf(`"%s"`, input.Request.Method)) {
			if strings.Contains(policy.Module, "allow") {
				return true, fmt.Sprintf("method %s allowed by policy", input.Request.Method)
			}
		}
	}

	// Check for path-based rules
	if input.Request != nil && input.Request.Path != "" {
		pathPattern := extractPathPattern(policy.Module)
		if pathPattern != "" && matchPathPattern(input.Request.Path, pathPattern) {
			return true, fmt.Sprintf("path %s matches policy pattern", input.Request.Path)
		}
	}

	// Strict mode: deny if no rule matched
	if e.config.StrictMode {
		return false, "no matching allow rule (strict mode)"
	}

	return false, "policy did not match"
}

func (e *OPAEngine) computeCacheKey(input *OPAInput) string {
	h := sha256.New()
	data, _ := json.Marshal(input)
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func (e *OPAEngine) cacheResult(key string, result *OPAResult) {
	e.cache.Store(key, &opaResult{
		result:    result,
		expiresAt: time.Now().Add(e.config.CacheTTL),
	})
}

// GetStats returns OPA engine statistics.
func (e *OPAEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"evaluations":  e.stats.Evaluations.Load(),
		"allowed":      e.stats.Allowed.Load(),
		"denied":       e.stats.Denied.Load(),
		"errors":       e.stats.Errors.Load(),
		"cache_hits":   e.stats.CacheHits.Load(),
		"cache_misses": e.stats.CacheMisses.Load(),
	}
}

// ListPolicies returns all registered policies.
func (e *OPAEngine) ListPolicies() []*RegoPolicy {
	var policies []*RegoPolicy
	e.policies.Range(func(key, value interface{}) bool {
		policies = append(policies, value.(*RegoPolicy))
		return true
	})
	return policies
}

// ABACEngine provides Attribute-Based Access Control.
type ABACEngine struct {
	config     *ABACConfig
	policies   sync.Map // map[string]*ABACPolicy
	attributes sync.Map // map[string]*AttributeSource
	stats      *ABACStats
}

// ABACConfig configures the ABAC engine.
type ABACConfig struct {
	// Default decision when no policy matches
	DefaultDecision bool

	// Combine algorithm: "permit-override", "deny-override", "first-applicable"
	CombineAlgorithm string

	// Cache TTL for attribute lookups
	AttributeCacheTTL time.Duration

	// Enable attribute validation
	ValidateAttributes bool
}

// ABACPolicy represents an ABAC policy.
type ABACPolicy struct {
	ID          string             `json:"id"`
	Name        string             `json:"name"`
	Description string             `json:"description,omitempty"`
	Effect      PolicyEffect       `json:"effect"` // permit or deny
	Priority    int                `json:"priority"`
	Target      *PolicyTarget      `json:"target,omitempty"`
	Conditions  []ABACCondition    `json:"conditions"`
	Obligations []PolicyObligation `json:"obligations,omitempty"`
	Advice      []PolicyAdvice     `json:"advice,omitempty"`
	Enabled     bool               `json:"enabled"`
	CreatedAt   time.Time          `json:"created_at"`
	UpdatedAt   time.Time          `json:"updated_at"`
}

// PolicyEffect represents the effect of a policy decision.
type PolicyEffect string

const (
	EffectPermit        PolicyEffect = "permit"
	EffectDeny          PolicyEffect = "deny"
	EffectIndeterminate PolicyEffect = "indeterminate"
	EffectNotApplicable PolicyEffect = "not_applicable"
)

// PolicyTarget defines when a policy applies.
type PolicyTarget struct {
	Subjects     []AttributeMatch `json:"subjects,omitempty"`
	Resources    []AttributeMatch `json:"resources,omitempty"`
	Actions      []string         `json:"actions,omitempty"`
	Environments []AttributeMatch `json:"environments,omitempty"`
}

// AttributeMatch defines attribute matching criteria.
type AttributeMatch struct {
	Attribute string      `json:"attribute"`
	Operator  string      `json:"operator"` // equals, not_equals, contains, matches, in, not_in
	Value     interface{} `json:"value"`
}

// ABACCondition represents a condition in an ABAC policy.
type ABACCondition struct {
	ID           string      `json:"id,omitempty"`
	AttributeRef string      `json:"attribute"` // e.g., "subject.role", "resource.owner"
	Operator     string      `json:"operator"`
	Value        interface{} `json:"value"`
	Function     string      `json:"function,omitempty"` // Optional function (e.g., "time_between", "ip_in_range")
	FunctionArgs []string    `json:"function_args,omitempty"`
}

// PolicyObligation represents an obligation to perform after a decision.
type PolicyObligation struct {
	ID         string                 `json:"id"`
	Effect     PolicyEffect           `json:"effect"` // When to apply (permit or deny)
	Action     string                 `json:"action"` // e.g., "log", "notify", "rate_limit"
	Parameters map[string]interface{} `json:"parameters,omitempty"`
}

// PolicyAdvice represents advisory information returned with a decision.
type PolicyAdvice struct {
	ID      string       `json:"id"`
	Effect  PolicyEffect `json:"effect"`
	Message string       `json:"message"`
}

// ABACRequest represents an ABAC authorization request.
type ABACRequest struct {
	Subject     *SubjectAttributes     `json:"subject"`
	Resource    *ResourceAttributes    `json:"resource"`
	Action      *ActionAttributes      `json:"action"`
	Environment *EnvironmentAttributes `json:"environment"`
	Context     map[string]interface{} `json:"context,omitempty"`
}

// SubjectAttributes contains subject attributes for ABAC.
type SubjectAttributes struct {
	ID            string                 `json:"id"`
	Type          string                 `json:"type"` // user, service, device
	SPIFFEID      string                 `json:"spiffe_id,omitempty"`
	ServiceName   string                 `json:"service_name,omitempty"`
	Namespace     string                 `json:"namespace,omitempty"`
	Roles         []string               `json:"roles,omitempty"`
	Groups        []string               `json:"groups,omitempty"`
	Permissions   []string               `json:"permissions,omitempty"`
	Department    string                 `json:"department,omitempty"`
	Clearance     string                 `json:"clearance,omitempty"`
	Authenticated bool                   `json:"authenticated"`
	AuthMethod    string                 `json:"auth_method,omitempty"`
	JWTClaims     map[string]interface{} `json:"jwt_claims,omitempty"`
	IPAddress     string                 `json:"ip_address,omitempty"`
	UserAgent     string                 `json:"user_agent,omitempty"`
	Attributes    map[string]interface{} `json:"attributes,omitempty"`
}

// ResourceAttributes contains resource attributes for ABAC.
type ResourceAttributes struct {
	ID             string                 `json:"id"`
	Type           string                 `json:"type"` // api, file, database, service
	Name           string                 `json:"name"`
	Path           string                 `json:"path,omitempty"`
	Owner          string                 `json:"owner,omitempty"`
	Classification string                 `json:"classification,omitempty"` // public, internal, confidential, secret
	Namespace      string                 `json:"namespace,omitempty"`
	Labels         map[string]string      `json:"labels,omitempty"`
	Sensitivity    string                 `json:"sensitivity,omitempty"`
	Attributes     map[string]interface{} `json:"attributes,omitempty"`
}

// ActionAttributes contains action attributes for ABAC.
type ActionAttributes struct {
	ID         string                 `json:"id"`
	Name       string                 `json:"name"`             // read, write, delete, execute
	Method     string                 `json:"method,omitempty"` // HTTP method
	Attributes map[string]interface{} `json:"attributes,omitempty"`
}

// EnvironmentAttributes contains environment context for ABAC.
type EnvironmentAttributes struct {
	CurrentTime     time.Time              `json:"current_time"`
	Timezone        string                 `json:"timezone,omitempty"`
	DayOfWeek       string                 `json:"day_of_week,omitempty"`
	Region          string                 `json:"region,omitempty"`
	Cluster         string                 `json:"cluster,omitempty"`
	IsBusinessHours bool                   `json:"is_business_hours"`
	RiskScore       float64                `json:"risk_score,omitempty"`
	Attributes      map[string]interface{} `json:"attributes,omitempty"`
}

// ABACResult represents an ABAC decision result.
type ABACResult struct {
	Decision    PolicyEffect           `json:"decision"`
	PolicyID    string                 `json:"policy_id,omitempty"`
	PolicyName  string                 `json:"policy_name,omitempty"`
	Reason      string                 `json:"reason,omitempty"`
	Obligations []PolicyObligation     `json:"obligations,omitempty"`
	Advice      []PolicyAdvice         `json:"advice,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
	EvalTime    time.Duration          `json:"eval_time"`
	Timestamp   time.Time              `json:"timestamp"`
}

// ABACStats tracks ABAC engine statistics.
type ABACStats struct {
	Evaluations   atomic.Int64
	Permitted     atomic.Int64
	Denied        atomic.Int64
	NotApplicable atomic.Int64
	Errors        atomic.Int64
}

// AttributeSource provides dynamic attribute lookup.
type AttributeSource struct {
	ID       string
	Type     string // local, ldap, api, cache
	Category string // subject, resource, environment
	Fetcher  AttributeFetcher
}

// AttributeFetcher fetches attributes from external sources.
type AttributeFetcher interface {
	Fetch(ctx context.Context, id string) (map[string]interface{}, error)
}

// NewABACEngine creates a new ABAC engine.
func NewABACEngine(config *ABACConfig) *ABACEngine {
	if config == nil {
		config = &ABACConfig{
			DefaultDecision:    false,
			CombineAlgorithm:   "deny-override",
			AttributeCacheTTL:  5 * time.Minute,
			ValidateAttributes: true,
		}
	}

	return &ABACEngine{
		config: config,
		stats:  &ABACStats{},
	}
}

// AddPolicy adds an ABAC policy.
func (e *ABACEngine) AddPolicy(policy *ABACPolicy) error {
	if policy.ID == "" {
		policy.ID = generateABACPolicyID(policy)
	}

	policy.CreatedAt = time.Now()
	policy.UpdatedAt = time.Now()
	policy.Enabled = true

	e.policies.Store(policy.ID, policy)
	return nil
}

// RemovePolicy removes an ABAC policy.
func (e *ABACEngine) RemovePolicy(id string) {
	e.policies.Delete(id)
}

// Evaluate evaluates an ABAC authorization request.
func (e *ABACEngine) Evaluate(ctx context.Context, req *ABACRequest) *ABACResult {
	start := time.Now()
	e.stats.Evaluations.Add(1)

	// Collect applicable policies
	var policies []*ABACPolicy
	e.policies.Range(func(key, value interface{}) bool {
		policy := value.(*ABACPolicy)
		if policy.Enabled && e.isApplicable(policy, req) {
			policies = append(policies, policy)
		}
		return true
	})

	// Sort by priority
	for i := 0; i < len(policies)-1; i++ {
		for j := i + 1; j < len(policies); j++ {
			if policies[j].Priority > policies[i].Priority {
				policies[i], policies[j] = policies[j], policies[i]
			}
		}
	}

	// Evaluate based on combine algorithm
	var result *ABACResult
	switch e.config.CombineAlgorithm {
	case "permit-override":
		result = e.evaluatePermitOverride(ctx, policies, req)
	case "first-applicable":
		result = e.evaluateFirstApplicable(ctx, policies, req)
	default: // deny-override
		result = e.evaluateDenyOverride(ctx, policies, req)
	}

	result.EvalTime = time.Since(start)
	result.Timestamp = time.Now()

	// Record stats
	switch result.Decision {
	case EffectPermit:
		e.stats.Permitted.Add(1)
	case EffectDeny:
		e.stats.Denied.Add(1)
	case EffectNotApplicable:
		e.stats.NotApplicable.Add(1)
	}

	return result
}

// isApplicable checks if a policy applies to the request.
func (e *ABACEngine) isApplicable(policy *ABACPolicy, req *ABACRequest) bool {
	if policy.Target == nil {
		return true // No target means applies to all
	}

	// Check subject match
	if len(policy.Target.Subjects) > 0 && req.Subject != nil {
		if !e.matchAttributes(policy.Target.Subjects, e.subjectToMap(req.Subject)) {
			return false
		}
	}

	// Check resource match
	if len(policy.Target.Resources) > 0 && req.Resource != nil {
		if !e.matchAttributes(policy.Target.Resources, e.resourceToMap(req.Resource)) {
			return false
		}
	}

	// Check action match
	if len(policy.Target.Actions) > 0 && req.Action != nil {
		matched := false
		for _, action := range policy.Target.Actions {
			if action == req.Action.Name || action == "*" {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	return true
}

func (e *ABACEngine) matchAttributes(matches []AttributeMatch, attrs map[string]interface{}) bool {
	for _, match := range matches {
		value, exists := attrs[match.Attribute]
		if !exists {
			return false
		}

		if !e.evaluateOperator(value, match.Operator, match.Value) {
			return false
		}
	}
	return true
}

func (e *ABACEngine) evaluateOperator(actual interface{}, operator string, expected interface{}) bool {
	actualStr := fmt.Sprintf("%v", actual)
	expectedStr := fmt.Sprintf("%v", expected)

	switch operator {
	case "equals", "eq", "==":
		return actualStr == expectedStr
	case "not_equals", "ne", "!=":
		return actualStr != expectedStr
	case "contains":
		return strings.Contains(actualStr, expectedStr)
	case "starts_with":
		return strings.HasPrefix(actualStr, expectedStr)
	case "ends_with":
		return strings.HasSuffix(actualStr, expectedStr)
	case "matches":
		re, err := regexp.Compile(expectedStr)
		if err != nil {
			return false
		}
		return re.MatchString(actualStr)
	case "in":
		if slice, ok := expected.([]interface{}); ok {
			for _, v := range slice {
				if fmt.Sprintf("%v", v) == actualStr {
					return true
				}
			}
		}
		if strSlice, ok := expected.([]string); ok {
			for _, v := range strSlice {
				if v == actualStr {
					return true
				}
			}
		}
		return false
	case "not_in":
		if slice, ok := expected.([]interface{}); ok {
			for _, v := range slice {
				if fmt.Sprintf("%v", v) == actualStr {
					return false
				}
			}
		}
		return true
	case "greater_than", "gt", ">":
		return actualStr > expectedStr
	case "less_than", "lt", "<":
		return actualStr < expectedStr
	default:
		return actualStr == expectedStr
	}
}

func (e *ABACEngine) subjectToMap(s *SubjectAttributes) map[string]interface{} {
	m := map[string]interface{}{
		"id":            s.ID,
		"type":          s.Type,
		"authenticated": s.Authenticated,
	}
	if s.SPIFFEID != "" {
		m["spiffe_id"] = s.SPIFFEID
	}
	if s.ServiceName != "" {
		m["service_name"] = s.ServiceName
	}
	if s.Namespace != "" {
		m["namespace"] = s.Namespace
	}
	if len(s.Roles) > 0 {
		m["roles"] = s.Roles
	}
	if len(s.Groups) > 0 {
		m["groups"] = s.Groups
	}
	if s.Department != "" {
		m["department"] = s.Department
	}
	if s.Clearance != "" {
		m["clearance"] = s.Clearance
	}
	for k, v := range s.Attributes {
		m[k] = v
	}
	return m
}

func (e *ABACEngine) resourceToMap(r *ResourceAttributes) map[string]interface{} {
	m := map[string]interface{}{
		"id":   r.ID,
		"type": r.Type,
		"name": r.Name,
	}
	if r.Path != "" {
		m["path"] = r.Path
	}
	if r.Owner != "" {
		m["owner"] = r.Owner
	}
	if r.Classification != "" {
		m["classification"] = r.Classification
	}
	if r.Namespace != "" {
		m["namespace"] = r.Namespace
	}
	if r.Sensitivity != "" {
		m["sensitivity"] = r.Sensitivity
	}
	for k, v := range r.Labels {
		m["label:"+k] = v
	}
	for k, v := range r.Attributes {
		m[k] = v
	}
	return m
}

// evaluateDenyOverride implements deny-override combining algorithm.
func (e *ABACEngine) evaluateDenyOverride(ctx context.Context, policies []*ABACPolicy, req *ABACRequest) *ABACResult {
	var permit *ABACResult
	var obligations []PolicyObligation
	var advice []PolicyAdvice

	for _, policy := range policies {
		decision := e.evaluatePolicy(ctx, policy, req)

		if decision == EffectDeny {
			return &ABACResult{
				Decision:    EffectDeny,
				PolicyID:    policy.ID,
				PolicyName:  policy.Name,
				Reason:      "denied by policy (deny-override)",
				Obligations: e.collectObligations(policy, EffectDeny),
				Advice:      e.collectAdvice(policy, EffectDeny),
			}
		}

		if decision == EffectPermit && permit == nil {
			permit = &ABACResult{
				Decision:   EffectPermit,
				PolicyID:   policy.ID,
				PolicyName: policy.Name,
				Reason:     "permitted by policy",
			}
			obligations = append(obligations, e.collectObligations(policy, EffectPermit)...)
			advice = append(advice, e.collectAdvice(policy, EffectPermit)...)
		}
	}

	if permit != nil {
		permit.Obligations = obligations
		permit.Advice = advice
		return permit
	}

	// No policy matched
	var decision PolicyEffect
	if e.config.DefaultDecision {
		decision = EffectPermit
	} else {
		decision = EffectDeny
	}

	return &ABACResult{
		Decision: decision,
		Reason:   "no applicable policy, using default",
	}
}

// evaluatePermitOverride implements permit-override combining algorithm.
func (e *ABACEngine) evaluatePermitOverride(ctx context.Context, policies []*ABACPolicy, req *ABACRequest) *ABACResult {
	var deny *ABACResult

	for _, policy := range policies {
		decision := e.evaluatePolicy(ctx, policy, req)

		if decision == EffectPermit {
			return &ABACResult{
				Decision:    EffectPermit,
				PolicyID:    policy.ID,
				PolicyName:  policy.Name,
				Reason:      "permitted by policy (permit-override)",
				Obligations: e.collectObligations(policy, EffectPermit),
				Advice:      e.collectAdvice(policy, EffectPermit),
			}
		}

		if decision == EffectDeny && deny == nil {
			deny = &ABACResult{
				Decision:    EffectDeny,
				PolicyID:    policy.ID,
				PolicyName:  policy.Name,
				Reason:      "denied by policy",
				Obligations: e.collectObligations(policy, EffectDeny),
				Advice:      e.collectAdvice(policy, EffectDeny),
			}
		}
	}

	if deny != nil {
		return deny
	}

	return &ABACResult{
		Decision: EffectNotApplicable,
		Reason:   "no applicable policy",
	}
}

// evaluateFirstApplicable implements first-applicable combining algorithm.
func (e *ABACEngine) evaluateFirstApplicable(ctx context.Context, policies []*ABACPolicy, req *ABACRequest) *ABACResult {
	for _, policy := range policies {
		decision := e.evaluatePolicy(ctx, policy, req)

		if decision == EffectPermit || decision == EffectDeny {
			return &ABACResult{
				Decision:    decision,
				PolicyID:    policy.ID,
				PolicyName:  policy.Name,
				Reason:      fmt.Sprintf("%s by first applicable policy", decision),
				Obligations: e.collectObligations(policy, decision),
				Advice:      e.collectAdvice(policy, decision),
			}
		}
	}

	return &ABACResult{
		Decision: EffectNotApplicable,
		Reason:   "no applicable policy",
	}
}

// evaluatePolicy evaluates a single ABAC policy.
func (e *ABACEngine) evaluatePolicy(ctx context.Context, policy *ABACPolicy, req *ABACRequest) PolicyEffect {
	// Evaluate all conditions
	for _, condition := range policy.Conditions {
		if !e.evaluateCondition(ctx, condition, req) {
			return EffectNotApplicable
		}
	}

	return policy.Effect
}

// evaluateCondition evaluates a single ABAC condition.
func (e *ABACEngine) evaluateCondition(ctx context.Context, condition ABACCondition, req *ABACRequest) bool {
	// Handle special functions
	if condition.Function != "" {
		return e.evaluateFunction(condition, req)
	}

	// Resolve attribute reference
	value := e.resolveAttribute(condition.AttributeRef, req)
	if value == nil {
		return false
	}

	return e.evaluateOperator(value, condition.Operator, condition.Value)
}

// evaluateFunction evaluates special condition functions.
func (e *ABACEngine) evaluateFunction(condition ABACCondition, req *ABACRequest) bool {
	switch condition.Function {
	case "time_between":
		if req.Environment == nil {
			return false
		}
		if len(condition.FunctionArgs) != 2 {
			return false
		}
		start, _ := time.Parse("15:04", condition.FunctionArgs[0])
		end, _ := time.Parse("15:04", condition.FunctionArgs[1])
		now := req.Environment.CurrentTime
		currentTime := time.Date(0, 1, 1, now.Hour(), now.Minute(), 0, 0, time.UTC)
		startTime := time.Date(0, 1, 1, start.Hour(), start.Minute(), 0, 0, time.UTC)
		endTime := time.Date(0, 1, 1, end.Hour(), end.Minute(), 0, 0, time.UTC)
		return currentTime.After(startTime) && currentTime.Before(endTime)

	case "ip_in_range":
		if req.Subject == nil || req.Subject.IPAddress == "" {
			return false
		}
		if len(condition.FunctionArgs) != 1 {
			return false
		}
		_, cidr, err := net.ParseCIDR(condition.FunctionArgs[0])
		if err != nil {
			return false
		}
		ip := net.ParseIP(req.Subject.IPAddress)
		return cidr.Contains(ip)

	case "is_weekday":
		if req.Environment == nil {
			return false
		}
		day := req.Environment.CurrentTime.Weekday()
		return day != time.Saturday && day != time.Sunday

	case "has_role":
		if req.Subject == nil || len(condition.FunctionArgs) == 0 {
			return false
		}
		for _, role := range req.Subject.Roles {
			for _, required := range condition.FunctionArgs {
				if role == required {
					return true
				}
			}
		}
		return false

	case "has_permission":
		if req.Subject == nil || len(condition.FunctionArgs) == 0 {
			return false
		}
		for _, perm := range req.Subject.Permissions {
			for _, required := range condition.FunctionArgs {
				if perm == required {
					return true
				}
			}
		}
		return false

	case "owner_match":
		if req.Subject == nil || req.Resource == nil {
			return false
		}
		return req.Subject.ID == req.Resource.Owner

	case "same_namespace":
		if req.Subject == nil || req.Resource == nil {
			return false
		}
		return req.Subject.Namespace == req.Resource.Namespace

	case "classification_level":
		if req.Resource == nil || len(condition.FunctionArgs) == 0 {
			return false
		}
		levels := map[string]int{
			"public":       0,
			"internal":     1,
			"confidential": 2,
			"secret":       3,
		}
		resourceLevel, ok := levels[req.Resource.Classification]
		if !ok {
			return false
		}
		requiredLevel, ok := levels[condition.FunctionArgs[0]]
		if !ok {
			return false
		}
		return resourceLevel <= requiredLevel
	}

	return false
}

// resolveAttribute resolves an attribute reference to its value.
func (e *ABACEngine) resolveAttribute(ref string, req *ABACRequest) interface{} {
	parts := strings.SplitN(ref, ".", 2)
	if len(parts) != 2 {
		return nil
	}

	category := parts[0]
	attr := parts[1]

	switch category {
	case "subject":
		if req.Subject == nil {
			return nil
		}
		return e.getSubjectAttribute(req.Subject, attr)
	case "resource":
		if req.Resource == nil {
			return nil
		}
		return e.getResourceAttribute(req.Resource, attr)
	case "action":
		if req.Action == nil {
			return nil
		}
		return e.getActionAttribute(req.Action, attr)
	case "environment":
		if req.Environment == nil {
			return nil
		}
		return e.getEnvironmentAttribute(req.Environment, attr)
	}

	return nil
}

func (e *ABACEngine) getSubjectAttribute(s *SubjectAttributes, attr string) interface{} {
	switch attr {
	case "id":
		return s.ID
	case "type":
		return s.Type
	case "spiffe_id":
		return s.SPIFFEID
	case "service_name":
		return s.ServiceName
	case "namespace":
		return s.Namespace
	case "roles":
		return s.Roles
	case "groups":
		return s.Groups
	case "permissions":
		return s.Permissions
	case "department":
		return s.Department
	case "clearance":
		return s.Clearance
	case "authenticated":
		return s.Authenticated
	case "auth_method":
		return s.AuthMethod
	case "ip_address":
		return s.IPAddress
	default:
		if s.Attributes != nil {
			return s.Attributes[attr]
		}
	}
	return nil
}

func (e *ABACEngine) getResourceAttribute(r *ResourceAttributes, attr string) interface{} {
	switch attr {
	case "id":
		return r.ID
	case "type":
		return r.Type
	case "name":
		return r.Name
	case "path":
		return r.Path
	case "owner":
		return r.Owner
	case "classification":
		return r.Classification
	case "namespace":
		return r.Namespace
	case "sensitivity":
		return r.Sensitivity
	default:
		if strings.HasPrefix(attr, "label:") {
			return r.Labels[strings.TrimPrefix(attr, "label:")]
		}
		if r.Attributes != nil {
			return r.Attributes[attr]
		}
	}
	return nil
}

func (e *ABACEngine) getActionAttribute(a *ActionAttributes, attr string) interface{} {
	switch attr {
	case "id":
		return a.ID
	case "name":
		return a.Name
	case "method":
		return a.Method
	default:
		if a.Attributes != nil {
			return a.Attributes[attr]
		}
	}
	return nil
}

func (e *ABACEngine) getEnvironmentAttribute(env *EnvironmentAttributes, attr string) interface{} {
	switch attr {
	case "current_time":
		return env.CurrentTime
	case "timezone":
		return env.Timezone
	case "day_of_week":
		return env.DayOfWeek
	case "region":
		return env.Region
	case "cluster":
		return env.Cluster
	case "is_business_hours":
		return env.IsBusinessHours
	case "risk_score":
		return env.RiskScore
	default:
		if env.Attributes != nil {
			return env.Attributes[attr]
		}
	}
	return nil
}

func (e *ABACEngine) collectObligations(policy *ABACPolicy, effect PolicyEffect) []PolicyObligation {
	var obligations []PolicyObligation
	for _, o := range policy.Obligations {
		if o.Effect == effect {
			obligations = append(obligations, o)
		}
	}
	return obligations
}

func (e *ABACEngine) collectAdvice(policy *ABACPolicy, effect PolicyEffect) []PolicyAdvice {
	var advice []PolicyAdvice
	for _, a := range policy.Advice {
		if a.Effect == effect {
			advice = append(advice, a)
		}
	}
	return advice
}

// GetStats returns ABAC engine statistics.
func (e *ABACEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"evaluations":    e.stats.Evaluations.Load(),
		"permitted":      e.stats.Permitted.Load(),
		"denied":         e.stats.Denied.Load(),
		"not_applicable": e.stats.NotApplicable.Load(),
		"errors":         e.stats.Errors.Load(),
	}
}

// ListPolicies returns all ABAC policies.
func (e *ABACEngine) ListPolicies() []*ABACPolicy {
	var policies []*ABACPolicy
	e.policies.Range(func(key, value interface{}) bool {
		policies = append(policies, value.(*ABACPolicy))
		return true
	})
	return policies
}

// ZeroTrustEngine combines OPA, ABAC, and other security components.
type ZeroTrustEngine struct {
	opa    *OPAEngine
	abac   *ABACEngine
	policy *PolicyEngine
	waf    *WAFEngine
	jwt    *JWTValidator
	audit  AuditLogger
	config *ZeroTrustConfig
	stats  *ZeroTrustStats
	logger Logger
}

// ZeroTrustConfig configures the zero-trust engine.
type ZeroTrustConfig struct {
	// Enable OPA evaluation
	EnableOPA bool

	// Enable ABAC evaluation
	EnableABAC bool

	// Enable WAF inspection
	EnableWAF bool

	// Enable JWT validation
	EnableJWT bool

	// Evaluation mode: "any" (any engine allows), "all" (all engines must allow)
	EvaluationMode string

	// Skip paths for security checks
	SkipPaths []string

	// Audit all decisions
	AuditAll bool
}

// ZeroTrustStats tracks zero-trust engine statistics.
type ZeroTrustStats struct {
	Requests     atomic.Int64
	Allowed      atomic.Int64
	Denied       atomic.Int64
	WAFBlocked   atomic.Int64
	JWTFailed    atomic.Int64
	OPADenied    atomic.Int64
	ABACDenied   atomic.Int64
	PolicyDenied atomic.Int64
}

// ZeroTrustRequest represents a zero-trust evaluation request.
type ZeroTrustRequest struct {
	HTTPRequest *http.Request
	Identity    *Identity
	JWTClaims   map[string]interface{}
	Body        []byte
	Context     map[string]interface{}
}

// ZeroTrustResult represents a zero-trust evaluation result.
type ZeroTrustResult struct {
	Allowed     bool                   `json:"allowed"`
	Reason      string                 `json:"reason"`
	Component   string                 `json:"component"` // Which component made the decision
	OPAResult   *OPAResult             `json:"opa_result,omitempty"`
	ABACResult  *ABACResult            `json:"abac_result,omitempty"`
	WAFMatches  []*WAFMatch            `json:"waf_matches,omitempty"`
	Obligations []PolicyObligation     `json:"obligations,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
	EvalTime    time.Duration          `json:"eval_time"`
	Timestamp   time.Time              `json:"timestamp"`
}

// NewZeroTrustEngine creates a new zero-trust engine.
func NewZeroTrustEngine(config *ZeroTrustConfig) *ZeroTrustEngine {
	if config == nil {
		config = &ZeroTrustConfig{
			EnableOPA:      true,
			EnableABAC:     true,
			EnableWAF:      true,
			EnableJWT:      true,
			EvaluationMode: "all",
			AuditAll:       true,
		}
	}

	return &ZeroTrustEngine{
		config: config,
		stats:  &ZeroTrustStats{},
		logger: noopSecurityLogger{},
	}
}

// SetLogger sets the structured logger for the zero-trust engine.
func (e *ZeroTrustEngine) SetLogger(l Logger) {
	if l != nil {
		e.logger = l
	}
}

// SetOPAEngine sets the OPA engine.
func (e *ZeroTrustEngine) SetOPAEngine(opa *OPAEngine) {
	e.opa = opa
}

// SetABACEngine sets the ABAC engine.
func (e *ZeroTrustEngine) SetABACEngine(abac *ABACEngine) {
	e.abac = abac
}

// SetPolicyEngine sets the basic policy engine.
func (e *ZeroTrustEngine) SetPolicyEngine(policy *PolicyEngine) {
	e.policy = policy
}

// SetWAFEngine sets the WAF engine.
func (e *ZeroTrustEngine) SetWAFEngine(waf *WAFEngine) {
	e.waf = waf
}

// SetJWTValidator sets the JWT validator.
func (e *ZeroTrustEngine) SetJWTValidator(jwt *JWTValidator) {
	e.jwt = jwt
}

// SetAuditLogger sets the audit logger.
func (e *ZeroTrustEngine) SetAuditLogger(audit AuditLogger) {
	e.audit = audit
}

// Evaluate performs zero-trust evaluation of a request.
func (e *ZeroTrustEngine) Evaluate(ctx context.Context, req *ZeroTrustRequest) *ZeroTrustResult {
	start := time.Now()
	e.stats.Requests.Add(1)

	result := &ZeroTrustResult{
		Allowed:   true,
		Timestamp: time.Now(),
		Metadata:  make(map[string]interface{}),
	}

	// Skip configured paths
	if req.HTTPRequest != nil {
		for _, path := range e.config.SkipPaths {
			if matchPattern(req.HTTPRequest.URL.Path, path) {
				result.Reason = "path skipped from security checks"
				result.Component = "skip"
				result.EvalTime = time.Since(start)
				return result
			}
		}
	}

	// WAF inspection
	if e.config.EnableWAF && e.waf != nil && req.HTTPRequest != nil {
		matches := e.waf.Inspect(req.HTTPRequest, req.Body)
		if len(matches) > 0 {
			result.WAFMatches = matches
			if e.waf.config.Mode == "prevent" {
				result.Allowed = false
				result.Reason = fmt.Sprintf("WAF blocked: %s", matches[0].RuleName)
				result.Component = "waf"
				e.stats.WAFBlocked.Add(1)
				e.stats.Denied.Add(1)
				e.auditDecision(req, result)
				result.EvalTime = time.Since(start)
				return result
			}
		}
	}

	// JWT validation (if enabled and token present)
	if e.config.EnableJWT && e.jwt != nil && req.HTTPRequest != nil {
		token := extractToken(req.HTTPRequest.Header.Get("Authorization"))
		if token != "" {
			claims, err := e.jwt.Validate(ctx, token)
			if err != nil {
				result.Allowed = false
				result.Reason = "JWT validation failed"
				result.Component = "jwt"
				e.logger.Warn("JWT validation failed", map[string]any{"error": err.Error()})
				e.stats.JWTFailed.Add(1)
				e.stats.Denied.Add(1)
				e.auditDecision(req, result)
				result.EvalTime = time.Since(start)
				return result
			}
			req.JWTClaims = claims.Claims
		}
	}

	// OPA evaluation
	if e.config.EnableOPA && e.opa != nil {
		opaInput := e.buildOPAInput(req)
		opaResult := e.opa.Evaluate(ctx, opaInput)
		result.OPAResult = opaResult

		if !opaResult.Allowed {
			if e.config.EvaluationMode == "all" {
				result.Allowed = false
				result.Reason = "OPA denied: " + opaResult.Reason
				result.Component = "opa"
				e.stats.OPADenied.Add(1)
				e.stats.Denied.Add(1)
				e.auditDecision(req, result)
				result.EvalTime = time.Since(start)
				return result
			}
		} else if e.config.EvaluationMode == "any" {
			result.Reason = "OPA allowed"
			result.Component = "opa"
			e.stats.Allowed.Add(1)
			e.auditDecision(req, result)
			result.EvalTime = time.Since(start)
			return result
		}
	}

	// ABAC evaluation
	if e.config.EnableABAC && e.abac != nil {
		abacReq := e.buildABACRequest(req)
		abacResult := e.abac.Evaluate(ctx, abacReq)
		result.ABACResult = abacResult
		result.Obligations = abacResult.Obligations

		if abacResult.Decision == EffectDeny {
			if e.config.EvaluationMode == "all" {
				result.Allowed = false
				result.Reason = "ABAC denied: " + abacResult.Reason
				result.Component = "abac"
				e.stats.ABACDenied.Add(1)
				e.stats.Denied.Add(1)
				e.auditDecision(req, result)
				result.EvalTime = time.Since(start)
				return result
			}
		} else if abacResult.Decision == EffectPermit && e.config.EvaluationMode == "any" {
			result.Reason = "ABAC allowed"
			result.Component = "abac"
			e.stats.Allowed.Add(1)
			e.auditDecision(req, result)
			result.EvalTime = time.Since(start)
			return result
		}
	}

	// Final decision based on mode
	if e.config.EvaluationMode == "all" {
		result.Reason = "all security checks passed"
		result.Component = "all"
		e.stats.Allowed.Add(1)
	} else {
		// "any" mode and nothing explicitly allowed
		result.Allowed = false
		result.Reason = "no security engine explicitly allowed access"
		result.Component = "none"
		e.stats.Denied.Add(1)
	}

	e.auditDecision(req, result)
	result.EvalTime = time.Since(start)
	return result
}

func (e *ZeroTrustEngine) buildOPAInput(req *ZeroTrustRequest) *OPAInput {
	input := &OPAInput{
		Request:     &OPARequestInput{},
		Subject:     &OPASubjectInput{},
		Resource:    &OPAResourceInput{},
		Environment: &OPAEnvironmentInput{Time: time.Now()},
	}

	if req.HTTPRequest != nil {
		input.Request.Method = req.HTTPRequest.Method
		input.Request.Path = req.HTTPRequest.URL.Path
		input.Request.Query = req.HTTPRequest.URL.Query()
		input.Request.Headers = make(map[string]string)
		for k, v := range req.HTTPRequest.Header {
			if len(v) > 0 {
				input.Request.Headers[k] = v[0]
			}
		}
		input.Request.SourceIP = extractIP(req.HTTPRequest.RemoteAddr)
		input.Request.TLS = req.HTTPRequest.TLS != nil
	}

	if req.Identity != nil {
		input.Subject.SPIFFEID = req.Identity.SPIFFEID
		input.Subject.ServiceName = req.Identity.ServiceName
		input.Subject.Namespace = req.Identity.Namespace
		input.Subject.Authenticated = true
	}

	if req.JWTClaims != nil {
		input.Subject.JWTClaims = req.JWTClaims
		if sub, ok := req.JWTClaims["sub"].(string); ok {
			input.Subject.Principal = sub
		}
	}

	return input
}

func (e *ZeroTrustEngine) buildABACRequest(req *ZeroTrustRequest) *ABACRequest {
	abacReq := &ABACRequest{
		Subject:     &SubjectAttributes{},
		Resource:    &ResourceAttributes{},
		Action:      &ActionAttributes{},
		Environment: &EnvironmentAttributes{CurrentTime: time.Now()},
	}

	if req.Identity != nil {
		abacReq.Subject.SPIFFEID = req.Identity.SPIFFEID
		abacReq.Subject.ServiceName = req.Identity.ServiceName
		abacReq.Subject.Namespace = req.Identity.Namespace
		abacReq.Subject.Authenticated = true
	}

	if req.JWTClaims != nil {
		abacReq.Subject.JWTClaims = req.JWTClaims
		if roles, ok := req.JWTClaims["roles"].([]interface{}); ok {
			for _, r := range roles {
				if role, ok := r.(string); ok {
					abacReq.Subject.Roles = append(abacReq.Subject.Roles, role)
				}
			}
		}
	}

	if req.HTTPRequest != nil {
		abacReq.Action.Method = req.HTTPRequest.Method
		abacReq.Action.Name = httpMethodToAction(req.HTTPRequest.Method)
		abacReq.Resource.Path = req.HTTPRequest.URL.Path
		abacReq.Resource.Type = "api"
		abacReq.Subject.IPAddress = extractIP(req.HTTPRequest.RemoteAddr)
		abacReq.Subject.UserAgent = req.HTTPRequest.UserAgent()
	}

	return abacReq
}

func (e *ZeroTrustEngine) auditDecision(req *ZeroTrustRequest, result *ZeroTrustResult) {
	if !e.config.AuditAll || e.audit == nil {
		return
	}

	entry := &AuditEntry{
		Timestamp: time.Now(),
		EventType: "authorization",
		Action:    "allow",
		Metadata:  result.Metadata,
	}

	if !result.Allowed {
		entry.Action = "deny"
	}

	entry.Reason = result.Reason

	if req.HTTPRequest != nil {
		entry.Method = req.HTTPRequest.Method
		entry.Path = req.HTTPRequest.URL.Path
		entry.SourceIP = extractIP(req.HTTPRequest.RemoteAddr)
		entry.UserAgent = req.HTTPRequest.UserAgent()
	}

	if req.Identity != nil {
		entry.Source = req.Identity
	}

	e.audit.Log(entry)
}

// GetStats returns zero-trust engine statistics.
func (e *ZeroTrustEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"requests":      e.stats.Requests.Load(),
		"allowed":       e.stats.Allowed.Load(),
		"denied":        e.stats.Denied.Load(),
		"waf_blocked":   e.stats.WAFBlocked.Load(),
		"jwt_failed":    e.stats.JWTFailed.Load(),
		"opa_denied":    e.stats.OPADenied.Load(),
		"abac_denied":   e.stats.ABACDenied.Load(),
		"policy_denied": e.stats.PolicyDenied.Load(),
	}
}

// Helper functions
func generateOPAPolicyID(policy *RegoPolicy) string {
	h := sha256.New()
	h.Write([]byte(policy.Name))
	h.Write([]byte(policy.Package))
	return hex.EncodeToString(h.Sum(nil))[:12]
}

func generateABACPolicyID(policy *ABACPolicy) string {
	h := sha256.New()
	h.Write([]byte(policy.Name))
	h.Write([]byte(fmt.Sprintf("%d", policy.Priority)))
	return hex.EncodeToString(h.Sum(nil))[:12]
}

func extractPathPattern(module string) string {
	// Simple pattern extraction from Rego module
	re := regexp.MustCompile(`path\s*==\s*"([^"]+)"`)
	matches := re.FindStringSubmatch(module)
	if len(matches) > 1 {
		return matches[1]
	}

	re = regexp.MustCompile(`startswith\(input\.request\.path,\s*"([^"]+)"\)`)
	matches = re.FindStringSubmatch(module)
	if len(matches) > 1 {
		return matches[1] + "*"
	}

	return ""
}

func matchPathPattern(path, pattern string) bool {
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(path, strings.TrimSuffix(pattern, "*"))
	}
	return path == pattern
}

func httpMethodToAction(method string) string {
	switch strings.ToUpper(method) {
	case "GET", "HEAD", "OPTIONS":
		return "read"
	case "POST":
		return "create"
	case "PUT", "PATCH":
		return "update"
	case "DELETE":
		return "delete"
	default:
		return strings.ToLower(method)
	}
}
