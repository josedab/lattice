package security

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Logger defines the structured logging interface for the security package.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopSecurityLogger struct{}

func (noopSecurityLogger) Info(_ string, _ ...map[string]any)  {}
func (noopSecurityLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopSecurityLogger) Error(_ string, _ ...map[string]any) {}

// Identity represents a workload identity (SPIFFE-compatible).
type Identity struct {
	// SPIFFE ID in the format spiffe://trust-domain/path
	SPIFFEID string `json:"spiffe_id"`

	// Trust domain
	TrustDomain string `json:"trust_domain"`

	// Service name
	ServiceName string `json:"service_name"`

	// Namespace
	Namespace string `json:"namespace"`

	// Additional attributes
	Attributes map[string]string `json:"attributes,omitempty"`

	// Certificate chain
	CertChain []*x509.Certificate `json:"-"`

	// Expiration
	ExpiresAt time.Time `json:"expires_at"`
}

// IdentityProvider provides workload identities.
type IdentityProvider interface {
	// GetIdentity returns the identity for the current workload
	GetIdentity(ctx context.Context) (*Identity, error)

	// ValidateIdentity validates a peer identity
	ValidateIdentity(ctx context.Context, identity *Identity) error

	// RotateCertificate requests a new certificate
	RotateCertificate(ctx context.Context) error
}

// SPIFFEProvider implements SPIFFE/SPIRE identity.
type SPIFFEProvider struct {
	config       *SPIFFEConfig
	identity     atomic.Pointer[Identity]
	mu           sync.RWMutex
	trustBundles map[string]*x509.CertPool
}

// SPIFFEConfig configures the SPIFFE provider.
type SPIFFEConfig struct {
	// Socket path for SPIRE agent
	AgentSocket string

	// Trust domain
	TrustDomain string

	// Workload path
	WorkloadPath string

	// Certificate TTL
	CertTTL time.Duration

	// Rotation threshold (rotate when this much time remains)
	RotationThreshold time.Duration
}

// NewSPIFFEProvider creates a new SPIFFE identity provider.
func NewSPIFFEProvider(config *SPIFFEConfig) *SPIFFEProvider {
	if config.CertTTL == 0 {
		config.CertTTL = time.Hour
	}
	if config.RotationThreshold == 0 {
		config.RotationThreshold = 10 * time.Minute
	}

	return &SPIFFEProvider{
		config:       config,
		trustBundles: make(map[string]*x509.CertPool),
	}
}

// GetIdentity returns the current workload identity.
func (p *SPIFFEProvider) GetIdentity(ctx context.Context) (*Identity, error) {
	if id := p.identity.Load(); id != nil {
		if time.Now().Before(id.ExpiresAt) {
			return id, nil
		}
	}

	// Generate/fetch new identity
	identity := &Identity{
		SPIFFEID:    fmt.Sprintf("spiffe://%s%s", p.config.TrustDomain, p.config.WorkloadPath),
		TrustDomain: p.config.TrustDomain,
		ServiceName: extractServiceName(p.config.WorkloadPath),
		Namespace:   extractNamespace(p.config.WorkloadPath),
		ExpiresAt:   time.Now().Add(p.config.CertTTL),
		Attributes:  make(map[string]string),
	}

	p.identity.Store(identity)
	return identity, nil
}

// ValidateIdentity validates a peer identity.
func (p *SPIFFEProvider) ValidateIdentity(ctx context.Context, identity *Identity) error {
	if identity == nil {
		return fmt.Errorf("nil identity")
	}

	if !strings.HasPrefix(identity.SPIFFEID, "spiffe://") {
		return fmt.Errorf("invalid SPIFFE ID format")
	}

	if time.Now().After(identity.ExpiresAt) {
		return fmt.Errorf("identity expired")
	}

	return nil
}

// RotateCertificate requests certificate rotation.
func (p *SPIFFEProvider) RotateCertificate(ctx context.Context) error {
	p.identity.Store(nil) // Force refresh on next GetIdentity
	return nil
}

func extractServiceName(path string) string {
	trimmed := strings.Trim(path, "/")
	if trimmed == "" {
		return "unknown"
	}
	parts := strings.Split(trimmed, "/")
	// Handle SPIFFE path format: /ns/{namespace}/sa/{service}
	for i := 0; i < len(parts)-1; i++ {
		if parts[i] == "sa" {
			return parts[i+1]
		}
	}
	// Fallback to last segment
	if len(parts) > 0 && parts[len(parts)-1] != "" {
		return parts[len(parts)-1]
	}
	return "unknown"
}

func extractNamespace(path string) string {
	trimmed := strings.Trim(path, "/")
	if trimmed == "" {
		return "default"
	}
	parts := strings.Split(trimmed, "/")
	// Handle SPIFFE path format: /ns/{namespace}/sa/{service}
	for i := 0; i < len(parts)-1; i++ {
		if parts[i] == "ns" {
			return parts[i+1]
		}
	}
	// Fallback to second-to-last segment
	if len(parts) > 1 {
		return parts[len(parts)-2]
	}
	return "default"
}

// PolicyEngine implements OPA-compatible policy evaluation.
type PolicyEngine struct {
	config   *PolicyConfig
	policies sync.Map // map[string]*Policy
	cache    sync.Map // map[string]*policyResult
	stats    *PolicyStats
}

// PolicyConfig configures the policy engine.
type PolicyConfig struct {
	// Default action when no policy matches
	DefaultAction PolicyAction

	// Cache TTL for policy decisions
	CacheTTL time.Duration

	// Enable audit logging
	AuditEnabled bool

	// Audit logger
	AuditLogger AuditLogger
}

// PolicyAction represents a policy decision.
type PolicyAction string

const (
	PolicyAllow PolicyAction = "allow"
	PolicyDeny  PolicyAction = "deny"
	PolicyAudit PolicyAction = "audit" // Allow but log
)

// Policy represents an authorization policy.
type Policy struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Priority    int               `json:"priority"`
	Rules       []PolicyRule      `json:"rules"`
	Action      PolicyAction      `json:"action"`
	Conditions  []PolicyCondition `json:"conditions,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// PolicyRule defines a matching rule.
type PolicyRule struct {
	// Source identity patterns
	SourceIdentities []string `json:"source_identities,omitempty"`

	// Destination services
	DestinationServices []string `json:"destination_services,omitempty"`

	// HTTP methods
	Methods []string `json:"methods,omitempty"`

	// Path patterns (glob or regex)
	Paths []string `json:"paths,omitempty"`

	// Required headers
	Headers map[string]string `json:"headers,omitempty"`

	// Source IP ranges (CIDR)
	SourceIPs []string `json:"source_ips,omitempty"`

	// Ports
	Ports []int `json:"ports,omitempty"`
}

// PolicyCondition represents additional conditions.
type PolicyCondition struct {
	Type     string `json:"type"` // "time", "rate", "jwt_claim"
	Operator string `json:"operator"`
	Value    string `json:"value"`
}

// PolicyRequest represents a policy evaluation request.
type PolicyRequest struct {
	// Source identity
	Source *Identity

	// Destination service
	Destination string

	// HTTP method
	Method string

	// Request path
	Path string

	// Headers
	Headers http.Header

	// Source IP
	SourceIP string

	// Port
	Port int

	// JWT claims (if present)
	JWTClaims map[string]interface{}

	// Request time
	Time time.Time

	// Additional context
	Context map[string]interface{}
}

// PolicyResult represents a policy decision.
type PolicyResult struct {
	Action    PolicyAction  `json:"action"`
	PolicyID  string        `json:"policy_id,omitempty"`
	Reason    string        `json:"reason,omitempty"`
	Cached    bool          `json:"cached"`
	EvalTime  time.Duration `json:"eval_time"`
	Timestamp time.Time     `json:"timestamp"`
}

type policyResult struct {
	result    *PolicyResult
	expiresAt time.Time
}

// PolicyStats tracks policy engine statistics.
type PolicyStats struct {
	Evaluations atomic.Int64
	Allowed     atomic.Int64
	Denied      atomic.Int64
	CacheHits   atomic.Int64
	CacheMisses atomic.Int64
	AvgEvalTime atomic.Int64
}

// NewPolicyEngine creates a new policy engine.
func NewPolicyEngine(config *PolicyConfig) *PolicyEngine {
	if config == nil {
		config = &PolicyConfig{
			DefaultAction: PolicyDeny,
			CacheTTL:      time.Minute,
			AuditEnabled:  true,
		}
	}

	return &PolicyEngine{
		config: config,
		stats:  &PolicyStats{},
	}
}

// AddPolicy adds a policy to the engine.
func (e *PolicyEngine) AddPolicy(policy *Policy) error {
	if policy.ID == "" {
		policy.ID = generatePolicyID(policy)
	}
	policy.CreatedAt = time.Now()
	policy.UpdatedAt = time.Now()

	e.policies.Store(policy.ID, policy)
	return nil
}

// RemovePolicy removes a policy.
func (e *PolicyEngine) RemovePolicy(id string) {
	e.policies.Delete(id)
}

// Evaluate evaluates a policy request.
func (e *PolicyEngine) Evaluate(ctx context.Context, req *PolicyRequest) *PolicyResult {
	start := time.Now()
	e.stats.Evaluations.Add(1)

	// Check cache
	cacheKey := e.cacheKey(req)
	if cached, ok := e.cache.Load(cacheKey); ok {
		pr := cached.(*policyResult)
		if time.Now().Before(pr.expiresAt) {
			e.stats.CacheHits.Add(1)
			result := *pr.result
			result.Cached = true
			return &result
		}
		e.cache.Delete(cacheKey)
	}
	e.stats.CacheMisses.Add(1)

	// Collect and sort policies by priority
	var policies []*Policy
	e.policies.Range(func(key, value interface{}) bool {
		policies = append(policies, value.(*Policy))
		return true
	})

	// Sort by priority (higher first)
	for i := 0; i < len(policies)-1; i++ {
		for j := i + 1; j < len(policies); j++ {
			if policies[j].Priority > policies[i].Priority {
				policies[i], policies[j] = policies[j], policies[i]
			}
		}
	}

	// Evaluate policies
	for _, policy := range policies {
		if e.matchPolicy(req, policy) {
			result := &PolicyResult{
				Action:    policy.Action,
				PolicyID:  policy.ID,
				Reason:    fmt.Sprintf("matched policy: %s", policy.Name),
				EvalTime:  time.Since(start),
				Timestamp: time.Now(),
			}

			e.cacheResult(cacheKey, result)
			e.recordResult(result)
			e.audit(req, result)

			return result
		}
	}

	// No policy matched, use default
	result := &PolicyResult{
		Action:    e.config.DefaultAction,
		Reason:    "no matching policy, using default action",
		EvalTime:  time.Since(start),
		Timestamp: time.Now(),
	}

	e.cacheResult(cacheKey, result)
	e.recordResult(result)
	e.audit(req, result)

	return result
}

func (e *PolicyEngine) matchPolicy(req *PolicyRequest, policy *Policy) bool {
	for _, rule := range policy.Rules {
		if e.matchRule(req, &rule) {
			// Check additional conditions
			if e.matchConditions(req, policy.Conditions) {
				return true
			}
		}
	}
	return false
}

func (e *PolicyEngine) matchRule(req *PolicyRequest, rule *PolicyRule) bool {
	// Match source identity
	if len(rule.SourceIdentities) > 0 && req.Source != nil {
		matched := false
		for _, pattern := range rule.SourceIdentities {
			if matchPattern(req.Source.SPIFFEID, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Match destination
	if len(rule.DestinationServices) > 0 {
		matched := false
		for _, svc := range rule.DestinationServices {
			if matchPattern(req.Destination, svc) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Match method
	if len(rule.Methods) > 0 {
		matched := false
		for _, method := range rule.Methods {
			if strings.EqualFold(req.Method, method) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Match path
	if len(rule.Paths) > 0 {
		matched := false
		for _, pattern := range rule.Paths {
			if matchPattern(req.Path, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Match headers
	for key, pattern := range rule.Headers {
		value := req.Headers.Get(key)
		if !matchPattern(value, pattern) {
			return false
		}
	}

	// Match source IP
	if len(rule.SourceIPs) > 0 {
		matched := false
		for _, cidr := range rule.SourceIPs {
			if matchCIDR(req.SourceIP, cidr) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Match port
	if len(rule.Ports) > 0 {
		matched := false
		for _, port := range rule.Ports {
			if req.Port == port {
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

func (e *PolicyEngine) matchConditions(req *PolicyRequest, conditions []PolicyCondition) bool {
	for _, cond := range conditions {
		switch cond.Type {
		case "time":
			if !e.matchTimeCondition(req.Time, cond) {
				return false
			}
		case "jwt_claim":
			if !e.matchJWTCondition(req.JWTClaims, cond) {
				return false
			}
		}
	}
	return true
}

func (e *PolicyEngine) matchTimeCondition(t time.Time, cond PolicyCondition) bool {
	// Simple time range check
	switch cond.Operator {
	case "hour_between":
		parts := strings.Split(cond.Value, "-")
		if len(parts) == 2 {
			hour := t.Hour()
			start := parseInt(parts[0], 0)
			end := parseInt(parts[1], 24)
			return hour >= start && hour < end
		}
	case "weekday":
		return strings.Contains(cond.Value, t.Weekday().String())
	}
	return true
}

func (e *PolicyEngine) matchJWTCondition(claims map[string]interface{}, cond PolicyCondition) bool {
	if claims == nil {
		return false
	}

	parts := strings.SplitN(cond.Value, "=", 2)
	if len(parts) != 2 {
		return false
	}

	claimName := parts[0]
	expectedValue := parts[1]

	if val, ok := claims[claimName]; ok {
		return fmt.Sprintf("%v", val) == expectedValue
	}
	return false
}

func (e *PolicyEngine) cacheKey(req *PolicyRequest) string {
	h := sha256.New()
	if req.Source != nil {
		h.Write([]byte(req.Source.SPIFFEID))
	}
	h.Write([]byte(req.Destination))
	h.Write([]byte(req.Method))
	h.Write([]byte(req.Path))
	h.Write([]byte(req.SourceIP))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func (e *PolicyEngine) cacheResult(key string, result *PolicyResult) {
	e.cache.Store(key, &policyResult{
		result:    result,
		expiresAt: time.Now().Add(e.config.CacheTTL),
	})
}

func (e *PolicyEngine) recordResult(result *PolicyResult) {
	switch result.Action {
	case PolicyAllow, PolicyAudit:
		e.stats.Allowed.Add(1)
	case PolicyDeny:
		e.stats.Denied.Add(1)
	}
}

func (e *PolicyEngine) audit(req *PolicyRequest, result *PolicyResult) {
	if !e.config.AuditEnabled || e.config.AuditLogger == nil {
		return
	}

	entry := &AuditEntry{
		Timestamp:   time.Now(),
		Action:      string(result.Action),
		PolicyID:    result.PolicyID,
		Source:      req.Source,
		Destination: req.Destination,
		Method:      req.Method,
		Path:        req.Path,
		SourceIP:    req.SourceIP,
		Reason:      result.Reason,
	}

	e.config.AuditLogger.Log(entry)
}

// GetStats returns policy engine statistics.
func (e *PolicyEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"evaluations":  e.stats.Evaluations.Load(),
		"allowed":      e.stats.Allowed.Load(),
		"denied":       e.stats.Denied.Load(),
		"cache_hits":   e.stats.CacheHits.Load(),
		"cache_misses": e.stats.CacheMisses.Load(),
	}
}

// ListPolicies returns all policies.
func (e *PolicyEngine) ListPolicies() []*Policy {
	var policies []*Policy
	e.policies.Range(func(key, value interface{}) bool {
		policies = append(policies, value.(*Policy))
		return true
	})
	return policies
}

// JWTValidator validates JWT tokens.
type JWTValidator struct {
	config *JWTConfig
	keys   sync.Map // map[string]interface{} - key ID to key
	stats  *JWTStats
}

// JWTConfig configures JWT validation.
type JWTConfig struct {
	// Issuer to validate
	Issuers []string

	// Audiences to validate
	Audiences []string

	// JWKS URL for key fetching
	JWKSURL string

	// Static keys (for testing)
	StaticKeys map[string]string

	// Clock skew tolerance
	ClockSkew time.Duration

	// Required claims
	RequiredClaims []string
}

// JWTStats tracks JWT validation statistics.
type JWTStats struct {
	Validated      atomic.Int64
	Valid          atomic.Int64
	Invalid        atomic.Int64
	Expired        atomic.Int64
	InvalidIssuer  atomic.Int64
	KeyFetchErrors atomic.Int64
}

// JWTClaims represents parsed JWT claims.
type JWTClaims struct {
	Issuer    string                 `json:"iss"`
	Subject   string                 `json:"sub"`
	Audience  []string               `json:"aud"`
	ExpiresAt time.Time              `json:"exp"`
	IssuedAt  time.Time              `json:"iat"`
	NotBefore time.Time              `json:"nbf"`
	JWTID     string                 `json:"jti"`
	Claims    map[string]interface{} `json:"claims"`
}

// NewJWTValidator creates a new JWT validator.
func NewJWTValidator(config *JWTConfig) *JWTValidator {
	if config.ClockSkew == 0 {
		config.ClockSkew = time.Minute
	}

	return &JWTValidator{
		config: config,
		stats:  &JWTStats{},
	}
}

// Validate validates a JWT token.
func (v *JWTValidator) Validate(ctx context.Context, token string) (*JWTClaims, error) {
	v.stats.Validated.Add(1)

	// Parse token (simplified - in production use a proper JWT library)
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		v.stats.Invalid.Add(1)
		return nil, fmt.Errorf("invalid token format")
	}

	// Decode payload
	payload, err := base64Decode(parts[1])
	if err != nil {
		v.stats.Invalid.Add(1)
		return nil, fmt.Errorf("invalid payload encoding: %w", err)
	}

	var claims JWTClaims
	claims.Claims = make(map[string]interface{})
	if err := json.Unmarshal(payload, &claims.Claims); err != nil {
		v.stats.Invalid.Add(1)
		return nil, fmt.Errorf("invalid payload JSON: %w", err)
	}

	// Extract standard claims
	if iss, ok := claims.Claims["iss"].(string); ok {
		claims.Issuer = iss
	}
	if sub, ok := claims.Claims["sub"].(string); ok {
		claims.Subject = sub
	}
	if exp, ok := claims.Claims["exp"].(float64); ok {
		claims.ExpiresAt = time.Unix(int64(exp), 0)
	}
	if iat, ok := claims.Claims["iat"].(float64); ok {
		claims.IssuedAt = time.Unix(int64(iat), 0)
	}

	// Validate issuer
	if len(v.config.Issuers) > 0 {
		validIssuer := false
		for _, iss := range v.config.Issuers {
			if claims.Issuer == iss {
				validIssuer = true
				break
			}
		}
		if !validIssuer {
			v.stats.InvalidIssuer.Add(1)
			return nil, fmt.Errorf("invalid issuer: %s", claims.Issuer)
		}
	}

	// Validate expiration
	now := time.Now()
	if !claims.ExpiresAt.IsZero() && now.After(claims.ExpiresAt.Add(v.config.ClockSkew)) {
		v.stats.Expired.Add(1)
		return nil, fmt.Errorf("token expired")
	}

	// Validate required claims
	for _, claim := range v.config.RequiredClaims {
		if _, ok := claims.Claims[claim]; !ok {
			v.stats.Invalid.Add(1)
			return nil, fmt.Errorf("missing required claim: %s", claim)
		}
	}

	v.stats.Valid.Add(1)
	return &claims, nil
}

// GetStats returns JWT validation statistics.
func (v *JWTValidator) GetStats() map[string]int64 {
	return map[string]int64{
		"validated":        v.stats.Validated.Load(),
		"valid":            v.stats.Valid.Load(),
		"invalid":          v.stats.Invalid.Load(),
		"expired":          v.stats.Expired.Load(),
		"invalid_issuer":   v.stats.InvalidIssuer.Load(),
		"key_fetch_errors": v.stats.KeyFetchErrors.Load(),
	}
}

// AuditLogger logs security audit events.
type AuditLogger interface {
	Log(entry *AuditEntry)
	Query(filter *AuditFilter) []*AuditEntry
}

// AuditEntry represents an audit log entry.
type AuditEntry struct {
	ID          string                 `json:"id"`
	Timestamp   time.Time              `json:"timestamp"`
	EventType   string                 `json:"event_type"`
	Action      string                 `json:"action"`
	PolicyID    string                 `json:"policy_id,omitempty"`
	Source      *Identity              `json:"source,omitempty"`
	Destination string                 `json:"destination,omitempty"`
	Method      string                 `json:"method,omitempty"`
	Path        string                 `json:"path,omitempty"`
	SourceIP    string                 `json:"source_ip,omitempty"`
	UserAgent   string                 `json:"user_agent,omitempty"`
	Reason      string                 `json:"reason,omitempty"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
	Hash        string                 `json:"hash,omitempty"` // For tamper detection
}

// AuditFilter filters audit queries.
type AuditFilter struct {
	StartTime time.Time
	EndTime   time.Time
	Actions   []string
	SourceIPs []string
	Paths     []string
	Limit     int
	Offset    int
}

// InMemoryAuditLogger is an in-memory audit logger.
type InMemoryAuditLogger struct {
	entries  []*AuditEntry
	mu       sync.RWMutex
	maxSize  int
	hashFunc func(entry *AuditEntry) string
}

// NewInMemoryAuditLogger creates a new in-memory audit logger.
func NewInMemoryAuditLogger(maxSize int) *InMemoryAuditLogger {
	if maxSize <= 0 {
		maxSize = 10000
	}
	return &InMemoryAuditLogger{
		entries: make([]*AuditEntry, 0, maxSize),
		maxSize: maxSize,
		hashFunc: func(entry *AuditEntry) string {
			h := sha256.New()
			data, _ := json.Marshal(entry)
			h.Write(data)
			return hex.EncodeToString(h.Sum(nil))
		},
	}
}

// Log logs an audit entry.
func (l *InMemoryAuditLogger) Log(entry *AuditEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry.ID = generateAuditID()
	entry.Hash = l.hashFunc(entry)

	if len(l.entries) >= l.maxSize {
		l.entries = l.entries[1:]
	}
	l.entries = append(l.entries, entry)
}

// Query queries audit entries.
func (l *InMemoryAuditLogger) Query(filter *AuditFilter) []*AuditEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var results []*AuditEntry
	for _, entry := range l.entries {
		if l.matchFilter(entry, filter) {
			results = append(results, entry)
		}
	}

	// Apply offset and limit if filter is provided
	if filter != nil {
		if filter.Offset > 0 && filter.Offset < len(results) {
			results = results[filter.Offset:]
		}
		if filter.Limit > 0 && filter.Limit < len(results) {
			results = results[:filter.Limit]
		}
	}

	return results
}

func (l *InMemoryAuditLogger) matchFilter(entry *AuditEntry, filter *AuditFilter) bool {
	if filter == nil {
		return true
	}

	if !filter.StartTime.IsZero() && entry.Timestamp.Before(filter.StartTime) {
		return false
	}
	if !filter.EndTime.IsZero() && entry.Timestamp.After(filter.EndTime) {
		return false
	}

	if len(filter.Actions) > 0 {
		matched := false
		for _, action := range filter.Actions {
			if entry.Action == action {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	if len(filter.SourceIPs) > 0 {
		matched := false
		for _, ip := range filter.SourceIPs {
			if entry.SourceIP == ip {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	if len(filter.Paths) > 0 {
		matched := false
		for _, path := range filter.Paths {
			if matchPattern(entry.Path, path) {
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

// GetAll returns all audit entries.
func (l *InMemoryAuditLogger) GetAll() []*AuditEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()

	result := make([]*AuditEntry, len(l.entries))
	copy(result, l.entries)
	return result
}

// SecurityFilter is an HTTP filter that enforces security policies.
type SecurityFilter struct {
	identity IdentityProvider
	policy   *PolicyEngine
	jwt      *JWTValidator
	audit    AuditLogger
	config   *SecurityFilterConfig
	stats    *SecurityFilterStats
	logger   Logger
}

// SecurityFilterConfig configures the security filter.
type SecurityFilterConfig struct {
	// Enable mTLS enforcement
	EnforceMTLS bool

	// Enable JWT validation
	EnableJWT bool

	// JWT header name
	JWTHeader string

	// Enable policy enforcement
	EnablePolicy bool

	// Skip paths (don't enforce security)
	SkipPaths []string

	// Allow unauthenticated health checks
	AllowHealthChecks bool
}

// SecurityFilterStats tracks security filter statistics.
type SecurityFilterStats struct {
	Requests      atomic.Int64
	Allowed       atomic.Int64
	Denied        atomic.Int64
	MTLSFailures  atomic.Int64
	JWTFailures   atomic.Int64
	PolicyDenials atomic.Int64
}

// NewSecurityFilter creates a new security filter.
func NewSecurityFilter(
	identity IdentityProvider,
	policy *PolicyEngine,
	jwt *JWTValidator,
	audit AuditLogger,
	config *SecurityFilterConfig,
) *SecurityFilter {
	if config == nil {
		config = &SecurityFilterConfig{
			JWTHeader:         "Authorization",
			AllowHealthChecks: true,
		}
	}

	return &SecurityFilter{
		identity: identity,
		policy:   policy,
		jwt:      jwt,
		audit:    audit,
		config:   config,
		stats:    &SecurityFilterStats{},
		logger:   noopSecurityLogger{},
	}
}

// SetLogger sets the structured logger for the security filter.
func (f *SecurityFilter) SetLogger(l Logger) {
	if l != nil {
		f.logger = l
	}
}

// Name returns the filter name.
func (f *SecurityFilter) Name() string {
	return "security"
}

// OnRequest processes incoming requests.
func (f *SecurityFilter) OnRequest(ctx context.Context, req *http.Request) (*http.Response, error) {
	f.stats.Requests.Add(1)

	// Skip health checks if configured
	if f.config.AllowHealthChecks && isHealthCheck(req.URL.Path) {
		return nil, nil
	}

	// Skip configured paths
	for _, path := range f.config.SkipPaths {
		if matchPattern(req.URL.Path, path) {
			return nil, nil
		}
	}

	var jwtClaims map[string]interface{}

	// JWT validation
	if f.config.EnableJWT && f.jwt != nil {
		token := extractToken(req.Header.Get(f.config.JWTHeader))
		if token != "" {
			claims, err := f.jwt.Validate(ctx, token)
			if err != nil {
				f.stats.JWTFailures.Add(1)
				f.stats.Denied.Add(1)
				f.logger.Warn("JWT validation failed", map[string]any{"error": err.Error()})
				return createErrorResponse(http.StatusUnauthorized, "Invalid token"), nil
			}
			jwtClaims = claims.Claims
		} else if f.config.EnableJWT {
			f.stats.JWTFailures.Add(1)
			f.stats.Denied.Add(1)
			return createErrorResponse(http.StatusUnauthorized, "Missing authorization token"), nil
		}
	}

	// Policy evaluation
	if f.config.EnablePolicy && f.policy != nil {
		var sourceIdentity *Identity
		if f.identity != nil {
			var identityErr error
			sourceIdentity, identityErr = f.identity.GetIdentity(ctx)
			if identityErr != nil {
				// Identity lookup failed; proceed with nil identity for policy evaluation
				sourceIdentity = nil
			}
		}

		policyReq := &PolicyRequest{
			Source:      sourceIdentity,
			Destination: req.Host,
			Method:      req.Method,
			Path:        req.URL.Path,
			Headers:     req.Header,
			SourceIP:    extractIP(req.RemoteAddr),
			JWTClaims:   jwtClaims,
			Time:        time.Now(),
		}

		result := f.policy.Evaluate(ctx, policyReq)
		if result.Action == PolicyDeny {
			f.stats.PolicyDenials.Add(1)
			f.stats.Denied.Add(1)
			return createErrorResponse(http.StatusForbidden, "Access denied: "+result.Reason), nil
		}
	}

	f.stats.Allowed.Add(1)
	return nil, nil
}

// OnResponse processes outgoing responses.
func (f *SecurityFilter) OnResponse(ctx context.Context, resp *http.Response) error {
	// Add security headers
	resp.Header.Set("X-Content-Type-Options", "nosniff")
	resp.Header.Set("X-Frame-Options", "DENY")
	resp.Header.Set("X-XSS-Protection", "1; mode=block")
	resp.Header.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	return nil
}

// GetStats returns filter statistics.
func (f *SecurityFilter) GetStats() map[string]int64 {
	return map[string]int64{
		"requests":       f.stats.Requests.Load(),
		"allowed":        f.stats.Allowed.Load(),
		"denied":         f.stats.Denied.Load(),
		"mtls_failures":  f.stats.MTLSFailures.Load(),
		"jwt_failures":   f.stats.JWTFailures.Load(),
		"policy_denials": f.stats.PolicyDenials.Load(),
	}
}

// WAFEngine provides Web Application Firewall capabilities.
type WAFEngine struct {
	config *WAFConfig
	rules  []*WAFRule
	mu     sync.RWMutex
	stats  *WAFStats
}

// WAFConfig configures the WAF engine.
type WAFConfig struct {
	// Enable WAF
	Enabled bool

	// Mode: "detect" or "prevent"
	Mode string

	// Enable specific rule sets
	EnableSQLi     bool
	EnableXSS      bool
	EnablePathTrav bool
	EnableCmdInj   bool

	// Custom rules
	CustomRules []*WAFRule

	// Max request body size to inspect
	MaxBodySize int64
}

// WAFRule represents a WAF detection rule.
type WAFRule struct {
	ID          string         `json:"id"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Category    string         `json:"category"` // sqli, xss, path_traversal, cmd_injection
	Pattern     *regexp.Regexp `json:"-"`
	PatternStr  string         `json:"pattern"`
	Target      string         `json:"target"`   // path, query, body, header
	Severity    string         `json:"severity"` // low, medium, high, critical
	Action      string         `json:"action"`   // block, log
}

// WAFStats tracks WAF statistics.
type WAFStats struct {
	RequestsInspected atomic.Int64
	ThreatDetected    atomic.Int64
	ThreatBlocked     atomic.Int64
	SQLiDetected      atomic.Int64
	XSSDetected       atomic.Int64
	PathTravDetected  atomic.Int64
	CmdInjDetected    atomic.Int64
}

// WAFMatch represents a WAF rule match.
type WAFMatch struct {
	RuleID    string    `json:"rule_id"`
	RuleName  string    `json:"rule_name"`
	Category  string    `json:"category"`
	Severity  string    `json:"severity"`
	Target    string    `json:"target"`
	Value     string    `json:"value"`
	Timestamp time.Time `json:"timestamp"`
}

// NewWAFEngine creates a new WAF engine.
func NewWAFEngine(config *WAFConfig) *WAFEngine {
	if config == nil {
		config = &WAFConfig{
			Enabled:        true,
			Mode:           "prevent",
			EnableSQLi:     true,
			EnableXSS:      true,
			EnablePathTrav: true,
			MaxBodySize:    1024 * 1024, // 1MB
		}
	}

	engine := &WAFEngine{
		config: config,
		stats:  &WAFStats{},
	}

	// Load default rules
	if config.EnableSQLi {
		engine.rules = append(engine.rules, defaultSQLiRules()...)
	}
	if config.EnableXSS {
		engine.rules = append(engine.rules, defaultXSSRules()...)
	}
	if config.EnablePathTrav {
		engine.rules = append(engine.rules, defaultPathTraversalRules()...)
	}
	if config.EnableCmdInj {
		engine.rules = append(engine.rules, defaultCmdInjectionRules()...)
	}

	// Add custom rules
	engine.rules = append(engine.rules, config.CustomRules...)

	return engine
}

// Inspect inspects a request for threats.
func (e *WAFEngine) Inspect(req *http.Request, body []byte) []*WAFMatch {
	if !e.config.Enabled {
		return nil
	}

	e.stats.RequestsInspected.Add(1)
	var matches []*WAFMatch

	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, rule := range e.rules {
		if rule.Pattern == nil {
			continue
		}

		var value string
		switch rule.Target {
		case "path":
			value = req.URL.Path
		case "query":
			value = req.URL.RawQuery
		case "body":
			if len(body) <= int(e.config.MaxBodySize) {
				value = string(body)
			}
		case "header":
			for _, vals := range req.Header {
				for _, v := range vals {
					if rule.Pattern.MatchString(v) {
						value = v
						break
					}
				}
			}
		case "all":
			value = req.URL.Path + " " + req.URL.RawQuery + " " + string(body)
		}

		if value != "" && rule.Pattern.MatchString(value) {
			match := &WAFMatch{
				RuleID:    rule.ID,
				RuleName:  rule.Name,
				Category:  rule.Category,
				Severity:  rule.Severity,
				Target:    rule.Target,
				Value:     truncate(value, 200),
				Timestamp: time.Now(),
			}
			matches = append(matches, match)
			e.recordMatch(rule.Category)
		}
	}

	if len(matches) > 0 {
		e.stats.ThreatDetected.Add(1)
		if e.config.Mode == "prevent" {
			e.stats.ThreatBlocked.Add(1)
		}
	}

	return matches
}

func (e *WAFEngine) recordMatch(category string) {
	switch category {
	case "sqli":
		e.stats.SQLiDetected.Add(1)
	case "xss":
		e.stats.XSSDetected.Add(1)
	case "path_traversal":
		e.stats.PathTravDetected.Add(1)
	case "cmd_injection":
		e.stats.CmdInjDetected.Add(1)
	}
}

// GetStats returns WAF statistics.
func (e *WAFEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"requests_inspected": e.stats.RequestsInspected.Load(),
		"threat_detected":    e.stats.ThreatDetected.Load(),
		"threat_blocked":     e.stats.ThreatBlocked.Load(),
		"sqli_detected":      e.stats.SQLiDetected.Load(),
		"xss_detected":       e.stats.XSSDetected.Load(),
		"path_trav_detected": e.stats.PathTravDetected.Load(),
		"cmd_inj_detected":   e.stats.CmdInjDetected.Load(),
	}
}

// Default WAF rules
func defaultSQLiRules() []*WAFRule {
	patterns := []string{
		`(?i)(\b(select|insert|update|delete|drop|union|exec|execute)\b.*\b(from|into|where|set|table)\b)`,
		`(?i)('|\"|;|--|\#|/\*|\*/)`,
		`(?i)(\bor\b|\band\b)\s*\d+\s*=\s*\d+`,
		`(?i)(sleep|benchmark|waitfor)\s*\(`,
		`(?i)\bunion\s+(all\s+)?select\b`,
	}

	var rules []*WAFRule
	for i, p := range patterns {
		rules = append(rules, &WAFRule{
			ID:         fmt.Sprintf("sqli-%d", i+1),
			Name:       fmt.Sprintf("SQL Injection Pattern %d", i+1),
			Category:   "sqli",
			Pattern:    regexp.MustCompile(p),
			PatternStr: p,
			Target:     "all",
			Severity:   "high",
			Action:     "block",
		})
	}
	return rules
}

func defaultXSSRules() []*WAFRule {
	patterns := []string{
		`(?i)<script[^>]*>`,
		`(?i)javascript\s*:`,
		`(?i)on(load|error|click|mouse|focus|blur)\s*=`,
		`(?i)<iframe[^>]*>`,
		`(?i)<img[^>]+onerror`,
	}

	var rules []*WAFRule
	for i, p := range patterns {
		rules = append(rules, &WAFRule{
			ID:         fmt.Sprintf("xss-%d", i+1),
			Name:       fmt.Sprintf("XSS Pattern %d", i+1),
			Category:   "xss",
			Pattern:    regexp.MustCompile(p),
			PatternStr: p,
			Target:     "all",
			Severity:   "high",
			Action:     "block",
		})
	}
	return rules
}

func defaultPathTraversalRules() []*WAFRule {
	patterns := []string{
		`(?i)(\.\./|\.\.\\)`,
		`(?i)(/etc/passwd|/etc/shadow)`,
		`(?i)(c:\\windows|c:\\winnt)`,
	}

	var rules []*WAFRule
	for i, p := range patterns {
		// Use "all" target to check path, query, and body for path traversal attacks
		rules = append(rules, &WAFRule{
			ID:         fmt.Sprintf("path-trav-%d", i+1),
			Name:       fmt.Sprintf("Path Traversal Pattern %d", i+1),
			Category:   "path_traversal",
			Pattern:    regexp.MustCompile(p),
			PatternStr: p,
			Target:     "all",
			Severity:   "high",
			Action:     "block",
		})
	}
	return rules
}

func defaultCmdInjectionRules() []*WAFRule {
	patterns := []string{
		`(?i)(\||;|&|\$\(|\x60)`,
		`(?i)(cat|ls|dir|rm|del|wget|curl)\s+`,
	}

	var rules []*WAFRule
	for i, p := range patterns {
		rules = append(rules, &WAFRule{
			ID:         fmt.Sprintf("cmd-inj-%d", i+1),
			Name:       fmt.Sprintf("Command Injection Pattern %d", i+1),
			Category:   "cmd_injection",
			Pattern:    regexp.MustCompile(p),
			PatternStr: p,
			Target:     "all",
			Severity:   "critical",
			Action:     "block",
		})
	}
	return rules
}

// Helper functions
func matchPattern(value, pattern string) bool {
	if pattern == "*" {
		return true
	}

	// Check if it's a regex pattern
	if strings.HasPrefix(pattern, "^") || strings.HasSuffix(pattern, "$") {
		re, err := regexp.Compile(pattern)
		if err == nil {
			return re.MatchString(value)
		}
	}

	// Glob-style matching
	if strings.Contains(pattern, "*") {
		pattern = strings.ReplaceAll(pattern, "*", ".*")
		re, err := regexp.Compile("^" + pattern + "$")
		if err == nil {
			return re.MatchString(value)
		}
	}

	return value == pattern
}

func matchCIDR(ip, cidr string) bool {
	if !strings.Contains(cidr, "/") {
		return ip == cidr
	}
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return false
	}
	parsedIP := net.ParseIP(ip)
	if parsedIP == nil {
		return false
	}
	return ipNet.Contains(parsedIP)
}

func generatePolicyID(policy *Policy) string {
	h := sha256.New()
	h.Write([]byte(policy.Name))
	h.Write([]byte(fmt.Sprintf("%d", policy.Priority)))
	return hex.EncodeToString(h.Sum(nil))[:12]
}

func generateAuditID() string {
	h := sha256.New()
	h.Write([]byte(time.Now().String()))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func parseInt(s string, defaultVal int) int {
	var result int
	_, err := fmt.Sscanf(s, "%d", &result)
	if err != nil {
		return defaultVal
	}
	return result
}

func base64Decode(s string) ([]byte, error) {
	// Try standard base64 first, fall back to URL-safe encoding
	if data, err := base64.StdEncoding.DecodeString(s); err == nil {
		return data, nil
	}
	// Try with raw (no padding) variants
	if data, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return data, nil
	}
	return base64.RawURLEncoding.DecodeString(s)
}

func extractToken(header string) string {
	if strings.HasPrefix(header, "Bearer ") {
		return strings.TrimPrefix(header, "Bearer ")
	}
	return header
}

func extractIP(addr string) string {
	if idx := strings.LastIndex(addr, ":"); idx != -1 {
		return addr[:idx]
	}
	return addr
}

func isHealthCheck(path string) bool {
	healthPaths := []string{"/health", "/healthz", "/ready", "/readiness", "/live", "/liveness"}
	for _, hp := range healthPaths {
		if path == hp {
			return true
		}
	}
	return false
}

func createErrorResponse(code int, message string) *http.Response {
	body := fmt.Sprintf(`{"error": "%s"}`, message)
	return &http.Response{
		StatusCode:    code,
		Status:        http.StatusText(code),
		Header:        http.Header{"Content-Type": []string{"application/json"}},
		Body:          io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
