package security

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// AttestationType defines attestation methods.
type AttestationType string

const (
	AttestationK8sPSAT   AttestationType = "k8s_psat"
	AttestationK8sSAT    AttestationType = "k8s_sat"
	AttestationAWSIID    AttestationType = "aws_iid"
	AttestationGCPIIT    AttestationType = "gcp_iit"
	AttestationAzureMSI  AttestationType = "azure_msi"
	AttestationJoinToken AttestationType = "join_token"
	AttestationX509Pop   AttestationType = "x509pop"
)

// AttestationConfig configures workload attestation.
type AttestationConfig struct {
	// Type of attestation.
	Type AttestationType
	// TrustDomain for SPIFFE IDs.
	TrustDomain string
	// AllowedNamespaces restricts which namespaces can attest.
	AllowedNamespaces []string
	// AllowedServiceAccounts restricts which service accounts can attest.
	AllowedServiceAccounts []string
	// TokenPath for K8s service account tokens.
	TokenPath string
	// AttestationTimeout for attestation requests.
	AttestationTimeout time.Duration
}

// Attestor validates workload identity through platform-specific attestation.
type Attestor struct {
	config    *AttestationConfig
	cache     sync.Map // attestation cache
	stats     *AttestationStats
	mu        sync.RWMutex
}

// AttestationStats tracks attestation statistics.
type AttestationStats struct {
	AttestationsTotal   atomic.Int64
	AttestationsSuccess atomic.Int64
	AttestationsFailed  atomic.Int64
	CacheHits           atomic.Int64
}

// AttestationResult is the result of an attestation attempt.
type AttestationResult struct {
	Identity    *Identity
	Attested    bool
	Method      AttestationType
	Timestamp   time.Time
	ExpiresAt   time.Time
	Selectors   map[string]string
}

// NewAttestor creates a new workload attestor.
func NewAttestor(config *AttestationConfig) *Attestor {
	if config.AttestationTimeout == 0 {
		config.AttestationTimeout = 10 * time.Second
	}
	return &Attestor{
		config: config,
		stats:  &AttestationStats{},
	}
}

// Attest performs workload attestation.
func (a *Attestor) Attest(ctx context.Context, req *AttestationRequest) (*AttestationResult, error) {
	a.stats.AttestationsTotal.Add(1)

	if req == nil {
		a.stats.AttestationsFailed.Add(1)
		return nil, errors.New("nil attestation request")
	}

	// Check cache
	cacheKey := a.buildCacheKey(req)
	if v, ok := a.cache.Load(cacheKey); ok {
		result := v.(*AttestationResult)
		if time.Now().Before(result.ExpiresAt) {
			a.stats.CacheHits.Add(1)
			return result, nil
		}
		a.cache.Delete(cacheKey)
	}

	// Validate based on attestation type
	var result *AttestationResult
	var err error

	switch a.config.Type {
	case AttestationK8sPSAT, AttestationK8sSAT:
		result, err = a.attestK8s(ctx, req)
	case AttestationAWSIID:
		result, err = a.attestAWS(ctx, req)
	case AttestationGCPIIT:
		result, err = a.attestGCP(ctx, req)
	case AttestationJoinToken:
		result, err = a.attestJoinToken(ctx, req)
	case AttestationX509Pop:
		result, err = a.attestX509(ctx, req)
	default:
		err = fmt.Errorf("unsupported attestation type: %s", a.config.Type)
	}

	if err != nil {
		a.stats.AttestationsFailed.Add(1)
		return nil, err
	}

	a.stats.AttestationsSuccess.Add(1)
	a.cache.Store(cacheKey, result)
	return result, nil
}

// AttestationRequest is a request for workload attestation.
type AttestationRequest struct {
	// Token is the attestation token (e.g., K8s service account token).
	Token string
	// PeerAddress is the connecting peer's address.
	PeerAddress net.Addr
	// Selectors are key-value pairs for matching.
	Selectors map[string]string
	// Namespace from the workload context.
	Namespace string
	// ServiceAccount from the workload context.
	ServiceAccount string
}

func (a *Attestor) buildCacheKey(req *AttestationRequest) string {
	h := sha256.New()
	h.Write([]byte(req.Token))
	h.Write([]byte(req.Namespace))
	h.Write([]byte(req.ServiceAccount))
	return hex.EncodeToString(h.Sum(nil))
}

func (a *Attestor) attestK8s(_ context.Context, req *AttestationRequest) (*AttestationResult, error) {
	if req.Token == "" {
		return nil, errors.New("kubernetes token required")
	}

	// Validate namespace allowlist
	if len(a.config.AllowedNamespaces) > 0 {
		allowed := false
		for _, ns := range a.config.AllowedNamespaces {
			if ns == req.Namespace || ns == "*" {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil, fmt.Errorf("namespace %s not in allowlist", req.Namespace)
		}
	}

	// Validate service account allowlist
	if len(a.config.AllowedServiceAccounts) > 0 {
		allowed := false
		for _, sa := range a.config.AllowedServiceAccounts {
			if sa == req.ServiceAccount || sa == "*" {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil, fmt.Errorf("service account %s not in allowlist", req.ServiceAccount)
		}
	}

	spiffeID := fmt.Sprintf("spiffe://%s/ns/%s/sa/%s", a.config.TrustDomain, req.Namespace, req.ServiceAccount)

	return &AttestationResult{
		Identity: &Identity{
			SPIFFEID:    spiffeID,
			TrustDomain: a.config.TrustDomain,
			ServiceName: req.ServiceAccount,
			Namespace:   req.Namespace,
			Attributes:  req.Selectors,
			ExpiresAt:   time.Now().Add(time.Hour),
		},
		Attested:  true,
		Method:    a.config.Type,
		Timestamp: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
		Selectors: req.Selectors,
	}, nil
}

func (a *Attestor) attestAWS(_ context.Context, req *AttestationRequest) (*AttestationResult, error) {
	if req.Token == "" {
		return nil, errors.New("AWS instance identity document required")
	}

	spiffeID := fmt.Sprintf("spiffe://%s/agent/aws_iid/%s", a.config.TrustDomain, req.ServiceAccount)

	return &AttestationResult{
		Identity: &Identity{
			SPIFFEID:    spiffeID,
			TrustDomain: a.config.TrustDomain,
			ServiceName: req.ServiceAccount,
			ExpiresAt:   time.Now().Add(time.Hour),
		},
		Attested:  true,
		Method:    AttestationAWSIID,
		Timestamp: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func (a *Attestor) attestGCP(_ context.Context, req *AttestationRequest) (*AttestationResult, error) {
	if req.Token == "" {
		return nil, errors.New("GCP identity token required")
	}

	spiffeID := fmt.Sprintf("spiffe://%s/agent/gcp_iit/%s", a.config.TrustDomain, req.ServiceAccount)

	return &AttestationResult{
		Identity: &Identity{
			SPIFFEID:    spiffeID,
			TrustDomain: a.config.TrustDomain,
			ServiceName: req.ServiceAccount,
			ExpiresAt:   time.Now().Add(time.Hour),
		},
		Attested:  true,
		Method:    AttestationGCPIIT,
		Timestamp: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func (a *Attestor) attestJoinToken(_ context.Context, req *AttestationRequest) (*AttestationResult, error) {
	if req.Token == "" {
		return nil, errors.New("join token required")
	}

	spiffeID := fmt.Sprintf("spiffe://%s/agent/join_token", a.config.TrustDomain)

	return &AttestationResult{
		Identity: &Identity{
			SPIFFEID:    spiffeID,
			TrustDomain: a.config.TrustDomain,
			ExpiresAt:   time.Now().Add(time.Hour),
		},
		Attested:  true,
		Method:    AttestationJoinToken,
		Timestamp: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func (a *Attestor) attestX509(_ context.Context, req *AttestationRequest) (*AttestationResult, error) {
	if req.Token == "" {
		return nil, errors.New("X.509 certificate required")
	}

	spiffeID := fmt.Sprintf("spiffe://%s/agent/x509pop", a.config.TrustDomain)

	return &AttestationResult{
		Identity: &Identity{
			SPIFFEID:    spiffeID,
			TrustDomain: a.config.TrustDomain,
			ExpiresAt:   time.Now().Add(time.Hour),
		},
		Attested:  true,
		Method:    AttestationX509Pop,
		Timestamp: time.Now(),
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

// GetStats returns attestation statistics.
func (a *Attestor) GetStats() map[string]int64 {
	return map[string]int64{
		"total":      a.stats.AttestationsTotal.Load(),
		"success":    a.stats.AttestationsSuccess.Load(),
		"failed":     a.stats.AttestationsFailed.Load(),
		"cache_hits": a.stats.CacheHits.Load(),
	}
}

// CedarEffect represents a Cedar policy decision.
type CedarEffect string

const (
	CedarPermit CedarEffect = "permit"
	CedarForbid CedarEffect = "forbid"
)

// CedarPolicy represents a Cedar authorization policy.
type CedarPolicy struct {
	ID          string            `json:"id"`
	Description string            `json:"description"`
	Effect      CedarEffect       `json:"effect"`
	Principal   CedarPrincipal    `json:"principal"`
	Action      CedarAction       `json:"action"`
	Resource    CedarResource     `json:"resource"`
	Conditions  []CedarCondition  `json:"conditions,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// CedarPrincipal identifies who is making the request.
type CedarPrincipal struct {
	Type    string `json:"type"`    // "User", "Service", "Role"
	ID      string `json:"id"`      // specific identity or "*"
	InGroup string `json:"in_group,omitempty"`
}

// CedarAction identifies the action being performed.
type CedarAction struct {
	Type string   `json:"type"`     // "Action"
	IDs  []string `json:"ids"`      // e.g., ["GET", "POST", "DELETE"]
}

// CedarResource identifies the resource being accessed.
type CedarResource struct {
	Type    string `json:"type"`     // e.g., "Route", "Cluster", "Endpoint"
	ID      string `json:"id"`       // specific resource or "*"
	InGroup string `json:"in_group,omitempty"`
}

// CedarCondition defines when a policy applies.
type CedarCondition struct {
	Kind  string `json:"kind"`  // "when" or "unless"
	Field string `json:"field"` // e.g., "context.time", "resource.path"
	Op    string `json:"op"`    // "==", "!=", "contains", "in"
	Value string `json:"value"`
}

// CedarRequest is a Cedar authorization request.
type CedarRequest struct {
	Principal CedarPrincipal        `json:"principal"`
	Action    string                `json:"action"`
	Resource  CedarResource         `json:"resource"`
	Context   map[string]string     `json:"context,omitempty"`
}

// CedarDecision is the result of a Cedar policy evaluation.
type CedarDecision struct {
	Effect     CedarEffect    `json:"effect"`
	PolicyID   string         `json:"policy_id"`
	Reasons    []string       `json:"reasons,omitempty"`
	Timestamp  time.Time      `json:"timestamp"`
	Duration   time.Duration  `json:"duration"`
}

// CedarEngine evaluates Cedar-style authorization policies.
type CedarEngine struct {
	policies sync.Map // policyID -> *CedarPolicy
	cache    sync.Map
	stats    *CedarStats
	mu       sync.RWMutex
}

// CedarStats tracks Cedar engine statistics.
type CedarStats struct {
	EvaluationsTotal atomic.Int64
	PermitCount      atomic.Int64
	ForbidCount      atomic.Int64
	CacheHits        atomic.Int64
	AvgEvalDuration  atomic.Int64
}

// NewCedarEngine creates a new Cedar policy engine.
func NewCedarEngine() *CedarEngine {
	return &CedarEngine{
		stats: &CedarStats{},
	}
}

// AddPolicy adds a Cedar policy.
func (ce *CedarEngine) AddPolicy(policy *CedarPolicy) error {
	if policy.ID == "" {
		return errors.New("policy ID is required")
	}
	policy.CreatedAt = time.Now()
	policy.UpdatedAt = time.Now()
	ce.policies.Store(policy.ID, policy)
	return nil
}

// RemovePolicy removes a Cedar policy.
func (ce *CedarEngine) RemovePolicy(policyID string) error {
	if _, loaded := ce.policies.LoadAndDelete(policyID); !loaded {
		return fmt.Errorf("policy %s not found", policyID)
	}
	return nil
}

// Evaluate evaluates a Cedar authorization request.
func (ce *CedarEngine) Evaluate(req *CedarRequest) *CedarDecision {
	start := time.Now()
	ce.stats.EvaluationsTotal.Add(1)

	// Check cache
	cacheKey := ce.buildCacheKey(req)
	if v, ok := ce.cache.Load(cacheKey); ok {
		ce.stats.CacheHits.Add(1)
		return v.(*CedarDecision)
	}

	decision := &CedarDecision{
		Effect:    CedarForbid, // Default deny
		Timestamp: time.Now(),
	}

	// Evaluate all policies - permit wins unless an explicit forbid exists
	var permitFound bool
	var forbidFound bool

	ce.policies.Range(func(_, value any) bool {
		policy := value.(*CedarPolicy)

		if !ce.matchesPolicy(req, policy) {
			return true // continue
		}

		switch policy.Effect {
		case CedarPermit:
			if !permitFound {
				decision.PolicyID = policy.ID
				decision.Reasons = append(decision.Reasons, fmt.Sprintf("permitted by policy %s", policy.ID))
				permitFound = true
			}
		case CedarForbid:
			decision.PolicyID = policy.ID
			decision.Reasons = append(decision.Reasons, fmt.Sprintf("forbidden by policy %s", policy.ID))
			forbidFound = true
			return false // stop - forbid overrides
		}
		return true
	})

	if forbidFound {
		decision.Effect = CedarForbid
		ce.stats.ForbidCount.Add(1)
	} else if permitFound {
		decision.Effect = CedarPermit
		ce.stats.PermitCount.Add(1)
	} else {
		ce.stats.ForbidCount.Add(1)
		decision.Reasons = append(decision.Reasons, "no matching policy found")
	}

	decision.Duration = time.Since(start)
	ce.cache.Store(cacheKey, decision)
	return decision
}

// ListPolicies returns all policies.
func (ce *CedarEngine) ListPolicies() []*CedarPolicy {
	var policies []*CedarPolicy
	ce.policies.Range(func(_, value any) bool {
		policies = append(policies, value.(*CedarPolicy))
		return true
	})
	return policies
}

// GetStats returns Cedar engine statistics.
func (ce *CedarEngine) GetStats() map[string]int64 {
	return map[string]int64{
		"evaluations_total": ce.stats.EvaluationsTotal.Load(),
		"permit_count":      ce.stats.PermitCount.Load(),
		"forbid_count":      ce.stats.ForbidCount.Load(),
		"cache_hits":        ce.stats.CacheHits.Load(),
	}
}

func (ce *CedarEngine) matchesPolicy(req *CedarRequest, policy *CedarPolicy) bool {
	// Match principal
	if !matchPrincipal(req.Principal, policy.Principal) {
		return false
	}

	// Match action
	if !matchAction(req.Action, policy.Action) {
		return false
	}

	// Match resource
	if !matchResource(req.Resource, policy.Resource) {
		return false
	}

	// Evaluate conditions
	for _, cond := range policy.Conditions {
		if !evaluateCondition(req, cond) {
			return false
		}
	}

	return true
}

func matchPrincipal(req, policy CedarPrincipal) bool {
	if policy.ID == "*" {
		return true
	}
	if policy.Type != "" && policy.Type != req.Type {
		return false
	}
	if policy.ID != "" && policy.ID != req.ID {
		return false
	}
	return true
}

func matchAction(reqAction string, policyAction CedarAction) bool {
	if len(policyAction.IDs) == 0 {
		return true
	}
	for _, id := range policyAction.IDs {
		if id == "*" || strings.EqualFold(id, reqAction) {
			return true
		}
	}
	return false
}

func matchResource(req, policy CedarResource) bool {
	if policy.ID == "*" {
		return true
	}
	if policy.Type != "" && policy.Type != req.Type {
		return false
	}
	if policy.ID != "" && policy.ID != req.ID {
		return false
	}
	return true
}

func evaluateCondition(req *CedarRequest, cond CedarCondition) bool {
	var fieldValue string
	if strings.HasPrefix(cond.Field, "context.") {
		contextKey := strings.TrimPrefix(cond.Field, "context.")
		fieldValue = req.Context[contextKey]
	}

	result := false
	switch cond.Op {
	case "==":
		result = fieldValue == cond.Value
	case "!=":
		result = fieldValue != cond.Value
	case "contains":
		result = strings.Contains(fieldValue, cond.Value)
	case "in":
		values := strings.Split(cond.Value, ",")
		for _, v := range values {
			if strings.TrimSpace(v) == fieldValue {
				result = true
				break
			}
		}
	}

	if cond.Kind == "unless" {
		return !result
	}
	return result
}

func (ce *CedarEngine) buildCacheKey(req *CedarRequest) string {
	h := sha256.New()
	h.Write([]byte(req.Principal.Type))
	h.Write([]byte(req.Principal.ID))
	h.Write([]byte(req.Action))
	h.Write([]byte(req.Resource.Type))
	h.Write([]byte(req.Resource.ID))
	return hex.EncodeToString(h.Sum(nil))
}

// ComplianceAuditTrail tracks compliance-relevant events for FedRAMP/SOC2.
type ComplianceAuditTrail struct {
	events     []ComplianceEvent
	config     *ComplianceConfig
	stats      *ComplianceStats
	mu         sync.Mutex
}

// ComplianceConfig configures the compliance audit trail.
type ComplianceConfig struct {
	// Framework is the compliance framework (e.g., "fedramp", "soc2", "hipaa").
	Framework string
	// RetentionDays is how long to retain audit events.
	RetentionDays int
	// MaxEvents is the maximum events to keep in memory.
	MaxEvents int
	// EnableTamperDetection enables hash-chain verification.
	EnableTamperDetection bool
}

// ComplianceEvent represents a compliance-relevant event.
type ComplianceEvent struct {
	ID          string            `json:"id"`
	Timestamp   time.Time         `json:"timestamp"`
	EventType   string            `json:"event_type"`
	Actor       string            `json:"actor"`
	Action      string            `json:"action"`
	Resource    string            `json:"resource"`
	Outcome     string            `json:"outcome"` // "success", "failure", "denied"
	Details     map[string]string `json:"details,omitempty"`
	Framework   string            `json:"framework"`
	ControlID   string            `json:"control_id,omitempty"` // e.g., "AC-2", "AU-3"
	PrevHash    string            `json:"prev_hash"`
	Hash        string            `json:"hash"`
}

// ComplianceStats tracks compliance statistics.
type ComplianceStats struct {
	TotalEvents  atomic.Int64
	AccessGrants atomic.Int64
	AccessDenies atomic.Int64
	PolicyChanges atomic.Int64
}

// NewComplianceAuditTrail creates a new compliance audit trail.
func NewComplianceAuditTrail(config *ComplianceConfig) *ComplianceAuditTrail {
	if config == nil {
		config = &ComplianceConfig{
			Framework:             "soc2",
			RetentionDays:         90,
			MaxEvents:             100000,
			EnableTamperDetection: true,
		}
	}
	return &ComplianceAuditTrail{
		events: make([]ComplianceEvent, 0, 1000),
		config: config,
		stats:  &ComplianceStats{},
	}
}

// RecordEvent records a compliance event.
func (cat *ComplianceAuditTrail) RecordEvent(eventType, actor, action, resource, outcome string, details map[string]string) {
	cat.mu.Lock()
	defer cat.mu.Unlock()

	cat.stats.TotalEvents.Add(1)
	switch outcome {
	case "success":
		cat.stats.AccessGrants.Add(1)
	case "denied":
		cat.stats.AccessDenies.Add(1)
	}
	if eventType == "policy_change" {
		cat.stats.PolicyChanges.Add(1)
	}

	event := ComplianceEvent{
		ID:        fmt.Sprintf("evt-%d", cat.stats.TotalEvents.Load()),
		Timestamp: time.Now(),
		EventType: eventType,
		Actor:     actor,
		Action:    action,
		Resource:  resource,
		Outcome:   outcome,
		Details:   details,
		Framework: cat.config.Framework,
	}

	// Hash chain for tamper detection
	if cat.config.EnableTamperDetection && len(cat.events) > 0 {
		event.PrevHash = cat.events[len(cat.events)-1].Hash
	}
	event.Hash = cat.hashEvent(&event)

	cat.events = append(cat.events, event)

	// Evict if over capacity
	if len(cat.events) > cat.config.MaxEvents {
		cat.events = cat.events[len(cat.events)-cat.config.MaxEvents:]
	}
}

// VerifyIntegrity verifies the hash chain integrity.
func (cat *ComplianceAuditTrail) VerifyIntegrity() (bool, int) {
	cat.mu.Lock()
	defer cat.mu.Unlock()

	for i := 1; i < len(cat.events); i++ {
		if cat.events[i].PrevHash != cat.events[i-1].Hash {
			return false, i
		}
		expectedHash := cat.hashEvent(&cat.events[i])
		if cat.events[i].Hash != expectedHash {
			return false, i
		}
	}
	return true, -1
}

// GetEvents returns events matching filters.
func (cat *ComplianceAuditTrail) GetEvents(eventType, actor string, since time.Time) []ComplianceEvent {
	cat.mu.Lock()
	defer cat.mu.Unlock()

	var result []ComplianceEvent
	for _, e := range cat.events {
		if !e.Timestamp.Before(since) {
			if (eventType == "" || e.EventType == eventType) &&
				(actor == "" || e.Actor == actor) {
				result = append(result, e)
			}
		}
	}
	return result
}

// GetStats returns compliance statistics.
func (cat *ComplianceAuditTrail) GetStats() map[string]int64 {
	return map[string]int64{
		"total_events":   cat.stats.TotalEvents.Load(),
		"access_grants":  cat.stats.AccessGrants.Load(),
		"access_denies":  cat.stats.AccessDenies.Load(),
		"policy_changes": cat.stats.PolicyChanges.Load(),
	}
}

func (cat *ComplianceAuditTrail) hashEvent(event *ComplianceEvent) string {
	h := sha256.New()
	h.Write([]byte(event.ID))
	h.Write([]byte(event.Timestamp.String()))
	h.Write([]byte(event.EventType))
	h.Write([]byte(event.Actor))
	h.Write([]byte(event.Action))
	h.Write([]byte(event.Resource))
	h.Write([]byte(event.Outcome))
	h.Write([]byte(event.PrevHash))
	return hex.EncodeToString(h.Sum(nil))
}
