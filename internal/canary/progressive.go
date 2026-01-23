package canary

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// FeatureFlag represents a feature flag for progressive delivery.
type FeatureFlag struct {
	ID           string             `json:"id"`
	Name         string             `json:"name"`
	Description  string             `json:"description"`
	Enabled      bool               `json:"enabled"`
	Percentage   float64            `json:"percentage"` // 0-100 rollout percentage
	Variants     []FlagVariant      `json:"variants,omitempty"`
	Rules        []FlagRule         `json:"rules,omitempty"`
	DefaultValue string             `json:"default_value"`
	Tags         []string           `json:"tags,omitempty"`
	CreatedAt    time.Time          `json:"created_at"`
	UpdatedAt    time.Time          `json:"updated_at"`
}

// FlagVariant represents a variant for A/B testing.
type FlagVariant struct {
	Key    string  `json:"key"`
	Value  string  `json:"value"`
	Weight float64 `json:"weight"` // 0-100
}

// FlagRule defines a targeting rule.
type FlagRule struct {
	Attribute string `json:"attribute"` // user attribute to match
	Operator  string `json:"operator"`  // "eq", "neq", "in", "contains"
	Value     string `json:"value"`
	Variant   string `json:"variant"` // variant to serve if rule matches
}

// EvaluationContext provides context for flag evaluation.
type EvaluationContext struct {
	UserID     string            `json:"user_id"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// FlagEvaluation is the result of evaluating a feature flag.
type FlagEvaluation struct {
	FlagID  string `json:"flag_id"`
	Value   string `json:"value"`
	Variant string `json:"variant,omitempty"`
	Reason  string `json:"reason"` // "default", "percentage", "rule", "disabled"
}

// FlagManager manages feature flags for progressive delivery.
type FlagManager struct {
	flags  sync.Map // flagID -> *FeatureFlag
	stats  *FlagStats
	mu     sync.RWMutex
}

// FlagStats tracks feature flag statistics.
type FlagStats struct {
	Evaluations atomic.Int64
	Enabled     atomic.Int64
	Disabled    atomic.Int64
	RuleMatches atomic.Int64
}

// NewFlagManager creates a new feature flag manager.
func NewFlagManager() *FlagManager {
	return &FlagManager{
		stats: &FlagStats{},
	}
}

// CreateFlag creates or updates a feature flag.
func (fm *FlagManager) CreateFlag(flag *FeatureFlag) error {
	if flag.ID == "" {
		return fmt.Errorf("flag ID is required")
	}
	now := time.Now()
	flag.CreatedAt = now
	flag.UpdatedAt = now
	fm.flags.Store(flag.ID, flag)
	return nil
}

// UpdateFlag updates an existing feature flag.
func (fm *FlagManager) UpdateFlag(flagID string, update func(*FeatureFlag)) error {
	v, ok := fm.flags.Load(flagID)
	if !ok {
		return fmt.Errorf("flag %s not found", flagID)
	}
	flag := v.(*FeatureFlag)
	update(flag)
	flag.UpdatedAt = time.Now()
	return nil
}

// DeleteFlag removes a feature flag.
func (fm *FlagManager) DeleteFlag(flagID string) error {
	if _, loaded := fm.flags.LoadAndDelete(flagID); !loaded {
		return fmt.Errorf("flag %s not found", flagID)
	}
	return nil
}

// GetFlag returns a feature flag by ID.
func (fm *FlagManager) GetFlag(flagID string) (*FeatureFlag, error) {
	v, ok := fm.flags.Load(flagID)
	if !ok {
		return nil, fmt.Errorf("flag %s not found", flagID)
	}
	return v.(*FeatureFlag), nil
}

// ListFlags returns all feature flags.
func (fm *FlagManager) ListFlags() []*FeatureFlag {
	var flags []*FeatureFlag
	fm.flags.Range(func(_, value any) bool {
		flags = append(flags, value.(*FeatureFlag))
		return true
	})
	return flags
}

// Evaluate evaluates a feature flag for a given context.
func (fm *FlagManager) Evaluate(flagID string, evalCtx *EvaluationContext) *FlagEvaluation {
	fm.stats.Evaluations.Add(1)

	v, ok := fm.flags.Load(flagID)
	if !ok {
		return &FlagEvaluation{FlagID: flagID, Value: "", Reason: "not_found"}
	}

	flag := v.(*FeatureFlag)
	if !flag.Enabled {
		fm.stats.Disabled.Add(1)
		return &FlagEvaluation{FlagID: flagID, Value: flag.DefaultValue, Reason: "disabled"}
	}

	fm.stats.Enabled.Add(1)

	// Check targeting rules first
	for _, rule := range flag.Rules {
		if matchRule(evalCtx, rule) {
			fm.stats.RuleMatches.Add(1)
			return &FlagEvaluation{
				FlagID:  flagID,
				Value:   rule.Variant,
				Variant: rule.Variant,
				Reason:  "rule",
			}
		}
	}

	// Check percentage rollout using consistent hashing
	if flag.Percentage < 100 {
		hash := hashUserForFlag(evalCtx.UserID, flagID)
		bucket := float64(hash%10000) / 100.0
		if bucket >= flag.Percentage {
			return &FlagEvaluation{FlagID: flagID, Value: flag.DefaultValue, Reason: "percentage_excluded"}
		}
	}

	// Select variant based on weights
	if len(flag.Variants) > 0 {
		variant := selectVariant(evalCtx.UserID, flagID, flag.Variants)
		return &FlagEvaluation{
			FlagID:  flagID,
			Value:   variant.Value,
			Variant: variant.Key,
			Reason:  "variant",
		}
	}

	return &FlagEvaluation{FlagID: flagID, Value: flag.DefaultValue, Reason: "percentage"}
}

// GetStats returns flag statistics.
func (fm *FlagManager) GetStats() map[string]int64 {
	return map[string]int64{
		"evaluations":  fm.stats.Evaluations.Load(),
		"enabled":      fm.stats.Enabled.Load(),
		"disabled":     fm.stats.Disabled.Load(),
		"rule_matches": fm.stats.RuleMatches.Load(),
	}
}

func matchRule(ctx *EvaluationContext, rule FlagRule) bool {
	if ctx == nil || ctx.Attributes == nil {
		return false
	}

	val, ok := ctx.Attributes[rule.Attribute]
	if !ok {
		return false
	}

	switch rule.Operator {
	case "eq":
		return val == rule.Value
	case "neq":
		return val != rule.Value
	case "contains":
		return len(val) > 0 && len(rule.Value) > 0 && containsStr(val, rule.Value)
	default:
		return false
	}
}

func containsStr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// hashUserForFlag provides consistent hashing for percentage rollouts.
func hashUserForFlag(userID, flagID string) uint64 {
	h := sha256.Sum256([]byte(userID + ":" + flagID))
	return binary.BigEndian.Uint64(h[:8])
}

func selectVariant(userID, flagID string, variants []FlagVariant) FlagVariant {
	if len(variants) == 0 {
		return FlagVariant{}
	}

	hash := hashUserForFlag(userID, flagID)
	bucket := float64(hash%10000) / 100.0

	var cumulative float64
	for _, v := range variants {
		cumulative += v.Weight
		if bucket < cumulative {
			return v
		}
	}

	return variants[len(variants)-1]
}

// ProgressiveDeliveryPlatform unifies canary, blue-green, and A/B strategies
// with feature flag integration.
type ProgressiveDeliveryPlatform struct {
	controller   *Controller
	flagManager  *FlagManager
	rollouts     sync.Map // rolloutID -> *ProgressiveRollout
	stats        *PlatformStats
}

// PlatformStats tracks platform statistics.
type PlatformStats struct {
	ActiveRollouts   atomic.Int64
	CompletedRollouts atomic.Int64
	FailedRollouts   atomic.Int64
}

// ProgressiveRollout ties together deployment and feature flags.
type ProgressiveRollout struct {
	ID           string              `json:"id"`
	DeploymentID string              `json:"deployment_id"`
	FlagID       string              `json:"flag_id,omitempty"`
	Strategy     DeploymentStrategy  `json:"strategy"`
	Status       DeploymentPhase     `json:"status"`
	StartTime    time.Time           `json:"start_time"`
	EndTime      *time.Time          `json:"end_time,omitempty"`
	Metadata     map[string]string   `json:"metadata,omitempty"`
}

// ArgoRolloutsCompatibility provides Argo Rollouts compatible spec.
type ArgoRolloutsCompatibility struct {
	APIVersion string                 `json:"apiVersion"`
	Kind       string                 `json:"kind"`
	Metadata   map[string]string      `json:"metadata"`
	Spec       ArgoRolloutSpec        `json:"spec"`
}

// ArgoRolloutSpec mirrors the Argo Rollouts spec structure.
type ArgoRolloutSpec struct {
	Strategy    ArgoStrategySpec     `json:"strategy"`
	Replicas    int                  `json:"replicas"`
	Selector    map[string]string    `json:"selector"`
}

// ArgoStrategySpec defines the rollout strategy in Argo format.
type ArgoStrategySpec struct {
	Canary    *ArgoCanarySpec    `json:"canary,omitempty"`
	BlueGreen *ArgoBlueGreenSpec `json:"blueGreen,omitempty"`
}

// ArgoCanarySpec defines Argo-compatible canary settings.
type ArgoCanarySpec struct {
	Steps []ArgoCanaryStep `json:"steps"`
}

// ArgoCanaryStep defines a single canary step.
type ArgoCanaryStep struct {
	SetWeight *int           `json:"setWeight,omitempty"`
	Pause     *ArgoPause     `json:"pause,omitempty"`
	Analysis  *ArgoAnalysis  `json:"analysis,omitempty"`
}

// ArgoPause defines a pause step.
type ArgoPause struct {
	Duration string `json:"duration,omitempty"`
}

// ArgoAnalysis defines an analysis step.
type ArgoAnalysis struct {
	Templates []ArgoAnalysisTemplate `json:"templates"`
}

// ArgoAnalysisTemplate references an analysis template.
type ArgoAnalysisTemplate struct {
	TemplateName string `json:"templateName"`
}

// ArgoBlueGreenSpec defines Argo-compatible blue-green settings.
type ArgoBlueGreenSpec struct {
	ActiveService  string `json:"activeService"`
	PreviewService string `json:"previewService"`
	AutoPromotion  bool   `json:"autoPromotionEnabled"`
}

// NewProgressiveDeliveryPlatform creates a new progressive delivery platform.
func NewProgressiveDeliveryPlatform(controller *Controller) *ProgressiveDeliveryPlatform {
	return &ProgressiveDeliveryPlatform{
		controller:  controller,
		flagManager: NewFlagManager(),
		stats:       &PlatformStats{},
	}
}

// FlagManager returns the feature flag manager.
func (p *ProgressiveDeliveryPlatform) FlagManager() *FlagManager {
	return p.flagManager
}

// CreateRollout creates a new progressive rollout.
func (p *ProgressiveDeliveryPlatform) CreateRollout(ctx context.Context, rollout *ProgressiveRollout) error {
	if rollout.ID == "" {
		return fmt.Errorf("rollout ID is required")
	}

	rollout.StartTime = time.Now()
	rollout.Status = PhasePending
	p.rollouts.Store(rollout.ID, rollout)
	p.stats.ActiveRollouts.Add(1)

	return nil
}

// GetRollout returns a rollout by ID.
func (p *ProgressiveDeliveryPlatform) GetRollout(rolloutID string) (*ProgressiveRollout, error) {
	v, ok := p.rollouts.Load(rolloutID)
	if !ok {
		return nil, fmt.Errorf("rollout %s not found", rolloutID)
	}
	return v.(*ProgressiveRollout), nil
}

// CompleteRollout marks a rollout as completed.
func (p *ProgressiveDeliveryPlatform) CompleteRollout(rolloutID string, success bool) error {
	v, ok := p.rollouts.Load(rolloutID)
	if !ok {
		return fmt.Errorf("rollout %s not found", rolloutID)
	}

	rollout := v.(*ProgressiveRollout)
	now := time.Now()
	rollout.EndTime = &now

	if success {
		rollout.Status = PhaseCompleted
		p.stats.CompletedRollouts.Add(1)
	} else {
		rollout.Status = PhaseFailed
		p.stats.FailedRollouts.Add(1)
	}

	p.stats.ActiveRollouts.Add(-1)
	return nil
}

// ListRollouts returns all rollouts.
func (p *ProgressiveDeliveryPlatform) ListRollouts() []*ProgressiveRollout {
	var rollouts []*ProgressiveRollout
	p.rollouts.Range(func(_, value any) bool {
		rollouts = append(rollouts, value.(*ProgressiveRollout))
		return true
	})
	return rollouts
}

// ToArgoRollout converts a deployment to Argo Rollouts compatible format.
func ToArgoRollout(deployment *Deployment) *ArgoRolloutsCompatibility {
	argo := &ArgoRolloutsCompatibility{
		APIVersion: "argoproj.io/v1alpha1",
		Kind:       "Rollout",
		Metadata: map[string]string{
			"name": deployment.Service,
		},
		Spec: ArgoRolloutSpec{
			Replicas: 1,
			Selector: map[string]string{
				"app": deployment.Service,
			},
		},
	}

	switch deployment.Strategy {
	case StrategyCanary:
		canary := &ArgoCanarySpec{
			Steps: make([]ArgoCanaryStep, 0, len(deployment.Steps)),
		}
		for _, step := range deployment.Steps {
			weight := step.Weight
			canary.Steps = append(canary.Steps, ArgoCanaryStep{
				SetWeight: &weight,
			})
			if step.Duration > 0 {
				canary.Steps = append(canary.Steps, ArgoCanaryStep{
					Pause: &ArgoPause{Duration: step.Duration.String()},
				})
			}
		}
		argo.Spec.Strategy.Canary = canary

	case StrategyBlueGreen:
		argo.Spec.Strategy.BlueGreen = &ArgoBlueGreenSpec{
			ActiveService:  deployment.Service + "-active",
			PreviewService: deployment.Service + "-preview",
			AutoPromotion:  true,
		}
	}

	return argo
}

// GetStats returns platform statistics.
func (p *ProgressiveDeliveryPlatform) GetStats() map[string]int64 {
	return map[string]int64{
		"active_rollouts":    p.stats.ActiveRollouts.Load(),
		"completed_rollouts": p.stats.CompletedRollouts.Load(),
		"failed_rollouts":    p.stats.FailedRollouts.Load(),
	}
}
