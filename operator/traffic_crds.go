package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Traffic CRD resource types
const (
	ResourceTrafficPolicy   = "latticetrafficpolicies"
	ResourceTrafficSplit    = "latticetrafficsplits"
	ResourceTrafficMirror   = "latticetrafficmirrors"
	ResourceRateLimitPolicy = "latticeratelimitpolicies"
)

// LatticeTrafficPolicy defines a declarative traffic policy CRD.
type LatticeTrafficPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              TrafficPolicySpec   `json:"spec"`
	Status            TrafficPolicyStatus `json:"status,omitempty"`
}

// TrafficPolicySpec defines the desired traffic policy state.
type TrafficPolicySpec struct {
	// TargetRef identifies the target resource.
	TargetRef PolicyTargetRef `json:"targetRef"`
	// RetryPolicy configures retry behavior.
	Retry *TrafficRetryPolicy `json:"retry,omitempty"`
	// Timeout configures request timeouts.
	Timeout *TrafficTimeout `json:"timeout,omitempty"`
	// CircuitBreaker configures circuit breaker behavior.
	CircuitBreaker *TrafficCircuitBreaker `json:"circuitBreaker,omitempty"`
	// Outlier detection configuration.
	OutlierDetection *OutlierDetection `json:"outlierDetection,omitempty"`
	// ConnectionPool configures connection pooling.
	ConnectionPool *TrafficConnectionPool `json:"connectionPool,omitempty"`
	// LoadBalancer configures load balancing.
	LoadBalancer *TrafficLoadBalancer `json:"loadBalancer,omitempty"`
	// Priority for policy ordering.
	Priority int `json:"priority,omitempty"`
}

// TrafficRetryPolicy defines retry behavior.
type TrafficRetryPolicy struct {
	Attempts      int      `json:"attempts"`
	PerTryTimeout string   `json:"perTryTimeout,omitempty"`
	RetryOn       []string `json:"retryOn,omitempty"`
	BackoffBase   string   `json:"backoffBase,omitempty"`
	BackoffMax    string   `json:"backoffMax,omitempty"`
}

// TrafficTimeout defines timeout settings.
type TrafficTimeout struct {
	Request string `json:"request,omitempty"`
	Idle    string `json:"idle,omitempty"`
	Backend string `json:"backend,omitempty"`
}

// TrafficCircuitBreaker defines circuit breaker settings.
type TrafficCircuitBreaker struct {
	MaxConnections     int     `json:"maxConnections,omitempty"`
	MaxPendingRequests int     `json:"maxPendingRequests,omitempty"`
	MaxRequests        int     `json:"maxRequests,omitempty"`
	MaxRetries         int     `json:"maxRetries,omitempty"`
	ErrorThreshold     float64 `json:"errorThreshold,omitempty"`
	IntervalSeconds    int     `json:"intervalSeconds,omitempty"`
}

// OutlierDetection configures endpoint outlier detection.
type OutlierDetection struct {
	Consecutive5xx     int    `json:"consecutive5xx,omitempty"`
	IntervalSeconds    int    `json:"intervalSeconds,omitempty"`
	BaseEjectionTime   string `json:"baseEjectionTime,omitempty"`
	MaxEjectionPercent int    `json:"maxEjectionPercent,omitempty"`
}

// TrafficConnectionPool configures connection pooling.
type TrafficConnectionPool struct {
	TCP  *TCPConnectionPool  `json:"tcp,omitempty"`
	HTTP *HTTPConnectionPool `json:"http,omitempty"`
}

// TCPConnectionPool configures TCP connection pooling.
type TCPConnectionPool struct {
	MaxConnections int    `json:"maxConnections,omitempty"`
	ConnectTimeout string `json:"connectTimeout,omitempty"`
}

// HTTPConnectionPool configures HTTP connection pooling.
type HTTPConnectionPool struct {
	MaxRequestsPerConnection int    `json:"maxRequestsPerConnection,omitempty"`
	MaxPendingRequests       int    `json:"maxPendingRequests,omitempty"`
	IdleTimeout              string `json:"idleTimeout,omitempty"`
}

// TrafficLoadBalancer configures load balancing.
type TrafficLoadBalancer struct {
	Algorithm  string             `json:"algorithm,omitempty"`
	HashPolicy *TrafficHashPolicy `json:"hashPolicy,omitempty"`
}

// TrafficHashPolicy configures consistent hash load balancing.
type TrafficHashPolicy struct {
	Header     string `json:"header,omitempty"`
	Cookie     string `json:"cookie,omitempty"`
	SourceIP   bool   `json:"sourceIP,omitempty"`
	QueryParam string `json:"queryParam,omitempty"`
}

// TrafficPolicyStatus is the observed state of the traffic policy.
type TrafficPolicyStatus struct {
	Phase      string       `json:"phase,omitempty"`
	Message    string       `json:"message,omitempty"`
	Conditions []Condition  `json:"conditions,omitempty"`
	LastSyncAt *metav1.Time `json:"lastSyncAt,omitempty"`
}

// LatticeTrafficSplit defines a traffic splitting CRD for canary/blue-green.
type LatticeTrafficSplit struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              TrafficSplitSpec   `json:"spec"`
	Status            TrafficSplitStatus `json:"status,omitempty"`
}

// TrafficSplitSpec defines desired traffic splitting.
type TrafficSplitSpec struct {
	// Service is the target service.
	Service string `json:"service"`
	// Backends defines weighted backends for traffic splitting.
	Backends []TrafficSplitBackend `json:"backends"`
	// Matches optionally restrict splitting to matching requests.
	Matches []TrafficSplitMatch `json:"matches,omitempty"`
}

// TrafficSplitBackend defines a backend with weight.
type TrafficSplitBackend struct {
	Service string `json:"service"`
	Weight  int    `json:"weight"`
	Version string `json:"version,omitempty"`
}

// TrafficSplitMatch defines request matching for traffic splitting.
type TrafficSplitMatch struct {
	Headers map[string]string `json:"headers,omitempty"`
	Path    string            `json:"path,omitempty"`
}

// TrafficSplitStatus is the observed state of the traffic split.
type TrafficSplitStatus struct {
	Phase        string         `json:"phase,omitempty"`
	ActiveWeight map[string]int `json:"activeWeight,omitempty"`
	Conditions   []Condition    `json:"conditions,omitempty"`
}

// LatticeTrafficMirror defines a traffic mirroring CRD.
type LatticeTrafficMirror struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              TrafficMirrorSpec   `json:"spec"`
	Status            TrafficMirrorStatus `json:"status,omitempty"`
}

// TrafficMirrorSpec defines traffic mirroring settings.
type TrafficMirrorSpec struct {
	// Source is the source service.
	Source string `json:"source"`
	// Mirror is the mirror destination.
	Mirror string `json:"mirror"`
	// Percentage of traffic to mirror (0-100).
	Percentage int `json:"percentage,omitempty"`
	// IgnoreResponse when true, doesn't wait for mirror response.
	IgnoreResponse bool `json:"ignoreResponse,omitempty"`
}

// TrafficMirrorStatus is the observed state.
type TrafficMirrorStatus struct {
	Phase      string      `json:"phase,omitempty"`
	Conditions []Condition `json:"conditions,omitempty"`
}

// LatticeRateLimitPolicy defines a rate limit policy CRD.
type LatticeRateLimitPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RateLimitPolicySpec   `json:"spec"`
	Status            RateLimitPolicyStatus `json:"status,omitempty"`
}

// RateLimitPolicySpec defines rate limit policy.
type RateLimitPolicySpec struct {
	// TargetRef identifies the target resource.
	TargetRef PolicyTargetRef `json:"targetRef"`
	// Limits defines the rate limits.
	Limits []RateLimitRule `json:"limits"`
	// DefaultAction when rate limited.
	DefaultAction string `json:"defaultAction,omitempty"` // "deny", "queue"
}

// RateLimitRule defines a single rate limit rule.
type RateLimitRule struct {
	Name     string `json:"name"`
	Requests int    `json:"requests"`
	Window   string `json:"window"` // "1s", "1m", "1h"
	Burst    int    `json:"burst,omitempty"`
	Key      string `json:"key,omitempty"` // "source_ip", "header:X-Api-Key"
}

// RateLimitPolicyStatus is the observed state.
type RateLimitPolicyStatus struct {
	Phase      string      `json:"phase,omitempty"`
	Conditions []Condition `json:"conditions,omitempty"`
}

// TrafficPolicyReconciler reconciles TrafficPolicy CRDs.
type TrafficPolicyReconciler struct {
	controller *Controller
	stats      *ReconcilerStats
	mu         sync.RWMutex
}

// ReconcilerStats tracks reconciler statistics.
type ReconcilerStats struct {
	ReconcileTotal   atomic.Int64
	ReconcileSuccess atomic.Int64
	ReconcileErrors  atomic.Int64
	DriftDetected    atomic.Int64
}

// NewTrafficPolicyReconciler creates a new TrafficPolicy reconciler.
func NewTrafficPolicyReconciler(controller *Controller) *TrafficPolicyReconciler {
	return &TrafficPolicyReconciler{
		controller: controller,
		stats:      &ReconcilerStats{},
	}
}

// Reconcile reconciles a TrafficPolicy to the desired state.
func (r *TrafficPolicyReconciler) Reconcile(ctx context.Context, policy *LatticeTrafficPolicy) error {
	r.stats.ReconcileTotal.Add(1)

	if err := r.validatePolicy(policy); err != nil {
		r.stats.ReconcileErrors.Add(1)
		policy.Status.Phase = "Failed"
		policy.Status.Message = err.Error()
		return err
	}

	// Apply the policy
	policy.Status.Phase = "Active"
	policy.Status.Message = "Policy applied successfully"
	now := metav1.Now()
	policy.Status.LastSyncAt = &now
	policy.Status.Conditions = append(policy.Status.Conditions, Condition{
		Type:               "Ready",
		Status:             "True",
		LastTransitionTime: metav1.Now(),
		Reason:             "Reconciled",
		Message:            "Traffic policy applied",
	})

	r.stats.ReconcileSuccess.Add(1)
	return nil
}

func (r *TrafficPolicyReconciler) validatePolicy(policy *LatticeTrafficPolicy) error {
	if policy.Spec.TargetRef.Name == "" {
		return fmt.Errorf("targetRef.name is required")
	}
	if policy.Spec.CircuitBreaker != nil {
		if policy.Spec.CircuitBreaker.ErrorThreshold < 0 || policy.Spec.CircuitBreaker.ErrorThreshold > 1 {
			return fmt.Errorf("errorThreshold must be between 0 and 1")
		}
	}
	return nil
}

// GetStats returns reconciler statistics.
func (r *TrafficPolicyReconciler) GetStats() map[string]int64 {
	return map[string]int64{
		"reconcile_total":   r.stats.ReconcileTotal.Load(),
		"reconcile_success": r.stats.ReconcileSuccess.Load(),
		"reconcile_errors":  r.stats.ReconcileErrors.Load(),
		"drift_detected":    r.stats.DriftDetected.Load(),
	}
}

// IstioMigrator assists with migrating from Istio to Lattice CRDs.
type IstioMigrator struct {
	stats *MigrationStats
}

// MigrationStats tracks migration statistics.
type MigrationStats struct {
	TotalConverted atomic.Int64
	TotalSkipped   atomic.Int64
	TotalErrors    atomic.Int64
}

// IstioVirtualService represents a simplified Istio VirtualService for migration.
type IstioVirtualService struct {
	APIVersion string                  `json:"apiVersion"`
	Kind       string                  `json:"kind"`
	Metadata   map[string]interface{}  `json:"metadata"`
	Spec       IstioVirtualServiceSpec `json:"spec"`
}

// IstioVirtualServiceSpec is the Istio VirtualService spec.
type IstioVirtualServiceSpec struct {
	Hosts []string         `json:"hosts"`
	HTTP  []IstioHTTPRoute `json:"http"`
}

// IstioHTTPRoute is an Istio HTTP route.
type IstioHTTPRoute struct {
	Match []IstioHTTPMatch   `json:"match,omitempty"`
	Route []IstioRouteTarget `json:"route"`
	Retry *IstioRetry        `json:"retries,omitempty"`
}

// IstioHTTPMatch is an Istio HTTP match condition.
type IstioHTTPMatch struct {
	URI     *IstioStringMatch            `json:"uri,omitempty"`
	Headers map[string]*IstioStringMatch `json:"headers,omitempty"`
}

// IstioStringMatch is an Istio string match.
type IstioStringMatch struct {
	Exact  string `json:"exact,omitempty"`
	Prefix string `json:"prefix,omitempty"`
	Regex  string `json:"regex,omitempty"`
}

// IstioRouteTarget is an Istio route target.
type IstioRouteTarget struct {
	Destination IstioDestination `json:"destination"`
	Weight      int              `json:"weight,omitempty"`
}

// IstioDestination is an Istio destination.
type IstioDestination struct {
	Host   string     `json:"host"`
	Subset string     `json:"subset,omitempty"`
	Port   *IstioPort `json:"port,omitempty"`
}

// IstioPort is an Istio port.
type IstioPort struct {
	Number int `json:"number"`
}

// IstioRetry is Istio retry config.
type IstioRetry struct {
	Attempts      int    `json:"attempts"`
	PerTryTimeout string `json:"perTryTimeout,omitempty"`
}

// NewIstioMigrator creates a new Istio migration tool.
func NewIstioMigrator() *IstioMigrator {
	return &IstioMigrator{
		stats: &MigrationStats{},
	}
}

// ConvertVirtualService converts an Istio VirtualService to Lattice CRDs.
func (m *IstioMigrator) ConvertVirtualService(vs *IstioVirtualService) (*LatticeRoute, error) {
	if vs == nil {
		m.stats.TotalErrors.Add(1)
		return nil, fmt.Errorf("nil VirtualService")
	}

	name := "unknown"
	if n, ok := vs.Metadata["name"].(string); ok {
		name = n
	}
	namespace := "default"
	if ns, ok := vs.Metadata["namespace"].(string); ok {
		namespace = ns
	}

	route := &LatticeRoute{
		TypeMeta: metav1.TypeMeta{
			APIVersion: APIGroup + "/" + APIVersion,
			Kind:       "LatticeRoute",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				"lattice.io/migrated-from": "istio",
			},
		},
	}

	// Convert HTTP routes
	for _, httpRoute := range vs.Spec.HTTP {
		rule := RouteRule{
			Name: name,
		}

		// Convert first match
		if len(httpRoute.Match) > 0 {
			istioMatch := httpRoute.Match[0]
			match := RouteMatch{}
			if istioMatch.URI != nil {
				if istioMatch.URI.Prefix != "" {
					match.Path = &PathMatch{
						Type:  PathMatchPrefix,
						Value: istioMatch.URI.Prefix,
					}
				} else if istioMatch.URI.Exact != "" {
					match.Path = &PathMatch{
						Type:  PathMatchExact,
						Value: istioMatch.URI.Exact,
					}
				}
			}
			rule.Match = match
		}

		// Convert route targets
		action := RouteAction{}
		for _, target := range httpRoute.Route {
			wc := WeightedCluster{
				ClusterRef: target.Destination.Host,
				Weight:     int32(target.Weight),
			}
			action.WeightedClusters = append(action.WeightedClusters, wc)
		}
		rule.Action = action

		// Convert retry policy
		if httpRoute.Retry != nil {
			rule.Retry = &RetryPolicy{
				NumRetries:    int32(httpRoute.Retry.Attempts),
				PerTryTimeout: httpRoute.Retry.PerTryTimeout,
			}
		}

		route.Spec.Routes = append(route.Spec.Routes, rule)
	}

	// Set hosts
	route.Spec.Hosts = vs.Spec.Hosts

	m.stats.TotalConverted.Add(1)
	return route, nil
}

// ConvertVirtualServiceJSON converts an Istio VirtualService from JSON bytes.
func (m *IstioMigrator) ConvertVirtualServiceJSON(data []byte) (*LatticeRoute, error) {
	var vs IstioVirtualService
	if err := json.Unmarshal(data, &vs); err != nil {
		m.stats.TotalErrors.Add(1)
		return nil, fmt.Errorf("parsing Istio VirtualService: %w", err)
	}
	return m.ConvertVirtualService(&vs)
}

// GetStats returns migration statistics.
func (m *IstioMigrator) GetStats() map[string]int64 {
	return map[string]int64{
		"total_converted": m.stats.TotalConverted.Load(),
		"total_skipped":   m.stats.TotalSkipped.Load(),
		"total_errors":    m.stats.TotalErrors.Load(),
	}
}
