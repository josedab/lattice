package operator

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestController_ProxyCRUD(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create proxy
	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-proxy",
			Namespace: "default",
		},
		Spec: LatticeProxySpec{
			Replicas: 3,
			Port:     8080,
			Image:    "lattice:latest",
		},
	}

	err := ctrl.CreateProxy(proxy)
	if err != nil {
		t.Fatalf("failed to create proxy: %v", err)
	}

	// Get proxy
	got, err := ctrl.GetProxy("default", "test-proxy")
	if err != nil {
		t.Fatalf("failed to get proxy: %v", err)
	}

	if got.Spec.Replicas != 3 {
		t.Errorf("expected replicas 3, got %d", got.Spec.Replicas)
	}

	// Update proxy
	got.Spec.Replicas = 5
	err = ctrl.UpdateProxy(got)
	if err != nil {
		t.Fatalf("failed to update proxy: %v", err)
	}

	got, _ = ctrl.GetProxy("default", "test-proxy")
	if got.Spec.Replicas != 5 {
		t.Errorf("expected replicas 5 after update, got %d", got.Spec.Replicas)
	}

	// List proxies
	list := ctrl.ListProxies("default")
	if len(list) != 1 {
		t.Errorf("expected 1 proxy, got %d", len(list))
	}

	// Delete proxy
	err = ctrl.DeleteProxy("default", "test-proxy")
	if err != nil {
		t.Fatalf("failed to delete proxy: %v", err)
	}

	_, err = ctrl.GetProxy("default", "test-proxy")
	if err == nil {
		t.Error("expected error getting deleted proxy")
	}
}

func TestController_RouteCRUD(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create route
	route := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-route",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "test-proxy",
			Hosts:    []string{"example.com"},
			Routes: []RouteRule{
				{
					Name: "api",
					Match: RouteMatch{
						Path: &PathMatch{
							Type:  PathMatchPrefix,
							Value: "/api",
						},
					},
					Action: RouteAction{
						ClusterRef: "backend",
					},
				},
			},
		},
	}

	err := ctrl.CreateRoute(route)
	if err != nil {
		t.Fatalf("failed to create route: %v", err)
	}

	// Get route
	got, err := ctrl.GetRoute("default", "test-route")
	if err != nil {
		t.Fatalf("failed to get route: %v", err)
	}

	if len(got.Spec.Routes) != 1 {
		t.Errorf("expected 1 route rule, got %d", len(got.Spec.Routes))
	}

	// Delete route
	err = ctrl.DeleteRoute("default", "test-route")
	if err != nil {
		t.Fatalf("failed to delete route: %v", err)
	}
}

func TestController_ClusterCRUD(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create cluster
	cluster := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backend",
			Namespace: "default",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints: []EndpointSpec{
				{Address: "10.0.0.1", Port: 8080},
				{Address: "10.0.0.2", Port: 8080},
			},
			LoadBalancer: LoadBalancerPolicy{
				Type: LoadBalancerRoundRobin,
			},
		},
	}

	err := ctrl.CreateCluster(cluster)
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}

	// Get cluster
	got, err := ctrl.GetCluster("default", "backend")
	if err != nil {
		t.Fatalf("failed to get cluster: %v", err)
	}

	if len(got.Spec.Endpoints) != 2 {
		t.Errorf("expected 2 endpoints, got %d", len(got.Spec.Endpoints))
	}

	// Delete cluster
	err = ctrl.DeleteCluster("default", "backend")
	if err != nil {
		t.Fatalf("failed to delete cluster: %v", err)
	}
}

func TestController_PolicyCRUD(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create policy
	policy := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rate-limit",
			Namespace: "default",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{
				Kind: "LatticeRoute",
				Name: "test-route",
			},
			RateLimit: &RateLimitConfig{
				Requests: 100,
				Window:   time.Minute,
				Burst:    10,
			},
		},
	}

	err := ctrl.CreatePolicy(policy)
	if err != nil {
		t.Fatalf("failed to create policy: %v", err)
	}

	// Get policy
	got, err := ctrl.GetPolicy("default", "rate-limit")
	if err != nil {
		t.Fatalf("failed to get policy: %v", err)
	}

	if got.Spec.RateLimit.Requests != 100 {
		t.Errorf("expected 100 requests, got %d", got.Spec.RateLimit.Requests)
	}

	// Delete policy
	err = ctrl.DeletePolicy("default", "rate-limit")
	if err != nil {
		t.Fatalf("failed to delete policy: %v", err)
	}
}

func TestController_Watch(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	watchCh := ctrl.Watch()

	// Create proxy to trigger event
	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "watch-test",
			Namespace: "default",
		},
		Spec: LatticeProxySpec{
			Replicas: 1,
		},
	}

	go func() {
		time.Sleep(10 * time.Millisecond)
		ctrl.CreateProxy(proxy)
	}()

	select {
	case event := <-watchCh:
		if event.Type != EventAdded {
			t.Errorf("expected ADDED event, got %s", event.Type)
		}
		if event.Key != "default/watch-test" {
			t.Errorf("expected key default/watch-test, got %s", event.Key)
		}
	case <-time.After(time.Second):
		t.Error("timeout waiting for event")
	}
}

func TestController_GetRoutesForProxy(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create proxy
	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-proxy",
			Namespace: "default",
		},
		Spec: LatticeProxySpec{
			Replicas: 1,
		},
	}
	_ = ctrl.CreateProxy(proxy)

	// Create routes
	route1 := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "route-1",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "my-proxy",
			Routes: []RouteRule{
				{
					Name: "r1",
					Action: RouteAction{
						ClusterRef: "backend",
					},
				},
			},
		},
	}
	route2 := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "route-2",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "my-proxy",
			Routes: []RouteRule{
				{
					Name: "r2",
					Action: RouteAction{
						ClusterRef: "backend",
					},
				},
			},
		},
	}
	route3 := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "route-3",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "other-proxy",
			Routes: []RouteRule{
				{
					Name: "r3",
					Action: RouteAction{
						ClusterRef: "backend",
					},
				},
			},
		},
	}

	_ = ctrl.CreateRoute(route1)
	_ = ctrl.CreateRoute(route2)
	_ = ctrl.CreateRoute(route3)

	// Get routes for my-proxy
	routes := ctrl.GetRoutesForProxy("my-proxy")
	if len(routes) != 2 {
		t.Errorf("expected 2 routes, got %d", len(routes))
	}
}

func TestController_GetPoliciesForTarget(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create policies
	policy1 := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "policy-1",
			Namespace: "default",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{
				Kind: "LatticeRoute",
				Name: "my-route",
			},
			RateLimit: &RateLimitConfig{
				Requests: 100,
				Window:   time.Minute,
			},
		},
	}
	policy2 := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "policy-2",
			Namespace: "default",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{
				Kind: "LatticeRoute",
				Name: "my-route",
			},
			Auth: &AuthConfig{
				Type: AuthTypeJWT,
			},
		},
	}

	_ = ctrl.CreatePolicy(policy1)
	_ = ctrl.CreatePolicy(policy2)

	// Get policies for my-route
	policies := ctrl.GetPoliciesForTarget("LatticeRoute", "my-route")
	if len(policies) != 2 {
		t.Errorf("expected 2 policies, got %d", len(policies))
	}
}

func TestWebhook_ValidateProxy(t *testing.T) {
	ctrl := NewController(nil)
	webhook := NewWebhook(ctrl)

	tests := []struct {
		name    string
		proxy   *LatticeProxy
		wantErr bool
	}{
		{
			name: "valid proxy",
			proxy: &LatticeProxy{
				Spec: LatticeProxySpec{
					Replicas: 3,
					Port:     8080,
				},
			},
			wantErr: false,
		},
		{
			name: "negative replicas",
			proxy: &LatticeProxy{
				Spec: LatticeProxySpec{
					Replicas: -1,
				},
			},
			wantErr: true,
		},
		{
			name: "invalid port",
			proxy: &LatticeProxy{
				Spec: LatticeProxySpec{
					Replicas: 1,
					Port:     70000,
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := webhook.ValidateProxy(tt.proxy)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateProxy() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestWebhook_ValidateRoute(t *testing.T) {
	ctrl := NewController(nil)
	webhook := NewWebhook(ctrl)

	tests := []struct {
		name    string
		route   *LatticeRoute
		wantErr bool
	}{
		{
			name: "valid route",
			route: &LatticeRoute{
				Spec: LatticeRouteSpec{
					ProxyRef: "my-proxy",
					Routes: []RouteRule{
						{
							Name: "api",
							Action: RouteAction{
								ClusterRef: "backend",
							},
						},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "missing proxyRef",
			route: &LatticeRoute{
				Spec: LatticeRouteSpec{
					Routes: []RouteRule{
						{
							Name: "api",
							Action: RouteAction{
								ClusterRef: "backend",
							},
						},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "no routes",
			route: &LatticeRoute{
				Spec: LatticeRouteSpec{
					ProxyRef: "my-proxy",
					Routes:   []RouteRule{},
				},
			},
			wantErr: true,
		},
		{
			name: "route without name",
			route: &LatticeRoute{
				Spec: LatticeRouteSpec{
					ProxyRef: "my-proxy",
					Routes: []RouteRule{
						{
							Action: RouteAction{
								ClusterRef: "backend",
							},
						},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "route without target",
			route: &LatticeRoute{
				Spec: LatticeRouteSpec{
					ProxyRef: "my-proxy",
					Routes: []RouteRule{
						{
							Name:   "api",
							Action: RouteAction{},
						},
					},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := webhook.ValidateRoute(tt.route)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateRoute() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestWebhook_ValidateCluster(t *testing.T) {
	ctrl := NewController(nil)
	webhook := NewWebhook(ctrl)

	tests := []struct {
		name    string
		cluster *LatticeCluster
		wantErr bool
	}{
		{
			name: "valid static cluster",
			cluster: &LatticeCluster{
				Spec: LatticeClusterSpec{
					DiscoveryType: DiscoveryStatic,
					Endpoints: []EndpointSpec{
						{Address: "10.0.0.1", Port: 8080},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "static without endpoints",
			cluster: &LatticeCluster{
				Spec: LatticeClusterSpec{
					DiscoveryType: DiscoveryStatic,
					Endpoints:     []EndpointSpec{},
				},
			},
			wantErr: true,
		},
		{
			name: "kubernetes without serviceRef",
			cluster: &LatticeCluster{
				Spec: LatticeClusterSpec{
					DiscoveryType: DiscoveryKubernetes,
				},
			},
			wantErr: true,
		},
		{
			name: "valid kubernetes cluster",
			cluster: &LatticeCluster{
				Spec: LatticeClusterSpec{
					DiscoveryType: DiscoveryKubernetes,
					ServiceRef: &ServiceRef{
						Name:      "my-service",
						Namespace: "default",
						Port:      8080,
					},
				},
			},
			wantErr: false,
		},
		{
			name: "unknown discovery type",
			cluster: &LatticeCluster{
				Spec: LatticeClusterSpec{
					DiscoveryType: "UNKNOWN",
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := webhook.ValidateCluster(tt.cluster)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateCluster() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestWebhook_ValidatePolicy(t *testing.T) {
	ctrl := NewController(nil)
	webhook := NewWebhook(ctrl)

	tests := []struct {
		name    string
		policy  *LatticePolicy
		wantErr bool
	}{
		{
			name: "valid policy",
			policy: &LatticePolicy{
				Spec: LatticePolicySpec{
					TargetRef: PolicyTargetRef{
						Kind: "LatticeRoute",
						Name: "my-route",
					},
				},
			},
			wantErr: false,
		},
		{
			name: "missing kind",
			policy: &LatticePolicy{
				Spec: LatticePolicySpec{
					TargetRef: PolicyTargetRef{
						Name: "my-route",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "missing name",
			policy: &LatticePolicy{
				Spec: LatticePolicySpec{
					TargetRef: PolicyTargetRef{
						Kind: "LatticeRoute",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid kind",
			policy: &LatticePolicy{
				Spec: LatticePolicySpec{
					TargetRef: PolicyTargetRef{
						Kind: "InvalidKind",
						Name: "my-route",
					},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := webhook.ValidatePolicy(tt.policy)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidatePolicy() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestReconcilers(t *testing.T) {
	ctrl := NewController(&ControllerConfig{
		SyncInterval: time.Hour, // Don't run periodic sync during test
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Add reconcilers
	clusterReconciler := NewClusterReconciler(ctrl)

	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create test resources
	cluster := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backend",
			Namespace: "default",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints: []EndpointSpec{
				{Address: "10.0.0.1", Port: 8080},
				{Address: "10.0.0.2", Port: 8080},
			},
		},
	}
	_ = ctrl.CreateCluster(cluster)

	// Manually run reconciler to avoid waiting
	_ = clusterReconciler.Reconcile(ctx, "default/backend")

	// Check cluster status
	gotCluster, _ := ctrl.GetCluster("default", "backend")
	if gotCluster.Status.TotalEndpoints != 2 {
		t.Errorf("expected 2 total endpoints, got %d", gotCluster.Status.TotalEndpoints)
	}
	if gotCluster.Status.Phase != ClusterPhaseReady {
		t.Errorf("expected ClusterPhaseReady, got %s", gotCluster.Status.Phase)
	}
}

func TestProxyPhaseString(t *testing.T) {
	phases := []ProxyPhase{
		ProxyPhasePending,
		ProxyPhaseRunning,
		ProxyPhaseDegraded,
		ProxyPhaseFailed,
		ProxyPhaseTerminating,
	}

	for _, p := range phases {
		if p == "" {
			t.Errorf("expected non-empty phase string")
		}
	}
}

func TestClusterPhaseString(t *testing.T) {
	phases := []ClusterPhase{
		ClusterPhaseReady,
		ClusterPhaseDegraded,
		ClusterPhaseUnhealthy,
	}

	for _, p := range phases {
		if p == "" {
			t.Errorf("expected non-empty phase string")
		}
	}
}

func TestLoadBalancerTypes(t *testing.T) {
	types := []LoadBalancerType{
		LoadBalancerRoundRobin,
		LoadBalancerLeastRequest,
		LoadBalancerRandom,
		LoadBalancerRingHash,
		LoadBalancerMaglev,
		LoadBalancerP2C,
		LoadBalancerWeightedRandom,
	}

	for _, lb := range types {
		if lb == "" {
			t.Errorf("expected non-empty load balancer type")
		}
	}
}

func TestEventTypes(t *testing.T) {
	types := []EventType{
		EventAdded,
		EventModified,
		EventDeleted,
	}

	for _, e := range types {
		if e == "" {
			t.Errorf("expected non-empty event type")
		}
	}
}

func TestResourceDeepCopy(t *testing.T) {
	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test",
			Namespace: "default",
		},
		Spec: LatticeProxySpec{
			Replicas: 3,
		},
	}

	copy := proxy.DeepCopyObject().(*LatticeProxy)
	if copy.Name != proxy.Name {
		t.Errorf("expected name %s, got %s", proxy.Name, copy.Name)
	}

	// Modify copy and ensure original is unchanged
	copy.Spec.Replicas = 5
	if proxy.Spec.Replicas == 5 {
		t.Error("expected original to be unchanged after modifying copy")
	}
}

func TestDuplicateResourceCreate(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dup-test",
			Namespace: "default",
		},
	}

	err := ctrl.CreateProxy(proxy)
	if err != nil {
		t.Fatalf("first create failed: %v", err)
	}

	err = ctrl.CreateProxy(proxy)
	if err == nil {
		t.Error("expected error on duplicate create")
	}
}

func TestNotFoundErrors(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	_, err := ctrl.GetProxy("default", "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent proxy")
	}

	_, err = ctrl.GetRoute("default", "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent route")
	}

	_, err = ctrl.GetCluster("default", "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent cluster")
	}

	_, err = ctrl.GetPolicy("default", "nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent policy")
	}
}

func TestListByNamespace(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create proxies in different namespaces
	proxy1 := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "proxy-1",
			Namespace: "ns1",
		},
	}
	proxy2 := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "proxy-2",
			Namespace: "ns2",
		},
	}
	proxy3 := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "proxy-3",
			Namespace: "ns1",
		},
	}

	_ = ctrl.CreateProxy(proxy1)
	_ = ctrl.CreateProxy(proxy2)
	_ = ctrl.CreateProxy(proxy3)

	// List all
	all := ctrl.ListProxies("")
	if len(all) != 3 {
		t.Errorf("expected 3 proxies, got %d", len(all))
	}

	// List ns1
	ns1 := ctrl.ListProxies("ns1")
	if len(ns1) != 2 {
		t.Errorf("expected 2 proxies in ns1, got %d", len(ns1))
	}

	// List ns2
	ns2 := ctrl.ListProxies("ns2")
	if len(ns2) != 1 {
		t.Errorf("expected 1 proxy in ns2, got %d", len(ns2))
	}
}

func TestController_ListClusters(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create clusters in different namespaces
	cluster1 := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cluster-1",
			Namespace: "ns1",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints:     []EndpointSpec{{Address: "10.0.0.1", Port: 8080}},
		},
	}
	cluster2 := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cluster-2",
			Namespace: "ns2",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints:     []EndpointSpec{{Address: "10.0.0.2", Port: 8080}},
		},
	}
	cluster3 := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cluster-3",
			Namespace: "ns1",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints:     []EndpointSpec{{Address: "10.0.0.3", Port: 8080}},
		},
	}

	_ = ctrl.CreateCluster(cluster1)
	_ = ctrl.CreateCluster(cluster2)
	_ = ctrl.CreateCluster(cluster3)

	// List all
	all := ctrl.ListClusters("")
	if len(all) != 3 {
		t.Errorf("expected 3 clusters, got %d", len(all))
	}

	// List ns1
	ns1 := ctrl.ListClusters("ns1")
	if len(ns1) != 2 {
		t.Errorf("expected 2 clusters in ns1, got %d", len(ns1))
	}

	// List ns2
	ns2 := ctrl.ListClusters("ns2")
	if len(ns2) != 1 {
		t.Errorf("expected 1 cluster in ns2, got %d", len(ns2))
	}
}

func TestController_ListPolicies(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create policies in different namespaces
	policy1 := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "policy-1",
			Namespace: "ns1",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{Kind: "LatticeRoute", Name: "route-1"},
		},
	}
	policy2 := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "policy-2",
			Namespace: "ns2",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{Kind: "LatticeRoute", Name: "route-2"},
		},
	}

	_ = ctrl.CreatePolicy(policy1)
	_ = ctrl.CreatePolicy(policy2)

	// List all
	all := ctrl.ListPolicies("")
	if len(all) != 2 {
		t.Errorf("expected 2 policies, got %d", len(all))
	}

	// List ns1
	ns1 := ctrl.ListPolicies("ns1")
	if len(ns1) != 1 {
		t.Errorf("expected 1 policy in ns1, got %d", len(ns1))
	}
}

func TestController_UpdatePolicy(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create policy
	policy := &LatticePolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "update-test",
			Namespace: "default",
		},
		Spec: LatticePolicySpec{
			TargetRef: PolicyTargetRef{
				Kind: "LatticeRoute",
				Name: "route-1",
			},
			RateLimit: &RateLimitConfig{
				Requests: 100,
				Window:   time.Minute,
			},
		},
	}

	err := ctrl.CreatePolicy(policy)
	if err != nil {
		t.Fatalf("failed to create policy: %v", err)
	}

	// Update policy
	got, _ := ctrl.GetPolicy("default", "update-test")
	got.Spec.RateLimit.Requests = 200
	err = ctrl.UpdatePolicy(got)
	if err != nil {
		t.Fatalf("failed to update policy: %v", err)
	}

	// Verify update
	updated, _ := ctrl.GetPolicy("default", "update-test")
	if updated.Spec.RateLimit.Requests != 200 {
		t.Errorf("expected 200 requests after update, got %d", updated.Spec.RateLimit.Requests)
	}
}

func TestController_UpdateCluster(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create cluster
	cluster := &LatticeCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "update-test",
			Namespace: "default",
		},
		Spec: LatticeClusterSpec{
			DiscoveryType: DiscoveryStatic,
			Endpoints:     []EndpointSpec{{Address: "10.0.0.1", Port: 8080}},
		},
	}

	err := ctrl.CreateCluster(cluster)
	if err != nil {
		t.Fatalf("failed to create cluster: %v", err)
	}

	// Update cluster
	got, _ := ctrl.GetCluster("default", "update-test")
	got.Spec.Endpoints = append(got.Spec.Endpoints, EndpointSpec{Address: "10.0.0.2", Port: 8080})
	err = ctrl.UpdateCluster(got)
	if err != nil {
		t.Fatalf("failed to update cluster: %v", err)
	}

	// Verify update
	updated, _ := ctrl.GetCluster("default", "update-test")
	if len(updated.Spec.Endpoints) != 2 {
		t.Errorf("expected 2 endpoints after update, got %d", len(updated.Spec.Endpoints))
	}
}

func TestReconciler_Names(t *testing.T) {
	ctrl := NewController(nil)

	t.Run("ProxyReconciler", func(t *testing.T) {
		reconciler := NewProxyReconciler(ctrl)
		if reconciler.Name() != "ProxyReconciler" {
			t.Errorf("expected name 'ProxyReconciler', got %s", reconciler.Name())
		}
	})

	t.Run("RouteReconciler", func(t *testing.T) {
		reconciler := NewRouteReconciler(ctrl)
		if reconciler.Name() != "RouteReconciler" {
			t.Errorf("expected name 'RouteReconciler', got %s", reconciler.Name())
		}
	})

	t.Run("ClusterReconciler", func(t *testing.T) {
		reconciler := NewClusterReconciler(ctrl)
		if reconciler.Name() != "ClusterReconciler" {
			t.Errorf("expected name 'ClusterReconciler', got %s", reconciler.Name())
		}
	})
}

func TestProxyReconciler_Reconcile(t *testing.T) {
	ctrl := NewController(&ControllerConfig{
		SyncInterval: time.Hour,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	reconciler := NewProxyReconciler(ctrl)

	// Create test proxy
	proxy := &LatticeProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "reconcile-test",
			Namespace: "default",
		},
		Spec: LatticeProxySpec{
			Replicas: 3,
			Port:     8080,
		},
	}
	_ = ctrl.CreateProxy(proxy)

	// Create a route for the proxy (required for Running status)
	route := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-route",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "reconcile-test",
			Routes: []RouteRule{
				{
					Name: "api",
					Action: RouteAction{
						ClusterRef: "backend",
					},
				},
			},
		},
	}
	_ = ctrl.CreateRoute(route)

	// Reconcile
	err := reconciler.Reconcile(ctx, "default/reconcile-test")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	// Check status was updated
	got, _ := ctrl.GetProxy("default", "reconcile-test")
	if got.Status.Phase != ProxyPhaseRunning {
		t.Errorf("expected ProxyPhaseRunning, got %s", got.Status.Phase)
	}
}

func TestRouteReconciler_Reconcile(t *testing.T) {
	ctrl := NewController(&ControllerConfig{
		SyncInterval: time.Hour,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	reconciler := NewRouteReconciler(ctrl)

	// Create test route
	route := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "reconcile-test",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "test-proxy",
			Routes: []RouteRule{
				{
					Name:   "api",
					Action: RouteAction{ClusterRef: "backend"},
				},
			},
		},
	}
	_ = ctrl.CreateRoute(route)

	// Reconcile
	err := reconciler.Reconcile(ctx, "default/reconcile-test")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
}

func TestWatcher(t *testing.T) {
	// Create a source channel
	sourceCh := make(chan Event, 10)
	defer close(sourceCh)

	// Create a watcher
	watcher := NewWatcher(sourceCh)
	if watcher == nil {
		t.Fatal("NewWatcher returned nil")
	}

	// Get result channel
	resultCh := watcher.ResultChan()
	if resultCh == nil {
		t.Fatal("ResultChan returned nil")
	}

	// Stop watcher
	watcher.Stop()
}

func TestResourceDeepCopy_AllTypes(t *testing.T) {
	t.Run("LatticeRoute", func(t *testing.T) {
		route := &LatticeRoute{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test",
				Namespace: "default",
			},
			Spec: LatticeRouteSpec{
				ProxyRef: "proxy-1",
			},
		}

		copy := route.DeepCopyObject().(*LatticeRoute)
		if copy.Name != route.Name {
			t.Errorf("expected name %s, got %s", route.Name, copy.Name)
		}
	})

	t.Run("LatticeCluster", func(t *testing.T) {
		cluster := &LatticeCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test",
				Namespace: "default",
			},
			Spec: LatticeClusterSpec{
				DiscoveryType: DiscoveryStatic,
			},
		}

		copy := cluster.DeepCopyObject().(*LatticeCluster)
		if copy.Name != cluster.Name {
			t.Errorf("expected name %s, got %s", cluster.Name, copy.Name)
		}
	})

	t.Run("LatticePolicy", func(t *testing.T) {
		policy := &LatticePolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test",
				Namespace: "default",
			},
			Spec: LatticePolicySpec{
				TargetRef: PolicyTargetRef{Kind: "LatticeRoute", Name: "route-1"},
			},
		}

		copy := policy.DeepCopyObject().(*LatticePolicy)
		if copy.Name != policy.Name {
			t.Errorf("expected name %s, got %s", policy.Name, copy.Name)
		}
	})
}

func TestResourceGetObjectKind(t *testing.T) {
	t.Run("LatticeProxy", func(t *testing.T) {
		proxy := &LatticeProxy{}
		kind := proxy.GetObjectKind()
		if kind == nil {
			t.Error("GetObjectKind returned nil")
		}
	})

	t.Run("LatticeRoute", func(t *testing.T) {
		route := &LatticeRoute{}
		kind := route.GetObjectKind()
		if kind == nil {
			t.Error("GetObjectKind returned nil")
		}
	})

	t.Run("LatticeCluster", func(t *testing.T) {
		cluster := &LatticeCluster{}
		kind := cluster.GetObjectKind()
		if kind == nil {
			t.Error("GetObjectKind returned nil")
		}
	})

	t.Run("LatticePolicy", func(t *testing.T) {
		policy := &LatticePolicy{}
		kind := policy.GetObjectKind()
		if kind == nil {
			t.Error("GetObjectKind returned nil")
		}
	})
}

func TestController_UpdateRoute(t *testing.T) {
	ctrl := NewController(nil)
	ctx := context.Background()
	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	// Create route
	route := &LatticeRoute{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "update-test",
			Namespace: "default",
		},
		Spec: LatticeRouteSpec{
			ProxyRef: "proxy-1",
			Routes: []RouteRule{
				{
					Name:   "api",
					Action: RouteAction{ClusterRef: "backend"},
				},
			},
		},
	}

	err := ctrl.CreateRoute(route)
	if err != nil {
		t.Fatalf("failed to create route: %v", err)
	}

	// Update route
	got, _ := ctrl.GetRoute("default", "update-test")
	got.Spec.Routes = append(got.Spec.Routes, RouteRule{
		Name:   "admin",
		Action: RouteAction{ClusterRef: "admin-backend"},
	})
	err = ctrl.UpdateRoute(got)
	if err != nil {
		t.Fatalf("failed to update route: %v", err)
	}

	// Verify update
	updated, _ := ctrl.GetRoute("default", "update-test")
	if len(updated.Spec.Routes) != 2 {
		t.Errorf("expected 2 routes after update, got %d", len(updated.Spec.Routes))
	}
}

func TestClusterReconciler_Reconcile_NotFound(t *testing.T) {
	ctrl := NewController(&ControllerConfig{
		SyncInterval: time.Hour,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_ = ctrl.Start(ctx)
	defer ctrl.Stop()

	reconciler := NewClusterReconciler(ctrl)

	// Reconcile non-existent cluster (should not return error, just skip)
	err := reconciler.Reconcile(ctx, "default/nonexistent")
	if err != nil {
		t.Errorf("reconciling non-existent cluster should return nil, got: %v", err)
	}

	// Test invalid key format
	err = reconciler.Reconcile(ctx, "")
	// Empty key splits to ["default", ""] which is technically valid
	// but cluster won't be found, so it returns nil
	if err != nil {
		t.Errorf("reconciling empty key should return nil, got: %v", err)
	}
}

func TestSplitKey(t *testing.T) {
	tests := []struct {
		key       string
		namespace string
		name      string
	}{
		{"default/test", "default", "test"},
		{"ns1/resource", "ns1", "resource"},
		{"invalid", "default", "invalid"},   // No slash -> defaults namespace
		{"a/b/c", "a", "b/c"},               // Only splits on first slash
	}

	for _, tt := range tests {
		parts := splitKey(tt.key)
		if len(parts) != 2 {
			t.Errorf("splitKey(%q) returned %d parts, expected 2", tt.key, len(parts))
			continue
		}
		ns, name := parts[0], parts[1]
		if ns != tt.namespace || name != tt.name {
			t.Errorf("splitKey(%q) = (%q, %q), expected (%q, %q)",
				tt.key, ns, name, tt.namespace, tt.name)
		}
	}
}

func TestResourceKey(t *testing.T) {
	tests := []struct {
		namespace string
		name      string
		expected  string
	}{
		{"default", "test", "default/test"},
		{"ns1", "resource", "ns1/resource"},
		{"", "test", "default/test"}, // Empty namespace defaults to "default"
	}

	for _, tt := range tests {
		key := resourceKey(tt.namespace, tt.name)
		if key != tt.expected {
			t.Errorf("resourceKey(%q, %q) = %q, expected %q",
				tt.namespace, tt.name, key, tt.expected)
		}
	}
}
