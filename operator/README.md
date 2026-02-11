# Lattice Kubernetes Operator

The Lattice Operator provides Kubernetes Custom Resource Definitions (CRDs) for declaratively managing proxy configuration, routing, and traffic policies.

## API Group

All resources belong to the `lattice.io/v1alpha1` API group.

## Custom Resources

### Core Resources

| CRD | Kind | Description |
|-----|------|-------------|
| `latticeproxies` | `LatticeProxy` | Manages proxy deployments (replicas, image, ports, resources) |
| `latticeroutes` | `LatticeRoute` | Defines routing rules with path/header matching, weighted clusters, retries, and timeouts |
| `latticeclusters` | `LatticeCluster` | Manages upstream clusters with endpoints, health checks, and circuit breakers |
| `latticepolicies` | `LatticePolicy` | Defines traffic policies (rate limiting, CORS, authentication, fault injection) |

### Traffic CRDs

| CRD | Kind | Description |
|-----|------|-------------|
| `latticetrafficpolicies` | `LatticeTrafficPolicy` | Declarative traffic policies (retries, timeouts, circuit breakers, outlier detection, connection pooling, load balancing) |
| `latticetrafficsplits` | `LatticeTrafficSplit` | Traffic splitting for canary/blue-green deployments with weighted backends |
| `latticetrafficmirrors` | `LatticeTrafficMirror` | Traffic mirroring/shadowing to a secondary service |
| `latticeratelimitpolicies` | `LatticeRateLimitPolicy` | Per-service rate limiting rules |

## Example Usage

### LatticeProxy

```yaml
apiVersion: lattice.io/v1alpha1
kind: LatticeProxy
metadata:
  name: my-proxy
  namespace: default
spec:
  replicas: 3
  image: lattice-proxy/lattice:latest
  port: 8080
  adminPort: 15000
  resources:
    limits:
      cpu: "1"
      memory: "512Mi"
    requests:
      cpu: "100m"
      memory: "128Mi"
```

### LatticeRoute

```yaml
apiVersion: lattice.io/v1alpha1
kind: LatticeRoute
metadata:
  name: api-routes
spec:
  hosts:
    - "api.example.com"
  routes:
    - name: backend
      match:
        path:
          type: Prefix
          value: /api/
      action:
        weightedClusters:
          - clusterRef: backend-v1
            weight: 90
          - clusterRef: backend-v2
            weight: 10
      retry:
        numRetries: 3
        perTryTimeout: "2s"
```

### LatticeTrafficPolicy

```yaml
apiVersion: lattice.io/v1alpha1
kind: LatticeTrafficPolicy
metadata:
  name: backend-policy
spec:
  targetRef:
    kind: Service
    name: backend
  retry:
    attempts: 3
    perTryTimeout: "2s"
    retryOn: ["5xx", "reset", "connect-failure"]
  timeout:
    request: "10s"
  circuitBreaker:
    maxConnections: 100
    maxPendingRequests: 50
    errorThreshold: 0.5
```

### LatticeTrafficSplit

```yaml
apiVersion: lattice.io/v1alpha1
kind: LatticeTrafficSplit
metadata:
  name: canary-release
spec:
  service: frontend
  backends:
    - service: frontend-stable
      weight: 90
    - service: frontend-canary
      weight: 10
      version: v2
```

## Istio Migration

The operator includes an `IstioMigrator` that converts Istio `VirtualService` resources to Lattice `LatticeRoute` CRDs:

```go
migrator := operator.NewIstioMigrator()
route, err := migrator.ConvertVirtualServiceJSON(istioJSON)
```

Converted resources are automatically labeled with `lattice.io/migrated-from: istio`.

## Prerequisites

- Kubernetes 1.25+
- `kubectl` configured with cluster access
- CRDs installed in the cluster

## Files

| File | Description |
|------|-------------|
| `operator.go` | Core CRD types (Proxy, Route, Cluster, Policy), controller, reconciliation, and Istio migration |
| `traffic_crds.go` | Traffic-specific CRDs (TrafficPolicy, TrafficSplit, TrafficMirror, RateLimitPolicy) and reconciler |
