package autopilot

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// RequestObservation represents a single request observation.
type RequestObservation struct {
	Cluster     string
	Endpoint    string
	Latency     time.Duration
	StatusCode  int
	Error       bool
	Timestamp   time.Time
}

// ClusterMetrics holds aggregated metrics for a cluster.
type ClusterMetrics struct {
	TotalRequests   int64                      `json:"total_requests"`
	ErrorCount      int64                      `json:"error_count"`
	EndpointMetrics map[string]*EndpointMetrics `json:"endpoint_metrics"`
	mu              sync.RWMutex
}

// EndpointMetrics holds per-endpoint performance data.
type EndpointMetrics struct {
	Requests       int64         `json:"requests"`
	Errors         int64         `json:"errors"`
	LatencySum     time.Duration `json:"-"`
	LatencyCount   int64         `json:"-"`
	LatencyMin     time.Duration `json:"latency_min"`
	LatencyMax     time.Duration `json:"latency_max"`
	LatencyP50     time.Duration `json:"latency_p50"`
	LatencyP99     time.Duration `json:"latency_p99"`
	StatusCodes    map[int]int64 `json:"status_codes"`
	latencies      []time.Duration
	mu             sync.Mutex
}

// ClusterSnapshot is a point-in-time view of cluster metrics for optimization.
type ClusterSnapshot struct {
	TotalRequests int64
	ErrorRate     float64
	Endpoints     map[string]EndpointSnapshot
}

// EndpointSnapshot is a point-in-time view of endpoint metrics.
type EndpointSnapshot struct {
	Requests    int64
	ErrorRate   float64
	AvgLatency  time.Duration
	P50Latency  time.Duration
	P99Latency  time.Duration
}

// MetricsCollector collects and aggregates request observations.
type MetricsCollector struct {
	clusters         sync.Map // clusterName -> *ClusterMetrics
	totalObservations int64
}

// NewMetricsCollector creates a new metrics collector.
func NewMetricsCollector() *MetricsCollector {
	return &MetricsCollector{}
}

// Record records a request observation.
func (mc *MetricsCollector) Record(obs RequestObservation) {
	atomic.AddInt64(&mc.totalObservations, 1)

	v, _ := mc.clusters.LoadOrStore(obs.Cluster, &ClusterMetrics{
		EndpointMetrics: make(map[string]*EndpointMetrics),
	})
	cm := v.(*ClusterMetrics)

	cm.mu.Lock()
	atomic.AddInt64(&cm.TotalRequests, 1)
	if obs.Error {
		atomic.AddInt64(&cm.ErrorCount, 1)
	}

	em, ok := cm.EndpointMetrics[obs.Endpoint]
	if !ok {
		em = &EndpointMetrics{
			StatusCodes: make(map[int]int64),
			LatencyMin:  time.Duration(math.MaxInt64),
			latencies:   make([]time.Duration, 0, 1000),
		}
		cm.EndpointMetrics[obs.Endpoint] = em
	}
	cm.mu.Unlock()

	em.mu.Lock()
	em.Requests++
	if obs.Error {
		em.Errors++
	}
	em.LatencySum += obs.Latency
	em.LatencyCount++
	em.StatusCodes[obs.StatusCode]++

	if obs.Latency < em.LatencyMin {
		em.LatencyMin = obs.Latency
	}
	if obs.Latency > em.LatencyMax {
		em.LatencyMax = obs.Latency
	}

	// Keep a bounded window of latencies for percentile calculation
	if len(em.latencies) < 10000 {
		em.latencies = append(em.latencies, obs.Latency)
	} else {
		// Rotate: overwrite oldest
		em.latencies[em.Requests%10000] = obs.Latency
	}
	em.mu.Unlock()
}

// TotalObservations returns the total number of recorded observations.
func (mc *MetricsCollector) TotalObservations() int64 {
	return atomic.LoadInt64(&mc.totalObservations)
}

// GetClusterStats returns current cluster statistics.
func (mc *MetricsCollector) GetClusterStats() map[string]*ClusterMetrics {
	result := make(map[string]*ClusterMetrics)
	mc.clusters.Range(func(key, value any) bool {
		result[key.(string)] = value.(*ClusterMetrics)
		return true
	})
	return result
}

// Snapshot creates point-in-time snapshots of all clusters.
func (mc *MetricsCollector) Snapshot() map[string]ClusterSnapshot {
	result := make(map[string]ClusterSnapshot)

	mc.clusters.Range(func(key, value any) bool {
		name := key.(string)
		cm := value.(*ClusterMetrics)

		cm.mu.RLock()
		total := cm.TotalRequests
		errors := cm.ErrorCount
		endpoints := make(map[string]EndpointSnapshot, len(cm.EndpointMetrics))

		for epName, em := range cm.EndpointMetrics {
			em.mu.Lock()
			var avgLatency time.Duration
			if em.LatencyCount > 0 {
				avgLatency = em.LatencySum / time.Duration(em.LatencyCount)
			}

			p50, p99 := calculatePercentiles(em.latencies)
			endpoints[epName] = EndpointSnapshot{
				Requests:   em.Requests,
				ErrorRate:  safeDiv(float64(em.Errors), float64(em.Requests)),
				AvgLatency: avgLatency,
				P50Latency: p50,
				P99Latency: p99,
			}
			em.mu.Unlock()
		}
		cm.mu.RUnlock()

		result[name] = ClusterSnapshot{
			TotalRequests: total,
			ErrorRate:     safeDiv(float64(errors), float64(total)),
			Endpoints:     endpoints,
		}
		return true
	})

	return result
}

func safeDiv(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}

func calculatePercentiles(latencies []time.Duration) (p50, p99 time.Duration) {
	n := len(latencies)
	if n == 0 {
		return 0, 0
	}

	// Copy and sort
	sorted := make([]time.Duration, n)
	copy(sorted, latencies)
	sortDurations(sorted)

	p50Idx := int(float64(n) * 0.50)
	p99Idx := int(float64(n) * 0.99)
	if p50Idx >= n {
		p50Idx = n - 1
	}
	if p99Idx >= n {
		p99Idx = n - 1
	}
	return sorted[p50Idx], sorted[p99Idx]
}

func sortDurations(d []time.Duration) {
	// Simple insertion sort for small slices, otherwise use stdlib-compatible approach
	for i := 1; i < len(d); i++ {
		key := d[i]
		j := i - 1
		for j >= 0 && d[j] > key {
			d[j+1] = d[j]
			j--
		}
		d[j+1] = key
	}
}
