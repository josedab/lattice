package autopilot

import (
	"sync"
	"time"
)

// TimeSeriesConfig configures time-series data collection.
type TimeSeriesConfig struct {
	// RetentionPeriod controls how long data points are kept.
	RetentionPeriod time.Duration
	// Resolution is the minimum interval between data points.
	Resolution time.Duration
	// MaxDataPoints caps the number of stored points per series.
	MaxDataPoints int
}

// DefaultTimeSeriesConfig returns default time-series configuration.
func DefaultTimeSeriesConfig() *TimeSeriesConfig {
	return &TimeSeriesConfig{
		RetentionPeriod: 1 * time.Hour,
		Resolution:      5 * time.Second,
		MaxDataPoints:   10000,
	}
}

// TimeSeriesPoint represents a single data point.
type TimeSeriesPoint struct {
	Timestamp    time.Time `json:"timestamp"`
	AvgLatencyMs float64   `json:"avg_latency_ms"`
	P50LatencyMs float64   `json:"p50_latency_ms"`
	P99LatencyMs float64   `json:"p99_latency_ms"`
	ErrorRate    float64   `json:"error_rate"`
	RequestCount int64     `json:"request_count"`
	ErrorCount   int64     `json:"error_count"`
}

// TimeSeriesStore stores time-series data for clusters and endpoints.
type TimeSeriesStore struct {
	config   *TimeSeriesConfig
	clusters map[string]*ClusterTimeSeries
	mu       sync.RWMutex
}

// ClusterTimeSeries holds time-series data for a cluster.
type ClusterTimeSeries struct {
	Points    []TimeSeriesPoint            `json:"points"`
	Endpoints map[string][]TimeSeriesPoint `json:"endpoints"`
	mu        sync.Mutex
}

// NewTimeSeriesStore creates a new time-series store.
func NewTimeSeriesStore(config *TimeSeriesConfig) *TimeSeriesStore {
	if config == nil {
		config = DefaultTimeSeriesConfig()
	}
	return &TimeSeriesStore{
		config:   config,
		clusters: make(map[string]*ClusterTimeSeries),
	}
}

// Record records a snapshot as a time-series data point.
func (ts *TimeSeriesStore) Record(clusterName string, snapshot ClusterSnapshot) {
	ts.mu.Lock()
	series, ok := ts.clusters[clusterName]
	if !ok {
		series = &ClusterTimeSeries{
			Points:    make([]TimeSeriesPoint, 0, ts.config.MaxDataPoints),
			Endpoints: make(map[string][]TimeSeriesPoint),
		}
		ts.clusters[clusterName] = series
	}
	ts.mu.Unlock()

	now := time.Now()

	series.mu.Lock()
	defer series.mu.Unlock()

	// Check resolution: skip if too soon after last point
	if len(series.Points) > 0 {
		last := series.Points[len(series.Points)-1]
		if now.Sub(last.Timestamp) < ts.config.Resolution {
			return
		}
	}

	// Compute cluster-level aggregates
	var totalLatency, totalP50, totalP99 float64
	var totalRequests, totalErrors int64
	epCount := 0

	for epName, ep := range snapshot.Endpoints {
		epPoint := TimeSeriesPoint{
			Timestamp:    now,
			AvgLatencyMs: float64(ep.AvgLatency.Milliseconds()),
			P50LatencyMs: float64(ep.P50Latency.Milliseconds()),
			P99LatencyMs: float64(ep.P99Latency.Milliseconds()),
			ErrorRate:    ep.ErrorRate,
			RequestCount: ep.Requests,
			ErrorCount:   int64(ep.ErrorRate * float64(ep.Requests)),
		}

		series.Endpoints[epName] = appendBounded(series.Endpoints[epName], epPoint, ts.config.MaxDataPoints)

		totalLatency += float64(ep.AvgLatency.Milliseconds())
		totalP50 += float64(ep.P50Latency.Milliseconds())
		totalP99 += float64(ep.P99Latency.Milliseconds())
		totalRequests += ep.Requests
		totalErrors += int64(ep.ErrorRate * float64(ep.Requests))
		epCount++
	}

	clusterPoint := TimeSeriesPoint{
		Timestamp:    now,
		RequestCount: totalRequests,
		ErrorCount:   totalErrors,
		ErrorRate:    snapshot.ErrorRate,
	}
	if epCount > 0 {
		clusterPoint.AvgLatencyMs = totalLatency / float64(epCount)
		clusterPoint.P50LatencyMs = totalP50 / float64(epCount)
		clusterPoint.P99LatencyMs = totalP99 / float64(epCount)
	}

	series.Points = appendBounded(series.Points, clusterPoint, ts.config.MaxDataPoints)

	// Evict old data
	ts.evict(series)
}

// Query returns time-series data for a cluster within a time range.
func (ts *TimeSeriesStore) Query(clusterName string, start, end time.Time) []TimeSeriesPoint {
	ts.mu.RLock()
	series, ok := ts.clusters[clusterName]
	ts.mu.RUnlock()

	if !ok {
		return nil
	}

	series.mu.Lock()
	defer series.mu.Unlock()

	var result []TimeSeriesPoint
	for _, p := range series.Points {
		if (p.Timestamp.Equal(start) || p.Timestamp.After(start)) && p.Timestamp.Before(end) {
			result = append(result, p)
		}
	}
	return result
}

// QueryEndpoint returns time-series data for a specific endpoint.
func (ts *TimeSeriesStore) QueryEndpoint(clusterName, endpoint string, start, end time.Time) []TimeSeriesPoint {
	ts.mu.RLock()
	series, ok := ts.clusters[clusterName]
	ts.mu.RUnlock()

	if !ok {
		return nil
	}

	series.mu.Lock()
	defer series.mu.Unlock()

	epPoints, ok := series.Endpoints[endpoint]
	if !ok {
		return nil
	}

	var result []TimeSeriesPoint
	for _, p := range epPoints {
		if (p.Timestamp.Equal(start) || p.Timestamp.After(start)) && p.Timestamp.Before(end) {
			result = append(result, p)
		}
	}
	return result
}

// GetLatestPoint returns the most recent data point for a cluster.
func (ts *TimeSeriesStore) GetLatestPoint(clusterName string) (TimeSeriesPoint, bool) {
	ts.mu.RLock()
	series, ok := ts.clusters[clusterName]
	ts.mu.RUnlock()

	if !ok {
		return TimeSeriesPoint{}, false
	}

	series.mu.Lock()
	defer series.mu.Unlock()

	if len(series.Points) == 0 {
		return TimeSeriesPoint{}, false
	}
	return series.Points[len(series.Points)-1], true
}

// ComputeTrend computes the trend (slope) for a metric over a window.
func (ts *TimeSeriesStore) ComputeTrend(clusterName string, window time.Duration) *TrendAnalysis {
	now := time.Now()
	points := ts.Query(clusterName, now.Add(-window), now)
	if len(points) < 2 {
		return nil
	}

	analysis := &TrendAnalysis{
		Window:     window,
		DataPoints: len(points),
	}

	// Simple linear regression on latency and error rate
	n := float64(len(points))
	var sumX, sumY, sumXY, sumX2 float64
	var sumErrY, sumErrXY float64

	for i, p := range points {
		x := float64(i)
		sumX += x
		sumY += p.P99LatencyMs
		sumXY += x * p.P99LatencyMs
		sumX2 += x * x
		sumErrY += p.ErrorRate
		sumErrXY += x * p.ErrorRate
	}

	denom := n*sumX2 - sumX*sumX
	if denom != 0 {
		analysis.LatencySlope = (n*sumXY - sumX*sumY) / denom
		analysis.ErrorRateSlope = (n*sumErrXY - sumX*sumErrY) / denom
	}

	analysis.LatencyTrend = trendDirection(analysis.LatencySlope)
	analysis.ErrorRateTrend = trendDirection(analysis.ErrorRateSlope)

	return analysis
}

// TrendAnalysis contains the result of trend analysis.
type TrendAnalysis struct {
	Window         time.Duration  `json:"window"`
	DataPoints     int            `json:"data_points"`
	LatencySlope   float64        `json:"latency_slope"`
	LatencyTrend   TrendDirection `json:"latency_trend"`
	ErrorRateSlope float64        `json:"error_rate_slope"`
	ErrorRateTrend TrendDirection `json:"error_rate_trend"`
}

// TrendDirection indicates the direction of a trend.
type TrendDirection string

const (
	TrendImproving TrendDirection = "improving"
	TrendStable    TrendDirection = "stable"
	TrendDegrading TrendDirection = "degrading"
)

func trendDirection(slope float64) TrendDirection {
	if slope < -0.1 {
		return TrendImproving // Negative slope = latency/errors decreasing
	}
	if slope > 0.1 {
		return TrendDegrading
	}
	return TrendStable
}

func (ts *TimeSeriesStore) evict(series *ClusterTimeSeries) {
	cutoff := time.Now().Add(-ts.config.RetentionPeriod)

	// Evict cluster points
	idx := 0
	for idx < len(series.Points) && series.Points[idx].Timestamp.Before(cutoff) {
		idx++
	}
	if idx > 0 {
		series.Points = series.Points[idx:]
	}

	// Evict endpoint points
	for epName, points := range series.Endpoints {
		idx = 0
		for idx < len(points) && points[idx].Timestamp.Before(cutoff) {
			idx++
		}
		if idx > 0 {
			series.Endpoints[epName] = points[idx:]
		}
	}
}

func appendBounded(slice []TimeSeriesPoint, point TimeSeriesPoint, maxLen int) []TimeSeriesPoint {
	slice = append(slice, point)
	if len(slice) > maxLen {
		slice = slice[len(slice)-maxLen:]
	}
	return slice
}
