package adminclient

import (
	"context"
	"runtime"
	"time"
)

// DashboardData matches the TUI's expected data structure.
type DashboardData struct {
	NodeID         string
	Uptime         time.Duration
	Version        string
	Clusters       []DashboardCluster
	Routes         []DashboardRoute
	Metrics        DashboardMetrics
	ActiveConns    int64
	TotalRequests  int64
	RequestsPerSec float64
	AvgLatencyMs   float64
	ErrorRate      float64
}

// DashboardCluster is cluster info for dashboard display.
type DashboardCluster struct {
	Name       string
	Endpoints  int
	Healthy    int
	LBType     string
	ActiveReqs int64
}

// DashboardRoute is route info for dashboard display.
type DashboardRoute struct {
	Name     string
	Match    string
	Cluster  string
	Requests int64
}

// DashboardMetrics holds system metrics for display.
type DashboardMetrics struct {
	CPUUsage   float64
	MemoryMB   float64
	Goroutines int
	OpenConns  int
}

// GetDashboardData fetches and aggregates data from multiple admin endpoints
// into the format expected by the TUI dashboard.
func (c *Client) GetDashboardData() (*DashboardData, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	data := &DashboardData{}

	// Fetch server info
	if info, err := c.ServerInfoGet(ctx); err == nil {
		data.Version = info.Version
		data.NodeID = info.Node.ID
	}

	// Fetch cluster data
	if clusters, err := c.Clusters(ctx, nil); err == nil {
		for _, cl := range clusters.Items {
			data.Clusters = append(data.Clusters, DashboardCluster{
				Name:      cl.Name,
				Endpoints: cl.TotalEndpoints,
				Healthy:   cl.HealthyEndpoints,
				LBType:    cl.Type,
			})
		}
	}

	// Fetch routes
	if routes, err := c.Routes(ctx); err == nil {
		for _, r := range routes {
			data.Routes = append(data.Routes, DashboardRoute{
				Name:    r.Name,
				Match:   r.Match,
				Cluster: r.Cluster,
			})
		}
	}

	// Fetch stats
	if stats, err := c.StatsGet(ctx); err == nil {
		data.ActiveConns = stats.Server.ActiveConnections
		data.TotalRequests = stats.Server.TotalRequests
		data.Metrics.MemoryMB = float64(stats.Memory.Allocated) / 1024 / 1024
	}

	// Fetch runtime info
	if ri, err := c.RuntimeInfoGet(ctx); err == nil {
		data.Metrics.Goroutines = ri.NumGoroutine
	} else {
		data.Metrics.Goroutines = runtime.NumGoroutine()
	}

	return data, nil
}
