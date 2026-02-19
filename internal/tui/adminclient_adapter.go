package tui

import (
	"github.com/lattice-proxy/lattice/pkg/adminclient"
)

// AdminClientAdapter wraps pkg/adminclient.Client to implement the AdminClient interface.
type AdminClientAdapter struct {
	client *adminclient.Client
}

// NewAdminClientAdapter creates a TUI-compatible admin client from pkg/adminclient.
func NewAdminClientAdapter(client *adminclient.Client) AdminClient {
	return &AdminClientAdapter{client: client}
}

// GetDashboardData fetches data from the admin API and converts to TUI types.
func (a *AdminClientAdapter) GetDashboardData() (*DashboardData, error) {
	data, err := a.client.GetDashboardData()
	if err != nil {
		return nil, err
	}

	dd := &DashboardData{
		NodeID:         data.NodeID,
		Uptime:         data.Uptime,
		Version:        data.Version,
		ActiveConns:    data.ActiveConns,
		TotalRequests:  data.TotalRequests,
		RequestsPerSec: data.RequestsPerSec,
		AvgLatencyMs:   data.AvgLatencyMs,
		ErrorRate:      data.ErrorRate,
		Metrics: MetricsSnapshot{
			CPUUsage:   data.Metrics.CPUUsage,
			MemoryMB:   data.Metrics.MemoryMB,
			Goroutines: data.Metrics.Goroutines,
			OpenConns:  data.Metrics.OpenConns,
		},
	}

	for _, c := range data.Clusters {
		dd.Clusters = append(dd.Clusters, ClusterInfo{
			Name:       c.Name,
			Endpoints:  c.Endpoints,
			Healthy:    c.Healthy,
			LBType:     c.LBType,
			ActiveReqs: c.ActiveReqs,
		})
	}

	for _, r := range data.Routes {
		dd.Routes = append(dd.Routes, RouteInfo{
			Name:     r.Name,
			Match:    r.Match,
			Cluster:  r.Cluster,
			Requests: r.Requests,
		})
	}

	return dd, nil
}
