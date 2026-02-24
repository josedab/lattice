// Package adminclient provides a typed Go client for the Lattice admin API.
//
// Usage:
//
//	client := adminclient.New("http://localhost:15000", adminclient.WithAPIKey("my-key"))
//	info, err := client.ServerInfo(ctx)
//	clusters, err := client.Clusters(ctx, adminclient.WithLimit(10))
package adminclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Client is a typed Go client for the Lattice admin API.
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// Option configures the client.
type Option func(*Client)

// WithAPIKey sets the API key for authentication.
func WithAPIKey(key string) Option {
	return func(c *Client) { c.apiKey = key }
}

// WithHTTPClient sets a custom HTTP client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) { c.httpClient = hc }
}

// New creates a new admin client.
func New(baseURL string, opts ...Option) *Client {
	c := &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// ListOptions configures list endpoints.
type ListOptions struct {
	Limit  int
	Offset int
}

// ---- Response Types ----

// ServerInfo represents server information.
type ServerInfo struct {
	Version string   `json:"version"`
	State   string   `json:"state"`
	Uptime  string   `json:"uptime"`
	Node    NodeInfo `json:"node"`
}

// NodeInfo identifies the node.
type NodeInfo struct {
	ID      string `json:"id"`
	Cluster string `json:"cluster"`
	Zone    string `json:"zone,omitempty"`
}

// ClusterInfo contains cluster details.
type ClusterInfo struct {
	Name             string         `json:"name"`
	Type             string         `json:"type"`
	LBPolicy         string         `json:"lb_policy"`
	HealthyEndpoints int            `json:"healthy_endpoints"`
	TotalEndpoints   int            `json:"total_endpoints"`
	Endpoints        []EndpointInfo `json:"endpoints"`
}

// EndpointInfo contains endpoint details.
type EndpointInfo struct {
	Address  string `json:"address"`
	Port     int    `json:"port"`
	Healthy  bool   `json:"healthy"`
	Weight   int    `json:"weight"`
	Requests int64  `json:"requests"`
}

// RouteInfo contains route details.
type RouteInfo struct {
	Name    string   `json:"name"`
	Domains []string `json:"domains"`
	Match   string   `json:"match"`
	Cluster string   `json:"cluster"`
}

// ListenerInfo contains listener details.
type ListenerInfo struct {
	Name        string `json:"name"`
	Address     string `json:"address"`
	State       string `json:"state"`
	Connections int    `json:"connections"`
}

// Stats contains server statistics.
type Stats struct {
	Server ServerStats `json:"server"`
	Memory MemoryStats `json:"memory"`
}

// ServerStats holds server-level stats.
type ServerStats struct {
	TotalConnections  int64 `json:"total_connections"`
	ActiveConnections int64 `json:"active_connections"`
	TotalRequests     int64 `json:"total_requests"`
}

// MemoryStats holds memory stats.
type MemoryStats struct {
	Allocated  uint64 `json:"allocated"`
	TotalAlloc uint64 `json:"total_alloc"`
	Sys        uint64 `json:"sys"`
	NumGC      uint32 `json:"num_gc"`
}

// RuntimeInfo contains Go runtime info.
type RuntimeInfo struct {
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	NumCPU       int    `json:"num_cpu"`
	NumGoroutine int    `json:"num_goroutine"`
	GoVersion    string `json:"go_version"`
}

// ListResponse wraps paginated responses.
type ListResponse[T any] struct {
	Items      []T `json:"items"`
	TotalCount int `json:"total_count"`
	Offset     int `json:"offset"`
	Limit      int `json:"limit"`
}

// HealthResponse is the health check response.
type HealthResponse struct {
	Status string `json:"status"`
}

// ---- API Methods ----

// Health checks proxy health.
func (c *Client) Health(ctx context.Context) (*HealthResponse, error) {
	var resp HealthResponse
	if err := c.get(ctx, "/v1/health", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ServerInfoGet retrieves server information.
func (c *Client) ServerInfoGet(ctx context.Context) (*ServerInfo, error) {
	var resp ServerInfo
	if err := c.get(ctx, "/v1/server_info", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Clusters retrieves cluster information with optional pagination.
func (c *Client) Clusters(ctx context.Context, opts *ListOptions) (*ListResponse[ClusterInfo], error) {
	q := url.Values{}
	if opts != nil {
		if opts.Limit > 0 {
			q.Set("limit", strconv.Itoa(opts.Limit))
		}
		if opts.Offset > 0 {
			q.Set("offset", strconv.Itoa(opts.Offset))
		}
	}
	var resp ListResponse[ClusterInfo]
	if err := c.get(ctx, "/v1/clusters", q, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Routes retrieves route configuration.
func (c *Client) Routes(ctx context.Context) ([]RouteInfo, error) {
	var resp struct {
		Routes []RouteInfo `json:"routes"`
	}
	if err := c.get(ctx, "/v1/routes", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Routes, nil
}

// Listeners retrieves listener information.
func (c *Client) Listeners(ctx context.Context) ([]ListenerInfo, error) {
	var resp struct {
		Listeners []ListenerInfo `json:"listeners"`
	}
	if err := c.get(ctx, "/v1/listeners", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Listeners, nil
}

// StatsGet retrieves server statistics.
func (c *Client) StatsGet(ctx context.Context) (*Stats, error) {
	var resp Stats
	if err := c.get(ctx, "/v1/stats", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// RuntimeInfoGet retrieves runtime information.
func (c *Client) RuntimeInfoGet(ctx context.Context) (*RuntimeInfo, error) {
	var resp RuntimeInfo
	if err := c.get(ctx, "/v1/runtime", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ---- HTTP helpers ----

func (c *Client) get(ctx context.Context, path string, query url.Values, result any) error {
	u := c.baseURL + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}

	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("executing request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("admin API error (status %d): %s", resp.StatusCode, body)
	}

	if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
		return fmt.Errorf("decoding response: %w", err)
	}

	return nil
}
