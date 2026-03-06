// Package health implements health checking for upstream endpoints.
package health

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/lattice-proxy/lattice/internal/cluster"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// Checker performs health checks on endpoints.
type Checker struct {
	config     *Config
	clusters   *cluster.Manager
	httpClient *http.Client
	mu         sync.RWMutex
	checks     map[string]*clusterCheck
	stop       chan struct{}
	wg         sync.WaitGroup
	workerPool chan struct{} // Semaphore to limit concurrent health checks
}

// clusterCheck tracks health check state for a cluster.
type clusterCheck struct {
	endpoints map[string]*endpointHealth
	mu        sync.RWMutex
}

// endpointHealth tracks health state for an endpoint.
type endpointHealth struct {
	mu                   sync.RWMutex
	consecutiveSuccesses uint32
	consecutiveFailures  uint32
	lastCheck            time.Time
	lastError            error
}

// Config configures the health checker.
type Config struct {
	// Default check interval
	Interval time.Duration

	// Default timeout per check
	Timeout time.Duration

	// Default thresholds
	HealthyThreshold   uint32
	UnhealthyThreshold uint32

	// MaxConcurrentChecks limits concurrent health check goroutines.
	// If 0, defaults to 10.
	MaxConcurrentChecks int

	// InsecureSkipVerify disables TLS certificate verification for HTTPS
	// health checks. Defaults to false (verify certificates).
	InsecureSkipVerify bool
}

// DefaultConfig returns default health checker configuration.
func DefaultConfig() *Config {
	return &Config{
		Interval:            10 * time.Second,
		Timeout:             5 * time.Second,
		HealthyThreshold:    2,
		UnhealthyThreshold:  3,
		MaxConcurrentChecks: 10,
	}
}

// NewChecker creates a new health checker.
func NewChecker(cfg *Config, clusters *cluster.Manager) *Checker {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	// Apply default for MaxConcurrentChecks if not set
	maxConcurrent := cfg.MaxConcurrentChecks
	if maxConcurrent <= 0 {
		maxConcurrent = 10
	}

	return &Checker{
		config:   cfg,
		clusters: clusters,
		httpClient: &http.Client{
			Timeout: cfg.Timeout,
			Transport: &http.Transport{
				DialContext: (&net.Dialer{
					Timeout: cfg.Timeout,
				}).DialContext,
				DisableKeepAlives: true,
			},
		},
		checks:     make(map[string]*clusterCheck),
		stop:       make(chan struct{}),
		workerPool: make(chan struct{}, maxConcurrent),
	}
}

// Start starts the health checker.
func (c *Checker) Start(ctx context.Context) {
	c.wg.Add(1)
	go c.run(ctx)
}

// Stop stops the health checker.
func (c *Checker) Stop() {
	close(c.stop)
	c.wg.Wait()
}

// run is the main health check loop.
func (c *Checker) run(ctx context.Context) {
	defer c.wg.Done()

	ticker := time.NewTicker(c.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stop:
			return
		case <-ticker.C:
			c.checkAll(ctx)
		}
	}
}

// checkAll checks all registered clusters.
func (c *Checker) checkAll(ctx context.Context) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for name := range c.checks {
		cluster := c.clusters.GetCluster(name)
		if cluster == nil {
			continue
		}

		c.checkCluster(ctx, name, cluster)
	}
}

// checkCluster checks all endpoints in a cluster.
func (c *Checker) checkCluster(ctx context.Context, name string, cl *cluster.Cluster) {
	_, ok := c.checks[name]
	if !ok {
		return
	}

	// Get actual endpoints from the cluster
	endpoints := cl.GetEndpoints()

	// Calculate jitter window: 25% of the check interval
	jitterMax := c.config.Interval / 4

	for _, ep := range endpoints {
		// Apply per-endpoint jitter to prevent thundering herd
		if jitterMax > 0 {
			jitter := time.Duration(rand.Int63n(int64(jitterMax)))
			select {
			case <-time.After(jitter):
			case <-ctx.Done():
				return
			case <-c.stop:
				return
			}
		}

		// Acquire worker slot (blocks if pool is full)
		select {
		case c.workerPool <- struct{}{}:
			// Got a slot, proceed
		case <-ctx.Done():
			return
		case <-c.stop:
			return
		}

		c.wg.Add(1)
		go func(ep *cluster.Endpoint) {
			defer func() {
				<-c.workerPool // Release worker slot
				c.wg.Done()
			}()
			c.checkEndpoint(ctx, name, ep, cl.Config().HealthCheck)
		}(ep)
	}
}

// checkEndpoint checks a single endpoint.
func (c *Checker) checkEndpoint(ctx context.Context, clusterName string, ep *cluster.Endpoint, cfg *types.HealthCheckConfig) {
	check := c.getOrCreateCheck(clusterName)
	health := c.getOrCreateHealth(check, ep.Addr())

	var err error

	// Perform the check based on type
	if cfg != nil {
		if cfg.HTTP != nil {
			err = c.httpCheck(ctx, ep, cfg.HTTP, cfg.Timeout)
		} else if cfg.GRPC != nil {
			err = c.grpcCheck(ctx, ep, cfg.GRPC, cfg.Timeout)
		} else if cfg.TCP != nil {
			err = c.tcpCheck(ctx, ep, cfg.TCP, cfg.Timeout)
		} else {
			err = c.tcpConnectCheck(ctx, ep, cfg.Timeout)
		}
	} else {
		// Default: TCP connect check
		err = c.tcpConnectCheck(ctx, ep, c.config.Timeout)
	}

	// Update health state
	c.updateHealth(ep, health, err, cfg)
}

// httpCheck performs an HTTP/HTTPS health check.
func (c *Checker) httpCheck(ctx context.Context, ep *cluster.Endpoint, cfg *types.HTTPHealthCheck, timeout time.Duration) error {
	scheme := cfg.Scheme
	if scheme == "" {
		scheme = "http"
	}
	url := fmt.Sprintf("%s://%s%s", scheme, ep.Addr(), cfg.Path)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}

	if cfg.Host != "" {
		req.Host = cfg.Host
	}

	client := c.httpClient
	if timeout > 0 || scheme == "https" {
		transport := c.httpClient.Transport
		if scheme == "https" {
			skipVerify := c.config.InsecureSkipVerify || cfg.InsecureSkipVerify
			transport = &http.Transport{
				DialContext: (&net.Dialer{
					Timeout: timeout,
				}).DialContext,
				DisableKeepAlives: true,
				TLSClientConfig:   &tls.Config{InsecureSkipVerify: skipVerify},
			}
		}
		if timeout == 0 {
			timeout = c.config.Timeout
		}
		client = &http.Client{Timeout: timeout, Transport: transport}
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	// Drain body
	io.Copy(io.Discard, resp.Body)

	// Check status
	if len(cfg.ExpectedStatus) > 0 {
		for _, status := range cfg.ExpectedStatus {
			if resp.StatusCode == status {
				return nil
			}
		}
		return fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	// Default: 2xx is healthy
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	return fmt.Errorf("unhealthy status: %d", resp.StatusCode)
}

// grpcCheck performs a gRPC health check using the grpc.health.v1.Health protocol.
func (c *Checker) grpcCheck(ctx context.Context, ep *cluster.Endpoint, cfg *types.GRPCHealthCheck, timeout time.Duration) error {
	if timeout == 0 {
		timeout = c.config.Timeout
	}

	// Create a context with timeout
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Dial the gRPC server
	addr := ep.Addr()
	conn, err := grpc.DialContext(checkCtx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("grpc dial failed: %w", err)
	}
	defer conn.Close()

	// Create health check client
	client := grpc_health_v1.NewHealthClient(conn)

	// Prepare health check request
	req := &grpc_health_v1.HealthCheckRequest{}
	if cfg.ServiceName != "" {
		req.Service = cfg.ServiceName
	}

	// Perform the health check
	resp, err := client.Check(checkCtx, req)
	if err != nil {
		return fmt.Errorf("grpc health check failed: %w", err)
	}

	// Check the response status
	if resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		return fmt.Errorf("grpc service not serving: status=%s", resp.Status.String())
	}

	return nil
}

// tcpCheck performs a TCP health check with send/receive.
func (c *Checker) tcpCheck(ctx context.Context, ep *cluster.Endpoint, cfg *types.TCPHealthCheck, timeout time.Duration) error {
	if timeout == 0 {
		timeout = c.config.Timeout
	}

	d := &net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", ep.Addr())
	if err != nil {
		return err
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(timeout))

	// Send data if configured
	if len(cfg.Send) > 0 {
		if _, err := conn.Write(cfg.Send); err != nil {
			return err
		}
	}

	// Receive data if configured
	if len(cfg.Receive) > 0 {
		buf := make([]byte, len(cfg.Receive))
		n, err := conn.Read(buf)
		if err != nil {
			return err
		}

		if string(buf[:n]) != string(cfg.Receive) {
			return fmt.Errorf("unexpected response")
		}
	}

	return nil
}

// tcpConnectCheck performs a simple TCP connect check.
func (c *Checker) tcpConnectCheck(ctx context.Context, ep *cluster.Endpoint, timeout time.Duration) error {
	if timeout == 0 {
		timeout = c.config.Timeout
	}

	d := &net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", ep.Addr())
	if err != nil {
		return err
	}
	conn.Close()
	return nil
}

// updateHealth updates the endpoint health state.
func (c *Checker) updateHealth(ep *cluster.Endpoint, health *endpointHealth, err error, cfg *types.HealthCheckConfig) {
	health.mu.Lock()
	defer health.mu.Unlock()

	health.lastCheck = time.Now()
	health.lastError = err

	healthyThreshold := c.config.HealthyThreshold
	unhealthyThreshold := c.config.UnhealthyThreshold

	if cfg != nil {
		if cfg.HealthyThreshold > 0 {
			healthyThreshold = cfg.HealthyThreshold
		}
		if cfg.UnhealthyThreshold > 0 {
			unhealthyThreshold = cfg.UnhealthyThreshold
		}
	}

	if err == nil {
		health.consecutiveSuccesses++
		health.consecutiveFailures = 0

		if health.consecutiveSuccesses >= healthyThreshold {
			ep.SetHealthy(true)
		}
	} else {
		health.consecutiveFailures++
		health.consecutiveSuccesses = 0

		if health.consecutiveFailures >= unhealthyThreshold {
			ep.SetHealthy(false)
		}
	}
}

// getOrCreateCheck gets or creates a cluster check.
func (c *Checker) getOrCreateCheck(clusterName string) *clusterCheck {
	c.mu.Lock()
	defer c.mu.Unlock()

	check, ok := c.checks[clusterName]
	if !ok {
		check = &clusterCheck{
			endpoints: make(map[string]*endpointHealth),
		}
		c.checks[clusterName] = check
	}
	return check
}

// getOrCreateHealth gets or creates endpoint health state.
func (c *Checker) getOrCreateHealth(check *clusterCheck, addr string) *endpointHealth {
	check.mu.Lock()
	defer check.mu.Unlock()

	health, ok := check.endpoints[addr]
	if !ok {
		health = &endpointHealth{}
		check.endpoints[addr] = health
	}
	return health
}

// RegisterCluster registers a cluster for health checking.
func (c *Checker) RegisterCluster(name string, cfg *types.HealthCheckConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.checks[name] = &clusterCheck{
		endpoints: make(map[string]*endpointHealth),
	}
}

// UnregisterCluster removes a cluster from health checking.
func (c *Checker) UnregisterCluster(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.checks, name)
}

// HealthSnapshot contains a point-in-time snapshot of endpoint health data.
type HealthSnapshot struct {
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
	LastCheck            time.Time
	LastError            error
}

// GetHealth returns the health state of an endpoint.
// Returns a snapshot copy to avoid race conditions.
func (c *Checker) GetHealth(clusterName, addr string) (*HealthSnapshot, bool) {
	c.mu.RLock()
	check, ok := c.checks[clusterName]
	c.mu.RUnlock()

	if !ok {
		return nil, false
	}

	check.mu.RLock()
	health, ok := check.endpoints[addr]
	check.mu.RUnlock()

	if !ok {
		return nil, false
	}

	// Return a copy of the health data to avoid race conditions
	health.mu.RLock()
	defer health.mu.RUnlock()

	return &HealthSnapshot{
		ConsecutiveSuccesses: health.consecutiveSuccesses,
		ConsecutiveFailures:  health.consecutiveFailures,
		LastCheck:            health.lastCheck,
		LastError:            health.lastError,
	}, true
}

// PassiveChecker tracks request outcomes for passive health checking.
type PassiveChecker struct {
	failures   sync.Map // endpoint addr -> *failureWindow
	threshold  uint32
	windowSize time.Duration
	ejectTime  time.Duration
}

type failureWindow struct {
	mu       sync.Mutex
	failures []time.Time
	ejected  bool
	ejectEnd time.Time
}

// NewPassiveChecker creates a new passive health checker.
func NewPassiveChecker(threshold uint32, windowSize, ejectTime time.Duration) *PassiveChecker {
	return &PassiveChecker{
		threshold:  threshold,
		windowSize: windowSize,
		ejectTime:  ejectTime,
	}
}

// RecordSuccess records a successful request.
func (p *PassiveChecker) RecordSuccess(addr string) {
	// Success doesn't immediately restore health; that happens via active checks
}

// RecordFailure records a failed request.
func (p *PassiveChecker) RecordFailure(addr string) bool {
	v, _ := p.failures.LoadOrStore(addr, &failureWindow{})
	fw := v.(*failureWindow)

	fw.mu.Lock()
	defer fw.mu.Unlock()

	// Check if already ejected
	if fw.ejected {
		if time.Now().After(fw.ejectEnd) {
			fw.ejected = false
			fw.failures = nil
		} else {
			return true // Still ejected
		}
	}

	now := time.Now()
	windowStart := now.Add(-p.windowSize)

	// Clean old failures
	valid := fw.failures[:0]
	for _, t := range fw.failures {
		if t.After(windowStart) {
			valid = append(valid, t)
		}
	}
	fw.failures = append(valid, now)

	// Check if threshold exceeded
	if uint32(len(fw.failures)) >= p.threshold {
		fw.ejected = true
		fw.ejectEnd = now.Add(p.ejectTime)
		return true
	}

	return false
}

// IsEjected checks if an endpoint is ejected.
func (p *PassiveChecker) IsEjected(addr string) bool {
	v, ok := p.failures.Load(addr)
	if !ok {
		return false
	}

	fw := v.(*failureWindow)
	fw.mu.Lock()
	defer fw.mu.Unlock()

	if fw.ejected && time.Now().After(fw.ejectEnd) {
		fw.ejected = false
		fw.failures = nil
		return false
	}

	return fw.ejected
}
