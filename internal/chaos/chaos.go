// Package chaos provides fault injection capabilities for resilience testing.
// It enables controlled failure scenarios to test system behavior under stress.
package chaos

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// FaultType represents the type of fault to inject.
type FaultType string

const (
	FaultLatency    FaultType = "latency"
	FaultError      FaultType = "error"
	FaultAbort      FaultType = "abort"
	FaultCorruption FaultType = "corruption"
	FaultTimeout    FaultType = "timeout"
	FaultPacketLoss FaultType = "packet_loss"
)

// Experiment defines a chaos experiment configuration.
type Experiment struct {
	// ID is the unique identifier for this experiment
	ID string `json:"id"`

	// Name is a human-readable name
	Name string `json:"name"`

	// Description explains what this experiment tests
	Description string `json:"description"`

	// Enabled controls whether the experiment is active
	Enabled bool `json:"enabled"`

	// Faults defines the faults to inject
	Faults []FaultConfig `json:"faults"`

	// Selector determines which requests are affected
	Selector RequestSelector `json:"selector"`

	// Schedule defines when the experiment runs
	Schedule *Schedule `json:"schedule,omitempty"`

	// Duration is how long the experiment runs (0 = indefinite)
	Duration time.Duration `json:"duration"`

	// CreatedAt is when the experiment was created
	CreatedAt time.Time `json:"created_at"`

	// Stats tracks experiment statistics
	Stats ExperimentStats `json:"stats"`
}

// FaultConfig configures a specific fault injection.
type FaultConfig struct {
	// Type is the fault type
	Type FaultType `json:"type"`

	// Percentage of requests to affect (0-100)
	Percentage float64 `json:"percentage"`

	// Latency configuration (for FaultLatency)
	Latency *LatencyConfig `json:"latency,omitempty"`

	// Error configuration (for FaultError/FaultAbort)
	Error *ErrorConfig `json:"error,omitempty"`

	// Corruption configuration (for FaultCorruption)
	Corruption *CorruptionConfig `json:"corruption,omitempty"`
}

// LatencyConfig configures latency injection.
type LatencyConfig struct {
	// Fixed latency to add
	Fixed time.Duration `json:"fixed"`

	// Minimum latency (for random range)
	Min time.Duration `json:"min"`

	// Maximum latency (for random range)
	Max time.Duration `json:"max"`

	// Jitter adds randomness to fixed latency
	Jitter time.Duration `json:"jitter"`
}

// ErrorConfig configures error injection.
type ErrorConfig struct {
	// StatusCode to return
	StatusCode int `json:"status_code"`

	// Message to include in response
	Message string `json:"message"`

	// Headers to add to error response
	Headers map[string]string `json:"headers,omitempty"`
}

// CorruptionConfig configures response corruption.
type CorruptionConfig struct {
	// CorruptHeaders corrupts response headers
	CorruptHeaders bool `json:"corrupt_headers"`

	// CorruptBody corrupts response body
	CorruptBody bool `json:"corrupt_body"`

	// CorruptionRate is percentage of bytes to corrupt
	CorruptionRate float64 `json:"corruption_rate"`
}

// RequestSelector determines which requests are affected.
type RequestSelector struct {
	// Paths to match (supports wildcards)
	Paths []string `json:"paths,omitempty"`

	// Methods to match
	Methods []string `json:"methods,omitempty"`

	// Headers to match
	Headers map[string]string `json:"headers,omitempty"`

	// Clusters to affect
	Clusters []string `json:"clusters,omitempty"`

	// Percentage of matching requests to affect
	SampleRate float64 `json:"sample_rate"`
}

// Schedule defines when an experiment runs.
type Schedule struct {
	// StartTime is when the experiment starts
	StartTime time.Time `json:"start_time"`

	// EndTime is when the experiment ends
	EndTime time.Time `json:"end_time"`

	// Cron expression for recurring experiments
	Cron string `json:"cron,omitempty"`

	// Timezone for schedule interpretation
	Timezone string `json:"timezone"`
}

// ExperimentStats tracks experiment statistics.
type ExperimentStats struct {
	TotalRequests   atomic.Int64 `json:"total_requests"`
	AffectedRequests atomic.Int64 `json:"affected_requests"`
	LatencyInjected atomic.Int64 `json:"latency_injected_ms"`
	ErrorsInjected  atomic.Int64 `json:"errors_injected"`
	StartedAt       time.Time    `json:"started_at"`
	LastTriggered   atomic.Value `json:"last_triggered"` // time.Time
}

// Engine manages chaos experiments.
type Engine struct {
	experiments map[string]*Experiment
	mu          sync.RWMutex
	running     atomic.Bool
	rng         *rand.Rand
	hooks       []Hook
	stats       *EngineStats
}

// EngineStats tracks overall engine statistics.
type EngineStats struct {
	TotalExperiments   atomic.Int64
	ActiveExperiments  atomic.Int64
	TotalFaultsInjected atomic.Int64
}

// Hook is called when faults are injected.
type Hook func(experiment *Experiment, fault *FaultConfig, req *http.Request)

// NewEngine creates a new chaos engine.
func NewEngine() *Engine {
	return &Engine{
		experiments: make(map[string]*Experiment),
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
		stats:       &EngineStats{},
	}
}

// AddExperiment adds a new experiment.
func (e *Engine) AddExperiment(exp *Experiment) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if exp.ID == "" {
		exp.ID = fmt.Sprintf("exp-%d", time.Now().UnixNano())
	}
	exp.CreatedAt = time.Now()

	e.experiments[exp.ID] = exp
	e.stats.TotalExperiments.Add(1)
	if exp.Enabled {
		e.stats.ActiveExperiments.Add(1)
	}

	return nil
}

// RemoveExperiment removes an experiment.
func (e *Engine) RemoveExperiment(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	exp, ok := e.experiments[id]
	if !ok {
		return fmt.Errorf("experiment not found: %s", id)
	}

	if exp.Enabled {
		e.stats.ActiveExperiments.Add(-1)
	}
	delete(e.experiments, id)
	return nil
}

// EnableExperiment enables an experiment.
func (e *Engine) EnableExperiment(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	exp, ok := e.experiments[id]
	if !ok {
		return fmt.Errorf("experiment not found: %s", id)
	}

	if !exp.Enabled {
		exp.Enabled = true
		exp.Stats.StartedAt = time.Now()
		e.stats.ActiveExperiments.Add(1)
	}
	return nil
}

// DisableExperiment disables an experiment.
func (e *Engine) DisableExperiment(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	exp, ok := e.experiments[id]
	if !ok {
		return fmt.Errorf("experiment not found: %s", id)
	}

	if exp.Enabled {
		exp.Enabled = false
		e.stats.ActiveExperiments.Add(-1)
	}
	return nil
}

// GetExperiment returns an experiment by ID.
func (e *Engine) GetExperiment(id string) (*Experiment, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	exp, ok := e.experiments[id]
	return exp, ok
}

// ListExperiments returns all experiments.
func (e *Engine) ListExperiments() []*Experiment {
	e.mu.RLock()
	defer e.mu.RUnlock()

	result := make([]*Experiment, 0, len(e.experiments))
	for _, exp := range e.experiments {
		result = append(result, exp)
	}
	return result
}

// AddHook adds a hook to be called when faults are injected.
func (e *Engine) AddHook(hook Hook) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.hooks = append(e.hooks, hook)
}

// ProcessRequest applies chaos faults to a request.
// Returns the fault that was applied, or nil if no fault was applied.
func (e *Engine) ProcessRequest(req *http.Request) *AppliedFault {
	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, exp := range e.experiments {
		if !exp.Enabled {
			continue
		}

		if !e.matchesSelector(req, &exp.Selector) {
			continue
		}

		exp.Stats.TotalRequests.Add(1)

		for _, fault := range exp.Faults {
			if e.shouldApplyFault(fault.Percentage) {
				applied := e.applyFault(req, exp, &fault)
				if applied != nil {
					exp.Stats.AffectedRequests.Add(1)
					exp.Stats.LastTriggered.Store(time.Now())
					e.stats.TotalFaultsInjected.Add(1)

					// Call hooks
					for _, hook := range e.hooks {
						hook(exp, &fault, req)
					}

					return applied
				}
			}
		}
	}

	return nil
}

// AppliedFault represents a fault that was applied to a request.
type AppliedFault struct {
	ExperimentID string
	FaultType    FaultType
	Latency      time.Duration
	StatusCode   int
	Message      string
}

// matchesSelector checks if a request matches the selector.
func (e *Engine) matchesSelector(req *http.Request, sel *RequestSelector) bool {
	// Check sample rate first
	if sel.SampleRate > 0 && sel.SampleRate < 100 {
		if e.rng.Float64()*100 > sel.SampleRate {
			return false
		}
	}

	// Check methods
	if len(sel.Methods) > 0 {
		matched := false
		for _, m := range sel.Methods {
			if m == req.Method {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check paths
	if len(sel.Paths) > 0 {
		matched := false
		for _, p := range sel.Paths {
			if matchPath(req.URL.Path, p) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	// Check headers
	for key, val := range sel.Headers {
		if req.Header.Get(key) != val {
			return false
		}
	}

	return true
}

// matchPath matches a path against a pattern (supports * wildcard).
func matchPath(path, pattern string) bool {
	if pattern == "*" || pattern == "/*" {
		return true
	}

	// Simple prefix match for patterns ending with *
	if len(pattern) > 0 && pattern[len(pattern)-1] == '*' {
		prefix := pattern[:len(pattern)-1]
		return len(path) >= len(prefix) && path[:len(prefix)] == prefix
	}

	return path == pattern
}

// shouldApplyFault determines if a fault should be applied based on percentage.
func (e *Engine) shouldApplyFault(percentage float64) bool {
	if percentage >= 100 {
		return true
	}
	if percentage <= 0 {
		return false
	}
	return e.rng.Float64()*100 < percentage
}

// applyFault applies a fault configuration.
func (e *Engine) applyFault(req *http.Request, exp *Experiment, fault *FaultConfig) *AppliedFault {
	applied := &AppliedFault{
		ExperimentID: exp.ID,
		FaultType:    fault.Type,
	}

	switch fault.Type {
	case FaultLatency:
		if fault.Latency != nil {
			latency := e.calculateLatency(fault.Latency)
			applied.Latency = latency
			exp.Stats.LatencyInjected.Add(latency.Milliseconds())
		}

	case FaultError, FaultAbort:
		if fault.Error != nil {
			applied.StatusCode = fault.Error.StatusCode
			applied.Message = fault.Error.Message
			exp.Stats.ErrorsInjected.Add(1)
		}

	case FaultTimeout:
		// Timeout is handled by not responding
		applied.Latency = 30 * time.Second // Default timeout

	case FaultCorruption:
		// Corruption is applied to response, not request
		// Mark for later processing

	case FaultPacketLoss:
		// Simulate by returning connection error
		applied.StatusCode = http.StatusBadGateway
		applied.Message = "simulated packet loss"
	}

	return applied
}

// calculateLatency calculates the latency to inject.
func (e *Engine) calculateLatency(cfg *LatencyConfig) time.Duration {
	if cfg.Fixed > 0 {
		latency := cfg.Fixed
		if cfg.Jitter > 0 {
			jitter := time.Duration(e.rng.Int63n(int64(cfg.Jitter)))
			if e.rng.Intn(2) == 0 {
				latency += jitter
			} else {
				latency -= jitter
			}
		}
		return latency
	}

	if cfg.Max > cfg.Min {
		return cfg.Min + time.Duration(e.rng.Int63n(int64(cfg.Max-cfg.Min)))
	}

	return cfg.Min
}

// GetStats returns engine statistics.
func (e *Engine) GetStats() EngineStatsSnapshot {
	return EngineStatsSnapshot{
		TotalExperiments:    e.stats.TotalExperiments.Load(),
		ActiveExperiments:   e.stats.ActiveExperiments.Load(),
		TotalFaultsInjected: e.stats.TotalFaultsInjected.Load(),
	}
}

// EngineStatsSnapshot is a point-in-time snapshot of engine stats.
type EngineStatsSnapshot struct {
	TotalExperiments    int64
	ActiveExperiments   int64
	TotalFaultsInjected int64
}

// Filter implements the chaos filter for the filter chain.
type Filter struct {
	engine *Engine
}

// NewFilter creates a new chaos filter.
func NewFilter(engine *Engine) *Filter {
	return &Filter{engine: engine}
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "chaos"
}

// OnRequest processes incoming requests.
func (f *Filter) OnRequest(ctx context.Context, req *http.Request) (*http.Response, error) {
	applied := f.engine.ProcessRequest(req)
	if applied == nil {
		return nil, nil // Continue to next filter
	}

	// Apply latency
	if applied.Latency > 0 {
		time.Sleep(applied.Latency)
	}

	// Return error response if configured
	if applied.StatusCode > 0 {
		return &http.Response{
			StatusCode: applied.StatusCode,
			Status:     http.StatusText(applied.StatusCode),
			Header: http.Header{
				"X-Chaos-Experiment": []string{applied.ExperimentID},
				"X-Chaos-Fault":      []string{string(applied.FaultType)},
			},
		}, nil
	}

	return nil, nil
}

// OnResponse processes outgoing responses.
func (f *Filter) OnResponse(ctx context.Context, resp *http.Response) error {
	return nil
}

// Scenarios provides pre-built chaos scenarios.
var Scenarios = struct {
	NetworkLatency    func(latency time.Duration, percentage float64) *Experiment
	ServiceUnavailable func(percentage float64) *Experiment
	SlowResponses     func(minLatency, maxLatency time.Duration, percentage float64) *Experiment
	RandomErrors      func(errorCodes []int, percentage float64) *Experiment
	Thundering        func(burstSize int, interval time.Duration) *Experiment
}{
	NetworkLatency: func(latency time.Duration, percentage float64) *Experiment {
		return &Experiment{
			Name:        "Network Latency",
			Description: fmt.Sprintf("Inject %v latency to %v%% of requests", latency, percentage),
			Enabled:     true,
			Faults: []FaultConfig{
				{
					Type:       FaultLatency,
					Percentage: percentage,
					Latency: &LatencyConfig{
						Fixed: latency,
					},
				},
			},
			Selector: RequestSelector{
				SampleRate: 100,
			},
		}
	},

	ServiceUnavailable: func(percentage float64) *Experiment {
		return &Experiment{
			Name:        "Service Unavailable",
			Description: fmt.Sprintf("Return 503 for %v%% of requests", percentage),
			Enabled:     true,
			Faults: []FaultConfig{
				{
					Type:       FaultError,
					Percentage: percentage,
					Error: &ErrorConfig{
						StatusCode: http.StatusServiceUnavailable,
						Message:    "Service temporarily unavailable (chaos experiment)",
					},
				},
			},
			Selector: RequestSelector{
				SampleRate: 100,
			},
		}
	},

	SlowResponses: func(minLatency, maxLatency time.Duration, percentage float64) *Experiment {
		return &Experiment{
			Name:        "Slow Responses",
			Description: fmt.Sprintf("Add %v-%v latency to %v%% of requests", minLatency, maxLatency, percentage),
			Enabled:     true,
			Faults: []FaultConfig{
				{
					Type:       FaultLatency,
					Percentage: percentage,
					Latency: &LatencyConfig{
						Min: minLatency,
						Max: maxLatency,
					},
				},
			},
			Selector: RequestSelector{
				SampleRate: 100,
			},
		}
	},

	RandomErrors: func(errorCodes []int, percentage float64) *Experiment {
		faults := make([]FaultConfig, len(errorCodes))
		pctPerCode := percentage / float64(len(errorCodes))
		for i, code := range errorCodes {
			faults[i] = FaultConfig{
				Type:       FaultError,
				Percentage: pctPerCode,
				Error: &ErrorConfig{
					StatusCode: code,
					Message:    fmt.Sprintf("Chaos: simulated %d error", code),
				},
			}
		}
		return &Experiment{
			Name:        "Random Errors",
			Description: fmt.Sprintf("Return random errors for %v%% of requests", percentage),
			Enabled:     true,
			Faults:      faults,
			Selector: RequestSelector{
				SampleRate: 100,
			},
		}
	},

	Thundering: func(burstSize int, interval time.Duration) *Experiment {
		return &Experiment{
			Name:        "Thundering Herd",
			Description: fmt.Sprintf("Simulate thundering herd with %d concurrent requests every %v", burstSize, interval),
			Enabled:     true,
			Faults: []FaultConfig{
				{
					Type:       FaultLatency,
					Percentage: 100,
					Latency: &LatencyConfig{
						Fixed: interval,
					},
				},
			},
			Selector: RequestSelector{
				SampleRate: 100,
			},
		}
	},
}
