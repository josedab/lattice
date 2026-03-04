package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// FunctionRuntime provides serverless edge function execution.
type FunctionRuntime struct {
	mu          sync.RWMutex
	functions   map[string]*EdgeFunction
	instances   map[string]*FunctionInstance
	scheduler   *FunctionScheduler
	metrics     *FunctionMetrics
	promMetrics *observability.NextGenMetrics
	config      *RuntimeConfig
}

// RuntimeConfig configures the function runtime.
type RuntimeConfig struct {
	MaxConcurrency    int           // Max concurrent function executions
	DefaultTimeout    time.Duration // Default execution timeout
	MaxMemoryMB       int           // Max memory per function (MB)
	MaxCPUPercent     int           // Max CPU per function (percent)
	ColdStartPoolSize int           // Pre-warmed instance pool size
	IdleTimeout       time.Duration // Time before idle instances are terminated
	EnableMetrics     bool          // Enable function metrics
}

// EdgeFunction represents a deployable edge function.
type EdgeFunction struct {
	ID          string              `json:"id"`
	Name        string              `json:"name"`
	Runtime     FunctionRuntimeType `json:"runtime"`
	Code        string              `json:"code"`
	Handler     string              `json:"handler"`
	Triggers    []FunctionTrigger   `json:"triggers"`
	Config      FunctionConfig      `json:"config"`
	Metadata    map[string]string   `json:"metadata"`
	CreatedAt   time.Time           `json:"created_at"`
	UpdatedAt   time.Time           `json:"updated_at"`
	Version     int                 `json:"version"`
	State       FunctionState       `json:"state"`
	invocations atomic.Int64
	errors      atomic.Int64
	totalTime   atomic.Int64
}

// FunctionRuntimeType defines supported function runtimes.
type FunctionRuntimeType string

const (
	// RuntimeJavaScript represents the JavaScript function runtime.
	RuntimeJavaScript FunctionRuntimeType = "javascript"
	// RuntimeWasm represents the WebAssembly function runtime.
	RuntimeWasm FunctionRuntimeType = "wasm"
	// RuntimeLua represents the Lua function runtime.
	RuntimeLua FunctionRuntimeType = "lua"
	// RuntimeNative represents a native Go function runtime.
	RuntimeNative FunctionRuntimeType = "native"
)

// FunctionState represents function lifecycle state.
type FunctionState string

const (
	// StatePending indicates the function is awaiting deployment.
	StatePending FunctionState = "pending"
	// StateDeploying indicates the function is being deployed.
	StateDeploying FunctionState = "deploying"
	// StateActive indicates the function is deployed and accepting invocations.
	StateActive FunctionState = "active"
	// StatePaused indicates the function is paused and not accepting invocations.
	StatePaused FunctionState = "paused"
	// StateFailed indicates the function failed to deploy or encountered a fatal error.
	StateFailed FunctionState = "failed"
)

// FunctionTrigger defines what triggers a function.
type FunctionTrigger struct {
	Type      TriggerType            `json:"type"`
	Path      string                 `json:"path,omitempty"`
	Method    string                 `json:"method,omitempty"`
	Schedule  string                 `json:"schedule,omitempty"`
	Event     string                 `json:"event,omitempty"`
	Condition map[string]interface{} `json:"condition,omitempty"`
}

// TriggerType defines the trigger mechanism.
type TriggerType string

const (
	// TriggerHTTP triggers the function on incoming HTTP requests.
	TriggerHTTP TriggerType = "http"
	// TriggerSchedule triggers the function on a cron schedule.
	TriggerSchedule TriggerType = "schedule"
	// TriggerEvent triggers the function in response to an event.
	TriggerEvent TriggerType = "event"
	// TriggerChain triggers the function as part of a function chain.
	TriggerChain TriggerType = "chain"
)

// FunctionConfig contains function-specific configuration.
type FunctionConfig struct {
	Timeout     time.Duration     `json:"timeout"`
	MemoryMB    int               `json:"memory_mb"`
	Environment map[string]string `json:"environment"`
	Secrets     []string          `json:"secrets"`
	VPC         string            `json:"vpc,omitempty"`
	Layers      []string          `json:"layers,omitempty"`
}

// FunctionInstance represents a running function instance.
type FunctionInstance struct {
	ID         string
	FunctionID string
	State      InstanceState
	StartedAt  time.Time
	LastUsed   time.Time
	Memory     int64
	CPU        float64
	mu         sync.Mutex
	executor   FunctionExecutor
}

// InstanceState represents instance lifecycle state.
type InstanceState string

const (
	// InstanceCold indicates the instance has not been warmed up yet.
	InstanceCold InstanceState = "cold"
	// InstanceWarming indicates the instance is currently warming up.
	InstanceWarming InstanceState = "warming"
	// InstanceWarm indicates the instance is ready to execute requests.
	InstanceWarm InstanceState = "warm"
	// InstanceBusy indicates the instance is currently executing a request.
	InstanceBusy InstanceState = "busy"
	// InstanceDying indicates the instance is being shut down.
	InstanceDying InstanceState = "dying"
)

// FunctionExecutor executes function code.
type FunctionExecutor interface {
	Execute(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error)
	Warmup(ctx context.Context) error
	Shutdown(ctx context.Context) error
	MemoryUsage() int64
	CPUUsage() float64
}

// FunctionRequest represents input to a function.
type FunctionRequest struct {
	ID          string              `json:"id"`
	Method      string              `json:"method"`
	Path        string              `json:"path"`
	Headers     map[string][]string `json:"headers"`
	Query       map[string][]string `json:"query"`
	Body        []byte              `json:"body"`
	Context     map[string]any      `json:"context"`
	TriggerType TriggerType         `json:"trigger_type"`
	Timestamp   time.Time           `json:"timestamp"`
}

// FunctionResponse represents output from a function.
type FunctionResponse struct {
	StatusCode int                 `json:"status_code"`
	Headers    map[string][]string `json:"headers"`
	Body       []byte              `json:"body"`
	Logs       []FunctionLog       `json:"logs,omitempty"`
	Duration   time.Duration       `json:"duration"`
	MemoryUsed int64               `json:"memory_used"`
	Error      string              `json:"error,omitempty"`
}

// FunctionLog represents a log entry from function execution.
type FunctionLog struct {
	Level     string    `json:"level"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

// FunctionScheduler manages function instance scheduling.
type FunctionScheduler struct {
	mu             sync.RWMutex
	pools          map[string]*InstancePool
	maxConcurrency int
	activeCount    atomic.Int32
	waitQueue      chan *scheduledExecution
}

// InstancePool maintains warm instances for a function.
type InstancePool struct {
	mu        sync.Mutex
	instances []*FunctionInstance
	maxSize   int
}

type scheduledExecution struct {
	functionID string
	request    *FunctionRequest
	result     chan *executionResult
}

type executionResult struct {
	response *FunctionResponse
	err      error
}

// FunctionMetrics tracks function execution metrics.
type FunctionMetrics struct {
	mu              sync.RWMutex
	invocations     map[string]int64
	errors          map[string]int64
	durations       map[string][]time.Duration
	coldStarts      map[string]int64
	concurrentExecs atomic.Int32
	memoryUsage     atomic.Int64
}

// NewFunctionRuntime creates a new edge function runtime.
func NewFunctionRuntime(config *RuntimeConfig) *FunctionRuntime {
	if config == nil {
		config = &RuntimeConfig{
			MaxConcurrency:    100,
			DefaultTimeout:    30 * time.Second,
			MaxMemoryMB:       128,
			MaxCPUPercent:     50,
			ColdStartPoolSize: 5,
			IdleTimeout:       5 * time.Minute,
			EnableMetrics:     true,
		}
	}

	runtime := &FunctionRuntime{
		functions: make(map[string]*EdgeFunction),
		instances: make(map[string]*FunctionInstance),
		scheduler: newFunctionScheduler(config.MaxConcurrency),
		config:    config,
	}

	if config.EnableMetrics {
		runtime.metrics = newFunctionMetrics()
	}

	return runtime
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (r *FunctionRuntime) SetMetricsCollector(m *observability.NextGenMetrics) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.promMetrics = m
}

func newFunctionScheduler(maxConcurrency int) *FunctionScheduler {
	return &FunctionScheduler{
		pools:          make(map[string]*InstancePool),
		maxConcurrency: maxConcurrency,
		waitQueue:      make(chan *scheduledExecution, 1000),
	}
}

func newFunctionMetrics() *FunctionMetrics {
	return &FunctionMetrics{
		invocations: make(map[string]int64),
		errors:      make(map[string]int64),
		durations:   make(map[string][]time.Duration),
		coldStarts:  make(map[string]int64),
	}
}

// Deploy deploys a new function or updates an existing one.
func (r *FunctionRuntime) Deploy(ctx context.Context, fn *EdgeFunction) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Validate function
	if err := r.validateFunction(fn); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}

	// Check if updating existing function
	existing, exists := r.functions[fn.ID]
	if exists {
		fn.Version = existing.Version + 1
		fn.CreatedAt = existing.CreatedAt
	} else {
		fn.Version = 1
		fn.CreatedAt = time.Now()
	}

	fn.UpdatedAt = time.Now()
	fn.State = StateDeploying

	// Set defaults
	if fn.Config.Timeout == 0 {
		fn.Config.Timeout = r.config.DefaultTimeout
	}
	if fn.Config.MemoryMB == 0 {
		fn.Config.MemoryMB = r.config.MaxMemoryMB
	}

	// Pre-warm instances
	if r.config.ColdStartPoolSize > 0 {
		go r.prewarmInstances(fn.ID, r.config.ColdStartPoolSize)
	}

	fn.State = StateActive
	r.functions[fn.ID] = fn

	return nil
}

func (r *FunctionRuntime) validateFunction(fn *EdgeFunction) error {
	if fn.ID == "" {
		return fmt.Errorf("function ID required")
	}
	if fn.Name == "" {
		return fmt.Errorf("function name required")
	}
	if fn.Code == "" && fn.Runtime != RuntimeNative {
		return fmt.Errorf("function code required")
	}
	if len(fn.Triggers) == 0 {
		return fmt.Errorf("at least one trigger required")
	}
	return nil
}

func (r *FunctionRuntime) prewarmInstances(functionID string, count int) {
	r.scheduler.mu.Lock()
	pool, exists := r.scheduler.pools[functionID]
	if !exists {
		pool = &InstancePool{
			instances: make([]*FunctionInstance, 0, count),
			maxSize:   count,
		}
		r.scheduler.pools[functionID] = pool
	}
	r.scheduler.mu.Unlock()

	for i := 0; i < count; i++ {
		instance := &FunctionInstance{
			ID:         fmt.Sprintf("%s-warm-%d", functionID, i),
			FunctionID: functionID,
			State:      InstanceWarming,
			StartedAt:  time.Now(),
		}

		// Create executor based on runtime
		r.mu.RLock()
		fn := r.functions[functionID]
		r.mu.RUnlock()

		if fn != nil {
			executor := r.createExecutor(fn)
			if executor != nil {
				if err := executor.Warmup(context.Background()); err == nil {
					instance.executor = executor
					instance.State = InstanceWarm
					instance.LastUsed = time.Now()

					pool.mu.Lock()
					if len(pool.instances) < pool.maxSize {
						pool.instances = append(pool.instances, instance)
					}
					pool.mu.Unlock()
				}
			}
		}
	}
}

func (r *FunctionRuntime) createExecutor(fn *EdgeFunction) FunctionExecutor {
	switch fn.Runtime {
	case RuntimeJavaScript:
		return NewJSExecutor(fn)
	case RuntimeWasm:
		return NewWasmExecutor(fn)
	case RuntimeLua:
		return NewLuaExecutor(fn)
	case RuntimeNative:
		return NewNativeExecutor(fn)
	default:
		return nil
	}
}

// Invoke executes a function with the given request.
func (r *FunctionRuntime) Invoke(ctx context.Context, functionID string, req *FunctionRequest) (*FunctionResponse, error) {
	r.mu.RLock()
	fn, exists := r.functions[functionID]
	r.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("function not found: %s", functionID)
	}

	if fn.State != StateActive {
		return nil, fmt.Errorf("function not active: %s (state: %s)", functionID, fn.State)
	}

	// Apply timeout
	timeout := fn.Config.Timeout
	if timeout == 0 {
		timeout = r.config.DefaultTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Track metrics
	start := time.Now()
	fn.invocations.Add(1)

	// Get or create instance
	instance, coldStart, err := r.getOrCreateInstance(ctx, fn)
	if err != nil {
		fn.errors.Add(1)
		return nil, fmt.Errorf("failed to get instance: %w", err)
	}

	if r.metrics != nil {
		r.metrics.mu.Lock()
		r.metrics.invocations[functionID]++
		if coldStart {
			r.metrics.coldStarts[functionID]++
		}
		r.metrics.mu.Unlock()
	}

	// Execute function
	instance.mu.Lock()
	instance.State = InstanceBusy
	instance.mu.Unlock()

	response, err := instance.executor.Execute(ctx, req)

	instance.mu.Lock()
	instance.State = InstanceWarm
	instance.LastUsed = time.Now()
	instance.mu.Unlock()

	duration := time.Since(start)
	fn.totalTime.Add(int64(duration))

	if err != nil {
		fn.errors.Add(1)
		if r.metrics != nil {
			r.metrics.mu.Lock()
			r.metrics.errors[functionID]++
			r.metrics.mu.Unlock()
		}
		// Record error in Prometheus metrics
		if r.promMetrics != nil {
			r.promMetrics.RecordEdgeFunctionExecution(functionID, string(fn.Runtime), "error", duration)
			r.promMetrics.RecordEdgeFunctionError(functionID, string(fn.Runtime), "execution_error")
		}
		return nil, err
	}

	response.Duration = duration

	// Record success in Prometheus metrics
	if r.promMetrics != nil {
		r.promMetrics.RecordEdgeFunctionExecution(functionID, string(fn.Runtime), "success", duration)
		r.promMetrics.SetEdgeFunctionMemory(functionID, string(fn.Runtime), response.MemoryUsed)
	}

	// Track duration metrics
	if r.metrics != nil {
		r.metrics.mu.Lock()
		r.metrics.durations[functionID] = append(r.metrics.durations[functionID], duration)
		// Keep only last 1000 durations
		if len(r.metrics.durations[functionID]) > 1000 {
			r.metrics.durations[functionID] = r.metrics.durations[functionID][1:]
		}
		r.metrics.mu.Unlock()
	}

	// Return instance to pool
	r.returnInstance(instance)

	return response, nil
}

func (r *FunctionRuntime) getOrCreateInstance(ctx context.Context, fn *EdgeFunction) (*FunctionInstance, bool, error) {
	// Try to get warm instance from pool
	r.scheduler.mu.RLock()
	pool := r.scheduler.pools[fn.ID]
	r.scheduler.mu.RUnlock()

	if pool != nil {
		pool.mu.Lock()
		if len(pool.instances) > 0 {
			instance := pool.instances[len(pool.instances)-1]
			pool.instances = pool.instances[:len(pool.instances)-1]
			pool.mu.Unlock()
			return instance, false, nil
		}
		pool.mu.Unlock()
	}

	// Cold start - create new instance
	instance := &FunctionInstance{
		ID:         fmt.Sprintf("%s-%d", fn.ID, time.Now().UnixNano()),
		FunctionID: fn.ID,
		State:      InstanceCold,
		StartedAt:  time.Now(),
	}

	executor := r.createExecutor(fn)
	if executor == nil {
		return nil, false, fmt.Errorf("unsupported runtime: %s", fn.Runtime)
	}

	if err := executor.Warmup(ctx); err != nil {
		return nil, false, fmt.Errorf("warmup failed: %w", err)
	}

	instance.executor = executor
	instance.State = InstanceWarm

	r.mu.Lock()
	r.instances[instance.ID] = instance
	r.mu.Unlock()

	return instance, true, nil
}

func (r *FunctionRuntime) returnInstance(instance *FunctionInstance) {
	r.scheduler.mu.RLock()
	pool := r.scheduler.pools[instance.FunctionID]
	r.scheduler.mu.RUnlock()

	if pool != nil {
		pool.mu.Lock()
		if len(pool.instances) < pool.maxSize {
			pool.instances = append(pool.instances, instance)
			pool.mu.Unlock()
			return
		}
		pool.mu.Unlock()
	}

	// Pool full, terminate instance
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		instance.executor.Shutdown(ctx)

		r.mu.Lock()
		delete(r.instances, instance.ID)
		r.mu.Unlock()
	}()
}

// Undeploy removes a function.
func (r *FunctionRuntime) Undeploy(ctx context.Context, functionID string) error {
	r.mu.Lock()
	fn, exists := r.functions[functionID]
	if !exists {
		r.mu.Unlock()
		return fmt.Errorf("function not found: %s", functionID)
	}

	fn.State = StatePaused
	delete(r.functions, functionID)
	r.mu.Unlock()

	// Terminate all instances
	r.scheduler.mu.Lock()
	pool := r.scheduler.pools[functionID]
	delete(r.scheduler.pools, functionID)
	r.scheduler.mu.Unlock()

	if pool != nil {
		pool.mu.Lock()
		for _, instance := range pool.instances {
			go instance.executor.Shutdown(ctx)
		}
		pool.mu.Unlock()
	}

	return nil
}

// List returns all deployed functions.
func (r *FunctionRuntime) List() []*EdgeFunction {
	r.mu.RLock()
	defer r.mu.RUnlock()

	functions := make([]*EdgeFunction, 0, len(r.functions))
	for _, fn := range r.functions {
		functions = append(functions, fn)
	}
	return functions
}

// Get returns a specific function.
func (r *FunctionRuntime) Get(functionID string) (*EdgeFunction, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn, exists := r.functions[functionID]
	return fn, exists
}

// Pause pauses a function.
func (r *FunctionRuntime) Pause(functionID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	fn, exists := r.functions[functionID]
	if !exists {
		return fmt.Errorf("function not found: %s", functionID)
	}

	fn.State = StatePaused
	return nil
}

// Resume resumes a paused function.
func (r *FunctionRuntime) Resume(functionID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	fn, exists := r.functions[functionID]
	if !exists {
		return fmt.Errorf("function not found: %s", functionID)
	}

	if fn.State != StatePaused {
		return fmt.Errorf("function not paused: %s", functionID)
	}

	fn.State = StateActive
	return nil
}

// Stats returns function statistics.
func (r *FunctionRuntime) Stats(functionID string) *FunctionStats {
	r.mu.RLock()
	fn, exists := r.functions[functionID]
	r.mu.RUnlock()

	if !exists {
		return nil
	}

	stats := &FunctionStats{
		FunctionID:  functionID,
		Invocations: fn.invocations.Load(),
		Errors:      fn.errors.Load(),
		TotalTime:   time.Duration(fn.totalTime.Load()),
	}

	if stats.Invocations > 0 {
		stats.AvgDuration = stats.TotalTime / time.Duration(stats.Invocations)
		stats.ErrorRate = float64(stats.Errors) / float64(stats.Invocations)
	}

	// Get pool stats
	r.scheduler.mu.RLock()
	pool := r.scheduler.pools[functionID]
	r.scheduler.mu.RUnlock()

	if pool != nil {
		pool.mu.Lock()
		stats.WarmInstances = len(pool.instances)
		pool.mu.Unlock()
	}

	if r.metrics != nil {
		r.metrics.mu.RLock()
		stats.ColdStarts = r.metrics.coldStarts[functionID]

		// Calculate P50 and P99
		durations := r.metrics.durations[functionID]
		if len(durations) > 0 {
			sorted := make([]time.Duration, len(durations))
			copy(sorted, durations)
			sortDurations(sorted)
			stats.P50Duration = sorted[len(sorted)/2]
			stats.P99Duration = sorted[int(float64(len(sorted))*0.99)]
		}
		r.metrics.mu.RUnlock()
	}

	return stats
}

// FunctionStats contains function execution statistics.
type FunctionStats struct {
	FunctionID    string        `json:"function_id"`
	Invocations   int64         `json:"invocations"`
	Errors        int64         `json:"errors"`
	ErrorRate     float64       `json:"error_rate"`
	TotalTime     time.Duration `json:"total_time"`
	AvgDuration   time.Duration `json:"avg_duration"`
	P50Duration   time.Duration `json:"p50_duration"`
	P99Duration   time.Duration `json:"p99_duration"`
	ColdStarts    int64         `json:"cold_starts"`
	WarmInstances int           `json:"warm_instances"`
}

func sortDurations(durations []time.Duration) {
	// Simple insertion sort for small arrays
	for i := 1; i < len(durations); i++ {
		key := durations[i]
		j := i - 1
		for j >= 0 && durations[j] > key {
			durations[j+1] = durations[j]
			j--
		}
		durations[j+1] = key
	}
}

// FunctionChain enables function composition.
type FunctionChain struct {
	ID       string             `json:"id"`
	Name     string             `json:"name"`
	Steps    []ChainStep        `json:"steps"`
	OnError  ChainErrorBehavior `json:"on_error"`
	Metadata map[string]string  `json:"metadata"`
}

// ChainStep represents a step in a function chain.
type ChainStep struct {
	FunctionID  string           `json:"function_id"`
	Transform   *TransformConfig `json:"transform,omitempty"`
	Condition   string           `json:"condition,omitempty"`
	Parallel    []string         `json:"parallel,omitempty"`
	RetryPolicy *RetryPolicy     `json:"retry_policy,omitempty"`
}

// TransformConfig configures request/response transformation.
type TransformConfig struct {
	InputMapping  map[string]string `json:"input_mapping"`
	OutputMapping map[string]string `json:"output_mapping"`
	MergeStrategy string            `json:"merge_strategy"`
}

// RetryPolicy defines retry behavior.
type RetryPolicy struct {
	MaxRetries int           `json:"max_retries"`
	Backoff    time.Duration `json:"backoff"`
	MaxBackoff time.Duration `json:"max_backoff"`
	RetryOn    []int         `json:"retry_on"`
}

// ChainErrorBehavior defines error handling in chains.
type ChainErrorBehavior string

const (
	// ErrorStop stops the chain immediately on error.
	ErrorStop ChainErrorBehavior = "stop"
	// ErrorContinue skips the failed step and continues the chain.
	ErrorContinue ChainErrorBehavior = "continue"
	// ErrorFallback returns the last successful response on error.
	ErrorFallback ChainErrorBehavior = "fallback"
)

// ChainExecutor executes function chains.
type ChainExecutor struct {
	runtime *FunctionRuntime
	chains  map[string]*FunctionChain
	mu      sync.RWMutex
}

// NewChainExecutor creates a new chain executor.
func NewChainExecutor(runtime *FunctionRuntime) *ChainExecutor {
	return &ChainExecutor{
		runtime: runtime,
		chains:  make(map[string]*FunctionChain),
	}
}

// Register registers a function chain.
func (e *ChainExecutor) Register(chain *FunctionChain) error {
	if chain.ID == "" {
		return fmt.Errorf("chain ID required")
	}
	if len(chain.Steps) == 0 {
		return fmt.Errorf("chain must have at least one step")
	}

	e.mu.Lock()
	e.chains[chain.ID] = chain
	e.mu.Unlock()

	return nil
}

// Execute runs a function chain.
func (e *ChainExecutor) Execute(ctx context.Context, chainID string, req *FunctionRequest) (*FunctionResponse, error) {
	e.mu.RLock()
	chain, exists := e.chains[chainID]
	e.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("chain not found: %s", chainID)
	}

	var lastResponse *FunctionResponse
	currentReq := req

	for i, step := range chain.Steps {
		// Handle parallel execution
		if len(step.Parallel) > 0 {
			responses, err := e.executeParallel(ctx, step.Parallel, currentReq)
			if err != nil && chain.OnError == ErrorStop {
				return nil, fmt.Errorf("step %d parallel execution failed: %w", i, err)
			}
			lastResponse = mergeResponses(responses)
			continue
		}

		// Apply input transformation
		if step.Transform != nil {
			currentReq = applyInputTransform(currentReq, step.Transform)
		}

		// Execute function with retry
		var response *FunctionResponse
		var err error

		retries := 0
		maxRetries := 0
		if step.RetryPolicy != nil {
			maxRetries = step.RetryPolicy.MaxRetries
		}

		for {
			response, err = e.runtime.Invoke(ctx, step.FunctionID, currentReq)
			if err == nil {
				break
			}

			retries++
			if retries > maxRetries {
				break
			}

			backoff := step.RetryPolicy.Backoff * time.Duration(retries)
			if backoff > step.RetryPolicy.MaxBackoff {
				backoff = step.RetryPolicy.MaxBackoff
			}

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
			}
		}

		if err != nil {
			switch chain.OnError {
			case ErrorStop:
				return nil, fmt.Errorf("step %d failed: %w", i, err)
			case ErrorContinue:
				continue
			case ErrorFallback:
				// Use last successful response
				if lastResponse != nil {
					return lastResponse, nil
				}
				return nil, err
			}
		}

		// Apply output transformation
		if step.Transform != nil {
			response = applyOutputTransform(response, step.Transform)
		}

		lastResponse = response

		// Prepare request for next step
		if i < len(chain.Steps)-1 {
			currentReq = responseToRequest(response, req)
		}
	}

	return lastResponse, nil
}

func (e *ChainExecutor) executeParallel(ctx context.Context, functionIDs []string, req *FunctionRequest) ([]*FunctionResponse, error) {
	var wg sync.WaitGroup
	responses := make([]*FunctionResponse, len(functionIDs))
	errors := make([]error, len(functionIDs))

	for i, fnID := range functionIDs {
		wg.Add(1)
		go func(idx int, functionID string) {
			defer wg.Done()
			resp, err := e.runtime.Invoke(ctx, functionID, req)
			responses[idx] = resp
			errors[idx] = err
		}(i, fnID)
	}

	wg.Wait()

	// Check for errors
	for _, err := range errors {
		if err != nil {
			return responses, err
		}
	}

	return responses, nil
}

func applyInputTransform(req *FunctionRequest, transform *TransformConfig) *FunctionRequest {
	if transform == nil || len(transform.InputMapping) == 0 {
		return req
	}

	newReq := &FunctionRequest{
		ID:          req.ID,
		Method:      req.Method,
		Path:        req.Path,
		Headers:     req.Headers,
		Query:       req.Query,
		Body:        req.Body,
		Context:     make(map[string]any),
		TriggerType: req.TriggerType,
		Timestamp:   req.Timestamp,
	}

	// Apply mappings to context
	for key, mapping := range transform.InputMapping {
		// Simple mapping - copy from source to destination
		if val, ok := req.Context[mapping]; ok {
			newReq.Context[key] = val
		}
	}

	return newReq
}

func applyOutputTransform(resp *FunctionResponse, transform *TransformConfig) *FunctionResponse {
	if transform == nil || len(transform.OutputMapping) == 0 {
		return resp
	}

	// Clone response with transformed data
	newResp := &FunctionResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Headers,
		Body:       resp.Body,
		Logs:       resp.Logs,
		Duration:   resp.Duration,
		MemoryUsed: resp.MemoryUsed,
		Error:      resp.Error,
	}

	return newResp
}

func mergeResponses(responses []*FunctionResponse) *FunctionResponse {
	if len(responses) == 0 {
		return nil
	}

	merged := &FunctionResponse{
		StatusCode: 200,
		Headers:    make(map[string][]string),
	}

	// Merge bodies as JSON array
	var bodies []json.RawMessage
	for _, resp := range responses {
		if resp != nil && resp.Body != nil {
			bodies = append(bodies, resp.Body)
			// Take highest status code
			if resp.StatusCode > merged.StatusCode {
				merged.StatusCode = resp.StatusCode
			}
		}
	}

	if len(bodies) > 0 {
		marshaled, err := json.Marshal(bodies)
		if err == nil {
			merged.Body = marshaled
		}
	}

	return merged
}

func responseToRequest(resp *FunctionResponse, original *FunctionRequest) *FunctionRequest {
	return &FunctionRequest{
		ID:          original.ID,
		Method:      original.Method,
		Path:        original.Path,
		Headers:     original.Headers,
		Query:       original.Query,
		Body:        resp.Body,
		Context:     original.Context,
		TriggerType: TriggerChain,
		Timestamp:   time.Now(),
	}
}

// HTTPHandler wraps the function runtime as an HTTP handler.
type HTTPHandler struct {
	runtime *FunctionRuntime
	router  *FunctionRouter
}

// FunctionRouter routes HTTP requests to functions.
type FunctionRouter struct {
	mu     sync.RWMutex
	routes map[string]map[string]string // path -> method -> functionID
}

// NewHTTPHandler creates a new HTTP handler for edge functions.
func NewHTTPHandler(runtime *FunctionRuntime) *HTTPHandler {
	return &HTTPHandler{
		runtime: runtime,
		router:  &FunctionRouter{routes: make(map[string]map[string]string)},
	}
}

// RegisterRoute registers a route to a function.
func (h *HTTPHandler) RegisterRoute(path, method, functionID string) {
	h.router.mu.Lock()
	defer h.router.mu.Unlock()

	if h.router.routes[path] == nil {
		h.router.routes[path] = make(map[string]string)
	}
	h.router.routes[path][method] = functionID
}

// ServeHTTP handles HTTP requests.
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.router.mu.RLock()
	methods, exists := h.router.routes[r.URL.Path]
	if !exists {
		h.router.mu.RUnlock()
		http.NotFound(w, r)
		return
	}

	functionID, exists := methods[r.Method]
	if !exists {
		functionID = methods["*"] // wildcard method
	}
	h.router.mu.RUnlock()

	if functionID == "" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Build function request (10MB limit to prevent OOM from large payloads)
	body, _ := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
	defer r.Body.Close()

	req := &FunctionRequest{
		ID:          fmt.Sprintf("%d", time.Now().UnixNano()),
		Method:      r.Method,
		Path:        r.URL.Path,
		Headers:     r.Header,
		Query:       r.URL.Query(),
		Body:        body,
		Context:     make(map[string]any),
		TriggerType: TriggerHTTP,
		Timestamp:   time.Now(),
	}

	// Invoke function
	resp, err := h.runtime.Invoke(r.Context(), functionID, req)
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Write response
	for key, values := range resp.Headers {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(resp.Body)
}

// JSExecutor provides JavaScript function execution.
// Note: This is a simplified implementation. For production use,
// integrate with V8 isolates (via v8go) or QuickJS.
type JSExecutor struct {
	fn          *EdgeFunction
	compiled    bool
	memoryUsed  int64
	environment map[string]string
}

// NewJSExecutor creates a new JavaScript executor.
func NewJSExecutor(fn *EdgeFunction) FunctionExecutor {
	env := make(map[string]string)
	if fn.Config.Environment != nil {
		for k, v := range fn.Config.Environment {
			env[k] = v
		}
	}
	return &JSExecutor{
		fn:          fn,
		environment: env,
	}
}

// Execute runs the JavaScript function with the given request.
// Note: This simplified implementation returns a response based on the
// function configuration. For full JavaScript execution, integrate with
// a JS engine like V8 (v8go) or QuickJS.
func (e *JSExecutor) Execute(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error) {
	// Check context cancellation
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	// Track memory usage estimate
	e.memoryUsed = int64(len(e.fn.Code) + len(req.Body))

	// Build response with function metadata and request info
	response := map[string]interface{}{
		"status":      "ok",
		"runtime":     "javascript",
		"function_id": e.fn.ID,
		"function":    e.fn.Name,
		"handler":     e.fn.Handler,
		"request": map[string]interface{}{
			"method": req.Method,
			"path":   req.Path,
		},
	}

	// Include environment info if any
	if len(e.environment) > 0 {
		envKeys := make([]string, 0, len(e.environment))
		for k := range e.environment {
			envKeys = append(envKeys, k)
		}
		response["env_vars"] = envKeys
	}

	body, _ := json.Marshal(response)
	return &FunctionResponse{
		StatusCode: 200,
		Headers:    map[string][]string{"Content-Type": {"application/json"}},
		Body:       body,
		MemoryUsed: e.memoryUsed,
	}, nil
}

// Warmup prepares the executor for execution.
func (e *JSExecutor) Warmup(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	// In a real implementation, this would compile the JavaScript code
	e.compiled = true
	e.memoryUsed = int64(len(e.fn.Code))
	return nil
}

// Shutdown releases executor resources.
func (e *JSExecutor) Shutdown(ctx context.Context) error {
	e.compiled = false
	e.memoryUsed = 0
	return nil
}

// MemoryUsage returns estimated memory usage in bytes.
func (e *JSExecutor) MemoryUsage() int64 { return e.memoryUsed }

// CPUUsage returns estimated CPU usage (0-100).
func (e *JSExecutor) CPUUsage() float64 { return 0.0 }

// WasmExecutor provides WebAssembly function execution.
// Note: This is a simplified implementation. For production use,
// integrate with wazero (pure Go WebAssembly runtime).
type WasmExecutor struct {
	fn           *EdgeFunction
	instantiated bool
	memoryUsed   int64
	environment  map[string]string
}

// NewWasmExecutor creates a new WebAssembly executor.
func NewWasmExecutor(fn *EdgeFunction) FunctionExecutor {
	env := make(map[string]string)
	if fn.Config.Environment != nil {
		for k, v := range fn.Config.Environment {
			env[k] = v
		}
	}
	return &WasmExecutor{
		fn:          fn,
		environment: env,
	}
}

// Execute runs the WebAssembly function with the given request.
// Note: This simplified implementation returns a response based on the
// function configuration. For full Wasm execution, integrate with wazero.
func (e *WasmExecutor) Execute(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	e.memoryUsed = int64(len(e.fn.Code) + len(req.Body))

	response := map[string]interface{}{
		"status":      "ok",
		"runtime":     "wasm",
		"function_id": e.fn.ID,
		"function":    e.fn.Name,
		"handler":     e.fn.Handler,
		"request": map[string]interface{}{
			"method": req.Method,
			"path":   req.Path,
		},
	}

	body, _ := json.Marshal(response)
	return &FunctionResponse{
		StatusCode: 200,
		Headers:    map[string][]string{"Content-Type": {"application/json"}},
		Body:       body,
		MemoryUsed: e.memoryUsed,
	}, nil
}

// Warmup prepares the executor for execution.
func (e *WasmExecutor) Warmup(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	e.instantiated = true
	e.memoryUsed = int64(len(e.fn.Code))
	return nil
}

// Shutdown releases executor resources.
func (e *WasmExecutor) Shutdown(ctx context.Context) error {
	e.instantiated = false
	e.memoryUsed = 0
	return nil
}

// MemoryUsage returns estimated memory usage in bytes.
func (e *WasmExecutor) MemoryUsage() int64 { return e.memoryUsed }

// CPUUsage returns estimated CPU usage (0-100).
func (e *WasmExecutor) CPUUsage() float64 { return 0.0 }

// LuaExecutor provides Lua function execution.
// Note: This is a simplified implementation. For production use,
// integrate with GopherLua or go-lua.
type LuaExecutor struct {
	fn          *EdgeFunction
	initialized bool
	memoryUsed  int64
	environment map[string]string
}

// NewLuaExecutor creates a new Lua executor.
func NewLuaExecutor(fn *EdgeFunction) FunctionExecutor {
	env := make(map[string]string)
	if fn.Config.Environment != nil {
		for k, v := range fn.Config.Environment {
			env[k] = v
		}
	}
	return &LuaExecutor{
		fn:          fn,
		environment: env,
	}
}

// Execute runs the Lua function with the given request.
// Note: This simplified implementation returns a response based on the
// function configuration. For full Lua execution, integrate with GopherLua.
func (e *LuaExecutor) Execute(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	e.memoryUsed = int64(len(e.fn.Code) + len(req.Body))

	response := map[string]interface{}{
		"status":      "ok",
		"runtime":     "lua",
		"function_id": e.fn.ID,
		"function":    e.fn.Name,
		"handler":     e.fn.Handler,
		"request": map[string]interface{}{
			"method": req.Method,
			"path":   req.Path,
		},
	}

	body, _ := json.Marshal(response)
	return &FunctionResponse{
		StatusCode: 200,
		Headers:    map[string][]string{"Content-Type": {"application/json"}},
		Body:       body,
		MemoryUsed: e.memoryUsed,
	}, nil
}

// Warmup prepares the executor for execution.
func (e *LuaExecutor) Warmup(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	e.initialized = true
	e.memoryUsed = int64(len(e.fn.Code))
	return nil
}

// Shutdown releases executor resources.
func (e *LuaExecutor) Shutdown(ctx context.Context) error {
	e.initialized = false
	e.memoryUsed = 0
	return nil
}

// MemoryUsage returns estimated memory usage in bytes.
func (e *LuaExecutor) MemoryUsage() int64 { return e.memoryUsed }

// CPUUsage returns estimated CPU usage (0-100).
func (e *LuaExecutor) CPUUsage() float64 { return 0.0 }

// Native executor for Go functions
type NativeExecutor struct {
	fn      *EdgeFunction
	handler func(context.Context, *FunctionRequest) (*FunctionResponse, error)
}

// NewNativeExecutor creates a new native Go function executor.
func NewNativeExecutor(fn *EdgeFunction) FunctionExecutor {
	return &NativeExecutor{fn: fn}
}

// SetHandler sets the native function handler.
func (e *NativeExecutor) SetHandler(h func(context.Context, *FunctionRequest) (*FunctionResponse, error)) {
	e.handler = h
}

// Execute runs the native Go function handler with the given request.
func (e *NativeExecutor) Execute(ctx context.Context, req *FunctionRequest) (*FunctionResponse, error) {
	if e.handler != nil {
		return e.handler(ctx, req)
	}
	return &FunctionResponse{
		StatusCode: 200,
		Headers:    map[string][]string{"Content-Type": {"application/json"}},
		Body:       []byte(`{"status": "ok", "runtime": "native"}`),
	}, nil
}

// Warmup prepares the native executor (no-op for native functions).
func (e *NativeExecutor) Warmup(ctx context.Context) error { return nil }

// Shutdown releases native executor resources (no-op for native functions).
func (e *NativeExecutor) Shutdown(ctx context.Context) error { return nil }

// MemoryUsage returns estimated memory usage in bytes for the native executor.
func (e *NativeExecutor) MemoryUsage() int64 { return 0 }

// CPUUsage returns estimated CPU usage (0-100) for the native executor.
func (e *NativeExecutor) CPUUsage() float64 { return 0 }

// RequestTransformer provides request/response transformation.
type RequestTransformer struct {
	rules []TransformRule
}

// TransformRule defines a transformation rule.
type TransformRule struct {
	Match    TransformMatch    `json:"match"`
	Actions  []TransformAction `json:"actions"`
	Priority int               `json:"priority"`
}

// TransformMatch defines what requests to transform.
type TransformMatch struct {
	Path    string            `json:"path,omitempty"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

// TransformAction defines a transformation action.
type TransformAction struct {
	Type   TransformActionType `json:"type"`
	Target string              `json:"target"`
	Value  string              `json:"value"`
	Source string              `json:"source,omitempty"`
}

// TransformActionType defines transformation types.
type TransformActionType string

const (
	// ActionSetHeader sets or overwrites a request or response header.
	ActionSetHeader TransformActionType = "set_header"
	// ActionRemoveHeader removes a request or response header.
	ActionRemoveHeader TransformActionType = "remove_header"
	// ActionRewritePath rewrites the request URL path.
	ActionRewritePath TransformActionType = "rewrite_path"
	// ActionSetBody replaces the request or response body.
	ActionSetBody TransformActionType = "set_body"
	// ActionAddQuery adds a query parameter to the request URL.
	ActionAddQuery TransformActionType = "add_query"
)

// NewRequestTransformer creates a new request transformer.
func NewRequestTransformer() *RequestTransformer {
	return &RequestTransformer{
		rules: make([]TransformRule, 0),
	}
}

// AddRule adds a transformation rule.
func (t *RequestTransformer) AddRule(rule TransformRule) {
	t.rules = append(t.rules, rule)
}

// Transform applies transformations to a request.
func (t *RequestTransformer) Transform(req *FunctionRequest) *FunctionRequest {
	result := &FunctionRequest{
		ID:          req.ID,
		Method:      req.Method,
		Path:        req.Path,
		Headers:     cloneHeaders(req.Headers),
		Query:       cloneQuery(req.Query),
		Body:        bytes.Clone(req.Body),
		Context:     req.Context,
		TriggerType: req.TriggerType,
		Timestamp:   req.Timestamp,
	}

	for _, rule := range t.rules {
		if !t.matches(result, rule.Match) {
			continue
		}

		for _, action := range rule.Actions {
			t.applyAction(result, action)
		}
	}

	return result
}

func (t *RequestTransformer) matches(req *FunctionRequest, match TransformMatch) bool {
	if match.Path != "" && req.Path != match.Path {
		return false
	}
	if match.Method != "" && req.Method != match.Method {
		return false
	}
	for key, value := range match.Headers {
		if values, ok := req.Headers[key]; !ok || len(values) == 0 || values[0] != value {
			return false
		}
	}
	return true
}

func (t *RequestTransformer) applyAction(req *FunctionRequest, action TransformAction) {
	switch action.Type {
	case ActionSetHeader:
		if req.Headers == nil {
			req.Headers = make(map[string][]string)
		}
		req.Headers[action.Target] = []string{action.Value}
	case ActionRemoveHeader:
		delete(req.Headers, action.Target)
	case ActionRewritePath:
		req.Path = action.Value
	case ActionSetBody:
		req.Body = []byte(action.Value)
	case ActionAddQuery:
		if req.Query == nil {
			req.Query = make(map[string][]string)
		}
		req.Query[action.Target] = append(req.Query[action.Target], action.Value)
	}
}

func cloneHeaders(headers map[string][]string) map[string][]string {
	if headers == nil {
		return nil
	}
	result := make(map[string][]string, len(headers))
	for k, v := range headers {
		result[k] = append([]string{}, v...)
	}
	return result
}

func cloneQuery(query map[string][]string) map[string][]string {
	if query == nil {
		return nil
	}
	result := make(map[string][]string, len(query))
	for k, v := range query {
		result[k] = append([]string{}, v...)
	}
	return result
}
