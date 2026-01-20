package wasm

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/lattice-proxy/lattice/pkg/types"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// WasmFilter implements types.Filter using a WebAssembly plugin.
type WasmFilter struct {
	name     string
	module   *Module
	config   map[string]string
	pool     *instancePool
	runtime  *Runtime
}

// instancePool manages Wasm module instances for concurrent execution.
type instancePool struct {
	module   *Module
	runtime  *Runtime
	config   wazero.ModuleConfig
	mu       sync.Mutex
	free     []api.Module
	maxSize  int
}

// newInstancePool creates a new pool for module instances.
func newInstancePool(module *Module, runtime *Runtime, maxSize int) *instancePool {
	return &instancePool{
		module:  module,
		runtime: runtime,
		config:  wazero.NewModuleConfig().WithName(""),
		free:    make([]api.Module, 0, maxSize),
		maxSize: maxSize,
	}
}

// Get retrieves an instance from the pool or creates a new one.
func (p *instancePool) Get(ctx context.Context) (api.Module, error) {
	p.mu.Lock()
	if len(p.free) > 0 {
		instance := p.free[len(p.free)-1]
		p.free = p.free[:len(p.free)-1]
		p.mu.Unlock()
		return instance, nil
	}
	p.mu.Unlock()

	// Create new instance with unique name
	return p.runtime.runtime.InstantiateModule(ctx, p.module.compiled, p.config)
}

// Put returns an instance to the pool.
func (p *instancePool) Put(instance api.Module) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.free) < p.maxSize {
		p.free = append(p.free, instance)
	} else {
		// Pool full, close the instance
		instance.Close(context.Background())
	}
}

// Close closes all pooled instances.
func (p *instancePool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var lastErr error
	for _, instance := range p.free {
		if err := instance.Close(context.Background()); err != nil {
			lastErr = err
		}
	}
	p.free = nil
	return lastErr
}

// NewWasmFilter creates a new Wasm filter from a module.
func NewWasmFilter(name string, module *Module, runtime *Runtime, config map[string]string) *WasmFilter {
	return &WasmFilter{
		name:    name,
		module:  module,
		config:  config,
		pool:    newInstancePool(module, runtime, 100), // Pool up to 100 instances
		runtime: runtime,
	}
}

// Name returns the filter name.
func (f *WasmFilter) Name() string {
	return f.name
}

// OnRequest calls the Wasm plugin's on_request function.
func (f *WasmFilter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	// Build plugin context from request
	pc := &PluginContext{
		RequestMethod:   reqCtx.Request.Method,
		RequestPath:     reqCtx.Request.URL.Path,
		RequestHeaders:  extractHeaders(reqCtx.Request.Header),
		ResponseHeaders: make(map[string]string),
		Config:          f.config,
		ShouldContinue:  true,
	}

	// Read request body if present
	if reqCtx.Request.Body != nil {
		body, err := io.ReadAll(io.LimitReader(reqCtx.Request.Body, 10*1024*1024)) // 10MB limit
		if err == nil {
			pc.RequestBody = body
		}
	}

	wasmCtx := WithPluginContext(ctx, pc)
	wasmCtx = WithSharedData(wasmCtx, f.runtime.SharedData())

	// Get instance from pool
	instance, err := f.pool.Get(wasmCtx)
	if err != nil {
		// Log error and continue
		return types.FilterContinue
	}
	defer f.pool.Put(instance)

	// Call on_request function
	fn := instance.ExportedFunction("on_request")
	if fn == nil {
		return types.FilterContinue
	}

	results, err := fn.Call(wasmCtx)
	if err != nil {
		// Log error and continue
		return types.FilterContinue
	}

	// Apply header modifications back to request
	applyHeadersToRequest(pc.RequestHeaders, reqCtx.Request)

	// Check result (0 = continue, 1 = stop)
	if len(results) > 0 && results[0] == 1 {
		// Plugin wants to stop processing, create response
		if pc.ResponseStatus > 0 {
			reqCtx.Response = &http.Response{
				StatusCode: pc.ResponseStatus,
				Header:     make(http.Header),
			}
			for k, v := range pc.ResponseHeaders {
				reqCtx.Response.Header.Set(k, v)
			}
		}
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse calls the Wasm plugin's on_response function.
func (f *WasmFilter) OnResponse(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if reqCtx.Response == nil {
		return types.FilterContinue
	}

	// Build plugin context from response
	pc := &PluginContext{
		RequestMethod:   reqCtx.Request.Method,
		RequestPath:     reqCtx.Request.URL.Path,
		RequestHeaders:  extractHeaders(reqCtx.Request.Header),
		ResponseStatus:  reqCtx.Response.StatusCode,
		ResponseHeaders: extractHeaders(reqCtx.Response.Header),
		Config:          f.config,
		ShouldContinue:  true,
	}

	wasmCtx := WithPluginContext(ctx, pc)
	wasmCtx = WithSharedData(wasmCtx, f.runtime.SharedData())

	// Get instance from pool
	instance, err := f.pool.Get(wasmCtx)
	if err != nil {
		return types.FilterContinue
	}
	defer f.pool.Put(instance)

	// Call on_response function
	fn := instance.ExportedFunction("on_response")
	if fn == nil {
		return types.FilterContinue
	}

	results, err := fn.Call(wasmCtx)
	if err != nil {
		return types.FilterContinue
	}

	// Apply header modifications back to response
	applyHeadersToResponse(pc.ResponseHeaders, reqCtx.Response)

	// Apply status code change if modified
	if pc.ResponseStatus > 0 && pc.ResponseStatus != reqCtx.Response.StatusCode {
		reqCtx.Response.StatusCode = pc.ResponseStatus
	}

	// Check result
	if len(results) > 0 && results[0] == 1 {
		return types.FilterStop
	}

	return types.FilterContinue
}

// Close cleans up filter resources.
func (f *WasmFilter) Close() error {
	return f.pool.Close()
}

// extractHeaders converts http.Header to map[string]string.
func extractHeaders(h http.Header) map[string]string {
	headers := make(map[string]string, len(h))
	for k, v := range h {
		if len(v) > 0 {
			headers[k] = v[0]
		}
	}
	return headers
}

// applyHeadersToRequest applies modified headers back to request.
func applyHeadersToRequest(headers map[string]string, req *http.Request) {
	for k, v := range headers {
		req.Header.Set(k, v)
	}
}

// applyHeadersToResponse applies modified headers back to response.
func applyHeadersToResponse(headers map[string]string, resp *http.Response) {
	for k, v := range headers {
		resp.Header.Set(k, v)
	}
}

// WasmFilterFactory creates Wasm filters from configuration.
type WasmFilterFactory struct {
	runtime *Runtime
}

// NewWasmFilterFactory creates a new factory.
func NewWasmFilterFactory(runtime *Runtime) *WasmFilterFactory {
	return &WasmFilterFactory{runtime: runtime}
}

// Create creates a WasmFilter from configuration.
func (f *WasmFilterFactory) Create(config map[string]any) (types.Filter, error) {
	name, _ := config["name"].(string)
	moduleName, _ := config["module"].(string)

	if moduleName == "" {
		return nil, fmt.Errorf("wasm filter requires 'module' configuration")
	}

	module, err := f.runtime.GetModule(moduleName)
	if err != nil {
		return nil, fmt.Errorf("getting wasm module: %w", err)
	}

	// Extract plugin config
	pluginConfig := make(map[string]string)
	if cfg, ok := config["config"].(map[string]any); ok {
		for k, v := range cfg {
			if s, ok := v.(string); ok {
				pluginConfig[k] = s
			}
		}
	}

	if name == "" {
		name = "wasm_" + moduleName
	}

	return NewWasmFilter(name, module, f.runtime, pluginConfig), nil
}
