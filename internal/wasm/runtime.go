// Package wasm implements WebAssembly plugin support for Lattice.
package wasm

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

// Runtime manages WebAssembly execution.
type Runtime struct {
	runtime    wazero.Runtime
	modules    map[string]*Module
	mu         sync.RWMutex
	ctx        context.Context
	cancel     context.CancelFunc
	sharedData *sharedData // Per-runtime shared data store for plugin isolation
}

// Module represents a loaded Wasm module.
type Module struct {
	name     string
	compiled wazero.CompiledModule
	runtime  wazero.Runtime
	config   *ModuleConfig
}

// ModuleConfig holds configuration for a Wasm module.
type ModuleConfig struct {
	Name         string
	Path         string
	MemoryPages  uint32 // Memory limit in pages (64KB each)
	AllowedHosts []string
	Environment  map[string]string
}

// NewRuntime creates a new Wasm runtime.
func NewRuntime(ctx context.Context) (*Runtime, error) {
	ctx, cancel := context.WithCancel(ctx)

	// Create runtime with optimized configuration
	rt := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().
		WithCompilationCache(wazero.NewCompilationCache()).
		WithCloseOnContextDone(true))

	// Instantiate WASI for standard I/O support
	_, err := wasi_snapshot_preview1.Instantiate(ctx, rt)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("instantiating WASI: %w", err)
	}

	r := &Runtime{
		runtime:    rt,
		modules:    make(map[string]*Module),
		ctx:        ctx,
		cancel:     cancel,
		sharedData: newSharedData(),
	}

	// Register host functions
	if err := r.registerHostFunctions(); err != nil {
		cancel()
		return nil, fmt.Errorf("registering host functions: %w", err)
	}

	return r, nil
}

// registerHostFunctions registers host functions that Wasm plugins can call.
func (r *Runtime) registerHostFunctions() error {
	_, err := r.runtime.NewHostModuleBuilder("lattice").
		// Logging
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, level, msgPtr, msgLen uint32) {
			hostLog(ctx, m, level, msgPtr, msgLen)
		}).
		Export("log").
		// Get request header
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
			return hostGetRequestHeader(ctx, m, keyPtr, keyLen, valBufPtr, valBufLen)
		}).
		Export("get_request_header").
		// Set request header
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
			return hostSetRequestHeader(ctx, m, keyPtr, keyLen, valPtr, valLen)
		}).
		Export("set_request_header").
		// Get request path
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
			return hostGetRequestPath(ctx, m, bufPtr, bufLen)
		}).
		Export("get_request_path").
		// Get request method
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
			return hostGetRequestMethod(ctx, m, bufPtr, bufLen)
		}).
		Export("get_request_method").
		// Set response status
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, status uint32) {
			hostSetResponseStatus(ctx, m, status)
		}).
		Export("set_response_status").
		// Set response header
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
			return hostSetResponseHeader(ctx, m, keyPtr, keyLen, valPtr, valLen)
		}).
		Export("set_response_header").
		// Get response header
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
			return hostGetResponseHeader(ctx, m, keyPtr, keyLen, valBufPtr, valBufLen)
		}).
		Export("get_response_header").
		// Get request body
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
			return hostGetRequestBody(ctx, m, bufPtr, bufLen)
		}).
		Export("get_request_body").
		// Get config value
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
			return hostGetConfig(ctx, m, keyPtr, keyLen, valBufPtr, valBufLen)
		}).
		Export("get_config").
		// Get shared data (cross-request state)
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
			return hostGetSharedData(ctx, m, keyPtr, keyLen, valBufPtr, valBufLen)
		}).
		Export("get_shared_data").
		// Set shared data
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
			return hostSetSharedData(ctx, m, keyPtr, keyLen, valPtr, valLen)
		}).
		Export("set_shared_data").
		// Get current time (Unix millis)
		NewFunctionBuilder().
		WithFunc(func(ctx context.Context, m api.Module) uint64 {
			return hostGetCurrentTimeMillis(ctx, m)
		}).
		Export("get_current_time_millis").
		Instantiate(r.ctx)

	return err
}

// LoadModule loads a Wasm module from file.
func (r *Runtime) LoadModule(config *ModuleConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Check if already loaded
	if _, exists := r.modules[config.Name]; exists {
		return fmt.Errorf("module %s already loaded", config.Name)
	}

	// Read the wasm file
	wasmBytes, err := os.ReadFile(config.Path)
	if err != nil {
		return fmt.Errorf("reading wasm file: %w", err)
	}

	// Compile the module
	compiled, err := r.runtime.CompileModule(r.ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("compiling module: %w", err)
	}

	module := &Module{
		name:     config.Name,
		compiled: compiled,
		runtime:  r.runtime,
		config:   config,
	}

	r.modules[config.Name] = module
	return nil
}

// LoadModuleFromBytes loads a Wasm module from bytes.
func (r *Runtime) LoadModuleFromBytes(name string, wasmBytes []byte, config *ModuleConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.modules[name]; exists {
		return fmt.Errorf("module %s already loaded", name)
	}

	compiled, err := r.runtime.CompileModule(r.ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("compiling module: %w", err)
	}

	if config == nil {
		config = &ModuleConfig{Name: name}
	}

	module := &Module{
		name:     name,
		compiled: compiled,
		runtime:  r.runtime,
		config:   config,
	}

	r.modules[name] = module
	return nil
}

// GetModule returns a loaded module by name.
func (r *Runtime) GetModule(name string) (*Module, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	module, ok := r.modules[name]
	if !ok {
		return nil, fmt.Errorf("module %s not found", name)
	}
	return module, nil
}

// UnloadModule unloads a module by name.
func (r *Runtime) UnloadModule(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	module, ok := r.modules[name]
	if !ok {
		return fmt.Errorf("module %s not found", name)
	}

	if err := module.compiled.Close(r.ctx); err != nil {
		return fmt.Errorf("closing module: %w", err)
	}

	delete(r.modules, name)
	return nil
}

// ReloadModule reloads a module from its original path.
func (r *Runtime) ReloadModule(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	module, ok := r.modules[name]
	if !ok {
		return fmt.Errorf("module %s not found", name)
	}

	config := module.config
	if config.Path == "" {
		return fmt.Errorf("module %s was not loaded from file", name)
	}

	// Read the updated wasm file
	wasmBytes, err := os.ReadFile(config.Path)
	if err != nil {
		return fmt.Errorf("reading wasm file: %w", err)
	}

	// Compile the new module
	compiled, err := r.runtime.CompileModule(r.ctx, wasmBytes)
	if err != nil {
		return fmt.Errorf("compiling module: %w", err)
	}

	// Close the old module
	if err := module.compiled.Close(r.ctx); err != nil {
		compiled.Close(r.ctx)
		return fmt.Errorf("closing old module: %w", err)
	}

	// Update with new compiled module
	module.compiled = compiled
	return nil
}

// ListModules returns names of all loaded modules.
func (r *Runtime) ListModules() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.modules))
	for name := range r.modules {
		names = append(names, name)
	}
	return names
}

// Close shuts down the runtime and all modules.
func (r *Runtime) Close() error {
	r.cancel()
	return r.runtime.Close(r.ctx)
}

// SharedData returns this runtime's shared data store.
// Used by filters to pass runtime-specific state via context.
func (r *Runtime) SharedData() *sharedData {
	return r.sharedData
}

// ClearSharedData clears all shared data in this runtime.
// Useful for test isolation.
func (r *Runtime) ClearSharedData() {
	r.sharedData.clear()
}
