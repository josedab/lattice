// Package lua implements a Lua scripting filter for request/response manipulation.
// Scripts can modify headers, rewrite paths, set response status, and access request metadata.
package lua

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"

	"github.com/lattice-proxy/lattice/pkg/types"
	lua "github.com/yuin/gopher-lua"
)

// Filter executes Lua scripts during request and response processing.
type Filter struct {
	config *Config
	pool   *statePool
}

// Config configures the Lua filter.
type Config struct {
	// InlineScript is Lua code executed directly.
	InlineScript string

	// ScriptFile is the path to a Lua script file.
	ScriptFile string

	// PoolSize is the number of pre-compiled Lua VMs to maintain.
	// Defaults to 8.
	PoolSize int
}

// statePool manages a pool of pre-compiled Lua states for concurrent execution.
type statePool struct {
	mu      sync.Mutex
	states  []*lua.LState
	factory func() *lua.LState
	maxSize int
	sem     chan struct{} // bounds total concurrent VMs (pooled + in-use)
}

func newStatePool(maxSize int, factory func() *lua.LState) *statePool {
	if maxSize <= 0 {
		maxSize = 8
	}
	maxConcurrent := maxSize * 2
	return &statePool{
		states:  make([]*lua.LState, 0, maxSize),
		factory: factory,
		maxSize: maxSize,
		sem:     make(chan struct{}, maxConcurrent),
	}
}

func (p *statePool) get() *lua.LState {
	// Acquire semaphore slot — blocks if at max concurrent VMs
	p.sem <- struct{}{}

	p.mu.Lock()
	if len(p.states) > 0 {
		n := len(p.states) - 1
		s := p.states[n]
		p.states = p.states[:n]
		p.mu.Unlock()
		return s
	}
	p.mu.Unlock()
	return p.factory()
}

func (p *statePool) put(s *lua.LState) {
	p.mu.Lock()
	if len(p.states) < p.maxSize {
		p.states = append(p.states, s)
		p.mu.Unlock()
	} else {
		p.mu.Unlock()
		s.Close()
	}
	// Release semaphore slot
	<-p.sem
}

func (p *statePool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.states {
		s.Close()
	}
	p.states = nil
}

// New creates a new Lua filter.
func New(config *Config) (*Filter, error) {
	if config == nil {
		return nil, fmt.Errorf("lua filter: config is required")
	}

	script := config.InlineScript
	if config.ScriptFile != "" {
		data, err := os.ReadFile(config.ScriptFile)
		if err != nil {
			return nil, fmt.Errorf("lua filter: reading script file: %w", err)
		}
		script = string(data)
	}

	if script == "" {
		return nil, fmt.Errorf("lua filter: either inline_script or script_file is required")
	}

	// Validate the script by running it in a temporary state
	testL := lua.NewState()
	if err := testL.DoString(script); err != nil {
		testL.Close()
		return nil, fmt.Errorf("lua filter: compiling script: %w", err)
	}
	testL.Close()

	poolSize := config.PoolSize
	if poolSize <= 0 {
		poolSize = 8
	}

	// Capture script for the factory closure
	scriptContent := script

	f := &Filter{
		config: config,
	}

	f.pool = newStatePool(poolSize, func() *lua.LState {
		L := lua.NewState(lua.Options{SkipOpenLibs: true})
		// Only open safe libraries — no filesystem, network, or process access
		for _, pair := range []struct {
			name string
			fn   lua.LGFunction
		}{
			{lua.BaseLibName, lua.OpenBase},
			{lua.TabLibName, lua.OpenTable},
			{lua.StringLibName, lua.OpenString},
			{lua.MathLibName, lua.OpenMath},
		} {
			L.Push(L.NewFunction(pair.fn))
			L.Push(lua.LString(pair.name))
			L.Call(1, 0)
		}
		L.DoString(scriptContent)
		return L
	})

	return f, nil
}

// NewFromConfig creates a Lua filter from a generic config map.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	cfg := &Config{}

	if s, ok := config["inline_script"].(string); ok {
		cfg.InlineScript = s
	}
	if s, ok := config["script_file"].(string); ok {
		cfg.ScriptFile = s
	}
	if n, ok := config["pool_size"].(float64); ok {
		cfg.PoolSize = int(n)
	}

	return New(cfg)
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "lua"
}

// OnRequest executes the Lua on_request function.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	L := f.pool.get()
	defer f.pool.put(L)

	// Set up the request table
	reqTable := buildRequestTable(L, reqCtx.Request)
	L.SetGlobal("request", reqTable)

	// Set up response table for direct responses
	respTable := L.NewTable()
	respTable.RawSetString("status", lua.LNumber(0))
	respTable.RawSetString("headers", L.NewTable())
	L.SetGlobal("response", respTable)

	// Call on_request if it exists
	fn := L.GetGlobal("on_request")
	if fn == lua.LNil {
		return types.FilterContinue
	}

	if err := L.CallByParam(lua.P{Fn: fn, NRet: 1, Protect: true}); err != nil {
		return types.FilterContinue
	}

	// Check return value (0 = continue, 1 = stop)
	ret := L.Get(-1)
	L.Pop(1)

	// Apply header modifications back to the request
	applyRequestHeaderMods(L, reqCtx.Request)

	if lv, ok := ret.(lua.LNumber); ok && int(lv) == 1 {
		// Build response from Lua
		status := int(lua.LVAsNumber(respTable.RawGetString("status")))
		if status == 0 {
			status = http.StatusForbidden
		}
		reqCtx.Response = &http.Response{
			StatusCode: status,
			Header:     extractLuaHeaders(L, respTable),
		}
		return types.FilterStop
	}

	return types.FilterContinue
}

// OnResponse executes the Lua on_response function.
func (f *Filter) OnResponse(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	L := f.pool.get()
	defer f.pool.put(L)

	if reqCtx.Response == nil {
		return types.FilterContinue
	}

	// Set up response table from upstream response
	respTable := L.NewTable()
	respTable.RawSetString("status", lua.LNumber(reqCtx.Response.StatusCode))
	headersTable := L.NewTable()
	for k, vv := range reqCtx.Response.Header {
		if len(vv) > 0 {
			headersTable.RawSetString(k, lua.LString(vv[0]))
		}
	}
	respTable.RawSetString("headers", headersTable)
	L.SetGlobal("response", respTable)

	// Call on_response if it exists
	fn := L.GetGlobal("on_response")
	if fn == lua.LNil {
		return types.FilterContinue
	}

	if err := L.CallByParam(lua.P{Fn: fn, NRet: 1, Protect: true}); err != nil {
		return types.FilterContinue
	}

	ret := L.Get(-1)
	L.Pop(1)

	// Apply header modifications back to the response
	applyResponseHeaderMods(L, reqCtx.Response)

	if lv, ok := ret.(lua.LNumber); ok && int(lv) == 1 {
		return types.FilterStop
	}

	return types.FilterContinue
}

// Close releases all pooled Lua states.
func (f *Filter) Close() {
	f.pool.close()
}

// buildRequestTable creates a Lua table from an HTTP request.
func buildRequestTable(L *lua.LState, req *http.Request) *lua.LTable {
	t := L.NewTable()
	t.RawSetString("method", lua.LString(req.Method))
	t.RawSetString("path", lua.LString(req.URL.Path))
	t.RawSetString("host", lua.LString(req.Host))
	t.RawSetString("query", lua.LString(req.URL.RawQuery))

	headers := L.NewTable()
	for k, vv := range req.Header {
		if len(vv) > 0 {
			headers.RawSetString(k, lua.LString(vv[0]))
		}
	}
	t.RawSetString("headers", headers)

	return t
}

// applyRequestHeaderMods applies Lua header modifications back to the request.
func applyRequestHeaderMods(L *lua.LState, req *http.Request) {
	reqTable := L.GetGlobal("request")
	if reqTable == lua.LNil {
		return
	}
	tbl, ok := reqTable.(*lua.LTable)
	if !ok {
		return
	}

	headers := tbl.RawGetString("headers")
	if headers == lua.LNil {
		return
	}
	hdrTbl, ok := headers.(*lua.LTable)
	if !ok {
		return
	}

	hdrTbl.ForEach(func(key, value lua.LValue) {
		if k, ok := key.(lua.LString); ok {
			req.Header.Set(string(k), value.String())
		}
	})
}

// applyResponseHeaderMods applies Lua header modifications back to the response.
func applyResponseHeaderMods(L *lua.LState, resp *http.Response) {
	respTable := L.GetGlobal("response")
	if respTable == lua.LNil {
		return
	}
	tbl, ok := respTable.(*lua.LTable)
	if !ok {
		return
	}

	// Apply status override
	status := tbl.RawGetString("status")
	if status != lua.LNil {
		if n, ok := status.(lua.LNumber); ok && int(n) > 0 {
			resp.StatusCode = int(n)
		}
	}

	// Apply header modifications
	headers := tbl.RawGetString("headers")
	if headers == lua.LNil {
		return
	}
	hdrTbl, ok := headers.(*lua.LTable)
	if !ok {
		return
	}

	hdrTbl.ForEach(func(key, value lua.LValue) {
		if k, ok := key.(lua.LString); ok {
			resp.Header.Set(string(k), value.String())
		}
	})
}

// extractLuaHeaders extracts headers from a Lua response table.
func extractLuaHeaders(L *lua.LState, respTable *lua.LTable) http.Header {
	h := make(http.Header)
	headers := respTable.RawGetString("headers")
	if headers == lua.LNil {
		return h
	}
	tbl, ok := headers.(*lua.LTable)
	if !ok {
		return h
	}
	tbl.ForEach(func(key, value lua.LValue) {
		if k, ok := key.(lua.LString); ok {
			h.Set(string(k), value.String())
		}
	})
	return h
}
