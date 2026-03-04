package lua

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestFilter_Name(t *testing.T) {
	f, err := New(&Config{InlineScript: "-- empty"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if f.Name() != "lua" {
		t.Errorf("expected lua, got %s", f.Name())
	}
}

func TestFilter_OnRequest_HeaderModification(t *testing.T) {
	script := `
function on_request()
    request.headers["X-Lua-Added"] = "hello"
    return 0
end
`
	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "GET",
		URL:    &url.URL{Path: "/test"},
		Host:   "example.com",
		Header: make(http.Header),
	}

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	if req.Header.Get("X-Lua-Added") != "hello" {
		t.Errorf("expected header X-Lua-Added=hello, got %q", req.Header.Get("X-Lua-Added"))
	}
}

func TestFilter_OnRequest_AbortWithStatus(t *testing.T) {
	script := `
function on_request()
    if request.path == "/blocked" then
        response.status = 403
        response.headers["X-Blocked-By"] = "lua"
        return 1
    end
    return 0
end
`
	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "GET",
		URL:    &url.URL{Path: "/blocked"},
		Host:   "example.com",
		Header: make(http.Header),
	}

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterStop {
		t.Error("expected FilterStop")
	}

	if reqCtx.Response == nil {
		t.Fatal("expected response to be set")
	}
	if reqCtx.Response.StatusCode != 403 {
		t.Errorf("expected 403, got %d", reqCtx.Response.StatusCode)
	}
}

func TestFilter_OnRequest_PassThrough(t *testing.T) {
	script := `
function on_request()
    return 0
end
`
	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "GET",
		URL:    &url.URL{Path: "/ok"},
		Host:   "example.com",
		Header: make(http.Header),
	}

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := f.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
}

func TestFilter_OnRequest_NoFunction(t *testing.T) {
	script := `-- no on_request function defined`

	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "GET",
		URL:    &url.URL{Path: "/test"},
		Host:   "example.com",
		Header: make(http.Header),
	}

	status := f.OnRequest(context.Background(), &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	})
	if status != types.FilterContinue {
		t.Error("expected FilterContinue when no on_request function")
	}
}

func TestFilter_OnResponse_HeaderModification(t *testing.T) {
	script := `
function on_response()
    response.headers["X-Powered-By"] = "lattice-lua"
    return 0
end
`
	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	resp := &http.Response{
		StatusCode: 200,
		Header:     make(http.Header),
	}

	reqCtx := &types.RequestContext{
		Response: resp,
		Metadata: make(map[string]any),
	}

	status := f.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}

	if resp.Header.Get("X-Powered-By") != "lattice-lua" {
		t.Errorf("expected header X-Powered-By=lattice-lua, got %q", resp.Header.Get("X-Powered-By"))
	}
}

func TestFilter_OnResponse_NilResponse(t *testing.T) {
	f, err := New(&Config{InlineScript: "-- empty"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	status := f.OnResponse(context.Background(), &types.RequestContext{
		Metadata: make(map[string]any),
	})
	if status != types.FilterContinue {
		t.Error("expected FilterContinue with nil response")
	}
}

func TestFilter_ScriptFile(t *testing.T) {
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "filter.lua")

	script := `
function on_request()
    request.headers["X-From-File"] = "yes"
    return 0
end
`
	if err := os.WriteFile(scriptPath, []byte(script), 0644); err != nil {
		t.Fatal(err)
	}

	f, err := New(&Config{ScriptFile: scriptPath})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "GET",
		URL:    &url.URL{Path: "/test"},
		Host:   "example.com",
		Header: make(http.Header),
	}

	status := f.OnRequest(context.Background(), &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	})
	if status != types.FilterContinue {
		t.Error("expected FilterContinue")
	}
	if req.Header.Get("X-From-File") != "yes" {
		t.Error("expected header from file-based script")
	}
}

func TestFilter_InvalidScript(t *testing.T) {
	_, err := New(&Config{InlineScript: "this is not valid lua @@@@"})
	if err == nil {
		t.Error("expected error for invalid Lua script")
	}
}

func TestFilter_NoConfig(t *testing.T) {
	_, err := New(nil)
	if err == nil {
		t.Error("expected error with nil config")
	}
}

func TestFilter_EmptyScript(t *testing.T) {
	_, err := New(&Config{})
	if err == nil {
		t.Error("expected error with empty script")
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"inline_script": `function on_request() return 0 end`,
		"pool_size":     float64(4),
	}

	f, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("NewFromConfig failed: %v", err)
	}
	if f.Name() != "lua" {
		t.Errorf("expected lua, got %s", f.Name())
	}
}

func TestFilter_ConcurrentAccess(t *testing.T) {
	script := `
function on_request()
    request.headers["X-Thread"] = "safe"
    return 0
end
`
	f, err := New(&Config{InlineScript: script, PoolSize: 4})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func() {
			req := &http.Request{
				Method: "GET",
				URL:    &url.URL{Path: "/concurrent"},
				Host:   "example.com",
				Header: make(http.Header),
			}
			f.OnRequest(context.Background(), &types.RequestContext{
				Request:  req,
				Metadata: make(map[string]any),
			})
			done <- true
		}()
	}
	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestFilter_RequestFields(t *testing.T) {
	script := `
function on_request()
    if request.method == "POST" and request.host == "api.example.com" then
        request.headers["X-Validated"] = "true"
    end
    return 0
end
`
	f, err := New(&Config{InlineScript: script})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer f.Close()

	req := &http.Request{
		Method: "POST",
		URL:    &url.URL{Path: "/api/data", RawQuery: "version=v2"},
		Host:   "api.example.com",
		Header: make(http.Header),
	}

	f.OnRequest(context.Background(), &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	})

	if req.Header.Get("X-Validated") != "true" {
		t.Error("expected X-Validated header to be set")
	}
}
