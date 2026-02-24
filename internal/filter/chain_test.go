package filter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/filter/header"
	"github.com/lattice-proxy/lattice/internal/filter/timeout"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// mockFilter for testing
type mockFilter struct {
	name         string
	onRequestFn  func(*types.RequestContext) types.FilterStatus
	onResponseFn func(*types.RequestContext) types.FilterStatus
}

func (f *mockFilter) Name() string { return f.name }

func (f *mockFilter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if f.onRequestFn != nil {
		return f.onRequestFn(reqCtx)
	}
	return types.FilterContinue
}

func (f *mockFilter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	if f.onResponseFn != nil {
		return f.onResponseFn(reqCtx)
	}
	return types.FilterContinue
}

func TestChain_ProcessRequest(t *testing.T) {
	callOrder := []string{}

	chain := NewChain(
		&mockFilter{
			name: "filter1",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter1")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter2",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter2")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter3",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter3")
				return types.FilterContinue
			},
		},
	)

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := chain.ProcessRequest(context.Background(), reqCtx)

	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	expected := []string{"filter1", "filter2", "filter3"}
	if len(callOrder) != len(expected) {
		t.Fatalf("expected %d calls, got %d", len(expected), len(callOrder))
	}

	for i, name := range callOrder {
		if name != expected[i] {
			t.Errorf("position %d: expected %s, got %s", i, expected[i], name)
		}
	}
}

func TestChain_ProcessRequestStop(t *testing.T) {
	callOrder := []string{}

	chain := NewChain(
		&mockFilter{
			name: "filter1",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter1")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter2",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter2")
				return types.FilterStop // Stop here
			},
		},
		&mockFilter{
			name: "filter3",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter3")
				return types.FilterContinue
			},
		},
	)

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	status := chain.ProcessRequest(context.Background(), reqCtx)

	if status != types.FilterStop {
		t.Errorf("expected FilterStop, got %d", status)
	}

	// filter3 should not be called
	expected := []string{"filter1", "filter2"}
	if len(callOrder) != len(expected) {
		t.Fatalf("expected %d calls, got %d", len(expected), len(callOrder))
	}
}

func TestChain_ProcessResponseReverseOrder(t *testing.T) {
	callOrder := []string{}

	chain := NewChain(
		&mockFilter{
			name: "filter1",
			onResponseFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter1")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter2",
			onResponseFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter2")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter3",
			onResponseFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter3")
				return types.FilterContinue
			},
		},
	)

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	chain.ProcessResponse(context.Background(), reqCtx)

	// Response filters run in reverse order
	expected := []string{"filter3", "filter2", "filter1"}
	if len(callOrder) != len(expected) {
		t.Fatalf("expected %d calls, got %d", len(expected), len(callOrder))
	}

	for i, name := range callOrder {
		if name != expected[i] {
			t.Errorf("position %d: expected %s, got %s", i, expected[i], name)
		}
	}
}

func TestChain_AddRemove(t *testing.T) {
	chain := NewChain()

	filter1 := &mockFilter{name: "filter1"}
	filter2 := &mockFilter{name: "filter2"}

	chain.Add(filter1)
	chain.Add(filter2)

	// Remove filter1
	removed := chain.Remove("filter1")
	if !removed {
		t.Error("expected filter1 to be removed")
	}

	// Try to remove non-existent
	removed = chain.Remove("non-existent")
	if removed {
		t.Error("expected false for non-existent filter")
	}
}

func TestChain_Insert(t *testing.T) {
	callOrder := []string{}

	chain := NewChain(
		&mockFilter{
			name: "filter1",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter1")
				return types.FilterContinue
			},
		},
		&mockFilter{
			name: "filter3",
			onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
				callOrder = append(callOrder, "filter3")
				return types.FilterContinue
			},
		},
	)

	// Insert at position 1
	chain.Insert(1, &mockFilter{
		name: "filter2",
		onRequestFn: func(ctx *types.RequestContext) types.FilterStatus {
			callOrder = append(callOrder, "filter2")
			return types.FilterContinue
		},
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Metadata: make(map[string]any),
	}

	chain.ProcessRequest(context.Background(), reqCtx)

	expected := []string{"filter1", "filter2", "filter3"}
	for i, name := range callOrder {
		if name != expected[i] {
			t.Errorf("position %d: expected %s, got %s", i, expected[i], name)
		}
	}
}

func TestTimeoutFilter(t *testing.T) {
	filter := timeout.New(&timeout.Config{Timeout: 100 * time.Millisecond})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	// Context should have deadline
	deadline, ok := reqCtx.Request.Context().Deadline()
	if !ok {
		t.Error("expected context to have deadline")
	}

	if time.Until(deadline) > 100*time.Millisecond {
		t.Error("deadline should be within 100ms")
	}
}

func TestHeaderFilter(t *testing.T) {
	filter := header.New(&header.Config{
		RequestAdd:  map[string]string{"X-Custom": "value"},
		ResponseAdd: map[string]string{"X-Response": "resp-value"},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	// Process request
	filter.OnRequest(context.Background(), reqCtx)

	if req.Header.Get("X-Custom") != "value" {
		t.Error("expected X-Custom header to be set")
	}

	// Process response
	reqCtx.Response = &http.Response{
		Header: make(http.Header),
	}
	filter.OnResponse(context.Background(), reqCtx)

	if reqCtx.Response.Header.Get("X-Response") != "resp-value" {
		t.Error("expected X-Response header to be set")
	}
}

func TestHeaderFilter_InjectionPrevention(t *testing.T) {
	tests := []struct {
		name        string
		headerName  string
		headerValue string
		wantName    string
		wantValue   string
	}{
		{
			name:        "normal header",
			headerName:  "X-Custom",
			headerValue: "safe-value",
			wantName:    "X-Custom",
			wantValue:   "safe-value",
		},
		{
			name:        "CRLF in value",
			headerName:  "X-Custom",
			headerValue: "value\r\nX-Injected: evil",
			wantName:    "X-Custom",
			wantValue:   "valueX-Injected: evil", // CRLF removed
		},
		{
			name:        "LF only in value",
			headerName:  "X-Custom",
			headerValue: "value\nX-Injected: evil",
			wantName:    "X-Custom",
			wantValue:   "valueX-Injected: evil", // LF removed
		},
		{
			name:        "CR only in value",
			headerName:  "X-Custom",
			headerValue: "value\rX-Injected: evil",
			wantName:    "X-Custom",
			wantValue:   "valueX-Injected: evil", // CR removed
		},
		{
			name:        "CRLF in name",
			headerName:  "X-Custom\r\nX-Injected",
			headerValue: "value",
			wantName:    "X-CustomX-Injected", // CRLF removed
			wantValue:   "value",
		},
		{
			name:        "colon in name",
			headerName:  "X-Custom:Injected",
			headerValue: "value",
			wantName:    "X-CustomInjected", // Colon removed
			wantValue:   "value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := header.New(&header.Config{
				RequestAdd: map[string]string{tt.headerName: tt.headerValue},
			})

			req := httptest.NewRequest("GET", "/test", nil)
			reqCtx := &types.RequestContext{
				Request:  req,
				Metadata: make(map[string]any),
			}

			filter.OnRequest(context.Background(), reqCtx)

			// Get the sanitized header
			got := req.Header.Get(tt.wantName)
			if got != tt.wantValue {
				t.Errorf("header value = %q, want %q", got, tt.wantValue)
			}
		})
	}
}

func TestHeaderFilter_ResponseInjectionPrevention(t *testing.T) {
	// Test response header injection prevention
	filter := header.New(&header.Config{
		ResponseAdd: map[string]string{"X-Response": "value\r\nSet-Cookie: evil=1"},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	reqCtx := &types.RequestContext{
		Request:  req,
		Response: &http.Response{Header: make(http.Header)},
		Metadata: make(map[string]any),
	}

	filter.OnResponse(context.Background(), reqCtx)

	// The CRLF should be stripped
	got := reqCtx.Response.Header.Get("X-Response")
	want := "valueSet-Cookie: evil=1" // CRLF removed
	if got != want {
		t.Errorf("response header value = %q, want %q", got, want)
	}

	// The injected cookie should NOT exist as a separate header
	if reqCtx.Response.Header.Get("Set-Cookie") != "" {
		t.Error("injected Set-Cookie header should not exist")
	}
}

func TestFilterManager(t *testing.T) {
	manager := NewManager()

	// Create a chain with built-in filters
	configs := []FilterConfig{
		{
			Type: "timeout",
			Config: map[string]any{
				"timeout": "5s",
			},
		},
		{
			Type: "header",
			Config: map[string]any{
				"request_add": map[string]any{
					"X-Proxy": "lattice",
				},
			},
		},
	}

	chain, err := manager.CreateChain("test-chain", configs)
	if err != nil {
		t.Fatalf("CreateChain failed: %v", err)
	}

	if chain == nil {
		t.Fatal("expected chain, got nil")
	}

	// Retrieve chain
	retrieved := manager.GetChain("test-chain")
	if retrieved == nil {
		t.Error("expected to retrieve chain")
	}
}

func TestChain_LenAndFilters(t *testing.T) {
	chain := NewChain(
		&mockFilter{name: "alpha"},
		&mockFilter{name: "beta"},
		&mockFilter{name: "gamma"},
	)

	if got := chain.Len(); got != 3 {
		t.Errorf("Len() = %d, want 3", got)
	}

	names := chain.Filters()
	want := []string{"alpha", "beta", "gamma"}
	if len(names) != len(want) {
		t.Fatalf("Filters() returned %d items, want %d", len(names), len(want))
	}
	for i, n := range names {
		if n != want[i] {
			t.Errorf("Filters()[%d] = %q, want %q", i, n, want[i])
		}
	}
}

func TestManager_ListChainsAndFactories(t *testing.T) {
	manager := NewManager()

	configs := []FilterConfig{
		{Type: "timeout", Config: map[string]any{"timeout": "5s"}},
	}
	_, err := manager.CreateChain("chain-a", configs)
	if err != nil {
		t.Fatalf("CreateChain failed: %v", err)
	}
	_, err = manager.CreateChain("chain-b", configs)
	if err != nil {
		t.Fatalf("CreateChain failed: %v", err)
	}

	chains := manager.ListChains()
	if len(chains) != 2 {
		t.Errorf("ListChains() returned %d chains, want 2", len(chains))
	}

	factories := manager.ListFactories()
	if len(factories) == 0 {
		t.Error("ListFactories() returned no factories, want built-in factories")
	}
}
