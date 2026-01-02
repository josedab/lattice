package header

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name:   "nil config uses defaults",
			config: nil,
		},
		{
			name: "custom config",
			config: &Config{
				RequestAdd:  map[string]string{"X-Custom": "value"},
				ResponseAdd: map[string]string{"X-Response": "resp-value"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := New(tt.config)
			if filter == nil {
				t.Fatal("expected non-nil filter")
			}
			if filter.Name() != "header" {
				t.Errorf("expected name 'header', got %s", filter.Name())
			}
		})
	}
}

func TestNewFromConfig(t *testing.T) {
	config := map[string]any{
		"request_add": map[string]any{
			"X-Custom": "value",
		},
		"response_add": map[string]any{
			"X-Response": "resp-value",
		},
		"request_remove":  []any{"X-Remove"},
		"response_remove": []any{"X-Remove-Resp"},
	}

	filter, err := NewFromConfig(config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	headerFilter := filter.(*Filter)
	if headerFilter.config.RequestAdd["X-Custom"] != "value" {
		t.Error("expected X-Custom header config")
	}
}

func TestFilter_OnRequest(t *testing.T) {
	filter := New(&Config{
		RequestAdd:    map[string]string{"X-Custom": "value"},
		RequestRemove: []string{"X-Remove"},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Header.Set("X-Remove", "should-be-removed")

	reqCtx := &types.RequestContext{
		Request:  req,
		Metadata: make(map[string]any),
	}

	status := filter.OnRequest(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if req.Header.Get("X-Custom") != "value" {
		t.Error("expected X-Custom header to be set")
	}

	if req.Header.Get("X-Remove") != "" {
		t.Error("expected X-Remove header to be removed")
	}
}

func TestFilter_OnResponse(t *testing.T) {
	filter := New(&Config{
		ResponseAdd:    map[string]string{"X-Response": "resp-value"},
		ResponseRemove: []string{"X-Remove-Resp"},
	})

	req := httptest.NewRequest("GET", "/test", nil)
	resp := &http.Response{
		Header: make(http.Header),
	}
	resp.Header.Set("X-Remove-Resp", "should-be-removed")

	reqCtx := &types.RequestContext{
		Request:  req,
		Response: resp,
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Errorf("expected FilterContinue, got %d", status)
	}

	if reqCtx.Response.Header.Get("X-Response") != "resp-value" {
		t.Error("expected X-Response header to be set")
	}

	if reqCtx.Response.Header.Get("X-Remove-Resp") != "" {
		t.Error("expected X-Remove-Resp header to be removed")
	}
}

func TestFilter_OnResponse_NilResponse(t *testing.T) {
	filter := New(&Config{
		ResponseAdd: map[string]string{"X-Response": "value"},
	})

	reqCtx := &types.RequestContext{
		Request:  httptest.NewRequest("GET", "/test", nil),
		Response: nil,
		Metadata: make(map[string]any),
	}

	status := filter.OnResponse(context.Background(), reqCtx)
	if status != types.FilterContinue {
		t.Error("expected FilterContinue when response is nil")
	}
}

func TestFilter_InjectionPrevention(t *testing.T) {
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
			filter := New(&Config{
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

func TestFilter_ResponseInjectionPrevention(t *testing.T) {
	// Test response header injection prevention
	filter := New(&Config{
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

func TestSanitizeHeaderValue(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"normal", "normal"},
		{"with\rnewline", "withnewline"},
		{"with\nnewline", "withnewline"},
		{"with\r\nboth", "withboth"},
		{"", ""},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := sanitizeHeaderValue(tt.input)
			if got != tt.want {
				t.Errorf("sanitizeHeaderValue(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestSanitizeHeaderName(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"X-Custom", "X-Custom"},
		{"X-Custom:Bad", "X-CustomBad"},
		{"X\r\nBad", "XBad"},
		{"", ""},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := sanitizeHeaderName(tt.input)
			if got != tt.want {
				t.Errorf("sanitizeHeaderName(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func BenchmarkFilter_OnRequest(b *testing.B) {
	filter := New(&Config{
		RequestAdd: map[string]string{
			"X-Request-ID":    "bench-request",
			"X-Forwarded-For": "127.0.0.1",
			"X-Real-IP":       "127.0.0.1",
		},
		ResponseAdd: map[string]string{
			"X-Response-Time": "10ms",
			"X-Served-By":     "bench-node",
		},
	})
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		reqCtx := &types.RequestContext{
			Request:  httptest.NewRequest("GET", "/test", nil),
			Response: &http.Response{Header: make(http.Header)},
			Metadata: make(map[string]any),
		}
		filter.OnRequest(ctx, reqCtx)
		filter.OnResponse(ctx, reqCtx)
	}
}
