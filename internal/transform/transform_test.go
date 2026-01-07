package transform

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func TestNewTransformer(t *testing.T) {
	transformer := NewTransformer()
	if transformer == nil {
		t.Fatal("expected transformer to be created")
	}
	if transformer.transforms == nil {
		t.Error("expected transforms slice to be initialized")
	}
}

func TestAddTransform(t *testing.T) {
	transformer := NewTransformer()

	t.Run("valid header transform", func(t *testing.T) {
		err := transformer.AddTransform(&Transform{
			Name:    "add-header",
			Type:    TransformTypeHeader,
			Phase:   PhaseRequest,
			Enabled: true,
			Config: &HeaderTransformConfig{
				Add: map[string]string{"X-Custom": "value"},
			},
		})
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})

	t.Run("transform without name", func(t *testing.T) {
		err := transformer.AddTransform(&Transform{
			Type:   TransformTypeHeader,
			Config: &HeaderTransformConfig{},
		})
		if err == nil {
			t.Fatal("expected error for missing name")
		}
	})

	t.Run("transform without config", func(t *testing.T) {
		err := transformer.AddTransform(&Transform{
			Name: "no-config",
		})
		if err == nil {
			t.Fatal("expected error for missing config")
		}
	})

	t.Run("body transform without action", func(t *testing.T) {
		err := transformer.AddTransform(&Transform{
			Name:   "invalid-body",
			Type:   TransformTypeBody,
			Config: &BodyTransformConfig{},
		})
		if err == nil {
			t.Fatal("expected error for body transform without action")
		}
	})
}

func TestRemoveTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "test-transform",
		Type:    TransformTypeHeader,
		Config:  &HeaderTransformConfig{},
		Enabled: true,
	})

	t.Run("remove existing", func(t *testing.T) {
		removed := transformer.RemoveTransform("test-transform")
		if !removed {
			t.Error("expected transform to be removed")
		}
	})

	t.Run("remove non-existent", func(t *testing.T) {
		removed := transformer.RemoveTransform("non-existent")
		if removed {
			t.Error("expected false for non-existent transform")
		}
	})
}

func TestHeaderTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "header-transform",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &HeaderTransformConfig{
			Add:    map[string]string{"X-Added": "added-value"},
			Set:    map[string]string{"X-Set": "set-value"},
			Remove: []string{"X-Remove"},
			Rename: map[string]string{"X-Old": "X-New"},
			Copy:   map[string]string{"X-Source": "X-Copy"},
			Append: map[string]string{"X-Append": "-appended"},
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	req.Header.Set("X-Remove", "should-be-removed")
	req.Header.Set("X-Old", "old-value")
	req.Header.Set("X-Source", "source-value")
	req.Header.Set("X-Append", "original")

	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Check added header
	if req.Header.Get("X-Added") != "added-value" {
		t.Errorf("expected X-Added header, got %s", req.Header.Get("X-Added"))
	}

	// Check set header
	if req.Header.Get("X-Set") != "set-value" {
		t.Errorf("expected X-Set header, got %s", req.Header.Get("X-Set"))
	}

	// Check removed header
	if req.Header.Get("X-Remove") != "" {
		t.Error("expected X-Remove header to be removed")
	}

	// Check renamed header
	if req.Header.Get("X-New") != "old-value" {
		t.Errorf("expected X-New header with old value, got %s", req.Header.Get("X-New"))
	}
	if req.Header.Get("X-Old") != "" {
		t.Error("expected X-Old to be removed after rename")
	}

	// Check copied header
	if req.Header.Get("X-Copy") != "source-value" {
		t.Errorf("expected X-Copy header, got %s", req.Header.Get("X-Copy"))
	}

	// Check appended header
	if req.Header.Get("X-Append") != "original-appended" {
		t.Errorf("expected appended value, got %s", req.Header.Get("X-Append"))
	}
}

func TestURLTransform(t *testing.T) {
	tests := []struct {
		name        string
		config      *URLTransformConfig
		inputPath   string
		inputHost   string
		wantPath    string
		wantHost    string
	}{
		{
			name: "host rewrite",
			config: &URLTransformConfig{
				HostRewrite: "new-host.com",
			},
			inputPath: "/test",
			inputHost: "old-host.com",
			wantPath:  "/test",
			wantHost:  "new-host.com",
		},
		{
			name: "path rewrite",
			config: &URLTransformConfig{
				RewritePath: &PathRewrite{
					From: "/v1/",
					To:   "/v2/",
				},
			},
			inputPath: "/v1/users",
			wantPath:  "/v2/users",
		},
		{
			name: "prefix rewrite",
			config: &URLTransformConfig{
				PrefixRewrite: &PrefixRewrite{
					Prefix:      "/api",
					Replacement: "/internal",
				},
			},
			inputPath: "/api/users",
			wantPath:  "/internal/users",
		},
		{
			name: "regex rewrite",
			config: &URLTransformConfig{
				RegexRewrite: &RegexRewrite{
					Pattern:     "/users/([0-9]+)",
					Replacement: "/u/$1",
				},
			},
			inputPath: "/users/123",
			wantPath:  "/u/123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transformer := NewTransformer()
			transformer.AddTransform(&Transform{
				Name:    "url-transform",
				Type:    TransformTypeURL,
				Phase:   PhaseRequest,
				Enabled: true,
				Config:  tt.config,
			})

			req, _ := http.NewRequest("GET", "http://"+tt.inputHost+tt.inputPath, nil)
			if tt.inputHost == "" {
				req.URL.Host = "example.com"
				req.Host = "example.com"
			}

			err := transformer.TransformRequest(context.Background(), req)
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}

			if tt.wantPath != "" && req.URL.Path != tt.wantPath {
				t.Errorf("expected path %s, got %s", tt.wantPath, req.URL.Path)
			}
			if tt.wantHost != "" && req.Host != tt.wantHost {
				t.Errorf("expected host %s, got %s", tt.wantHost, req.Host)
			}
		})
	}
}

func TestQueryTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "query-transform",
		Type:    TransformTypeQuery,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &QueryTransformConfig{
			Add:    map[string]string{"added": "new-value"},
			Set:    map[string]string{"set": "set-value"},
			Remove: []string{"remove"},
			Rename: map[string]string{"old": "new"},
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test?remove=x&old=y&existing=z", nil)

	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	query := req.URL.Query()

	if query.Get("added") != "new-value" {
		t.Errorf("expected added param, got %s", query.Get("added"))
	}
	if query.Get("set") != "set-value" {
		t.Errorf("expected set param, got %s", query.Get("set"))
	}
	if query.Get("remove") != "" {
		t.Error("expected remove param to be removed")
	}
	if query.Get("new") != "y" {
		t.Errorf("expected renamed param, got %s", query.Get("new"))
	}
	if query.Get("old") != "" {
		t.Error("expected old param to be removed after rename")
	}
}

func TestBodyTransformReplace(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "body-replace",
		Type:    TransformTypeBody,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &BodyTransformConfig{
			Action:      "replace",
			ReplaceWith: `{"new": "body"}`,
			ContentType: "application/json",
		},
	})

	req, _ := http.NewRequest("POST", "http://example.com/test", strings.NewReader(`{"old": "body"}`))

	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	body, _ := io.ReadAll(req.Body)
	if string(body) != `{"new": "body"}` {
		t.Errorf("expected replaced body, got %s", string(body))
	}
	if req.Header.Get("Content-Type") != "application/json" {
		t.Errorf("expected content type to be set, got %s", req.Header.Get("Content-Type"))
	}
}

func TestBodyTransformJSONPath(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "body-jsonpath",
		Type:    TransformTypeBody,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &BodyTransformConfig{
			Action: "jsonpath",
			JSONPathOps: []JSONPathOp{
				{Path: "$.name", Operation: "set", Value: "new-name"},
				{Path: "$.removed", Operation: "delete"},
				{Path: "$.added", Operation: "add", Value: "added-value"},
			},
		},
	})

	req, _ := http.NewRequest("POST", "http://example.com/test",
		strings.NewReader(`{"name": "old-name", "removed": "will-be-removed"}`))

	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	body, _ := io.ReadAll(req.Body)
	if !strings.Contains(string(body), `"name":"new-name"`) {
		t.Errorf("expected name to be updated, got %s", string(body))
	}
	if strings.Contains(string(body), "removed") {
		t.Errorf("expected removed field to be deleted, got %s", string(body))
	}
	if !strings.Contains(string(body), `"added":"added-value"`) {
		t.Errorf("expected added field, got %s", string(body))
	}
}

func TestResponseHeaderTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "response-header",
		Type:    TransformTypeHeader,
		Phase:   PhaseResponse,
		Enabled: true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Response-Header": "added"},
		},
	})

	resp := &http.Response{
		StatusCode: 200,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("")),
	}

	err := transformer.TransformResponse(context.Background(), resp, nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if resp.Header.Get("X-Response-Header") != "added" {
		t.Errorf("expected response header, got %s", resp.Header.Get("X-Response-Header"))
	}
}

func TestStatusTransform(t *testing.T) {
	tests := []struct {
		name       string
		config     *StatusTransformConfig
		inputCode  int
		wantCode   int
	}{
		{
			name: "override status",
			config: &StatusTransformConfig{
				Override: 201,
			},
			inputCode: 200,
			wantCode:  201,
		},
		{
			name: "map status",
			config: &StatusTransformConfig{
				StatusMap: map[int]int{404: 200},
			},
			inputCode: 404,
			wantCode:  200,
		},
		{
			name: "no mapping for status",
			config: &StatusTransformConfig{
				StatusMap: map[int]int{404: 200},
			},
			inputCode: 500,
			wantCode:  500,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transformer := NewTransformer()
			transformer.AddTransform(&Transform{
				Name:    "status-transform",
				Type:    TransformTypeStatus,
				Phase:   PhaseResponse,
				Enabled: true,
				Config:  tt.config,
			})

			resp := &http.Response{
				StatusCode: tt.inputCode,
				Header:     http.Header{},
				Body:       io.NopCloser(strings.NewReader("")),
			}

			err := transformer.TransformResponse(context.Background(), resp, nil)
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}

			if resp.StatusCode != tt.wantCode {
				t.Errorf("expected status %d, got %d", tt.wantCode, resp.StatusCode)
			}
		})
	}
}

func TestCondition(t *testing.T) {
	tests := []struct {
		name      string
		condition *Condition
		method    string
		path      string
		headers   map[string]string
		want      bool
	}{
		{
			name: "method equals",
			condition: &Condition{
				Type:     "method",
				Operator: "equals",
				Value:    "POST",
			},
			method: "POST",
			want:   true,
		},
		{
			name: "path contains",
			condition: &Condition{
				Type:     "path",
				Operator: "contains",
				Value:    "/api/",
			},
			path: "/api/users",
			want: true,
		},
		{
			name: "header exists",
			condition: &Condition{
				Type:     "header",
				Name:     "Authorization",
				Operator: "exists",
			},
			headers: map[string]string{"Authorization": "Bearer token"},
			want:    true,
		},
		{
			name: "header not exists",
			condition: &Condition{
				Type:     "header",
				Name:     "X-Missing",
				Operator: "not_exists",
			},
			headers: map[string]string{},
			want:    true,
		},
		{
			name: "path starts with",
			condition: &Condition{
				Type:     "path",
				Operator: "starts_with",
				Value:    "/api",
			},
			path: "/api/users",
			want: true,
		},
		{
			name: "path ends with",
			condition: &Condition{
				Type:     "path",
				Operator: "ends_with",
				Value:    "/users",
			},
			path: "/api/users",
			want: true,
		},
		{
			name: "path matches regex",
			condition: &Condition{
				Type:     "path",
				Operator: "matches",
				Value:    "^/api/[0-9]+$",
			},
			path: "/api/123",
			want: true,
		},
		{
			name: "AND condition",
			condition: &Condition{
				And: []*Condition{
					{Type: "method", Operator: "equals", Value: "POST"},
					{Type: "path", Operator: "contains", Value: "/api"},
				},
			},
			method: "POST",
			path:   "/api/users",
			want:   true,
		},
		{
			name: "OR condition",
			condition: &Condition{
				Or: []*Condition{
					{Type: "method", Operator: "equals", Value: "GET"},
					{Type: "method", Operator: "equals", Value: "POST"},
				},
			},
			method: "POST",
			path:   "/test",
			want:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transformer := NewTransformer()
			transformer.AddTransform(&Transform{
				Name:      "conditional",
				Type:      TransformTypeHeader,
				Phase:     PhaseRequest,
				Enabled:   true,
				Condition: tt.condition,
				Config: &HeaderTransformConfig{
					Set: map[string]string{"X-Matched": "true"},
				},
			})

			req, _ := http.NewRequest(tt.method, "http://example.com"+tt.path, nil)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}

			transformer.TransformRequest(context.Background(), req)

			matched := req.Header.Get("X-Matched") == "true"
			if matched != tt.want {
				t.Errorf("expected match=%v, got match=%v", tt.want, matched)
			}
		})
	}
}

func TestTransformPriority(t *testing.T) {
	transformer := NewTransformer()

	// Add transforms in reverse priority order
	transformer.AddTransform(&Transform{
		Name:     "priority-3",
		Type:     TransformTypeHeader,
		Phase:    PhaseRequest,
		Priority: 3,
		Enabled:  true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Last": "3"},
		},
	})

	transformer.AddTransform(&Transform{
		Name:     "priority-1",
		Type:     TransformTypeHeader,
		Phase:    PhaseRequest,
		Priority: 1,
		Enabled:  true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-First": "1"},
		},
	})

	transformer.AddTransform(&Transform{
		Name:     "priority-2",
		Type:     TransformTypeHeader,
		Phase:    PhaseRequest,
		Priority: 2,
		Enabled:  true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Middle": "2"},
		},
	})

	transforms := transformer.GetTransforms()
	if transforms[0].Name != "priority-1" {
		t.Errorf("expected first transform to be priority-1, got %s", transforms[0].Name)
	}
	if transforms[1].Name != "priority-2" {
		t.Errorf("expected second transform to be priority-2, got %s", transforms[1].Name)
	}
	if transforms[2].Name != "priority-3" {
		t.Errorf("expected third transform to be priority-3, got %s", transforms[2].Name)
	}
}

func TestDisabledTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "disabled",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: false, // Disabled
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Should-Not-Appear": "value"},
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	transformer.TransformRequest(context.Background(), req)

	if req.Header.Get("X-Should-Not-Appear") != "" {
		t.Error("expected disabled transform not to be applied")
	}
}

func TestTransformChain(t *testing.T) {
	t1 := NewTransformer()
	t1.AddTransform(&Transform{
		Name:    "t1-header",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-T1": "value1"},
		},
	})

	t2 := NewTransformer()
	t2.AddTransform(&Transform{
		Name:    "t2-header",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-T2": "value2"},
		},
	})

	chain := NewTransformChain(t1, t2)

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	err := chain.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if req.Header.Get("X-T1") != "value1" {
		t.Error("expected X-T1 header from first transformer")
	}
	if req.Header.Get("X-T2") != "value2" {
		t.Error("expected X-T2 header from second transformer")
	}
}

func TestTemplateTransform(t *testing.T) {
	transformer := NewTransformer()
	err := transformer.AddTransform(&Transform{
		Name:    "template-transform",
		Type:    TransformTypeTemplate,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &TemplateTransformConfig{
			Template:     `method={{.method}},path={{.path}}`,
			OutputTarget: "header:X-Template-Result",
			InputSource:  "all",
		},
	})
	if err != nil {
		t.Fatalf("failed to add transform: %v", err)
	}

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	err = transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	result := req.Header.Get("X-Template-Result")
	if !strings.Contains(result, "method=GET") {
		t.Errorf("expected method in template result, got %s", result)
	}
	if !strings.Contains(result, "path=/test") {
		t.Errorf("expected path in template result, got %s", result)
	}
}

func TestTemplateTransformConfigValidation(t *testing.T) {
	config := &TemplateTransformConfig{}
	err := config.Validate()
	if err == nil {
		t.Error("expected error for empty template")
	}

	config.Template = "valid template"
	err = config.Validate()
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestBodyTransformNilBody(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "body-nil",
		Type:    TransformTypeBody,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &BodyTransformConfig{
			Action:      "replace",
			ReplaceWith: "new body",
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error for nil body, got %v", err)
	}
}

func TestResponseBodyTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "response-body",
		Type:    TransformTypeBody,
		Phase:   PhaseResponse,
		Enabled: true,
		Config: &BodyTransformConfig{
			Action:      "replace",
			ReplaceWith: `{"transformed": true}`,
		},
	})

	resp := &http.Response{
		StatusCode: 200,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`{"original": true}`)),
	}

	err := transformer.TransformResponse(context.Background(), resp, nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	body, _ := io.ReadAll(resp.Body)
	if string(body) != `{"transformed": true}` {
		t.Errorf("expected transformed body, got %s", string(body))
	}
}

func TestConditionStatusCode(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "status-condition",
		Type:    TransformTypeHeader,
		Phase:   PhaseResponse,
		Enabled: true,
		Condition: &Condition{
			Type:     "status",
			Operator: "equals",
			Value:    "500",
		},
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Error": "true"},
		},
	})

	t.Run("matching status", func(t *testing.T) {
		resp := &http.Response{
			StatusCode: 500,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("")),
		}
		req, _ := http.NewRequest("GET", "http://example.com/test", nil)

		transformer.TransformResponse(context.Background(), resp, req)

		if resp.Header.Get("X-Error") != "true" {
			t.Error("expected header to be set for status 500")
		}
	})

	t.Run("non-matching status", func(t *testing.T) {
		resp := &http.Response{
			StatusCode: 200,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("")),
		}
		req, _ := http.NewRequest("GET", "http://example.com/test", nil)

		transformer.TransformResponse(context.Background(), resp, req)

		if resp.Header.Get("X-Error") == "true" {
			t.Error("expected header not to be set for status 200")
		}
	})
}

func TestSchemeRewrite(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "scheme-transform",
		Type:    TransformTypeURL,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &URLTransformConfig{
			SchemeRewrite: "https",
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	transformer.TransformRequest(context.Background(), req)

	if req.URL.Scheme != "https" {
		t.Errorf("expected scheme https, got %s", req.URL.Scheme)
	}
}

func TestBodyTemplateTransform(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "body-template",
		Type:    TransformTypeBody,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &BodyTransformConfig{
			Action:   "template",
			Template: `{"wrapped": {{.}}}`,
		},
	})

	req, _ := http.NewRequest("POST", "http://example.com/test",
		bytes.NewReader([]byte(`"original"`)))

	err := transformer.TransformRequest(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	body, _ := io.ReadAll(req.Body)
	if !strings.Contains(string(body), "wrapped") {
		t.Errorf("expected wrapped body, got %s", string(body))
	}
}

func TestQueryCondition(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "query-condition",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Condition: &Condition{
			Type:     "query",
			Name:     "debug",
			Operator: "equals",
			Value:    "true",
		},
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Debug": "enabled"},
		},
	})

	t.Run("query matches", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/test?debug=true", nil)
		transformer.TransformRequest(context.Background(), req)
		if req.Header.Get("X-Debug") != "enabled" {
			t.Error("expected X-Debug header when query matches")
		}
	})

	t.Run("query doesn't match", func(t *testing.T) {
		req, _ := http.NewRequest("GET", "http://example.com/test?debug=false", nil)
		transformer.TransformRequest(context.Background(), req)
		if req.Header.Get("X-Debug") == "enabled" {
			t.Error("expected no X-Debug header when query doesn't match")
		}
	})
}

func TestInvalidURLRegex(t *testing.T) {
	transformer := NewTransformer()
	err := transformer.AddTransform(&Transform{
		Name:    "invalid-regex",
		Type:    TransformTypeURL,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &URLTransformConfig{
			RegexRewrite: &RegexRewrite{
				Pattern:     "[invalid(regex",
				Replacement: "/",
			},
		},
	})
	if err == nil {
		t.Error("expected error for invalid regex pattern")
	}
}

func TestInvalidConditionRegex(t *testing.T) {
	transformer := NewTransformer()
	err := transformer.AddTransform(&Transform{
		Name:    "invalid-condition-regex",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Condition: &Condition{
			Type:     "path",
			Operator: "matches",
			Value:    "[invalid(regex",
		},
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-Test": "value"},
		},
	})
	if err == nil {
		t.Error("expected error for invalid condition regex")
	}
}

func TestResponseHeaderCondition(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "response-header-condition",
		Type:    TransformTypeHeader,
		Phase:   PhaseResponse,
		Enabled: true,
		Condition: &Condition{
			Type:     "response_header",
			Name:     "Content-Type",
			Operator: "contains",
			Value:    "application/json",
		},
		Config: &HeaderTransformConfig{
			Set: map[string]string{"X-JSON-Response": "true"},
		},
	})

	resp := &http.Response{
		StatusCode: 200,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("")),
	}
	resp.Header.Set("Content-Type", "application/json; charset=utf-8")
	req, _ := http.NewRequest("GET", "http://example.com", nil)

	transformer.TransformResponse(context.Background(), resp, req)

	if resp.Header.Get("X-JSON-Response") != "true" {
		t.Error("expected header when condition matches")
	}
}

func TestAddHeaderOnlyIfNotExists(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "add-header",
		Type:    TransformTypeHeader,
		Phase:   PhaseRequest,
		Enabled: true,
		Config: &HeaderTransformConfig{
			Add: map[string]string{"X-Existing": "new-value"},
		},
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	req.Header.Set("X-Existing", "original-value")

	transformer.TransformRequest(context.Background(), req)

	// Add should not overwrite existing headers
	if req.Header.Get("X-Existing") != "original-value" {
		t.Errorf("expected original value to be preserved, got %s", req.Header.Get("X-Existing"))
	}
}

func TestInvalidConfigType(t *testing.T) {
	transformer := NewTransformer()
	transformer.AddTransform(&Transform{
		Name:    "wrong-config",
		Type:    TransformTypeURL, // Type says URL
		Phase:   PhaseRequest,
		Enabled: true,
		Config:  &StatusTransformConfig{}, // But config is Status
	})

	req, _ := http.NewRequest("GET", "http://example.com/test", nil)
	req.URL, _ = url.Parse("http://example.com/test")

	err := transformer.TransformRequest(context.Background(), req)
	if err == nil {
		t.Error("expected error for invalid config type")
	}
}
