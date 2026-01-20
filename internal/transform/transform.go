// Package transform provides request and response transformation capabilities.
// It supports header manipulation, body transformation, URL rewriting, and
// custom transformation plugins.
package transform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"text/template"
)

// Common errors
var (
	ErrInvalidTransform    = errors.New("invalid transformation")
	ErrTransformFailed     = errors.New("transformation failed")
	ErrTemplateError       = errors.New("template execution error")
	ErrJSONPathError       = errors.New("JSON path error")
	ErrConditionNotMet     = errors.New("transformation condition not met")
)

// TransformType defines the type of transformation
type TransformType string

const (
	TransformTypeHeader   TransformType = "header"
	TransformTypeBody     TransformType = "body"
	TransformTypeURL      TransformType = "url"
	TransformTypeQuery    TransformType = "query"
	TransformTypeStatus   TransformType = "status"
	TransformTypeTemplate TransformType = "template"
)

// TransformPhase defines when transformation occurs
type TransformPhase string

const (
	PhaseRequest  TransformPhase = "request"
	PhaseResponse TransformPhase = "response"
)

// Transform defines a single transformation
type Transform struct {
	// Name identifies the transformation
	Name string

	// Type of transformation
	Type TransformType

	// Phase when to apply (request or response)
	Phase TransformPhase

	// Condition for applying the transformation (optional)
	Condition *Condition

	// Config is type-specific configuration
	Config TransformConfig

	// Priority for ordering (lower = earlier)
	Priority int

	// Enabled flag
	Enabled bool
}

// TransformConfig is the base interface for transform configurations
type TransformConfig interface {
	Validate() error
}

// HeaderTransformConfig configures header transformations
type HeaderTransformConfig struct {
	// Add headers
	Add map[string]string `json:"add,omitempty"`

	// Set headers (overwrite existing)
	Set map[string]string `json:"set,omitempty"`

	// Remove headers
	Remove []string `json:"remove,omitempty"`

	// Rename headers (old -> new)
	Rename map[string]string `json:"rename,omitempty"`

	// Copy headers (source -> dest)
	Copy map[string]string `json:"copy,omitempty"`

	// Append to existing headers
	Append map[string]string `json:"append,omitempty"`
}

func (c *HeaderTransformConfig) Validate() error {
	return nil
}

// BodyTransformConfig configures body transformations
type BodyTransformConfig struct {
	// Action: replace, patch, template, jsonpath
	Action string `json:"action"`

	// Template for template-based transformation
	Template string `json:"template,omitempty"`

	// JSONPath operations
	JSONPathOps []JSONPathOp `json:"jsonPathOps,omitempty"`

	// Replace with static content
	ReplaceWith string `json:"replaceWith,omitempty"`

	// ContentType to set
	ContentType string `json:"contentType,omitempty"`
}

func (c *BodyTransformConfig) Validate() error {
	if c.Action == "" {
		return errors.New("body transform action is required")
	}
	return nil
}

// JSONPathOp defines a JSON path operation
type JSONPathOp struct {
	Path      string      `json:"path"`
	Operation string      `json:"operation"` // set, delete, add
	Value     interface{} `json:"value,omitempty"`
}

// URLTransformConfig configures URL transformations
type URLTransformConfig struct {
	// RewritePath rewrites the request path
	RewritePath *PathRewrite `json:"rewritePath,omitempty"`

	// PrefixRewrite replaces path prefix
	PrefixRewrite *PrefixRewrite `json:"prefixRewrite,omitempty"`

	// RegexRewrite uses regex for path rewriting
	RegexRewrite *RegexRewrite `json:"regexRewrite,omitempty"`

	// HostRewrite rewrites the host
	HostRewrite string `json:"hostRewrite,omitempty"`

	// SchemeRewrite rewrites the scheme
	SchemeRewrite string `json:"schemeRewrite,omitempty"`
}

func (c *URLTransformConfig) Validate() error {
	return nil
}

// PathRewrite defines path rewriting
type PathRewrite struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// PrefixRewrite defines prefix rewriting
type PrefixRewrite struct {
	Prefix      string `json:"prefix"`
	Replacement string `json:"replacement"`
}

// RegexRewrite defines regex-based rewriting
type RegexRewrite struct {
	Pattern     string `json:"pattern"`
	Replacement string `json:"replacement"`
	compiled    *regexp.Regexp
}

// QueryTransformConfig configures query parameter transformations
type QueryTransformConfig struct {
	// Add query parameters
	Add map[string]string `json:"add,omitempty"`

	// Set query parameters (overwrite)
	Set map[string]string `json:"set,omitempty"`

	// Remove query parameters
	Remove []string `json:"remove,omitempty"`

	// Rename query parameters
	Rename map[string]string `json:"rename,omitempty"`
}

func (c *QueryTransformConfig) Validate() error {
	return nil
}

// StatusTransformConfig configures status code transformations
type StatusTransformConfig struct {
	// Map status codes
	StatusMap map[int]int `json:"statusMap,omitempty"`

	// Override to specific status
	Override int `json:"override,omitempty"`
}

func (c *StatusTransformConfig) Validate() error {
	return nil
}

// TemplateTransformConfig configures template-based transformations
type TemplateTransformConfig struct {
	// Template is the Go template string
	Template string `json:"template"`

	// OutputTarget: body, header:<name>
	OutputTarget string `json:"outputTarget"`

	// InputSource: body, headers, all
	InputSource string `json:"inputSource"`
}

func (c *TemplateTransformConfig) Validate() error {
	if c.Template == "" {
		return errors.New("template is required")
	}
	return nil
}

// Condition defines when a transformation is applied
type Condition struct {
	// Type: header, path, method, query, body, status
	Type string `json:"type"`

	// Name of the header/query param (for header/query types)
	Name string `json:"name,omitempty"`

	// Operator: equals, contains, matches, exists, not_exists
	Operator string `json:"operator"`

	// Value to compare against
	Value string `json:"value,omitempty"`

	// And combines conditions with AND
	And []*Condition `json:"and,omitempty"`

	// Or combines conditions with OR
	Or []*Condition `json:"or,omitempty"`

	compiled *regexp.Regexp
}

// Transformer applies transformations to requests and responses
type Transformer struct {
	transforms []*Transform
	templates  map[string]*template.Template
	mu         sync.RWMutex
}

// NewTransformer creates a new transformer
func NewTransformer() *Transformer {
	return &Transformer{
		transforms: make([]*Transform, 0),
		templates:  make(map[string]*template.Template),
	}
}

// AddTransform adds a transformation
func (t *Transformer) AddTransform(transform *Transform) error {
	if transform.Name == "" {
		return errors.New("transform name is required")
	}

	if transform.Config == nil {
		return errors.New("transform config is required")
	}

	if err := transform.Config.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

	// Compile regex for regex rewrite
	if urlConfig, ok := transform.Config.(*URLTransformConfig); ok {
		if urlConfig.RegexRewrite != nil {
			re, err := regexp.Compile(urlConfig.RegexRewrite.Pattern)
			if err != nil {
				return fmt.Errorf("invalid regex pattern: %w", err)
			}
			urlConfig.RegexRewrite.compiled = re
		}
	}

	// Compile template for template transforms
	if tplConfig, ok := transform.Config.(*TemplateTransformConfig); ok {
		tmpl, err := template.New(transform.Name).Parse(tplConfig.Template)
		if err != nil {
			return fmt.Errorf("invalid template: %w", err)
		}
		t.templates[transform.Name] = tmpl
	}

	// Compile condition regex if needed
	if transform.Condition != nil {
		if err := t.compileCondition(transform.Condition); err != nil {
			return err
		}
	}

	t.mu.Lock()
	t.transforms = append(t.transforms, transform)
	t.sortTransforms()
	t.mu.Unlock()

	return nil
}

func (t *Transformer) compileCondition(cond *Condition) error {
	if cond.Operator == "matches" && cond.Value != "" {
		re, err := regexp.Compile(cond.Value)
		if err != nil {
			return fmt.Errorf("invalid condition regex: %w", err)
		}
		cond.compiled = re
	}

	for _, c := range cond.And {
		if err := t.compileCondition(c); err != nil {
			return err
		}
	}

	for _, c := range cond.Or {
		if err := t.compileCondition(c); err != nil {
			return err
		}
	}

	return nil
}

func (t *Transformer) sortTransforms() {
	// Sort by priority (lower = earlier)
	for i := 0; i < len(t.transforms)-1; i++ {
		for j := i + 1; j < len(t.transforms); j++ {
			if t.transforms[j].Priority < t.transforms[i].Priority {
				t.transforms[i], t.transforms[j] = t.transforms[j], t.transforms[i]
			}
		}
	}
}

// RemoveTransform removes a transformation by name
func (t *Transformer) RemoveTransform(name string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, tr := range t.transforms {
		if tr.Name == name {
			t.transforms = append(t.transforms[:i], t.transforms[i+1:]...)
			delete(t.templates, name)
			return true
		}
	}
	return false
}

// TransformRequest applies request transformations
func (t *Transformer) TransformRequest(ctx context.Context, req *http.Request) error {
	t.mu.RLock()
	transforms := make([]*Transform, len(t.transforms))
	copy(transforms, t.transforms)
	t.mu.RUnlock()

	for _, tr := range transforms {
		if !tr.Enabled || tr.Phase != PhaseRequest {
			continue
		}

		// Check condition
		if tr.Condition != nil {
			match, err := t.evaluateCondition(tr.Condition, req, nil)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
		}

		// Apply transformation
		if err := t.applyRequestTransform(ctx, req, tr); err != nil {
			return fmt.Errorf("transform %s failed: %w", tr.Name, err)
		}
	}

	return nil
}

// TransformResponse applies response transformations
func (t *Transformer) TransformResponse(ctx context.Context, resp *http.Response, req *http.Request) error {
	t.mu.RLock()
	transforms := make([]*Transform, len(t.transforms))
	copy(transforms, t.transforms)
	t.mu.RUnlock()

	for _, tr := range transforms {
		if !tr.Enabled || tr.Phase != PhaseResponse {
			continue
		}

		// Check condition
		if tr.Condition != nil {
			match, err := t.evaluateCondition(tr.Condition, req, resp)
			if err != nil {
				return err
			}
			if !match {
				continue
			}
		}

		// Apply transformation
		if err := t.applyResponseTransform(ctx, resp, tr); err != nil {
			return fmt.Errorf("transform %s failed: %w", tr.Name, err)
		}
	}

	return nil
}

func (t *Transformer) evaluateCondition(cond *Condition, req *http.Request, resp *http.Response) (bool, error) {
	// Handle AND conditions
	if len(cond.And) > 0 {
		for _, c := range cond.And {
			match, err := t.evaluateCondition(c, req, resp)
			if err != nil {
				return false, err
			}
			if !match {
				return false, nil
			}
		}
		return true, nil
	}

	// Handle OR conditions
	if len(cond.Or) > 0 {
		for _, c := range cond.Or {
			match, err := t.evaluateCondition(c, req, resp)
			if err != nil {
				return false, err
			}
			if match {
				return true, nil
			}
		}
		return false, nil
	}

	// Evaluate single condition
	return t.evaluateSingleCondition(cond, req, resp)
}

func (t *Transformer) evaluateSingleCondition(cond *Condition, req *http.Request, resp *http.Response) (bool, error) {
	var value string

	switch cond.Type {
	case "header":
		if req != nil {
			value = req.Header.Get(cond.Name)
		}
	case "response_header":
		if resp != nil {
			value = resp.Header.Get(cond.Name)
		}
	case "path":
		if req != nil {
			value = req.URL.Path
		}
	case "method":
		if req != nil {
			value = req.Method
		}
	case "query":
		if req != nil {
			value = req.URL.Query().Get(cond.Name)
		}
	case "status":
		if resp != nil {
			value = fmt.Sprintf("%d", resp.StatusCode)
		}
	default:
		return false, fmt.Errorf("unknown condition type: %s", cond.Type)
	}

	switch cond.Operator {
	case "equals":
		return value == cond.Value, nil
	case "not_equals":
		return value != cond.Value, nil
	case "contains":
		return strings.Contains(value, cond.Value), nil
	case "starts_with":
		return strings.HasPrefix(value, cond.Value), nil
	case "ends_with":
		return strings.HasSuffix(value, cond.Value), nil
	case "matches":
		if cond.compiled != nil {
			return cond.compiled.MatchString(value), nil
		}
		return false, nil
	case "exists":
		return value != "", nil
	case "not_exists":
		return value == "", nil
	default:
		return false, fmt.Errorf("unknown operator: %s", cond.Operator)
	}
}

func (t *Transformer) applyRequestTransform(ctx context.Context, req *http.Request, tr *Transform) error {
	switch config := tr.Config.(type) {
	case *HeaderTransformConfig:
		return t.transformHeaders(req.Header, config)
	case *URLTransformConfig:
		return t.transformURL(req, config)
	case *QueryTransformConfig:
		return t.transformQuery(req, config)
	case *BodyTransformConfig:
		return t.transformRequestBody(req, config)
	case *TemplateTransformConfig:
		return t.applyTemplate(ctx, req, nil, tr.Name, config)
	default:
		return ErrInvalidTransform
	}
}

func (t *Transformer) applyResponseTransform(ctx context.Context, resp *http.Response, tr *Transform) error {
	switch config := tr.Config.(type) {
	case *HeaderTransformConfig:
		return t.transformHeaders(resp.Header, config)
	case *StatusTransformConfig:
		return t.transformStatus(resp, config)
	case *BodyTransformConfig:
		return t.transformResponseBody(resp, config)
	case *TemplateTransformConfig:
		return t.applyTemplate(ctx, resp.Request, resp, tr.Name, config)
	default:
		return ErrInvalidTransform
	}
}

func (t *Transformer) transformHeaders(headers http.Header, config *HeaderTransformConfig) error {
	// Remove headers first
	for _, name := range config.Remove {
		headers.Del(name)
	}

	// Rename headers
	for old, new := range config.Rename {
		if value := headers.Get(old); value != "" {
			headers.Del(old)
			headers.Set(new, value)
		}
	}

	// Copy headers
	for src, dst := range config.Copy {
		if value := headers.Get(src); value != "" {
			headers.Set(dst, value)
		}
	}

	// Add headers (only if not exists)
	for name, value := range config.Add {
		if headers.Get(name) == "" {
			headers.Set(name, value)
		}
	}

	// Set headers (overwrite)
	for name, value := range config.Set {
		headers.Set(name, value)
	}

	// Append to headers
	for name, value := range config.Append {
		existing := headers.Get(name)
		if existing != "" {
			headers.Set(name, existing+value)
		} else {
			headers.Set(name, value)
		}
	}

	return nil
}

func (t *Transformer) transformURL(req *http.Request, config *URLTransformConfig) error {
	// Host rewrite
	if config.HostRewrite != "" {
		req.Host = config.HostRewrite
		req.URL.Host = config.HostRewrite
	}

	// Scheme rewrite
	if config.SchemeRewrite != "" {
		req.URL.Scheme = config.SchemeRewrite
	}

	// Path rewrite
	if config.RewritePath != nil {
		req.URL.Path = strings.Replace(req.URL.Path, config.RewritePath.From, config.RewritePath.To, 1)
	}

	// Prefix rewrite
	if config.PrefixRewrite != nil {
		if strings.HasPrefix(req.URL.Path, config.PrefixRewrite.Prefix) {
			req.URL.Path = config.PrefixRewrite.Replacement + strings.TrimPrefix(req.URL.Path, config.PrefixRewrite.Prefix)
		}
	}

	// Regex rewrite
	if config.RegexRewrite != nil && config.RegexRewrite.compiled != nil {
		req.URL.Path = config.RegexRewrite.compiled.ReplaceAllString(req.URL.Path, config.RegexRewrite.Replacement)
	}

	return nil
}

func (t *Transformer) transformQuery(req *http.Request, config *QueryTransformConfig) error {
	query := req.URL.Query()

	// Remove query params
	for _, name := range config.Remove {
		query.Del(name)
	}

	// Rename query params
	for old, new := range config.Rename {
		if value := query.Get(old); value != "" {
			query.Del(old)
			query.Set(new, value)
		}
	}

	// Add query params (only if not exists)
	for name, value := range config.Add {
		if query.Get(name) == "" {
			query.Set(name, value)
		}
	}

	// Set query params (overwrite)
	for name, value := range config.Set {
		query.Set(name, value)
	}

	req.URL.RawQuery = query.Encode()
	return nil
}

func (t *Transformer) transformRequestBody(req *http.Request, config *BodyTransformConfig) error {
	if req.Body == nil {
		return nil
	}

	body, err := io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return err
	}
	req.Body.Close()

	var newBody []byte

	switch config.Action {
	case "replace":
		newBody = []byte(config.ReplaceWith)
	case "template":
		// Template transformation
		var data interface{}
		if err := json.Unmarshal(body, &data); err != nil {
			data = string(body)
		}
		tmpl, err := template.New("body").Parse(config.Template)
		if err != nil {
			return err
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return err
		}
		newBody = buf.Bytes()
	case "jsonpath":
		newBody, err = t.applyJSONPathOps(body, config.JSONPathOps)
		if err != nil {
			return err
		}
	default:
		newBody = body
	}

	req.Body = io.NopCloser(bytes.NewReader(newBody))
	req.ContentLength = int64(len(newBody))

	if config.ContentType != "" {
		req.Header.Set("Content-Type", config.ContentType)
	}

	return nil
}

func (t *Transformer) transformResponseBody(resp *http.Response, config *BodyTransformConfig) error {
	if resp.Body == nil {
		return nil
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return err
	}
	resp.Body.Close()

	var newBody []byte

	switch config.Action {
	case "replace":
		newBody = []byte(config.ReplaceWith)
	case "template":
		var data interface{}
		if err := json.Unmarshal(body, &data); err != nil {
			data = string(body)
		}
		tmpl, err := template.New("body").Parse(config.Template)
		if err != nil {
			return err
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return err
		}
		newBody = buf.Bytes()
	case "jsonpath":
		newBody, err = t.applyJSONPathOps(body, config.JSONPathOps)
		if err != nil {
			return err
		}
	default:
		newBody = body
	}

	resp.Body = io.NopCloser(bytes.NewReader(newBody))
	resp.ContentLength = int64(len(newBody))

	if config.ContentType != "" {
		resp.Header.Set("Content-Type", config.ContentType)
	}

	return nil
}

func (t *Transformer) applyJSONPathOps(body []byte, ops []JSONPathOp) ([]byte, error) {
	var data map[string]interface{}
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}

	for _, op := range ops {
		switch op.Operation {
		case "set":
			if err := setJSONPath(data, op.Path, op.Value); err != nil {
				return nil, err
			}
		case "delete":
			deleteJSONPath(data, op.Path)
		case "add":
			if err := addJSONPath(data, op.Path, op.Value); err != nil {
				return nil, err
			}
		}
	}

	return json.Marshal(data)
}

func setJSONPath(data map[string]interface{}, path string, value interface{}) error {
	parts := strings.Split(strings.TrimPrefix(path, "$."), ".")
	current := data

	for i, part := range parts {
		if i == len(parts)-1 {
			current[part] = value
			return nil
		}

		if next, ok := current[part].(map[string]interface{}); ok {
			current = next
		} else {
			newMap := make(map[string]interface{})
			current[part] = newMap
			current = newMap
		}
	}

	return nil
}

func deleteJSONPath(data map[string]interface{}, path string) {
	parts := strings.Split(strings.TrimPrefix(path, "$."), ".")
	current := data

	for i, part := range parts {
		if i == len(parts)-1 {
			delete(current, part)
			return
		}

		if next, ok := current[part].(map[string]interface{}); ok {
			current = next
		} else {
			return
		}
	}
}

func addJSONPath(data map[string]interface{}, path string, value interface{}) error {
	parts := strings.Split(strings.TrimPrefix(path, "$."), ".")
	current := data

	for i, part := range parts {
		if i == len(parts)-1 {
			if existing, ok := current[part]; ok {
				// If array, append
				if arr, ok := existing.([]interface{}); ok {
					current[part] = append(arr, value)
					return nil
				}
				// Otherwise create array
				current[part] = []interface{}{existing, value}
			} else {
				current[part] = value
			}
			return nil
		}

		if next, ok := current[part].(map[string]interface{}); ok {
			current = next
		} else {
			newMap := make(map[string]interface{})
			current[part] = newMap
			current = newMap
		}
	}

	return nil
}

func (t *Transformer) transformStatus(resp *http.Response, config *StatusTransformConfig) error {
	if config.Override > 0 {
		resp.StatusCode = config.Override
		resp.Status = http.StatusText(config.Override)
		return nil
	}

	if newStatus, ok := config.StatusMap[resp.StatusCode]; ok {
		resp.StatusCode = newStatus
		resp.Status = http.StatusText(newStatus)
	}

	return nil
}

func (t *Transformer) applyTemplate(ctx context.Context, req *http.Request, resp *http.Response, name string, config *TemplateTransformConfig) error {
	tmpl, ok := t.templates[name]
	if !ok {
		return fmt.Errorf("template %s not found", name)
	}

	// Build template data
	data := make(map[string]interface{})

	switch config.InputSource {
	case "headers":
		headers := make(map[string]string)
		if req != nil {
			for k, v := range req.Header {
				if len(v) > 0 {
					headers[k] = v[0]
				}
			}
		}
		data["headers"] = headers
	case "body":
		if req != nil && req.Body != nil {
			body, _ := io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
			req.Body = io.NopCloser(bytes.NewReader(body))
			var jsonData interface{}
			if err := json.Unmarshal(body, &jsonData); err != nil {
				data["body"] = string(body)
			} else {
				data["body"] = jsonData
			}
		}
	case "all":
		data["method"] = ""
		data["path"] = ""
		data["query"] = make(map[string]string)
		data["headers"] = make(map[string]string)
		if req != nil {
			data["method"] = req.Method
			data["path"] = req.URL.Path
			query := make(map[string]string)
			for k, v := range req.URL.Query() {
				if len(v) > 0 {
					query[k] = v[0]
				}
			}
			data["query"] = query
			headers := make(map[string]string)
			for k, v := range req.Header {
				if len(v) > 0 {
					headers[k] = v[0]
				}
			}
			data["headers"] = headers
		}
		if resp != nil {
			data["status"] = resp.StatusCode
		}
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return fmt.Errorf("%w: %v", ErrTemplateError, err)
	}

	output := buf.Bytes()

	// Apply to target
	switch {
	case config.OutputTarget == "body":
		if resp != nil {
			resp.Body = io.NopCloser(bytes.NewReader(output))
			resp.ContentLength = int64(len(output))
		}
	case strings.HasPrefix(config.OutputTarget, "header:"):
		headerName := strings.TrimPrefix(config.OutputTarget, "header:")
		if resp != nil {
			resp.Header.Set(headerName, string(output))
		} else if req != nil {
			req.Header.Set(headerName, string(output))
		}
	}

	return nil
}

// GetTransforms returns all transforms
func (t *Transformer) GetTransforms() []*Transform {
	t.mu.RLock()
	defer t.mu.RUnlock()

	result := make([]*Transform, len(t.transforms))
	copy(result, t.transforms)
	return result
}

// TransformChain chains multiple transformers
type TransformChain struct {
	transformers []*Transformer
}

// NewTransformChain creates a new transform chain
func NewTransformChain(transformers ...*Transformer) *TransformChain {
	return &TransformChain{
		transformers: transformers,
	}
}

// TransformRequest applies all transformers to a request
func (c *TransformChain) TransformRequest(ctx context.Context, req *http.Request) error {
	for _, t := range c.transformers {
		if err := t.TransformRequest(ctx, req); err != nil {
			return err
		}
	}
	return nil
}

// TransformResponse applies all transformers to a response
func (c *TransformChain) TransformResponse(ctx context.Context, resp *http.Response, req *http.Request) error {
	for _, t := range c.transformers {
		if err := t.TransformResponse(ctx, resp, req); err != nil {
			return err
		}
	}
	return nil
}
