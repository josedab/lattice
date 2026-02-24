// Package accesslog implements access logging filter for Lattice.
package accesslog

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter logs request and response details.
type Filter struct {
	config *Config
	writer io.Writer
	mu     sync.Mutex
}

// Config configures access logging.
type Config struct {
	// Output is where to write logs ("stdout", "stderr", or file path).
	Output string

	// Format is the log format ("json", "common", "combined", "custom").
	Format string

	// CustomFormat is a template for custom format.
	CustomFormat string

	// IncludeHeaders includes request/response headers.
	IncludeHeaders bool

	// HeadersToLog are specific headers to log (empty = all).
	HeadersToLog []string

	// ExcludeHeaders are headers to exclude from logging.
	ExcludeHeaders []string

	// IncludeQuery includes query parameters.
	IncludeQuery bool

	// IncludeBody includes request/response body (truncated).
	IncludeBody bool

	// MaxBodyBytes limits body size in logs.
	MaxBodyBytes int

	// SkipPaths are paths to skip logging.
	SkipPaths []string

	// SkipSuccessful skips logging for successful requests.
	SkipSuccessful bool

	// SuccessStatusCodes are codes considered successful.
	SuccessStatusCodes []int

	// FlushInterval for buffered writing.
	FlushInterval time.Duration
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Output:         "stdout",
		Format:         "json",
		IncludeHeaders: false,
		HeadersToLog: []string{
			"User-Agent",
			"X-Request-ID",
			"X-Forwarded-For",
		},
		ExcludeHeaders: []string{
			"Authorization",
			"Cookie",
			"Set-Cookie",
		},
		IncludeQuery:       true,
		IncludeBody:        false,
		MaxBodyBytes:       1024,
		SkipPaths:          []string{"/health", "/ready"},
		SkipSuccessful:     false,
		SuccessStatusCodes: []int{200, 201, 204, 301, 302, 304},
		FlushInterval:      time.Second,
	}
}

// Entry is a structured log entry.
type Entry struct {
	Timestamp       string            `json:"timestamp"`
	Method          string            `json:"method"`
	Path            string            `json:"path"`
	Query           string            `json:"query,omitempty"`
	StatusCode      int               `json:"status_code"`
	Duration        float64           `json:"duration_ms"`
	BytesSent       int64             `json:"bytes_sent"`
	BytesReceived   int64             `json:"bytes_received"`
	RemoteAddr      string            `json:"remote_addr"`
	Host            string            `json:"host"`
	Protocol        string            `json:"protocol"`
	RequestID       string            `json:"request_id,omitempty"`
	UserAgent       string            `json:"user_agent,omitempty"`
	Referer         string            `json:"referer,omitempty"`
	Upstream        string            `json:"upstream,omitempty"`
	UpstreamTime    float64           `json:"upstream_time_ms,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	ResponseHeaders map[string]string `json:"response_headers,omitempty"`
	Error           string            `json:"error,omitempty"`
}

// New creates a new access log filter.
func New(config *Config) *Filter {
	if config == nil {
		config = DefaultConfig()
	}

	var writer io.Writer
	switch config.Output {
	case "stdout", "":
		writer = os.Stdout
	case "stderr":
		writer = os.Stderr
	default:
		f, err := os.OpenFile(config.Output, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			writer = os.Stdout
		} else {
			writer = f
		}
	}

	return &Filter{
		config: config,
		writer: writer,
	}
}

// NewFromConfig creates an access log filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	ac := DefaultConfig()

	if output, ok := config["output"].(string); ok {
		ac.Output = output
	}
	if format, ok := config["format"].(string); ok {
		ac.Format = format
	}
	if cf, ok := config["custom_format"].(string); ok {
		ac.CustomFormat = cf
	}
	if ih, ok := config["include_headers"].(bool); ok {
		ac.IncludeHeaders = ih
	}
	if htl, ok := config["headers_to_log"].([]any); ok {
		ac.HeadersToLog = make([]string, 0, len(htl))
		for _, v := range htl {
			if s, ok := v.(string); ok {
				ac.HeadersToLog = append(ac.HeadersToLog, s)
			}
		}
	}
	if eh, ok := config["exclude_headers"].([]any); ok {
		ac.ExcludeHeaders = make([]string, 0, len(eh))
		for _, v := range eh {
			if s, ok := v.(string); ok {
				ac.ExcludeHeaders = append(ac.ExcludeHeaders, s)
			}
		}
	}
	if iq, ok := config["include_query"].(bool); ok {
		ac.IncludeQuery = iq
	}
	if sp, ok := config["skip_paths"].([]any); ok {
		ac.SkipPaths = make([]string, 0, len(sp))
		for _, v := range sp {
			if s, ok := v.(string); ok {
				ac.SkipPaths = append(ac.SkipPaths, s)
			}
		}
	}
	if ss, ok := config["skip_successful"].(bool); ok {
		ac.SkipSuccessful = ss
	}

	return New(ac), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "access_log"
}

// OnRequest records request start time.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	reqCtx.Metadata["access_log_start"] = time.Now()
	return types.FilterContinue
}

// OnResponse logs the request/response.
func (f *Filter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	for _, path := range f.config.SkipPaths {
		if strings.HasPrefix(reqCtx.Request.URL.Path, path) {
			return types.FilterContinue
		}
	}

	statusCode := 0
	if reqCtx.Response != nil {
		statusCode = reqCtx.Response.StatusCode
	}

	if f.config.SkipSuccessful {
		for _, code := range f.config.SuccessStatusCodes {
			if statusCode == code {
				return types.FilterContinue
			}
		}
	}

	var duration time.Duration
	if start, ok := reqCtx.Metadata["access_log_start"].(time.Time); ok {
		duration = time.Since(start)
	}

	entry := f.buildEntry(reqCtx, statusCode, duration)
	f.writeLog(entry)

	return types.FilterContinue
}

// buildEntry builds a log entry from the context.
func (f *Filter) buildEntry(ctx *types.RequestContext, statusCode int, duration time.Duration) *Entry {
	entry := &Entry{
		Timestamp:  time.Now().UTC().Format(time.RFC3339Nano),
		Method:     ctx.Request.Method,
		Path:       ctx.Request.URL.Path,
		StatusCode: statusCode,
		Duration:   float64(duration.Microseconds()) / 1000.0,
		RemoteAddr: ctx.Request.RemoteAddr,
		Host:       ctx.Request.Host,
		Protocol:   ctx.Request.Proto,
		UserAgent:  ctx.Request.UserAgent(),
		Referer:    ctx.Request.Referer(),
	}

	if f.config.IncludeQuery && ctx.Request.URL.RawQuery != "" {
		entry.Query = ctx.Request.URL.RawQuery
	}

	if id := ctx.Request.Header.Get("X-Request-Id"); id != "" {
		entry.RequestID = id
	} else if id, ok := ctx.Metadata["request_id"].(string); ok {
		entry.RequestID = id
	}

	if ctx.Upstream != nil {
		entry.Upstream = fmt.Sprintf("%s:%d", ctx.Upstream.Address, ctx.Upstream.Port)
	}

	if ctx.Response != nil {
		entry.BytesSent = ctx.Response.ContentLength
	}
	entry.BytesReceived = ctx.Request.ContentLength

	if err, ok := ctx.Metadata["error"].(error); ok {
		entry.Error = err.Error()
	}

	if f.config.IncludeHeaders {
		entry.Headers = f.extractHeaders(ctx.Request.Header)
		if ctx.Response != nil {
			entry.ResponseHeaders = f.extractHeaders(ctx.Response.Header)
		}
	}

	return entry
}

// extractHeaders extracts headers to log.
func (f *Filter) extractHeaders(headers map[string][]string) map[string]string {
	result := make(map[string]string)

	includeAll := len(f.config.HeadersToLog) == 0

	for name, values := range headers {
		excluded := false
		for _, ex := range f.config.ExcludeHeaders {
			if strings.EqualFold(name, ex) {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}

		if !includeAll {
			found := false
			for _, inc := range f.config.HeadersToLog {
				if strings.EqualFold(name, inc) {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}

		if len(values) > 0 {
			result[name] = values[0]
		}
	}

	return result
}

// writeLog writes a log entry.
func (f *Filter) writeLog(entry *Entry) {
	var line string

	switch f.config.Format {
	case "json":
		data, err := json.Marshal(entry)
		if err != nil {
			return
		}
		line = string(data)

	case "common":
		line = fmt.Sprintf("%s - - [%s] \"%s %s %s\" %d %d",
			entry.RemoteAddr,
			time.Now().Format("02/Jan/2006:15:04:05 -0700"),
			entry.Method,
			entry.Path,
			entry.Protocol,
			entry.StatusCode,
			entry.BytesSent,
		)

	case "combined":
		line = fmt.Sprintf("%s - - [%s] \"%s %s %s\" %d %d \"%s\" \"%s\"",
			entry.RemoteAddr,
			time.Now().Format("02/Jan/2006:15:04:05 -0700"),
			entry.Method,
			entry.Path,
			entry.Protocol,
			entry.StatusCode,
			entry.BytesSent,
			entry.Referer,
			entry.UserAgent,
		)

	case "custom":
		line = f.formatCustom(entry)

	default:
		data, _ := json.Marshal(entry)
		line = string(data)
	}

	f.mu.Lock()
	fmt.Fprintln(f.writer, line)
	f.mu.Unlock()
}

// formatCustom formats a log entry using the custom template.
func (f *Filter) formatCustom(entry *Entry) string {
	result := f.config.CustomFormat

	replacements := map[string]string{
		"$timestamp":     entry.Timestamp,
		"$method":        entry.Method,
		"$path":          entry.Path,
		"$query":         entry.Query,
		"$status":        fmt.Sprintf("%d", entry.StatusCode),
		"$duration":      fmt.Sprintf("%.3f", entry.Duration),
		"$bytes_sent":    fmt.Sprintf("%d", entry.BytesSent),
		"$bytes_recv":    fmt.Sprintf("%d", entry.BytesReceived),
		"$remote_addr":   entry.RemoteAddr,
		"$host":          entry.Host,
		"$protocol":      entry.Protocol,
		"$request_id":    entry.RequestID,
		"$user_agent":    entry.UserAgent,
		"$referer":       entry.Referer,
		"$upstream":      entry.Upstream,
		"$upstream_time": fmt.Sprintf("%.3f", entry.UpstreamTime),
		"$error":         entry.Error,
	}

	for placeholder, value := range replacements {
		result = strings.ReplaceAll(result, placeholder, value)
	}

	return result
}

// Close closes the log writer if it's a file.
func (f *Filter) Close() error {
	if closer, ok := f.writer.(io.Closer); ok {
		if f.writer != os.Stdout && f.writer != os.Stderr {
			return closer.Close()
		}
	}
	return nil
}
