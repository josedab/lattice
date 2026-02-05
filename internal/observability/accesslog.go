// Package observability provides observability features.
package observability

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

// AccessLogger logs HTTP request/response information.
type AccessLogger struct {
	output io.Writer
	format AccessLogFormat
	mu     sync.Mutex
	fields []string
}

// AccessLogFormat defines the log output format.
type AccessLogFormat int

const (
	// AccessLogFormatJSON outputs logs as JSON.
	AccessLogFormatJSON AccessLogFormat = iota
	// AccessLogFormatCommon outputs logs in Common Log Format.
	AccessLogFormatCommon
	// AccessLogFormatCombined outputs logs in Combined Log Format.
	AccessLogFormatCombined
)

// AccessLogEntry represents a single access log entry.
type AccessLogEntry struct {
	Timestamp        time.Time         `json:"timestamp"`
	RequestID        string            `json:"request_id,omitempty"`
	Method           string            `json:"method"`
	Path             string            `json:"path"`
	Query            string            `json:"query,omitempty"`
	Protocol         string            `json:"protocol"`
	StatusCode       int               `json:"status_code"`
	BytesSent        int64             `json:"bytes_sent"`
	BytesReceived    int64             `json:"bytes_received"`
	Duration         time.Duration     `json:"duration_ms"`
	ClientIP         string            `json:"client_ip"`
	UserAgent        string            `json:"user_agent,omitempty"`
	Referer          string            `json:"referer,omitempty"`
	Host             string            `json:"host"`
	UpstreamCluster  string            `json:"upstream_cluster,omitempty"`
	UpstreamAddress  string            `json:"upstream_address,omitempty"`
	UpstreamDuration time.Duration     `json:"upstream_duration_ms,omitempty"`
	ResponseFlags    string            `json:"response_flags,omitempty"`
	RouteName        string            `json:"route_name,omitempty"`
	RequestHeaders   map[string]string `json:"request_headers,omitempty"`
	ResponseHeaders  map[string]string `json:"response_headers,omitempty"`
	TLSVersion       string            `json:"tls_version,omitempty"`
	TLSCipher        string            `json:"tls_cipher,omitempty"`
	SNIHostname      string            `json:"sni_hostname,omitempty"`
}

// AccessLogConfig configures the access logger.
type AccessLogConfig struct {
	// Output path (file path or "stdout"/"stderr")
	Output string

	// Format of the access log
	Format AccessLogFormat

	// Fields to include (empty means all)
	Fields []string

	// Whether to log request headers
	LogRequestHeaders bool

	// Whether to log response headers
	LogResponseHeaders bool

	// Headers to include (empty means all if LogRequestHeaders is true)
	RequestHeadersToLog []string

	// Headers to include (empty means all if LogResponseHeaders is true)
	ResponseHeadersToLog []string
}

// DefaultAccessLogConfig returns default access log configuration.
func DefaultAccessLogConfig() *AccessLogConfig {
	return &AccessLogConfig{
		Output: "stdout",
		Format: AccessLogFormatJSON,
	}
}

// NewAccessLogger creates a new access logger.
func NewAccessLogger(cfg *AccessLogConfig) (*AccessLogger, error) {
	if cfg == nil {
		cfg = DefaultAccessLogConfig()
	}

	var output io.Writer
	switch cfg.Output {
	case "", "stdout":
		output = os.Stdout
	case "stderr":
		output = os.Stderr
	default:
		f, err := os.OpenFile(cfg.Output, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return nil, fmt.Errorf("opening access log file: %w", err)
		}
		output = f
	}

	return &AccessLogger{
		output: output,
		format: cfg.Format,
		fields: cfg.Fields,
	}, nil
}

// Log logs an access log entry.
func (l *AccessLogger) Log(entry *AccessLogEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	var line string
	switch l.format {
	case AccessLogFormatJSON:
		line = l.formatJSON(entry)
	case AccessLogFormatCommon:
		line = l.formatCommon(entry)
	case AccessLogFormatCombined:
		line = l.formatCombined(entry)
	default:
		line = l.formatJSON(entry)
	}

	fmt.Fprintln(l.output, line)
}

// formatJSON formats the entry as JSON.
func (l *AccessLogger) formatJSON(entry *AccessLogEntry) string {
	// Create a map for selected fields if specified
	if len(l.fields) > 0 {
		selected := make(map[string]any)
		entryMap := l.entryToMap(entry)
		for _, field := range l.fields {
			if v, ok := entryMap[field]; ok {
				selected[field] = v
			}
		}
		data, _ := json.Marshal(selected)
		return string(data)
	}

	data, _ := json.Marshal(entry)
	return string(data)
}

// entryToMap converts an entry to a map for field selection.
func (l *AccessLogger) entryToMap(entry *AccessLogEntry) map[string]any {
	return map[string]any{
		"timestamp":            entry.Timestamp,
		"request_id":           entry.RequestID,
		"method":               entry.Method,
		"path":                 entry.Path,
		"query":                entry.Query,
		"protocol":             entry.Protocol,
		"status_code":          entry.StatusCode,
		"bytes_sent":           entry.BytesSent,
		"bytes_received":       entry.BytesReceived,
		"duration_ms":          entry.Duration.Milliseconds(),
		"client_ip":            entry.ClientIP,
		"user_agent":           entry.UserAgent,
		"referer":              entry.Referer,
		"host":                 entry.Host,
		"upstream_cluster":     entry.UpstreamCluster,
		"upstream_address":     entry.UpstreamAddress,
		"upstream_duration_ms": entry.UpstreamDuration.Milliseconds(),
		"response_flags":       entry.ResponseFlags,
		"route_name":           entry.RouteName,
	}
}

// formatCommon formats the entry in Common Log Format.
// Format: host ident authuser date request status bytes
func (l *AccessLogger) formatCommon(entry *AccessLogEntry) string {
	return fmt.Sprintf("%s - - [%s] \"%s %s %s\" %d %d",
		entry.ClientIP,
		entry.Timestamp.Format("02/Jan/2006:15:04:05 -0700"),
		entry.Method,
		entry.Path,
		entry.Protocol,
		entry.StatusCode,
		entry.BytesSent,
	)
}

// formatCombined formats the entry in Combined Log Format.
// Format: host ident authuser date request status bytes referer user_agent
func (l *AccessLogger) formatCombined(entry *AccessLogEntry) string {
	referer := entry.Referer
	if referer == "" {
		referer = "-"
	}
	userAgent := entry.UserAgent
	if userAgent == "" {
		userAgent = "-"
	}

	return fmt.Sprintf("%s - - [%s] \"%s %s %s\" %d %d \"%s\" \"%s\"",
		entry.ClientIP,
		entry.Timestamp.Format("02/Jan/2006:15:04:05 -0700"),
		entry.Method,
		entry.Path,
		entry.Protocol,
		entry.StatusCode,
		entry.BytesSent,
		referer,
		userAgent,
	)
}

// Close closes the access logger.
func (l *AccessLogger) Close() error {
	if closer, ok := l.output.(io.Closer); ok {
		if closer != os.Stdout && closer != os.Stderr {
			return closer.Close()
		}
	}
	return nil
}

// LogFromRequest creates an access log entry from an HTTP request.
func LogFromRequest(req *http.Request, statusCode int, bytesSent int64, duration time.Duration) *AccessLogEntry {
	clientIP := req.RemoteAddr
	if forwarded := req.Header.Get("X-Forwarded-For"); forwarded != "" {
		clientIP = forwarded
	}

	return &AccessLogEntry{
		Timestamp:     time.Now(),
		Method:        req.Method,
		Path:          req.URL.Path,
		Query:         req.URL.RawQuery,
		Protocol:      req.Proto,
		StatusCode:    statusCode,
		BytesSent:     bytesSent,
		BytesReceived: req.ContentLength,
		Duration:      duration,
		ClientIP:      clientIP,
		UserAgent:     req.UserAgent(),
		Referer:       req.Referer(),
		Host:          req.Host,
	}
}

// ResponseFlags constants for common response conditions.
const (
	ResponseFlagUpstreamConnectionFailure      = "UF"
	ResponseFlagUpstreamConnectionTerminated   = "UT"
	ResponseFlagUpstreamOverflow               = "UO"
	ResponseFlagNoHealthyUpstream              = "NR"
	ResponseFlagRateLimited                    = "RL"
	ResponseFlagDownstreamConnectionTerminated = "DC"
	ResponseFlagUpstreamRequestTimeout         = "UT"
	ResponseFlagLocalReset                     = "LR"
	ResponseFlagUpstreamRemoteReset            = "UR"
	ResponseFlagStreamIdleTimeout              = "SI"
	ResponseFlagDurationTimeout                = "DT"
	ResponseFlagRouteNotFound                  = "NR"
	ResponseFlagNoClusterFound                 = "NC"
	ResponseFlagDelayInjected                  = "DI"
	ResponseFlagFaultInjected                  = "FI"
)
