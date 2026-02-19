package observability

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Logger provides structured logging.
type Logger struct {
	output io.Writer
	level  atomic.Int32
	fields map[string]any
	mu     sync.Mutex
}

// LogLevel represents log severity.
type LogLevel int

const (
	LevelDebug LogLevel = iota
	LevelInfo
	LevelWarn
	LevelError
)

func (l LogLevel) String() string {
	switch l {
	case LevelDebug:
		return "debug"
	case LevelInfo:
		return "info"
	case LevelWarn:
		return "warn"
	case LevelError:
		return "error"
	default:
		return "unknown"
	}
}

// LogEntry represents a log entry.
type LogEntry struct {
	Timestamp time.Time      `json:"timestamp"`
	Level     string         `json:"level"`
	Message   string         `json:"message"`
	Fields    map[string]any `json:"fields,omitempty"`
}

// NewLogger creates a new logger.
func NewLogger(level LogLevel) *Logger {
	l := &Logger{
		output: os.Stdout,
		fields: make(map[string]any),
	}
	l.level.Store(int32(level))
	return l
}

// SetLevel dynamically changes the log level.
func (l *Logger) SetLevel(level LogLevel) {
	l.level.Store(int32(level))
}

// GetLevel returns the current log level.
func (l *Logger) GetLevel() LogLevel {
	return LogLevel(l.level.Load())
}

// WithOutput sets the output writer.
func (l *Logger) WithOutput(w io.Writer) *Logger {
	nl := &Logger{
		output: w,
		fields: copyFields(l.fields),
	}
	nl.level.Store(l.level.Load())
	return nl
}

// WithFields returns a logger with additional fields.
func (l *Logger) WithFields(fields map[string]any) *Logger {
	newFields := copyFields(l.fields)
	for k, v := range fields {
		newFields[k] = v
	}
	nl := &Logger{
		output: l.output,
		fields: newFields,
	}
	nl.level.Store(l.level.Load())
	return nl
}

// WithField returns a logger with an additional field.
func (l *Logger) WithField(key string, value any) *Logger {
	return l.WithFields(map[string]any{key: value})
}

func copyFields(fields map[string]any) map[string]any {
	result := make(map[string]any, len(fields))
	for k, v := range fields {
		result[k] = v
	}
	return result
}

func (l *Logger) log(level LogLevel, msg string, fields map[string]any) {
	if level < LogLevel(l.level.Load()) {
		return
	}

	entry := LogEntry{
		Timestamp: time.Now().UTC(),
		Level:     level.String(),
		Message:   msg,
		Fields:    make(map[string]any),
	}

	// Copy base fields
	for k, v := range l.fields {
		entry.Fields[k] = v
	}

	// Add call-specific fields
	for k, v := range fields {
		entry.Fields[k] = v
	}

	if len(entry.Fields) == 0 {
		entry.Fields = nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	data, _ := json.Marshal(entry)
	fmt.Fprintln(l.output, string(data))
}

// Debug logs at debug level.
func (l *Logger) Debug(msg string, fields ...map[string]any) {
	var f map[string]any
	if len(fields) > 0 {
		f = fields[0]
	}
	l.log(LevelDebug, msg, f)
}

// Info logs at info level.
func (l *Logger) Info(msg string, fields ...map[string]any) {
	var f map[string]any
	if len(fields) > 0 {
		f = fields[0]
	}
	l.log(LevelInfo, msg, f)
}

// Warn logs at warn level.
func (l *Logger) Warn(msg string, fields ...map[string]any) {
	var f map[string]any
	if len(fields) > 0 {
		f = fields[0]
	}
	l.log(LevelWarn, msg, f)
}

// Error logs at error level.
func (l *Logger) Error(msg string, fields ...map[string]any) {
	var f map[string]any
	if len(fields) > 0 {
		f = fields[0]
	}
	l.log(LevelError, msg, f)
}

// LogRequest logs an HTTP request using the Logger with structured fields.
func (l *Logger) LogRequest(req *http.Request, statusCode int, responseSize int64, duration time.Duration, upstream string) {
	fields := map[string]any{
		"type":          "access",
		"method":        req.Method,
		"path":          req.URL.Path,
		"query":         req.URL.RawQuery,
		"host":          req.Host,
		"remote_addr":   req.RemoteAddr,
		"user_agent":    req.UserAgent(),
		"status":        statusCode,
		"response_size": responseSize,
		"duration_ms":   duration.Milliseconds(),
	}

	if upstream != "" {
		fields["upstream"] = upstream
	}

	if req.TLS != nil {
		fields["tls_version"] = req.TLS.Version
		fields["tls_cipher"] = req.TLS.CipherSuite
	}

	// Add trace ID if present
	if traceID := req.Header.Get("X-Request-ID"); traceID != "" {
		fields["trace_id"] = traceID
	}

	l.Info("request completed", fields)
}
