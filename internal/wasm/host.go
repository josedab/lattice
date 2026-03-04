package wasm

import (
	"context"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/tetratelabs/wazero/api"
)

// contextKey is used to store request context in wazero context.
type contextKey struct{}

// sharedDataKey is used to store runtime-specific shared data in context.
type sharedDataKey struct{}

// PluginContext holds data accessible to Wasm plugins during execution.
type PluginContext struct {
	// Request data
	RequestMethod  string
	RequestPath    string
	RequestHeaders map[string]string
	RequestBody    []byte

	// Response data (can be modified by plugin)
	ResponseStatus  int
	ResponseHeaders map[string]string
	ResponseBody    []byte

	// Plugin configuration
	Config map[string]string

	// Results
	ShouldContinue bool

	// Logger for WASM plugin logs
	Logger *observability.Logger
}

// sharedData provides cross-request state storage for plugins.
type sharedData struct {
	data map[string][]byte
	mu   sync.RWMutex
}

// newSharedData creates a new shared data store.
func newSharedData() *sharedData {
	return &sharedData{
		data: make(map[string][]byte),
	}
}

// clear removes all data from the store.
func (sd *sharedData) clear() {
	sd.mu.Lock()
	sd.data = make(map[string][]byte)
	sd.mu.Unlock()
}

// sharedDataStore provides a global fallback for backward compatibility.
// New code should use runtime-specific shared data via context.
var sharedDataStore = newSharedData()

// WithSharedData adds a shared data store to the context.
func WithSharedData(ctx context.Context, sd *sharedData) context.Context {
	return context.WithValue(ctx, sharedDataKey{}, sd)
}

// getSharedData retrieves shared data from context, falling back to global if not found.
func getSharedData(ctx context.Context) *sharedData {
	if sd, ok := ctx.Value(sharedDataKey{}).(*sharedData); ok && sd != nil {
		return sd
	}
	// Fallback to global for backward compatibility
	return sharedDataStore
}

// WithPluginContext creates a context with plugin data.
func WithPluginContext(ctx context.Context, pc *PluginContext) context.Context {
	return context.WithValue(ctx, contextKey{}, pc)
}

// GetPluginContext retrieves plugin context from a context.
func GetPluginContext(ctx context.Context) *PluginContext {
	pc, _ := ctx.Value(contextKey{}).(*PluginContext)
	return pc
}

// readString reads a string from Wasm memory.
func readString(m api.Module, ptr, len uint32) string {
	if len == 0 {
		return ""
	}
	bytes, ok := m.Memory().Read(ptr, len)
	if !ok {
		return ""
	}
	return string(bytes)
}

// writeString writes a string to Wasm memory, returns bytes written.
func writeString(m api.Module, ptr, maxLen uint32, s string) uint32 {
	if len(s) == 0 {
		return 0
	}
	data := []byte(s)
	if uint32(len(data)) > maxLen {
		data = data[:maxLen]
	}
	if !m.Memory().Write(ptr, data) {
		return 0
	}
	return uint32(len(data))
}

// writeBytes writes bytes to Wasm memory, returns bytes written.
func writeBytes(m api.Module, ptr, maxLen uint32, data []byte) uint32 {
	if len(data) == 0 {
		return 0
	}
	if uint32(len(data)) > maxLen {
		data = data[:maxLen]
	}
	if !m.Memory().Write(ptr, data) {
		return 0
	}
	return uint32(len(data))
}

// Log levels for host logging
const (
	// LogLevelTrace is the most verbose log level.
	LogLevelTrace = 0
	// LogLevelDebug is the log level for debug messages.
	LogLevelDebug = 1
	// LogLevelInfo is the log level for informational messages.
	LogLevelInfo = 2
	// LogLevelWarn is the log level for warning messages.
	LogLevelWarn = 3
	// LogLevelError is the log level for error messages.
	LogLevelError = 4
)

// hostLog implements the log host function.
func hostLog(ctx context.Context, m api.Module, level, msgPtr, msgLen uint32) {
	msg := readString(m, msgPtr, msgLen)
	pc := GetPluginContext(ctx)

	// Use structured logging if available
	if pc != nil && pc.Logger != nil {
		fields := map[string]any{
			"source": "wasm",
			"msg":    msg,
		}
		switch level {
		case LogLevelTrace, LogLevelDebug:
			pc.Logger.Debug("[WASM] "+msg, fields)
		case LogLevelInfo:
			pc.Logger.Info("[WASM] "+msg, fields)
		case LogLevelWarn:
			pc.Logger.Warn("[WASM] "+msg, fields)
		case LogLevelError:
			pc.Logger.Error("[WASM] "+msg, fields)
		default:
			pc.Logger.Info("[WASM] "+msg, fields)
		}
		return
	}

	// Fallback to default logger if context doesn't have one
	logger := observability.NewLogger(observability.LevelInfo)
	fields := map[string]any{
		"source": "wasm",
	}
	switch level {
	case LogLevelTrace, LogLevelDebug:
		logger.Debug("[WASM] "+msg, fields)
	case LogLevelInfo:
		logger.Info("[WASM] "+msg, fields)
	case LogLevelWarn:
		logger.Warn("[WASM] "+msg, fields)
	case LogLevelError:
		logger.Error("[WASM] "+msg, fields)
	default:
		logger.Info("[WASM] "+msg, fields)
	}
}

// hostGetRequestHeader implements get_request_header host function.
func hostGetRequestHeader(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}

	key := readString(m, keyPtr, keyLen)
	val, ok := pc.RequestHeaders[key]
	if !ok {
		return 0
	}

	return writeString(m, valBufPtr, valBufLen, val)
}

// hostSetRequestHeader implements set_request_header host function.
func hostSetRequestHeader(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}

	key := readString(m, keyPtr, keyLen)
	val := readString(m, valPtr, valLen)

	if pc.RequestHeaders == nil {
		pc.RequestHeaders = make(map[string]string)
	}
	pc.RequestHeaders[key] = val
	return 1
}

// hostGetRequestPath implements get_request_path host function.
func hostGetRequestPath(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}
	return writeString(m, bufPtr, bufLen, pc.RequestPath)
}

// hostGetRequestMethod implements get_request_method host function.
func hostGetRequestMethod(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}
	return writeString(m, bufPtr, bufLen, pc.RequestMethod)
}

// hostSetResponseStatus implements set_response_status host function.
func hostSetResponseStatus(ctx context.Context, m api.Module, status uint32) {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return
	}
	pc.ResponseStatus = int(status)
}

// hostSetResponseHeader implements set_response_header host function.
func hostSetResponseHeader(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}

	key := readString(m, keyPtr, keyLen)
	val := readString(m, valPtr, valLen)

	if pc.ResponseHeaders == nil {
		pc.ResponseHeaders = make(map[string]string)
	}
	pc.ResponseHeaders[key] = val
	return 1
}

// hostGetResponseHeader implements get_response_header host function.
func hostGetResponseHeader(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}

	key := readString(m, keyPtr, keyLen)
	val, ok := pc.ResponseHeaders[key]
	if !ok {
		return 0
	}

	return writeString(m, valBufPtr, valBufLen, val)
}

// hostGetRequestBody implements get_request_body host function.
func hostGetRequestBody(ctx context.Context, m api.Module, bufPtr, bufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}
	return writeBytes(m, bufPtr, bufLen, pc.RequestBody)
}

// hostGetConfig implements get_config host function.
func hostGetConfig(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
	pc := GetPluginContext(ctx)
	if pc == nil {
		return 0
	}

	key := readString(m, keyPtr, keyLen)
	val, ok := pc.Config[key]
	if !ok {
		return 0
	}

	return writeString(m, valBufPtr, valBufLen, val)
}

// hostGetSharedData implements get_shared_data host function.
func hostGetSharedData(ctx context.Context, m api.Module, keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32 {
	key := readString(m, keyPtr, keyLen)
	sd := getSharedData(ctx)

	sd.mu.RLock()
	val, ok := sd.data[key]
	sd.mu.RUnlock()

	if !ok {
		return 0
	}

	return writeBytes(m, valBufPtr, valBufLen, val)
}

// hostSetSharedData implements set_shared_data host function.
func hostSetSharedData(ctx context.Context, m api.Module, keyPtr, keyLen, valPtr, valLen uint32) uint32 {
	key := readString(m, keyPtr, keyLen)
	val, ok := m.Memory().Read(valPtr, valLen)
	if !ok {
		return 0
	}

	// Make a copy since memory may change
	valCopy := make([]byte, len(val))
	copy(valCopy, val)

	sd := getSharedData(ctx)
	sd.mu.Lock()
	sd.data[key] = valCopy
	sd.mu.Unlock()

	return 1
}

// hostGetCurrentTimeMillis implements get_current_time_millis host function.
func hostGetCurrentTimeMillis(ctx context.Context, m api.Module) uint64 {
	return uint64(time.Now().UnixMilli())
}
