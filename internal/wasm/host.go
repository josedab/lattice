package wasm

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/tetratelabs/wazero/api"
)

// contextKey is used to store request context in wazero context.
type contextKey struct{}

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
}

// sharedDataStore provides cross-request state storage for plugins.
var sharedDataStore = &sharedData{
	data: make(map[string][]byte),
}

type sharedData struct {
	data map[string][]byte
	mu   sync.RWMutex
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
	LogLevelTrace = 0
	LogLevelDebug = 1
	LogLevelInfo  = 2
	LogLevelWarn  = 3
	LogLevelError = 4
)

// hostLog implements the log host function.
func hostLog(ctx context.Context, m api.Module, level, msgPtr, msgLen uint32) {
	msg := readString(m, msgPtr, msgLen)

	levelStr := "INFO"
	switch level {
	case LogLevelTrace:
		levelStr = "TRACE"
	case LogLevelDebug:
		levelStr = "DEBUG"
	case LogLevelInfo:
		levelStr = "INFO"
	case LogLevelWarn:
		levelStr = "WARN"
	case LogLevelError:
		levelStr = "ERROR"
	}

	log.Printf("[WASM][%s] %s", levelStr, msg)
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

	sharedDataStore.mu.RLock()
	val, ok := sharedDataStore.data[key]
	sharedDataStore.mu.RUnlock()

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

	sharedDataStore.mu.Lock()
	sharedDataStore.data[key] = valCopy
	sharedDataStore.mu.Unlock()

	return 1
}

// hostGetCurrentTimeMillis implements get_current_time_millis host function.
func hostGetCurrentTimeMillis(ctx context.Context, m api.Module) uint64 {
	return uint64(time.Now().UnixMilli())
}
