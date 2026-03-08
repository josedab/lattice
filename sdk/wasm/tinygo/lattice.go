// Package lattice provides the TinyGo SDK for writing Lattice Wasm plugins.
//
// Plugins implement on_request and/or on_response exported functions:
//
//	//export on_request
//	func onRequest() int32 {
//	    method := lattice.GetRequestMethod()
//	    if method == "DELETE" {
//	        lattice.SetResponseStatus(403)
//	        return lattice.FilterStop
//	    }
//	    return lattice.FilterContinue
//	}
//
// Build with: tinygo build -o plugin.wasm -target wasi -no-debug .
//
//go:build tinygo || wasm

package lattice

import "unsafe"

// Filter return codes.
const (
	FilterContinue int32 = 0
	FilterStop     int32 = 1
)

// Log levels.
const (
	LevelTrace int32 = 0
	LevelDebug int32 = 1
	LevelInfo  int32 = 2
	LevelWarn  int32 = 3
	LevelError int32 = 4
)

// bufferSize is the max size for data exchange with the host.
const bufferSize = 4096

// Shared buffer for reading data from host functions.
var buf [bufferSize]byte

// ---- Host function imports (provided by Lattice runtime) ----

//go:wasmimport lattice log
func hostLog(level int32, msgPtr, msgLen uint32)

//go:wasmimport lattice get_request_method
func hostGetRequestMethod(bufPtr, bufLen uint32) uint32

//go:wasmimport lattice get_request_path
func hostGetRequestPath(bufPtr, bufLen uint32) uint32

//go:wasmimport lattice get_request_header
func hostGetRequestHeader(keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32

//go:wasmimport lattice set_request_header
func hostSetRequestHeader(keyPtr, keyLen, valPtr, valLen uint32) uint32

//go:wasmimport lattice set_response_status
func hostSetResponseStatus(status uint32)

//go:wasmimport lattice set_response_header
func hostSetResponseHeader(keyPtr, keyLen, valPtr, valLen uint32) uint32

//go:wasmimport lattice get_shared_data
func hostGetSharedData(keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32

//go:wasmimport lattice set_shared_data
func hostSetSharedData(keyPtr, keyLen, valPtr, valLen uint32) uint32

//go:wasmimport lattice get_config
func hostGetConfig(bufPtr, bufLen uint32) uint32

//go:wasmimport lattice get_response_header
func hostGetResponseHeader(keyPtr, keyLen, valBufPtr, valBufLen uint32) uint32

//go:wasmimport lattice get_request_body
func hostGetRequestBody(bufPtr, bufLen uint32) uint32

//go:wasmimport lattice get_current_time_millis
func hostGetCurrentTimeMillis() uint64

// ---- Public API ----

// Log writes a log message at the given level.
func Log(level int32, msg string) {
	ptr, l := stringToPtr(msg)
	hostLog(level, ptr, l)
}

// LogInfo logs an informational message.
func LogInfo(msg string) { Log(LevelInfo, msg) }

// LogDebug logs a debug message.
func LogDebug(msg string) { Log(LevelDebug, msg) }

// LogWarn logs a warning message.
func LogWarn(msg string) { Log(LevelWarn, msg) }

// LogError logs an error message.
func LogError(msg string) { Log(LevelError, msg) }

// GetRequestMethod returns the HTTP method of the current request.
func GetRequestMethod() string {
	n := hostGetRequestMethod(ptrOf(&buf[0]), bufferSize)
	return string(buf[:n])
}

// GetRequestPath returns the path of the current request.
func GetRequestPath() string {
	n := hostGetRequestPath(ptrOf(&buf[0]), bufferSize)
	return string(buf[:n])
}

// GetRequestHeader returns the value of a request header.
func GetRequestHeader(key string) string {
	kp, kl := stringToPtr(key)
	n := hostGetRequestHeader(kp, kl, ptrOf(&buf[0]), bufferSize)
	if n == 0 {
		return ""
	}
	return string(buf[:n])
}

// SetRequestHeader sets a request header value.
func SetRequestHeader(key, value string) {
	kp, kl := stringToPtr(key)
	vp, vl := stringToPtr(value)
	hostSetRequestHeader(kp, kl, vp, vl)
}

// SetResponseStatus sets the HTTP response status code.
func SetResponseStatus(code int) {
	hostSetResponseStatus(uint32(code))
}

// SetResponseHeader sets a response header value.
func SetResponseHeader(key, value string) {
	kp, kl := stringToPtr(key)
	vp, vl := stringToPtr(value)
	hostSetResponseHeader(kp, kl, vp, vl)
}

// GetSharedData retrieves shared state by key.
func GetSharedData(key string) string {
	kp, kl := stringToPtr(key)
	n := hostGetSharedData(kp, kl, ptrOf(&buf[0]), bufferSize)
	if n == 0 {
		return ""
	}
	return string(buf[:n])
}

// SetSharedData stores shared state by key.
func SetSharedData(key, value string) {
	kp, kl := stringToPtr(key)
	vp, vl := stringToPtr(value)
	hostSetSharedData(kp, kl, vp, vl)
}

// GetConfig returns the plugin configuration string.
func GetConfig() string {
	n := hostGetConfig(ptrOf(&buf[0]), bufferSize)
	return string(buf[:n])
}

// GetResponseHeader returns the value of a response header.
func GetResponseHeader(key string) string {
	kp, kl := stringToPtr(key)
	n := hostGetResponseHeader(kp, kl, ptrOf(&buf[0]), bufferSize)
	if n == 0 {
		return ""
	}
	return string(buf[:n])
}

// GetRequestBody returns the request body (up to buffer size).
func GetRequestBody() []byte {
	n := hostGetRequestBody(ptrOf(&buf[0]), bufferSize)
	if n == 0 {
		return nil
	}
	result := make([]byte, n)
	copy(result, buf[:n])
	return result
}

// GetCurrentTimeMillis returns the current time in milliseconds since epoch.
func GetCurrentTimeMillis() uint64 {
	return hostGetCurrentTimeMillis()
}

// HasRequestHeader checks whether a request header exists.
func HasRequestHeader(key string) bool {
	return GetRequestHeader(key) != ""
}

// ---- Internal helpers ----

// stringToPtr returns a pointer and length for a Go string.
func stringToPtr(s string) (uint32, uint32) {
	if len(s) == 0 {
		return 0, 0
	}
	b := []byte(s)
	return uint32(uintptr(unsafe.Pointer(&b[0]))), uint32(len(b))
}

// ptrOf returns the wasm linear memory offset for a byte pointer.
func ptrOf(b *byte) uint32 {
	return uint32(uintptr(unsafe.Pointer(b)))
}
