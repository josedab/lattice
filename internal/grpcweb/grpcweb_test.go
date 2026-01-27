package grpcweb

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewGateway(t *testing.T) {
	config := &GatewayConfig{
		BackendAddr:       "localhost:9090",
		AllowedOrigins:    []string{"http://localhost:3000"},
		MaxMessageSize:    4 * 1024 * 1024,
		RequestTimeout:    30 * time.Second,
		EnableWebsocket:   true,
		EnableStreaming:   true,
		EnableCompression: true,
	}

	gw := NewGateway(config)
	if gw == nil {
		t.Fatal("NewGateway returned nil")
	}

	if gw.config != config {
		t.Error("config not set correctly")
	}
}

func TestNewGateway_DefaultConfig(t *testing.T) {
	gw := NewGateway(nil)
	if gw == nil {
		t.Fatal("NewGateway with nil config returned nil")
	}

	if gw.config == nil {
		t.Fatal("default config not created")
	}

	// Check defaults
	if gw.config.MaxMessageSize != 4*1024*1024 {
		t.Errorf("Default MaxMessageSize: got %d, want %d", gw.config.MaxMessageSize, 4*1024*1024)
	}

	if gw.config.RequestTimeout != 30*time.Second {
		t.Errorf("Default RequestTimeout: got %v, want %v", gw.config.RequestTimeout, 30*time.Second)
	}
}

func TestGateway_SetBackendDialer(t *testing.T) {
	gw := NewGateway(nil)

	dialer := &mockBackendDialer{}
	gw.SetBackendDialer(dialer)

	if gw.backend != dialer {
		t.Error("backend dialer not set")
	}
}

func TestGateway_CORS_Preflight(t *testing.T) {
	config := &GatewayConfig{
		AllowedOrigins:  []string{"http://localhost:3000"},
		AllowAllOrigins: false,
	}
	gw := NewGateway(config)

	req := httptest.NewRequest(http.MethodOptions, "/test.Service/Method", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	// Should return OK or NoContent for preflight
	if w.Code != http.StatusOK && w.Code != http.StatusNoContent {
		t.Errorf("Preflight response: got %d, want 200 or 204", w.Code)
	}

	// Check CORS headers
	if h := w.Header().Get("Access-Control-Allow-Origin"); h != "http://localhost:3000" {
		t.Errorf("Access-Control-Allow-Origin: got %s, want http://localhost:3000", h)
	}
}

func TestGateway_CORS_AllowAllOrigins(t *testing.T) {
	config := &GatewayConfig{
		AllowAllOrigins: true,
	}
	gw := NewGateway(config)

	req := httptest.NewRequest(http.MethodOptions, "/test.Service/Method", nil)
	req.Header.Set("Origin", "http://any-origin.com")
	req.Header.Set("Access-Control-Request-Method", "POST")

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if h := w.Header().Get("Access-Control-Allow-Origin"); h != "*" {
		t.Errorf("Access-Control-Allow-Origin: got %s, want *", h)
	}
}

func TestContentTypeConstants(t *testing.T) {
	tests := []struct {
		name     string
		constant string
		expected string
	}{
		{"ContentTypeGRPCWeb", ContentTypeGRPCWeb, "application/grpc-web"},
		{"ContentTypeGRPCWebProto", ContentTypeGRPCWebProto, "application/grpc-web+proto"},
		{"ContentTypeGRPCWebText", ContentTypeGRPCWebText, "application/grpc-web-text"},
		{"ContentTypeGRPCWebTextProto", ContentTypeGRPCWebTextProto, "application/grpc-web-text+proto"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.constant != tt.expected {
				t.Errorf("%s: got %s, want %s", tt.name, tt.constant, tt.expected)
			}
		})
	}
}

func TestFlagConstants(t *testing.T) {
	if FlagData != 0x00 {
		t.Errorf("FlagData: got %x, want 0x00", FlagData)
	}
	if FlagTrailers != 0x80 {
		t.Errorf("FlagTrailers: got %x, want 0x80", FlagTrailers)
	}
}

func TestIsGRPCWebRequest(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		want        bool
	}{
		{"grpc-web", ContentTypeGRPCWeb, true},
		{"grpc-web+proto", ContentTypeGRPCWebProto, true},
		{"grpc-web-text", ContentTypeGRPCWebText, true},
		{"grpc-web-text+proto", ContentTypeGRPCWebTextProto, true},
		{"application/json", "application/json", false},
		{"text/plain", "text/plain", false},
		{"empty", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/test", nil)
			req.Header.Set("Content-Type", tt.contentType)

			got := isGRPCWebContentType(tt.contentType)
			if got != tt.want {
				t.Errorf("isGRPCWebContentType(%s) = %v, want %v", tt.contentType, got, tt.want)
			}
		})
	}
}

func TestIsTextFormat(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		want        bool
	}{
		{"grpc-web-text", ContentTypeGRPCWebText, true},
		{"grpc-web-text+proto", ContentTypeGRPCWebTextProto, true},
		{"grpc-web", ContentTypeGRPCWeb, false},
		{"grpc-web+proto", ContentTypeGRPCWebProto, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isTextFormatContentType(tt.contentType)
			if got != tt.want {
				t.Errorf("isTextFormatContentType(%s) = %v, want %v", tt.contentType, got, tt.want)
			}
		})
	}
}

func TestEncodeFrame(t *testing.T) {
	tests := []struct {
		name string
		flag byte
		data []byte
	}{
		{"empty data", FlagData, []byte{}},
		{"small message", FlagData, []byte("hello")},
		{"trailers", FlagTrailers, []byte("grpc-status: 0\r\n")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := encodeGRPCFrame(tt.flag, tt.data)

			// Check frame structure: 1 byte flag + 4 bytes length + data
			if len(frame) != 5+len(tt.data) {
				t.Errorf("frame length: got %d, want %d", len(frame), 5+len(tt.data))
			}

			// Check flag
			if frame[0] != tt.flag {
				t.Errorf("flag: got %x, want %x", frame[0], tt.flag)
			}

			// Check data
			if !bytes.Equal(frame[5:], tt.data) {
				t.Errorf("data mismatch")
			}
		})
	}
}

func TestBase64Encoding(t *testing.T) {
	original := []byte("test message data")

	// Encode to text format (base64)
	encoded := base64.StdEncoding.EncodeToString(original)

	// Decode back
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if !bytes.Equal(decoded, original) {
		t.Errorf("round-trip failed: got %v, want %v", decoded, original)
	}
}

func TestGateway_Stats(t *testing.T) {
	gw := NewGateway(nil)

	// Make a few requests
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodOptions, "/test", nil)
		w := httptest.NewRecorder()
		gw.ServeHTTP(w, req)
	}

	if gw.stats.RequestsTotal.Load() != 5 {
		t.Errorf("RequestsTotal: got %d, want 5", gw.stats.RequestsTotal.Load())
	}
}

func TestGatewayStats_AtomicOperations(t *testing.T) {
	stats := &GatewayStats{}

	stats.RequestsTotal.Add(10)
	stats.RequestsSucceeded.Add(8)
	stats.RequestsFailed.Add(2)
	stats.BytesReceived.Add(1024)
	stats.BytesSent.Add(2048)

	if stats.RequestsTotal.Load() != 10 {
		t.Errorf("RequestsTotal: got %d, want 10", stats.RequestsTotal.Load())
	}

	if stats.RequestsSucceeded.Load() != 8 {
		t.Errorf("RequestsSucceeded: got %d, want 8", stats.RequestsSucceeded.Load())
	}

	if stats.RequestsFailed.Load() != 2 {
		t.Errorf("RequestsFailed: got %d, want 2", stats.RequestsFailed.Load())
	}

	if stats.BytesReceived.Load() != 1024 {
		t.Errorf("BytesReceived: got %d, want 1024", stats.BytesReceived.Load())
	}

	if stats.BytesSent.Load() != 2048 {
		t.Errorf("BytesSent: got %d, want 2048", stats.BytesSent.Load())
	}
}

// Helper functions for tests

func isGRPCWebContentType(contentType string) bool {
	return contentType == ContentTypeGRPCWeb ||
		contentType == ContentTypeGRPCWebProto ||
		contentType == ContentTypeGRPCWebText ||
		contentType == ContentTypeGRPCWebTextProto
}

func isTextFormatContentType(contentType string) bool {
	return contentType == ContentTypeGRPCWebText ||
		contentType == ContentTypeGRPCWebTextProto
}

func encodeGRPCFrame(flag byte, data []byte) []byte {
	frame := make([]byte, 5+len(data))
	frame[0] = flag
	frame[1] = byte(len(data) >> 24)
	frame[2] = byte(len(data) >> 16)
	frame[3] = byte(len(data) >> 8)
	frame[4] = byte(len(data))
	copy(frame[5:], data)
	return frame
}

// --- Tests for parseGRPCTimeout ---

func TestParseGRPCTimeout(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{"hours", "2H", 2 * time.Hour, false},
		{"minutes", "30M", 30 * time.Minute, false},
		{"seconds", "10S", 10 * time.Second, false},
		{"milliseconds", "500m", 500 * time.Millisecond, false},
		{"microseconds", "100u", 100 * time.Microsecond, false},
		{"nanoseconds", "999n", 999 * time.Nanosecond, false},
		{"zero_seconds", "0S", 0, false},
		{"too_short", "H", 0, true},
		{"empty", "", 0, true},
		{"single_char", "X", 0, true},
		{"invalid_unit", "10X", 0, true},
		{"non_numeric", "abcS", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseGRPCTimeout(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseGRPCTimeout(%q) error = %v, wantErr %v", tt.input, err, tt.wantErr)
				return
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("parseGRPCTimeout(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

// --- Tests for parseFrame ---

func TestParseFrame(t *testing.T) {
	gw := NewGateway(nil)

	tests := []struct {
		name    string
		data    []byte
		want    []byte
		wantErr bool
	}{
		{
			name:    "valid data frame",
			data:    buildFrame(FlagData, []byte("hello")),
			want:    []byte("hello"),
			wantErr: false,
		},
		{
			name:    "valid trailers frame",
			data:    buildFrame(FlagTrailers, []byte("grpc-status:0\r\n")),
			want:    []byte("grpc-status:0\r\n"),
			wantErr: false,
		},
		{
			name:    "empty payload",
			data:    buildFrame(FlagData, []byte{}),
			want:    []byte{},
			wantErr: false,
		},
		{
			name:    "frame too short - 4 bytes",
			data:    []byte{0, 0, 0, 0},
			wantErr: true,
		},
		{
			name:    "frame too short - empty",
			data:    []byte{},
			wantErr: true,
		},
		{
			name:    "invalid frame flag",
			data:    []byte{0x42, 0, 0, 0, 0},
			wantErr: true,
		},
		{
			name:    "length mismatch - declared longer than data",
			data:    []byte{FlagData, 0, 0, 0, 10, 1, 2, 3},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := gw.parseFrame(tt.data)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseFrame() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && !bytes.Equal(got, tt.want) {
				t.Errorf("parseFrame() = %v, want %v", got, tt.want)
			}
		})
	}
}

// --- Tests for handleGRPCWeb ---

func TestHandleGRPCWeb_Success(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	body := buildFrame(FlagData, []byte("test-request"))
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader(body))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
	if ct := w.Header().Get("Content-Type"); ct != ContentTypeGRPCWebProto {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeGRPCWebProto)
	}

	// Verify stats
	stats := gw.GetStats()
	if stats["requests_total"] != 1 {
		t.Errorf("requests_total = %d, want 1", stats["requests_total"])
	}
	if stats["requests_succeeded"] != 1 {
		t.Errorf("requests_succeeded = %d, want 1", stats["requests_succeeded"])
	}
}

func TestHandleGRPCWeb_TextMode(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	rawFrame := buildFrame(FlagData, []byte("test-request"))
	encoded := base64.StdEncoding.EncodeToString(rawFrame)
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", strings.NewReader(encoded))
	req.Header.Set("Content-Type", ContentTypeGRPCWebText)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
	if ct := w.Header().Get("Content-Type"); ct != ContentTypeGRPCWebText {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeGRPCWebText)
	}

	// Response should be valid base64
	_, err := base64.StdEncoding.DecodeString(w.Body.String())
	if err != nil {
		t.Errorf("response not valid base64: %v", err)
	}
}

func TestHandleGRPCWeb_InvalidContentType(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
	})

	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", nil)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusUnsupportedMediaType {
		t.Errorf("status = %d, want %d", w.Code, http.StatusUnsupportedMediaType)
	}
}

func TestHandleGRPCWeb_NoBackend(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	// No backend set

	body := buildFrame(FlagData, []byte("test"))
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader(body))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	// Should fail - no backend
	stats := gw.GetStats()
	if stats["requests_failed"] != 1 {
		t.Errorf("requests_failed = %d, want 1", stats["requests_failed"])
	}
}

func TestHandleGRPCWeb_BackendDialError(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&errBackendDialer{err: fmt.Errorf("connection refused")})

	body := buildFrame(FlagData, []byte("test"))
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader(body))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	stats := gw.GetStats()
	if stats["requests_failed"] != 1 {
		t.Errorf("requests_failed = %d, want 1", stats["requests_failed"])
	}
}

func TestHandleGRPCWeb_BackendInvokeError(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialerWith{
		conn: &errBackendConn{invokeErr: fmt.Errorf("service not found")},
	})

	body := buildFrame(FlagData, []byte("test"))
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader(body))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	stats := gw.GetStats()
	if stats["requests_failed"] != 1 {
		t.Errorf("requests_failed = %d, want 1", stats["requests_failed"])
	}
}

func TestHandleGRPCWeb_MalformedFrame(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	// Send data that's too short to be a valid frame
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader([]byte{0x00, 0x01}))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	stats := gw.GetStats()
	if stats["requests_failed"] != 1 {
		t.Errorf("requests_failed = %d, want 1", stats["requests_failed"])
	}
}

func TestHandleGRPCWeb_InvalidBase64InTextMode(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 5 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", strings.NewReader("!!!not-base64!!!"))
	req.Header.Set("Content-Type", ContentTypeGRPCWebText)

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	stats := gw.GetStats()
	if stats["requests_failed"] != 1 {
		t.Errorf("requests_failed = %d, want 1", stats["requests_failed"])
	}
}

func TestHandleGRPCWeb_GrpcTimeoutHeader(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 30 * time.Second,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	body := buildFrame(FlagData, []byte("test"))
	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", bytes.NewReader(body))
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)
	req.Header.Set("Grpc-Timeout", "5S")

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
}

// --- Tests for writeError ---

func TestWriteError_ErrorCodes(t *testing.T) {
	gw := NewGateway(nil)

	tests := []struct {
		name       string
		err        error
		wantStatus string
	}{
		{"deadline error", fmt.Errorf("deadline exceeded"), "4"},
		{"timeout error", fmt.Errorf("request timeout"), "4"},
		{"not found error", fmt.Errorf("service not found"), "5"},
		{"permission error", fmt.Errorf("permission denied"), "7"},
		{"unauthorized error", fmt.Errorf("unauthorized access"), "7"},
		{"generic error", fmt.Errorf("something went wrong"), "13"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gw.writeError(w, ContentTypeGRPCWebProto, tt.err)

			// Parse the trailers frame
			body := w.Body.Bytes()
			if len(body) < 5 {
				t.Fatal("response too short")
			}
			if body[0] != FlagTrailers {
				t.Errorf("flag = %x, want %x (trailers)", body[0], FlagTrailers)
			}
			trailerData := string(body[5:])
			if !strings.Contains(trailerData, "grpc-status:"+tt.wantStatus) {
				t.Errorf("trailers = %q, want grpc-status:%s", trailerData, tt.wantStatus)
			}
		})
	}
}

func TestWriteError_TextMode(t *testing.T) {
	gw := NewGateway(nil)
	w := httptest.NewRecorder()
	gw.writeError(w, ContentTypeGRPCWebText, fmt.Errorf("test error"))

	// Should be base64 encoded
	if ct := w.Header().Get("Content-Type"); ct != ContentTypeGRPCWebText {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeGRPCWebText)
	}
	_, err := base64.StdEncoding.DecodeString(w.Body.String())
	if err != nil {
		t.Errorf("response not valid base64: %v", err)
	}
}

// --- Tests for extractGRPCErrorCode ---

func TestExtractGRPCErrorCode(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{fmt.Errorf("deadline exceeded"), "DEADLINE_EXCEEDED"},
		{fmt.Errorf("request timeout"), "DEADLINE_EXCEEDED"},
		{fmt.Errorf("not found"), "NOT_FOUND"},
		{fmt.Errorf("permission denied"), "PERMISSION_DENIED"},
		{fmt.Errorf("unauthorized"), "PERMISSION_DENIED"},
		{fmt.Errorf("service unavailable"), "UNAVAILABLE"},
		{fmt.Errorf("something else"), "INTERNAL"},
	}

	for _, tt := range tests {
		t.Run(tt.err.Error(), func(t *testing.T) {
			if got := extractGRPCErrorCode(tt.err); got != tt.want {
				t.Errorf("extractGRPCErrorCode(%q) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}

// --- Tests for WebSocket ---

func TestIsWebSocketRequest(t *testing.T) {
	tests := []struct {
		name    string
		upgrade string
		want    bool
	}{
		{"websocket", "websocket", true},
		{"WebSocket", "WebSocket", true},
		{"WEBSOCKET", "WEBSOCKET", true},
		{"empty", "", false},
		{"other", "h2c", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tt.upgrade != "" {
				req.Header.Set("Upgrade", tt.upgrade)
			}
			if got := isWebSocketRequest(req); got != tt.want {
				t.Errorf("isWebSocketRequest() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestComputeWebSocketAcceptKey(t *testing.T) {
	// RFC 6455 Section 4.2.2 test vector
	key := computeWebSocketAcceptKey("dGhlIHNhbXBsZSBub25jZQ==")
	want := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
	if key != want {
		t.Errorf("computeWebSocketAcceptKey() = %q, want %q", key, want)
	}
}

func TestHandleWebSocket_MissingProtocolHeader(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		BackendAddr:     "localhost:9090",
		EnableWebsocket: true,
	})
	gw.SetBackendDialer(&mockBackendDialer{})

	req := httptest.NewRequest(http.MethodGet, "/test.Service/Method", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Content-Type", ContentTypeGRPCWeb)
	// Missing Sec-WebSocket-Protocol

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

// --- Tests for StreamHandler ---

func TestStreamHandler_OpenNoBackend(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	// No backend set
	handler := gw.NewStreamHandler("/test.Service/Method", false)
	err := handler.Open(context.Background())
	if err == nil {
		t.Error("expected error when no backend configured")
	}
	if !strings.Contains(err.Error(), "no backend configured") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestStreamHandler_OpenDialError(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	gw.SetBackendDialer(&errBackendDialer{err: fmt.Errorf("connection refused")})

	handler := gw.NewStreamHandler("/test.Service/Method", false)
	err := handler.Open(context.Background())
	if err == nil {
		t.Error("expected error on dial failure")
	}
	if !strings.Contains(err.Error(), "dialing backend") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestStreamHandler_OpenStreamError(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	gw.SetBackendDialer(&mockBackendDialerWith{
		conn: &errBackendConn{streamErr: fmt.Errorf("stream creation failed")},
	})

	handler := gw.NewStreamHandler("/test.Service/Method", false)
	err := handler.Open(context.Background())
	if err == nil {
		t.Error("expected error on stream creation failure")
	}
	if !strings.Contains(err.Error(), "opening stream") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestStreamHandler_SendRecv(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	stream := &mockClientStream{messages: [][]byte{[]byte("response-data")}}
	gw.SetBackendDialer(&mockBackendDialerWith{
		conn: &mockBackendConnWith{stream: stream},
	})

	handler := gw.NewStreamHandler("/test.Service/Method", false)
	if err := handler.Open(context.Background()); err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// Send
	sendFrame := buildFrame(FlagData, []byte("hello"))
	if err := handler.Send(sendFrame); err != nil {
		t.Fatalf("Send failed: %v", err)
	}

	// Recv
	data, err := handler.Recv()
	if err != nil {
		t.Fatalf("Recv failed: %v", err)
	}
	// Verify returned frame structure
	if len(data) < 5 {
		t.Fatal("received frame too short")
	}
	if data[0] != FlagData {
		t.Errorf("frame flag = %x, want %x", data[0], FlagData)
	}

	if err := handler.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestStreamHandler_SendNotOpen(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	handler := gw.NewStreamHandler("/test.Service/Method", false)

	err := handler.Send([]byte("data"))
	if err == nil {
		t.Error("expected error sending on unopened stream")
	}
}

func TestStreamHandler_RecvNotOpen(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	handler := gw.NewStreamHandler("/test.Service/Method", false)

	_, err := handler.Recv()
	if err == nil {
		t.Error("expected error receiving on unopened stream")
	}
}

func TestStreamHandler_SendTextMode(t *testing.T) {
	gw := NewGateway(&GatewayConfig{BackendAddr: "localhost:9090"})
	stream := &mockClientStream{messages: [][]byte{[]byte("resp")}}
	gw.SetBackendDialer(&mockBackendDialerWith{
		conn: &mockBackendConnWith{stream: stream},
	})

	handler := gw.NewStreamHandler("/test.Service/Method", true)
	if err := handler.Open(context.Background()); err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// Encode frame as base64 for text mode
	rawFrame := buildFrame(FlagData, []byte("hello"))
	encoded := base64.StdEncoding.EncodeToString(rawFrame)
	if err := handler.Send([]byte(encoded)); err != nil {
		t.Fatalf("Send (text mode) failed: %v", err)
	}

	// Recv in text mode should return base64
	data, err := handler.Recv()
	if err != nil {
		t.Fatalf("Recv failed: %v", err)
	}
	_, err = base64.StdEncoding.DecodeString(string(data))
	if err != nil {
		t.Errorf("text mode recv not valid base64: %v", err)
	}

	handler.Close()
}

// --- Tests for GetStats ---

func TestGetStats(t *testing.T) {
	gw := NewGateway(nil)
	gw.stats.RequestsTotal.Store(100)
	gw.stats.RequestsSucceeded.Store(90)
	gw.stats.RequestsFailed.Store(10)
	gw.stats.BytesReceived.Store(1024)
	gw.stats.BytesSent.Store(2048)
	gw.stats.StreamsOpened.Store(5)
	gw.stats.StreamsClosed.Store(3)

	stats := gw.GetStats()
	if stats["requests_total"] != 100 {
		t.Errorf("requests_total = %d, want 100", stats["requests_total"])
	}
	if stats["requests_succeeded"] != 90 {
		t.Errorf("requests_succeeded = %d, want 90", stats["requests_succeeded"])
	}
	if stats["requests_failed"] != 10 {
		t.Errorf("requests_failed = %d, want 10", stats["requests_failed"])
	}
	if stats["bytes_received"] != 1024 {
		t.Errorf("bytes_received = %d, want 1024", stats["bytes_received"])
	}
	if stats["bytes_sent"] != 2048 {
		t.Errorf("bytes_sent = %d, want 2048", stats["bytes_sent"])
	}
	if stats["streams_opened"] != 5 {
		t.Errorf("streams_opened = %d, want 5", stats["streams_opened"])
	}
}

// --- Tests for CORS ---

func TestIsAllowedOrigin(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		AllowedOrigins: []string{"http://localhost:3000", "https://example.com", "*"},
	})

	tests := []struct {
		origin string
		want   bool
	}{
		{"http://localhost:3000", true},
		{"https://example.com", true},
		{"http://evil.com", true}, // wildcard in list
	}

	for _, tt := range tests {
		if got := gw.isAllowedOrigin(tt.origin); got != tt.want {
			t.Errorf("isAllowedOrigin(%q) = %v, want %v", tt.origin, got, tt.want)
		}
	}
}

func TestIsAllowedOrigin_NoWildcard(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		AllowedOrigins: []string{"http://localhost:3000"},
	})

	if gw.isAllowedOrigin("http://evil.com") {
		t.Error("should not allow unlisted origin")
	}
}

func TestCORS_NoOriginHeader(t *testing.T) {
	gw := NewGateway(&GatewayConfig{
		AllowedOrigins: []string{"http://localhost:3000"},
	})

	req := httptest.NewRequest(http.MethodOptions, "/test", nil)
	// No Origin header
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)

	if w.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Error("should not set CORS headers without Origin")
	}
}

// --- Tests for writeResponse ---

func TestWriteResponse_BinaryMode(t *testing.T) {
	gw := NewGateway(nil)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/test", nil)

	err := gw.writeResponse(w, req, []byte("hello"), false)
	if err != nil {
		t.Fatalf("writeResponse failed: %v", err)
	}

	if ct := w.Header().Get("Content-Type"); ct != ContentTypeGRPCWebProto {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeGRPCWebProto)
	}

	// Verify frame structure
	body := w.Body.Bytes()
	if len(body) < 5 {
		t.Fatal("response too short")
	}
	if body[0] != FlagData {
		t.Errorf("first frame flag = %x, want %x", body[0], FlagData)
	}
}

func TestWriteResponse_TextMode(t *testing.T) {
	gw := NewGateway(nil)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/test", nil)

	err := gw.writeResponse(w, req, []byte("hello"), true)
	if err != nil {
		t.Fatalf("writeResponse failed: %v", err)
	}

	if ct := w.Header().Get("Content-Type"); ct != ContentTypeGRPCWebText {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeGRPCWebText)
	}

	// Response should be valid base64
	decoded, err := base64.StdEncoding.DecodeString(w.Body.String())
	if err != nil {
		t.Fatalf("response not valid base64: %v", err)
	}

	// Decoded response should contain data frame + trailers frame
	if len(decoded) < 10 {
		t.Fatal("decoded response too short")
	}
	if decoded[0] != FlagData {
		t.Errorf("first frame flag = %x, want %x", decoded[0], FlagData)
	}
}

// --- Test helpers ---

func buildFrame(flag byte, data []byte) []byte {
	frame := make([]byte, 5+len(data))
	frame[0] = flag
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(data)))
	copy(frame[5:], data)
	return frame
}

// Mock implementations for testing

type mockBackendDialer struct{}

func (m *mockBackendDialer) Dial(ctx context.Context, addr string) (BackendConn, error) {
	return &mockBackendConn{}, nil
}

type mockBackendConn struct{}

func (m *mockBackendConn) Invoke(ctx context.Context, method string, req []byte, opts ...CallOption) ([]byte, error) {
	return []byte("response"), nil
}

func (m *mockBackendConn) NewStream(ctx context.Context, method string, opts ...CallOption) (ClientStream, error) {
	return &mockClientStream{}, nil
}

func (m *mockBackendConn) Close() error {
	return nil
}

type mockClientStream struct {
	messages [][]byte
	index    int
}

func (m *mockClientStream) Send(msg []byte) error {
	return nil
}

func (m *mockClientStream) Recv() ([]byte, error) {
	if m.index >= len(m.messages) {
		return nil, io.EOF
	}
	msg := m.messages[m.index]
	m.index++
	return msg, nil
}

func (m *mockClientStream) CloseSend() error {
	return nil
}

func (m *mockClientStream) Close() error {
	return nil
}

// Error mocks

type errBackendDialer struct {
	err error
}

func (m *errBackendDialer) Dial(ctx context.Context, addr string) (BackendConn, error) {
	return nil, m.err
}

type mockBackendDialerWith struct {
	conn BackendConn
}

func (m *mockBackendDialerWith) Dial(ctx context.Context, addr string) (BackendConn, error) {
	return m.conn, nil
}

type errBackendConn struct {
	invokeErr error
	streamErr error
}

func (m *errBackendConn) Invoke(ctx context.Context, method string, req []byte, opts ...CallOption) ([]byte, error) {
	return nil, m.invokeErr
}

func (m *errBackendConn) NewStream(ctx context.Context, method string, opts ...CallOption) (ClientStream, error) {
	return nil, m.streamErr
}

func (m *errBackendConn) Close() error {
	return nil
}

type mockBackendConnWith struct {
	stream ClientStream
}

func (m *mockBackendConnWith) Invoke(ctx context.Context, method string, req []byte, opts ...CallOption) ([]byte, error) {
	return []byte("response"), nil
}

func (m *mockBackendConnWith) NewStream(ctx context.Context, method string, opts ...CallOption) (ClientStream, error) {
	return m.stream, nil
}

func (m *mockBackendConnWith) Close() error {
	return nil
}
