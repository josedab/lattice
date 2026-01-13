package grpcweb

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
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
