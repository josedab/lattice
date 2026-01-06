package websocket

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.MaxMessageSize != 64*1024 {
		t.Errorf("unexpected max message size: %d", cfg.MaxMessageSize)
	}
	if cfg.ReadTimeout != 60*time.Second {
		t.Errorf("unexpected read timeout: %v", cfg.ReadTimeout)
	}
	if cfg.WriteTimeout != 10*time.Second {
		t.Errorf("unexpected write timeout: %v", cfg.WriteTimeout)
	}
	if cfg.PingInterval != 30*time.Second {
		t.Errorf("unexpected ping interval: %v", cfg.PingInterval)
	}
	if cfg.BufferSize != 4096 {
		t.Errorf("unexpected buffer size: %d", cfg.BufferSize)
	}
}

func TestNewHandler(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{"nil config", nil},
		{"custom config", &Config{MaxMessageSize: 1024}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := NewHandler(tt.config)
			if h == nil {
				t.Fatal("expected non-nil handler")
			}
			if h.config == nil {
				t.Error("expected non-nil config")
			}
		})
	}
}

func TestHandler_Callbacks(t *testing.T) {
	h := NewHandler(nil)

	messageCalled := false
	closeCalled := false
	errorCalled := false

	h.OnMessage(func(mt MessageType, data []byte) error {
		messageCalled = true
		return nil
	})
	h.OnClose(func(code int, reason string) {
		closeCalled = true
	})
	h.OnError(func(err error) {
		errorCalled = true
	})

	if h.onMessage == nil {
		t.Error("expected onMessage to be set")
	}
	if h.onClose == nil {
		t.Error("expected onClose to be set")
	}
	if h.onError == nil {
		t.Error("expected onError to be set")
	}

	// Suppress unused warnings
	_ = messageCalled
	_ = closeCalled
	_ = errorCalled
}

func TestHandler_Stats(t *testing.T) {
	h := NewHandler(nil)

	stats := h.Stats()
	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active connections, got %d", stats.ActiveConnections)
	}
	if stats.TotalConnections != 0 {
		t.Errorf("expected 0 total connections, got %d", stats.TotalConnections)
	}
}

func TestIsWebSocketRequest(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(*http.Request)
		expected bool
	}{
		{
			name:     "not websocket - no headers",
			setup:    func(r *http.Request) {},
			expected: false,
		},
		{
			name: "not websocket - no upgrade header",
			setup: func(r *http.Request) {
				r.Header.Set(HeaderConnection, "Upgrade")
				r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
			},
			expected: false,
		},
		{
			name: "not websocket - no connection header",
			setup: func(r *http.Request) {
				r.Header.Set(HeaderUpgrade, "websocket")
				r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
			},
			expected: false,
		},
		{
			name: "not websocket - no key",
			setup: func(r *http.Request) {
				r.Header.Set(HeaderUpgrade, "websocket")
				r.Header.Set(HeaderConnection, "Upgrade")
			},
			expected: false,
		},
		{
			name: "valid websocket request",
			setup: func(r *http.Request) {
				r.Header.Set(HeaderUpgrade, "websocket")
				r.Header.Set(HeaderConnection, "Upgrade")
				r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
			},
			expected: true,
		},
		{
			name: "valid websocket - case insensitive",
			setup: func(r *http.Request) {
				r.Header.Set(HeaderUpgrade, "WebSocket")
				r.Header.Set(HeaderConnection, "keep-alive, Upgrade")
				r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/ws", nil)
			tt.setup(req)
			if IsWebSocketRequest(req) != tt.expected {
				t.Errorf("IsWebSocketRequest() = %v, want %v", IsWebSocketRequest(req), tt.expected)
			}
		})
	}
}

func TestComputeAcceptKey(t *testing.T) {
	// Test case from RFC 6455 Section 1.3
	key := "dGhlIHNhbXBsZSBub25jZQ=="
	expected := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="

	result := ComputeAcceptKey(key)
	if result != expected {
		t.Errorf("ComputeAcceptKey(%q) = %q, want %q", key, result, expected)
	}
}

func TestContainsIgnoreCase(t *testing.T) {
	tests := []struct {
		s, substr string
		expected  bool
	}{
		{"Upgrade", "upgrade", true},
		{"UPGRADE", "upgrade", true},
		{"keep-alive, Upgrade", "upgrade", true},
		{"keep-alive", "upgrade", false},
		{"", "upgrade", false},
	}

	for _, tt := range tests {
		result := containsIgnoreCase(tt.s, tt.substr)
		if result != tt.expected {
			t.Errorf("containsIgnoreCase(%q, %q) = %v, want %v", tt.s, tt.substr, result, tt.expected)
		}
	}
}

func TestMessageType_String(t *testing.T) {
	tests := []struct {
		mt       MessageType
		expected string
	}{
		{TextMessage, "text"},
		{BinaryMessage, "binary"},
		{CloseMessage, "close"},
		{PingMessage, "ping"},
		{PongMessage, "pong"},
		{MessageType(99), "unknown"},
	}

	for _, tt := range tests {
		if tt.mt.String() != tt.expected {
			t.Errorf("MessageType(%d).String() = %q, want %q", tt.mt, tt.mt.String(), tt.expected)
		}
	}
}

func TestHandler_Upgrade_NotWebSocket(t *testing.T) {
	h := NewHandler(nil)
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws", nil)

	_, err := h.Upgrade(w, r)
	if err != ErrNotWebSocket {
		t.Errorf("expected ErrNotWebSocket, got %v", err)
	}
}

func TestHandler_Upgrade_WrongVersion(t *testing.T) {
	h := NewHandler(nil)
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws", nil)
	r.Header.Set(HeaderUpgrade, "websocket")
	r.Header.Set(HeaderConnection, "Upgrade")
	r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
	r.Header.Set(HeaderSecWebSocketVersion, "8") // Wrong version

	_, err := h.Upgrade(w, r)
	if err != ErrUnsupportedVersion {
		t.Errorf("expected ErrUnsupportedVersion, got %v", err)
	}

	// Check that Sec-WebSocket-Version is set in response
	if w.Header().Get(HeaderSecWebSocketVersion) != "13" {
		t.Error("expected Sec-WebSocket-Version: 13 in response")
	}
}

func TestHandler_Upgrade_OriginNotAllowed(t *testing.T) {
	h := NewHandler(&Config{
		AllowedOrigins: []string{"https://allowed.com"},
	})
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws", nil)
	r.Header.Set(HeaderUpgrade, "websocket")
	r.Header.Set(HeaderConnection, "Upgrade")
	r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
	r.Header.Set(HeaderSecWebSocketVersion, "13")
	r.Header.Set("Origin", "https://notallowed.com")

	_, err := h.Upgrade(w, r)
	if err == nil {
		t.Error("expected error for disallowed origin")
	}
}

func TestNewProxy(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{"nil config", nil},
		{"custom config", &Config{MaxMessageSize: 1024}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewProxy(tt.config)
			if p == nil {
				t.Fatal("expected non-nil proxy")
			}
			if p.config == nil {
				t.Error("expected non-nil config")
			}
		})
	}
}

func TestProxy_Stats(t *testing.T) {
	p := NewProxy(nil)

	stats := p.Stats()
	if stats.ActiveConnections != 0 {
		t.Errorf("expected 0 active connections, got %d", stats.ActiveConnections)
	}
}

func TestFrame(t *testing.T) {
	f := &Frame{
		Fin:     true,
		Opcode:  1,
		Masked:  false,
		Payload: []byte("hello"),
	}

	if !f.Fin {
		t.Error("expected Fin to be true")
	}
	if f.Opcode != 1 {
		t.Errorf("expected opcode 1, got %d", f.Opcode)
	}
	if string(f.Payload) != "hello" {
		t.Errorf("expected payload 'hello', got %q", f.Payload)
	}
}

// Test WebSocket connection with mock pipe
func TestConn_WriteMessage(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(nil)
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Write in background
	done := make(chan error, 1)
	go func() {
		done <- conn.WriteMessage(TextMessage, []byte("hello"))
	}()

	// Read from client side
	reader := bufio.NewReader(client)
	header := make([]byte, 2)
	_, err := reader.Read(header)
	if err != nil {
		t.Fatalf("failed to read header: %v", err)
	}

	// Verify FIN bit and opcode
	if header[0]&0x80 == 0 {
		t.Error("expected FIN bit to be set")
	}
	if header[0]&0x0F != 1 {
		t.Errorf("expected opcode 1, got %d", header[0]&0x0F)
	}

	// Wait for write to complete
	if err := <-done; err != nil {
		t.Errorf("WriteMessage error: %v", err)
	}
}

func TestConn_Close(t *testing.T) {
	server, client := net.Pipe()

	handler := NewHandler(nil)
	handler.statsMu.Lock()
	handler.stats.ActiveConnections = 1
	handler.statsMu.Unlock()

	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Consume data from client side in background
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 1024)
		for {
			_, err := client.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	// Close should work
	err := conn.Close()
	if err != nil {
		t.Errorf("Close error: %v", err)
	}

	// Should be marked as closed
	if !conn.IsClosed() {
		t.Error("expected connection to be closed")
	}

	// Double close should be no-op
	err = conn.Close()
	if err != nil {
		t.Errorf("second Close error: %v", err)
	}

	client.Close()
	<-done
}

func TestConn_CloseWithReason(t *testing.T) {
	server, client := net.Pipe()

	handler := NewHandler(nil)
	handler.statsMu.Lock()
	handler.stats.ActiveConnections = 1
	handler.statsMu.Unlock()

	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Consume data from client side in background
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 1024)
		for {
			_, err := client.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	err := conn.CloseWithReason(1001, "going away")
	if err != nil {
		t.Errorf("CloseWithReason error: %v", err)
	}

	client.Close()
	<-done
}

func TestConn_Addresses(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(nil)
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Should return addresses (pipe addresses)
	local := conn.LocalAddr()
	remote := conn.RemoteAddr()

	if local == nil {
		t.Error("expected non-nil local address")
	}
	if remote == nil {
		t.Error("expected non-nil remote address")
	}
}

func TestConn_WriteMessage_Closed(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()

	handler := NewHandler(nil)
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	conn.closed.Store(true)
	server.Close()

	err := conn.WriteMessage(TextMessage, []byte("hello"))
	if err != ErrConnectionClosed {
		t.Errorf("expected ErrConnectionClosed, got %v", err)
	}
}

func TestConn_ReadMessage_Closed(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()

	handler := NewHandler(nil)
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	conn.closed.Store(true)

	_, _, err := conn.ReadMessage()
	if err != ErrConnectionClosed {
		t.Errorf("expected ErrConnectionClosed, got %v", err)
	}
}

func TestHandler_RecordStats(t *testing.T) {
	h := NewHandler(nil)

	// Test upgrade failed recording
	h.recordUpgradeFailed()
	if h.stats.UpgradesFailed != 1 {
		t.Errorf("expected 1 failed upgrade, got %d", h.stats.UpgradesFailed)
	}

	// Test upgrade succeeded recording
	h.recordUpgradeSucceeded()
	if h.stats.UpgradesSucceeded != 1 {
		t.Errorf("expected 1 succeeded upgrade, got %d", h.stats.UpgradesSucceeded)
	}
	if h.stats.TotalConnections != 1 {
		t.Errorf("expected 1 total connection, got %d", h.stats.TotalConnections)
	}
	if h.stats.ActiveConnections != 1 {
		t.Errorf("expected 1 active connection, got %d", h.stats.ActiveConnections)
	}
}

func TestConn_RecordStats(t *testing.T) {
	handler := NewHandler(nil)
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	conn.recordReceive(100)
	if handler.stats.MessagesReceived != 1 {
		t.Error("expected 1 message received")
	}
	if handler.stats.BytesReceived != 100 {
		t.Error("expected 100 bytes received")
	}

	conn.recordSend(50)
	if handler.stats.MessagesSent != 1 {
		t.Error("expected 1 message sent")
	}
	if handler.stats.BytesSent != 50 {
		t.Error("expected 50 bytes sent")
	}
}

func TestWriteFrame_LengthVariations(t *testing.T) {
	tests := []struct {
		name        string
		payloadSize int
	}{
		{"small payload", 10},
		{"medium payload (126)", 126},
		{"large payload (1000)", 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, client := net.Pipe()

			handler := NewHandler(nil)
			conn := &Conn{
				conn:    server,
				bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
				config:  handler.config,
				handler: handler,
			}

			payload := strings.Repeat("a", tt.payloadSize)

			// Consume data from client side in background
			readerDone := make(chan struct{})
			go func() {
				defer close(readerDone)
				buf := make([]byte, 4096)
				for {
					_, err := client.Read(buf)
					if err != nil {
						return
					}
				}
			}()

			done := make(chan error, 1)
			go func() {
				done <- conn.WriteMessage(TextMessage, []byte(payload))
				server.Close()
			}()

			// Just verify no error on write
			if err := <-done; err != nil {
				t.Errorf("WriteMessage error: %v", err)
			}

			client.Close()
			<-readerDone
		})
	}
}

// Benchmark tests
func BenchmarkIsWebSocketRequest(b *testing.B) {
	req := httptest.NewRequest("GET", "/ws", nil)
	req.Header.Set(HeaderUpgrade, "websocket")
	req.Header.Set(HeaderConnection, "Upgrade")
	req.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		IsWebSocketRequest(req)
	}
}

func BenchmarkComputeAcceptKey(b *testing.B) {
	key := "dGhlIHNhbXBsZSBub25jZQ=="

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ComputeAcceptKey(key)
	}
}
