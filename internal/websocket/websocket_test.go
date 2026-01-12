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

func TestHandler_Upgrade_WildcardOrigin(t *testing.T) {
	h := NewHandler(&Config{
		AllowedOrigins: []string{"*"},
	})
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws", nil)
	r.Header.Set(HeaderUpgrade, "websocket")
	r.Header.Set(HeaderConnection, "Upgrade")
	r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
	r.Header.Set(HeaderSecWebSocketVersion, "13")
	r.Header.Set("Origin", "https://any-origin.com")

	// Can't fully upgrade without hijacker, but origin check should pass
	_, err := h.Upgrade(w, r)
	// Error will be hijacking not supported, not origin error
	if err == nil {
		t.Error("expected error (hijacking not supported)")
	}
	if strings.Contains(err.Error(), "origin") {
		t.Errorf("origin should be allowed with wildcard, got: %v", err)
	}
}

func TestHandler_Upgrade_AllowedOrigin(t *testing.T) {
	h := NewHandler(&Config{
		AllowedOrigins: []string{"https://allowed.com"},
	})
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws", nil)
	r.Header.Set(HeaderUpgrade, "websocket")
	r.Header.Set(HeaderConnection, "Upgrade")
	r.Header.Set(HeaderSecWebSocketKey, "dGhlIHNhbXBsZSBub25jZQ==")
	r.Header.Set(HeaderSecWebSocketVersion, "13")
	r.Header.Set("Origin", "https://allowed.com")

	// Can't fully upgrade without hijacker, but origin check should pass
	_, err := h.Upgrade(w, r)
	// Error will be hijacking not supported, not origin error
	if err == nil {
		t.Error("expected error (hijacking not supported)")
	}
	if strings.Contains(err.Error(), "origin") {
		t.Errorf("origin should be allowed, got: %v", err)
	}
}

func TestReadFrame_SmallPayload(t *testing.T) {
	// Create a simple frame: FIN=1, Opcode=1 (text), unmasked, 5 byte payload
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(&Config{MaxMessageSize: 1024})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Write frame data from client side
	go func() {
		// FIN=1, Opcode=1 (text)
		client.Write([]byte{0x81})
		// Payload length = 5, unmasked
		client.Write([]byte{0x05})
		// Payload "hello"
		client.Write([]byte("hello"))
	}()

	frame, err := conn.readFrame()
	if err != nil {
		t.Fatalf("readFrame error: %v", err)
	}

	if !frame.Fin {
		t.Error("expected FIN to be true")
	}
	if frame.Opcode != 1 {
		t.Errorf("expected opcode 1, got %d", frame.Opcode)
	}
	if string(frame.Payload) != "hello" {
		t.Errorf("expected payload 'hello', got %q", frame.Payload)
	}
}

func TestReadFrame_MaskedPayload(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(&Config{MaxMessageSize: 1024})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Write masked frame data from client side
	go func() {
		// FIN=1, Opcode=1 (text)
		client.Write([]byte{0x81})
		// Payload length = 5, masked (0x80)
		client.Write([]byte{0x85})
		// Mask key
		mask := []byte{0x01, 0x02, 0x03, 0x04}
		client.Write(mask)
		// Payload "hello" XOR with mask
		payload := []byte("hello")
		masked := make([]byte, len(payload))
		for i, b := range payload {
			masked[i] = b ^ mask[i%4]
		}
		client.Write(masked)
	}()

	frame, err := conn.readFrame()
	if err != nil {
		t.Fatalf("readFrame error: %v", err)
	}

	if string(frame.Payload) != "hello" {
		t.Errorf("expected unmasked payload 'hello', got %q", frame.Payload)
	}
}

func TestReadFrame_ExtendedLength126(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(&Config{MaxMessageSize: 65536})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	payloadLen := 200 // > 125, uses 126 extended length
	payload := strings.Repeat("a", payloadLen)

	go func() {
		// FIN=1, Opcode=1
		client.Write([]byte{0x81})
		// Length marker = 126, then 2 bytes for actual length
		client.Write([]byte{126, byte(payloadLen >> 8), byte(payloadLen)})
		client.Write([]byte(payload))
	}()

	frame, err := conn.readFrame()
	if err != nil {
		t.Fatalf("readFrame error: %v", err)
	}

	if len(frame.Payload) != payloadLen {
		t.Errorf("expected payload length %d, got %d", payloadLen, len(frame.Payload))
	}
}

func TestReadFrame_MessageTooLarge(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(&Config{MaxMessageSize: 100})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	go func() {
		// FIN=1, Opcode=1
		client.Write([]byte{0x81})
		// Length = 200 (> MaxMessageSize of 100), uses extended length
		client.Write([]byte{126, 0x00, 0xC8}) // 200
		// Don't bother writing payload since we should error
	}()

	_, err := conn.readFrame()
	if err != ErrMessageTooLarge {
		t.Errorf("expected ErrMessageTooLarge, got %v", err)
	}
}

func TestHandleCloseFrame(t *testing.T) {
	tests := []struct {
		name           string
		payload        []byte
		expectedCode   int
		expectedReason string
	}{
		{
			name:           "empty payload",
			payload:        nil,
			expectedCode:   1000,
			expectedReason: "",
		},
		{
			name:           "just code",
			payload:        []byte{0x03, 0xE8}, // 1000
			expectedCode:   1000,
			expectedReason: "",
		},
		{
			name:           "code and reason",
			payload:        append([]byte{0x03, 0xE9}, []byte("going away")...), // 1001
			expectedCode:   1001,
			expectedReason: "going away",
		},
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

			// Consume close response in background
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

			frame := &Frame{Payload: tt.payload}
			conn.handleCloseFrame(frame)

			if conn.closeCode != tt.expectedCode {
				t.Errorf("expected close code %d, got %d", tt.expectedCode, conn.closeCode)
			}
			if conn.closeReason != tt.expectedReason {
				t.Errorf("expected close reason %q, got %q", tt.expectedReason, conn.closeReason)
			}

			server.Close()
			client.Close()
			<-done
		})
	}
}

func TestHandlePingFrame(t *testing.T) {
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

	// Consume pong response in background
	gotPong := make(chan []byte)
	go func() {
		buf := make([]byte, 1024)
		n, _ := client.Read(buf)
		gotPong <- buf[:n]
	}()

	frame := &Frame{Payload: []byte("ping data")}
	conn.handlePingFrame(frame)

	// Should receive pong with same payload
	pongData := <-gotPong
	// Check pong frame (opcode should be 0x8A for pong)
	if len(pongData) > 0 && pongData[0]&0x0F != 10 {
		t.Errorf("expected pong opcode 10, got %d", pongData[0]&0x0F)
	}
}

func TestReadMessage_ControlFrames(t *testing.T) {
	// Test reading ping message
	server, client := net.Pipe()
	defer server.Close()

	handler := NewHandler(&Config{MaxMessageSize: 1024})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Consume any responses in background
	go func() {
		buf := make([]byte, 4096)
		for {
			_, err := client.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	// Write ping frame from client
	go func() {
		// FIN=1, Opcode=9 (ping)
		client.Write([]byte{0x89})
		// Length = 4
		client.Write([]byte{0x04})
		client.Write([]byte("ping"))
	}()

	msgType, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage error: %v", err)
	}

	if msgType != PingMessage {
		t.Errorf("expected PingMessage, got %v", msgType)
	}
	if string(data) != "ping" {
		t.Errorf("expected 'ping', got %q", data)
	}

	client.Close()
}

func TestReadMessage_PongFrame(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	handler := NewHandler(&Config{MaxMessageSize: 1024})
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Write pong frame from client
	go func() {
		// FIN=1, Opcode=10 (pong)
		client.Write([]byte{0x8A})
		// Length = 4
		client.Write([]byte{0x04})
		client.Write([]byte("pong"))
	}()

	msgType, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage error: %v", err)
	}

	if msgType != PongMessage {
		t.Errorf("expected PongMessage, got %v", msgType)
	}
	if string(data) != "pong" {
		t.Errorf("expected 'pong', got %q", data)
	}
}

func TestWriteFrame_LargePayload(t *testing.T) {
	server, client := net.Pipe()

	handler := NewHandler(nil)
	conn := &Conn{
		conn:    server,
		bufrw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
		config:  handler.config,
		handler: handler,
	}

	// Large payload that requires 8-byte extended length (>65535)
	payloadSize := 70000
	payload := strings.Repeat("x", payloadSize)

	// Consume data from client side in background
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		buf := make([]byte, 8192)
		for {
			_, err := client.Read(buf)
			if err != nil {
				return
			}
		}
	}()

	done := make(chan error, 1)
	go func() {
		done <- conn.WriteMessage(BinaryMessage, []byte(payload))
		server.Close()
	}()

	if err := <-done; err != nil {
		t.Errorf("WriteMessage error: %v", err)
	}

	client.Close()
	<-readerDone
}

func TestDefaultConfig_AllFields(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.PongTimeout != 10*time.Second {
		t.Errorf("unexpected pong timeout: %v", cfg.PongTimeout)
	}
	if cfg.AllowedOrigins != nil {
		t.Errorf("expected nil allowed origins, got %v", cfg.AllowedOrigins)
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
