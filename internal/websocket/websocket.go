// Package websocket implements WebSocket proxy support for Lattice.
// It handles WebSocket protocol upgrades and bidirectional message proxying.
package websocket

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// WebSocket protocol constants
const (
	// Magic GUID for WebSocket handshake per RFC 6455
	WebSocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	// Header names
	HeaderUpgrade              = "Upgrade"
	HeaderConnection           = "Connection"
	HeaderSecWebSocketKey      = "Sec-WebSocket-Key"
	HeaderSecWebSocketAccept   = "Sec-WebSocket-Accept"
	HeaderSecWebSocketVersion  = "Sec-WebSocket-Version"
	HeaderSecWebSocketProtocol = "Sec-WebSocket-Protocol"
)

// Errors
var (
	ErrNotWebSocket       = errors.New("not a websocket request")
	ErrUpgradeFailed      = errors.New("websocket upgrade failed")
	ErrConnectionClosed   = errors.New("connection closed")
	ErrInvalidFrame       = errors.New("invalid websocket frame")
	ErrMessageTooLarge    = errors.New("message too large")
	ErrUnsupportedVersion = errors.New("unsupported websocket version")
)

// Config configures WebSocket handling.
type Config struct {
	// MaxMessageSize is the maximum size of a WebSocket message.
	MaxMessageSize int64

	// ReadTimeout is the timeout for reading from the connection.
	ReadTimeout time.Duration

	// WriteTimeout is the timeout for writing to the connection.
	WriteTimeout time.Duration

	// PingInterval is how often to send ping frames.
	PingInterval time.Duration

	// PongTimeout is how long to wait for pong response.
	PongTimeout time.Duration

	// BufferSize is the size of read/write buffers.
	BufferSize int

	// AllowedOrigins restricts which origins can connect.
	AllowedOrigins []string
}

// DefaultConfig returns the default WebSocket configuration.
func DefaultConfig() *Config {
	return &Config{
		MaxMessageSize: 64 * 1024, // 64KB
		ReadTimeout:    60 * time.Second,
		WriteTimeout:   10 * time.Second,
		PingInterval:   30 * time.Second,
		PongTimeout:    10 * time.Second,
		BufferSize:     4096,
		AllowedOrigins: nil, // Allow all
	}
}

// Handler handles WebSocket connections.
type Handler struct {
	config    *Config
	stats     Stats
	statsMu   sync.RWMutex
	onMessage func(MessageType, []byte) error
	onClose   func(int, string)
	onError   func(error)
}

// Stats contains WebSocket statistics.
type Stats struct {
	ActiveConnections   int64     `json:"active_connections"`
	TotalConnections    int64     `json:"total_connections"`
	MessagesReceived    int64     `json:"messages_received"`
	MessagesSent        int64     `json:"messages_sent"`
	BytesReceived       int64     `json:"bytes_received"`
	BytesSent           int64     `json:"bytes_sent"`
	UpgradesFailed      int64     `json:"upgrades_failed"`
	UpgradesSucceeded   int64     `json:"upgrades_succeeded"`
	LastConnectionTime  time.Time `json:"last_connection_time"`
}

// NewHandler creates a new WebSocket handler.
func NewHandler(config *Config) *Handler {
	if config == nil {
		config = DefaultConfig()
	}
	return &Handler{
		config: config,
	}
}

// OnMessage sets the message callback.
func (h *Handler) OnMessage(fn func(MessageType, []byte) error) {
	h.onMessage = fn
}

// OnClose sets the close callback.
func (h *Handler) OnClose(fn func(int, string)) {
	h.onClose = fn
}

// OnError sets the error callback.
func (h *Handler) OnError(fn func(error)) {
	h.onError = fn
}

// Stats returns current statistics.
func (h *Handler) Stats() Stats {
	h.statsMu.RLock()
	defer h.statsMu.RUnlock()
	return h.stats
}

// IsWebSocketRequest checks if a request is a WebSocket upgrade request.
func IsWebSocketRequest(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get(HeaderUpgrade), "websocket") {
		return false
	}
	if !containsIgnoreCase(r.Header.Get(HeaderConnection), "upgrade") {
		return false
	}
	if r.Header.Get(HeaderSecWebSocketKey) == "" {
		return false
	}
	return true
}

// containsIgnoreCase checks if s contains substr (case-insensitive).
func containsIgnoreCase(s, substr string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(substr))
}

// ComputeAcceptKey computes the Sec-WebSocket-Accept value.
func ComputeAcceptKey(key string) string {
	h := sha1.New()
	h.Write([]byte(key + WebSocketGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// Upgrade upgrades an HTTP connection to WebSocket.
func (h *Handler) Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	if !IsWebSocketRequest(r) {
		h.recordUpgradeFailed()
		return nil, ErrNotWebSocket
	}

	// Check WebSocket version
	version := r.Header.Get(HeaderSecWebSocketVersion)
	if version != "13" {
		h.recordUpgradeFailed()
		w.Header().Set(HeaderSecWebSocketVersion, "13")
		http.Error(w, "Unsupported WebSocket version", http.StatusUpgradeRequired)
		return nil, ErrUnsupportedVersion
	}

	// Check origin if configured
	if len(h.config.AllowedOrigins) > 0 {
		origin := r.Header.Get("Origin")
		allowed := false
		for _, o := range h.config.AllowedOrigins {
			if o == "*" || o == origin {
				allowed = true
				break
			}
		}
		if !allowed {
			h.recordUpgradeFailed()
			http.Error(w, "Origin not allowed", http.StatusForbidden)
			return nil, errors.New("origin not allowed")
		}
	}

	// Get the underlying connection
	hj, ok := w.(http.Hijacker)
	if !ok {
		h.recordUpgradeFailed()
		http.Error(w, "WebSocket upgrade not supported", http.StatusInternalServerError)
		return nil, errors.New("hijacking not supported")
	}

	conn, bufrw, err := hj.Hijack()
	if err != nil {
		h.recordUpgradeFailed()
		return nil, fmt.Errorf("hijacking connection: %w", err)
	}

	// Compute accept key
	key := r.Header.Get(HeaderSecWebSocketKey)
	acceptKey := ComputeAcceptKey(key)

	// Send upgrade response
	response := fmt.Sprintf(
		"HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: %s\r\n",
		acceptKey,
	)

	// Echo back subprotocol if requested
	if protocol := r.Header.Get(HeaderSecWebSocketProtocol); protocol != "" {
		protocols := strings.Split(protocol, ",")
		if len(protocols) > 0 {
			response += fmt.Sprintf("Sec-WebSocket-Protocol: %s\r\n", strings.TrimSpace(protocols[0]))
		}
	}

	response += "\r\n"

	if _, err := bufrw.WriteString(response); err != nil {
		conn.Close()
		h.recordUpgradeFailed()
		return nil, fmt.Errorf("writing upgrade response: %w", err)
	}
	if err := bufrw.Flush(); err != nil {
		conn.Close()
		h.recordUpgradeFailed()
		return nil, fmt.Errorf("flushing upgrade response: %w", err)
	}

	h.recordUpgradeSucceeded()

	wsConn := &Conn{
		conn:    conn,
		bufrw:   bufrw,
		config:  h.config,
		handler: h,
	}

	return wsConn, nil
}

func (h *Handler) recordUpgradeFailed() {
	h.statsMu.Lock()
	h.stats.UpgradesFailed++
	h.statsMu.Unlock()
}

func (h *Handler) recordUpgradeSucceeded() {
	h.statsMu.Lock()
	h.stats.UpgradesSucceeded++
	h.stats.TotalConnections++
	h.stats.ActiveConnections++
	h.stats.LastConnectionTime = time.Now()
	h.statsMu.Unlock()
}

// Conn represents a WebSocket connection.
type Conn struct {
	conn    net.Conn
	bufrw   *bufio.ReadWriter
	config  *Config
	handler *Handler

	readMu  sync.Mutex
	writeMu sync.Mutex

	closed     atomic.Bool
	closeCode  int
	closeReason string
}

// MessageType represents the type of WebSocket message.
type MessageType int

const (
	// TextMessage denotes a text data message.
	TextMessage MessageType = 1
	// BinaryMessage denotes a binary data message.
	BinaryMessage MessageType = 2
	// CloseMessage denotes a close control message.
	CloseMessage MessageType = 8
	// PingMessage denotes a ping control message.
	PingMessage MessageType = 9
	// PongMessage denotes a pong control message.
	PongMessage MessageType = 10
)

// String returns the string representation of the message type.
func (mt MessageType) String() string {
	switch mt {
	case TextMessage:
		return "text"
	case BinaryMessage:
		return "binary"
	case CloseMessage:
		return "close"
	case PingMessage:
		return "ping"
	case PongMessage:
		return "pong"
	default:
		return "unknown"
	}
}

// Frame represents a WebSocket frame.
type Frame struct {
	Fin     bool
	Opcode  byte
	Masked  bool
	Payload []byte
}

// ReadMessage reads a complete message from the connection.
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if c.closed.Load() {
		return 0, nil, ErrConnectionClosed
	}

	if c.config.ReadTimeout > 0 {
		c.conn.SetReadDeadline(time.Now().Add(c.config.ReadTimeout))
	}

	frame, err := c.readFrame()
	if err != nil {
		return 0, nil, err
	}

	// Handle control frames
	switch MessageType(frame.Opcode) {
	case CloseMessage:
		c.handleCloseFrame(frame)
		return CloseMessage, frame.Payload, nil
	case PingMessage:
		c.handlePingFrame(frame)
		return PingMessage, frame.Payload, nil
	case PongMessage:
		return PongMessage, frame.Payload, nil
	}

	// Accumulate fragmented messages
	var message []byte
	message = append(message, frame.Payload...)
	opcode := frame.Opcode

	for !frame.Fin {
		frame, err = c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		if frame.Opcode != 0 && frame.Opcode != opcode {
			return 0, nil, ErrInvalidFrame
		}
		message = append(message, frame.Payload...)

		if int64(len(message)) > c.config.MaxMessageSize {
			return 0, nil, ErrMessageTooLarge
		}
	}

	c.recordReceive(len(message))
	return MessageType(opcode), message, nil
}

// readFrame reads a single WebSocket frame.
func (c *Conn) readFrame() (*Frame, error) {
	// Read first two bytes
	header := make([]byte, 2)
	if _, err := io.ReadFull(c.bufrw, header); err != nil {
		return nil, err
	}

	frame := &Frame{
		Fin:    header[0]&0x80 != 0,
		Opcode: header[0] & 0x0F,
		Masked: header[1]&0x80 != 0,
	}

	// Get payload length
	length := uint64(header[1] & 0x7F)
	switch length {
	case 126:
		ext := make([]byte, 2)
		if _, err := io.ReadFull(c.bufrw, ext); err != nil {
			return nil, err
		}
		length = uint64(ext[0])<<8 | uint64(ext[1])
	case 127:
		ext := make([]byte, 8)
		if _, err := io.ReadFull(c.bufrw, ext); err != nil {
			return nil, err
		}
		length = uint64(ext[0])<<56 | uint64(ext[1])<<48 |
			uint64(ext[2])<<40 | uint64(ext[3])<<32 |
			uint64(ext[4])<<24 | uint64(ext[5])<<16 |
			uint64(ext[6])<<8 | uint64(ext[7])
	}

	// Check message size
	if int64(length) > c.config.MaxMessageSize {
		return nil, ErrMessageTooLarge
	}

	// Read mask if present
	var mask []byte
	if frame.Masked {
		mask = make([]byte, 4)
		if _, err := io.ReadFull(c.bufrw, mask); err != nil {
			return nil, err
		}
	}

	// Read payload
	frame.Payload = make([]byte, length)
	if _, err := io.ReadFull(c.bufrw, frame.Payload); err != nil {
		return nil, err
	}

	// Unmask if masked
	if frame.Masked {
		for i := range frame.Payload {
			frame.Payload[i] ^= mask[i%4]
		}
	}

	return frame, nil
}

// WriteMessage writes a message to the connection.
func (c *Conn) WriteMessage(messageType MessageType, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.closed.Load() {
		return ErrConnectionClosed
	}

	if c.config.WriteTimeout > 0 {
		c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteTimeout))
	}

	if err := c.writeFrame(byte(messageType), data); err != nil {
		return err
	}

	c.recordSend(len(data))
	return nil
}

// writeFrame writes a single WebSocket frame.
func (c *Conn) writeFrame(opcode byte, payload []byte) error {
	// Build frame header
	header := make([]byte, 2, 10)
	header[0] = 0x80 | opcode // FIN = 1

	length := len(payload)
	if length < 126 {
		header[1] = byte(length)
	} else if length < 65536 {
		header[1] = 126
		header = append(header, byte(length>>8), byte(length))
	} else {
		header[1] = 127
		header = append(header,
			byte(length>>56), byte(length>>48),
			byte(length>>40), byte(length>>32),
			byte(length>>24), byte(length>>16),
			byte(length>>8), byte(length),
		)
	}

	// Write header
	if _, err := c.bufrw.Write(header); err != nil {
		return err
	}

	// Write payload
	if _, err := c.bufrw.Write(payload); err != nil {
		return err
	}

	return c.bufrw.Flush()
}

// handleCloseFrame handles a close control frame.
func (c *Conn) handleCloseFrame(frame *Frame) {
	code := 1000 // Normal closure
	reason := ""

	if len(frame.Payload) >= 2 {
		code = int(frame.Payload[0])<<8 | int(frame.Payload[1])
		reason = string(frame.Payload[2:])
	}

	c.closeCode = code
	c.closeReason = reason

	// Send close response
	closePayload := make([]byte, 2)
	closePayload[0] = byte(code >> 8)
	closePayload[1] = byte(code)
	c.writeFrame(byte(CloseMessage), closePayload)
}

// handlePingFrame handles a ping control frame.
func (c *Conn) handlePingFrame(frame *Frame) {
	c.writeFrame(byte(PongMessage), frame.Payload)
}

// Close closes the WebSocket connection.
func (c *Conn) Close() error {
	return c.CloseWithReason(1000, "normal closure")
}

// CloseWithReason closes with a specific code and reason.
func (c *Conn) CloseWithReason(code int, reason string) error {
	if c.closed.Swap(true) {
		return nil // Already closed
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	// Send close frame
	payload := make([]byte, 2+len(reason))
	payload[0] = byte(code >> 8)
	payload[1] = byte(code)
	copy(payload[2:], reason)
	c.writeFrame(byte(CloseMessage), payload)

	// Update stats
	c.handler.statsMu.Lock()
	c.handler.stats.ActiveConnections--
	c.handler.statsMu.Unlock()

	return c.conn.Close()
}

// IsClosed returns whether the connection is closed.
func (c *Conn) IsClosed() bool {
	return c.closed.Load()
}

// LocalAddr returns the local network address.
func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

// RemoteAddr returns the remote network address.
func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *Conn) recordReceive(size int) {
	c.handler.statsMu.Lock()
	c.handler.stats.MessagesReceived++
	c.handler.stats.BytesReceived += int64(size)
	c.handler.statsMu.Unlock()
}

func (c *Conn) recordSend(size int) {
	c.handler.statsMu.Lock()
	c.handler.stats.MessagesSent++
	c.handler.stats.BytesSent += int64(size)
	c.handler.statsMu.Unlock()
}

// Proxy implements WebSocket proxying.
type Proxy struct {
	config *Config
	stats  Stats
	mu     sync.RWMutex
}

// NewProxy creates a new WebSocket proxy.
func NewProxy(config *Config) *Proxy {
	if config == nil {
		config = DefaultConfig()
	}
	return &Proxy{
		config: config,
	}
}

// ProxyWebSocket proxies a WebSocket connection to an upstream.
func (p *Proxy) ProxyWebSocket(ctx context.Context, clientConn *Conn, upstreamAddr string) error {
	// Connect to upstream
	dialer := &net.Dialer{
		Timeout: 10 * time.Second,
	}

	upstreamConn, err := dialer.DialContext(ctx, "tcp", upstreamAddr)
	if err != nil {
		return fmt.Errorf("connecting to upstream: %w", err)
	}
	defer upstreamConn.Close()

	// Perform WebSocket handshake with upstream
	upstreamWs, err := p.upgradeToUpstream(upstreamConn)
	if err != nil {
		return fmt.Errorf("upgrading to upstream: %w", err)
	}

	// Bidirectional copy
	errCh := make(chan error, 2)

	go func() {
		errCh <- p.copyMessages(clientConn, upstreamWs, "client->upstream")
	}()

	go func() {
		errCh <- p.copyMessages(upstreamWs, clientConn, "upstream->client")
	}()

	// Wait for either direction to close
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// upgradeToUpstream sends WebSocket upgrade request to upstream.
func (p *Proxy) upgradeToUpstream(conn net.Conn) (*Conn, error) {
	// Generate random key
	key := base64.StdEncoding.EncodeToString([]byte("lattice-ws-proxy-"))

	// Send upgrade request
	request := fmt.Sprintf(
		"GET / HTTP/1.1\r\n"+
			"Host: upstream\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Key: %s\r\n"+
			"Sec-WebSocket-Version: 13\r\n"+
			"\r\n",
		key,
	)

	if _, err := conn.Write([]byte(request)); err != nil {
		return nil, err
	}

	// Read response
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil, ErrUpgradeFailed
	}

	// Verify accept key
	acceptKey := ComputeAcceptKey(key)
	if resp.Header.Get(HeaderSecWebSocketAccept) != acceptKey {
		return nil, errors.New("invalid accept key")
	}

	bufrw := bufio.NewReadWriter(reader, bufio.NewWriter(conn))

	return &Conn{
		conn:    conn,
		bufrw:   bufrw,
		config:  p.config,
		handler: NewHandler(p.config),
	}, nil
}

// copyMessages copies messages between two WebSocket connections.
func (p *Proxy) copyMessages(src, dst *Conn, direction string) error {
	for {
		msgType, data, err := src.ReadMessage()
		if err != nil {
			if err == io.EOF || err == ErrConnectionClosed {
				return nil
			}
			return fmt.Errorf("%s read error: %w", direction, err)
		}

		if msgType == CloseMessage {
			dst.Close()
			return nil
		}

		if err := dst.WriteMessage(msgType, data); err != nil {
			return fmt.Errorf("%s write error: %w", direction, err)
		}
	}
}

// Stats returns proxy statistics.
func (p *Proxy) Stats() Stats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stats
}
