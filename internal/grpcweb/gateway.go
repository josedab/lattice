package grpcweb

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// Logger defines the structured logging interface for the gRPC-Web gateway.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopLogger struct{}

func (noopLogger) Info(_ string, _ ...map[string]any)  {}
func (noopLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopLogger) Error(_ string, _ ...map[string]any) {}

// Gateway provides gRPC-Web to gRPC translation.
type Gateway struct {
	config      *GatewayConfig
	backend     BackendDialer
	stats       *GatewayStats
	promMetrics *observability.NextGenMetrics
	logger      Logger
	mu          sync.RWMutex
}

// GatewayConfig configures the gRPC-Web gateway.
type GatewayConfig struct {
	// Backend gRPC server address
	BackendAddr string

	// Allow origins for CORS
	AllowedOrigins []string

	// Allow all origins (for development)
	AllowAllOrigins bool

	// Max message size
	MaxMessageSize int

	// Request timeout
	RequestTimeout time.Duration

	// Enable websocket transport
	EnableWebsocket bool

	// Enable streaming
	EnableStreaming bool

	// Compression support
	EnableCompression bool

	// Custom headers to forward
	ForwardHeaders []string

	// Headers to strip from response
	StripHeaders []string
}

// GatewayStats tracks gateway statistics.
type GatewayStats struct {
	RequestsTotal        atomic.Int64
	RequestsSucceeded    atomic.Int64
	RequestsFailed       atomic.Int64
	BytesReceived        atomic.Int64
	BytesSent            atomic.Int64
	StreamsOpened        atomic.Int64
	StreamsClosed        atomic.Int64
	WebsocketConnections atomic.Int64
	AvgLatencyMs         atomic.Int64
}

// BackendDialer dials backend gRPC connections.
type BackendDialer interface {
	Dial(ctx context.Context, addr string) (BackendConn, error)
}

// BackendConn represents a backend gRPC connection.
type BackendConn interface {
	Invoke(ctx context.Context, method string, req []byte, opts ...CallOption) ([]byte, error)
	NewStream(ctx context.Context, method string, opts ...CallOption) (ClientStream, error)
	Close() error
}

// ClientStream represents a client-side stream.
type ClientStream interface {
	Send(msg []byte) error
	Recv() ([]byte, error)
	CloseSend() error
	Close() error
}

// CallOption represents a call option.
type CallOption interface {
	apply(*callOptions)
}

type callOptions struct {
	headers  map[string]string
	timeout  time.Duration
	compress bool
}

// ContentType constants for gRPC-Web.
const (
	ContentTypeGRPCWeb          = "application/grpc-web"
	ContentTypeGRPCWebProto     = "application/grpc-web+proto"
	ContentTypeGRPCWebText      = "application/grpc-web-text"
	ContentTypeGRPCWebTextProto = "application/grpc-web-text+proto"
)

// Frame flags.
const (
	FlagData     = 0x00
	FlagTrailers = 0x80
)

// NewGateway creates a new gRPC-Web gateway.
func NewGateway(config *GatewayConfig) *Gateway {
	if config == nil {
		config = &GatewayConfig{
			MaxMessageSize:    4 * 1024 * 1024, // 4MB
			RequestTimeout:    30 * time.Second,
			EnableWebsocket:   true,
			EnableStreaming:   true,
			EnableCompression: true,
		}
	}

	return &Gateway{
		config: config,
		stats:  &GatewayStats{},
		logger: noopLogger{},
	}
}

// SetLogger sets the structured logger for the gateway.
func (g *Gateway) SetLogger(l Logger) {
	if l != nil {
		g.logger = l
	}
}

// SetBackendDialer sets the backend dialer.
func (g *Gateway) SetBackendDialer(dialer BackendDialer) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.backend = dialer
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (g *Gateway) SetMetricsCollector(m *observability.NextGenMetrics) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.promMetrics = m
}

// ServeHTTP implements http.Handler.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.stats.RequestsTotal.Add(1)
	start := time.Now()
	method := r.URL.Path

	// Handle CORS preflight
	if r.Method == http.MethodOptions {
		g.handleCORS(w, r)
		return
	}

	// Validate content type
	contentType := r.Header.Get("Content-Type")
	if !g.isGRPCWebContentType(contentType) {
		g.stats.RequestsFailed.Add(1)
		if g.promMetrics != nil {
			g.promMetrics.RecordGRPCWebRequest(method, contentType, "error", time.Since(start))
			g.promMetrics.RecordGRPCWebError(method, "INVALID_CONTENT_TYPE")
		}
		http.Error(w, "invalid content type", http.StatusUnsupportedMediaType)
		return
	}

	// Add CORS headers
	g.addCORSHeaders(w, r)

	// Check for websocket upgrade
	if g.config.EnableWebsocket && isWebSocketRequest(r) {
		g.handleWebSocket(w, r)
		return
	}

	// Handle gRPC-Web request
	if err := g.handleGRPCWeb(w, r); err != nil {
		g.stats.RequestsFailed.Add(1)
		duration := time.Since(start)
		if g.promMetrics != nil {
			g.promMetrics.RecordGRPCWebRequest(method, contentType, "error", duration)
			g.promMetrics.RecordGRPCWebError(method, extractGRPCErrorCode(err))
		}
		g.writeError(w, contentType, err)
		return
	}

	g.stats.RequestsSucceeded.Add(1)
	duration := time.Since(start)
	latency := duration.Milliseconds()
	g.stats.AvgLatencyMs.Store(latency)

	// Record Prometheus metrics
	if g.promMetrics != nil {
		g.promMetrics.RecordGRPCWebRequest(method, contentType, "success", duration)
	}
}

func (g *Gateway) isGRPCWebContentType(ct string) bool {
	ct = strings.ToLower(strings.TrimSpace(ct))
	return strings.HasPrefix(ct, ContentTypeGRPCWeb) ||
		strings.HasPrefix(ct, ContentTypeGRPCWebProto) ||
		strings.HasPrefix(ct, ContentTypeGRPCWebText) ||
		strings.HasPrefix(ct, ContentTypeGRPCWebTextProto)
}

func (g *Gateway) handleCORS(w http.ResponseWriter, r *http.Request) {
	g.addCORSHeaders(w, r)
	w.WriteHeader(http.StatusNoContent)
}

func (g *Gateway) addCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return
	}

	if g.config.AllowAllOrigins {
		w.Header().Set("Access-Control-Allow-Origin", "*")
	} else if g.isAllowedOrigin(origin) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
	}

	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Grpc-Web, X-User-Agent, Grpc-Timeout")
	w.Header().Set("Access-Control-Expose-Headers", "Grpc-Status, Grpc-Message, Grpc-Encoding")
	w.Header().Set("Access-Control-Max-Age", "86400")
}

func (g *Gateway) isAllowedOrigin(origin string) bool {
	for _, allowed := range g.config.AllowedOrigins {
		if allowed == origin || allowed == "*" {
			return true
		}
	}
	return false
}

func (g *Gateway) handleGRPCWeb(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	if g.config.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.config.RequestTimeout)
		defer cancel()
	}

	// Parse timeout from header
	if timeout := r.Header.Get("Grpc-Timeout"); timeout != "" {
		if d, err := parseGRPCTimeout(timeout); err == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d)
			defer cancel()
		}
	}

	// Get the method from the URL path
	method := r.URL.Path

	// Read request body
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(g.config.MaxMessageSize)))
	if err != nil {
		return fmt.Errorf("reading request body: %w", err)
	}
	g.stats.BytesReceived.Add(int64(len(body)))

	// Check if this is base64 encoded (text mode)
	isTextMode := strings.Contains(r.Header.Get("Content-Type"), "text")
	if isTextMode {
		decoded, err := base64.StdEncoding.DecodeString(string(body))
		if err != nil {
			return fmt.Errorf("decoding base64 body: %w", err)
		}
		body = decoded
	}

	// Parse the gRPC-Web frame
	msg, err := g.parseFrame(body)
	if err != nil {
		return fmt.Errorf("parsing frame: %w", err)
	}

	// Dial backend
	g.mu.RLock()
	backend := g.backend
	g.mu.RUnlock()

	if backend == nil {
		return fmt.Errorf("no backend configured")
	}

	conn, err := backend.Dial(ctx, g.config.BackendAddr)
	if err != nil {
		return fmt.Errorf("dialing backend: %w", err)
	}
	defer conn.Close()

	// Invoke the method
	resp, err := conn.Invoke(ctx, method, msg)
	if err != nil {
		return err
	}

	// Record bytes in Prometheus metrics
	if g.promMetrics != nil {
		g.promMetrics.RecordGRPCWebBytes(method, int64(len(body)), int64(len(resp)))
	}

	// Write response
	return g.writeResponse(w, r, resp, isTextMode)
}

func (g *Gateway) parseFrame(data []byte) ([]byte, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("frame too short")
	}

	// First byte is flags (0 = data, 0x80 = trailers)
	flag := data[0]
	if flag != FlagData && flag != FlagTrailers {
		return nil, fmt.Errorf("invalid frame flag: %d", flag)
	}

	// Next 4 bytes are message length (big endian)
	length := binary.BigEndian.Uint32(data[1:5])
	if int(length) > len(data)-5 {
		return nil, fmt.Errorf("frame length mismatch")
	}

	return data[5 : 5+length], nil
}

func (g *Gateway) writeResponse(w http.ResponseWriter, r *http.Request, msg []byte, textMode bool) error {
	// Build response frame
	frame := make([]byte, 5+len(msg))
	frame[0] = FlagData
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(msg)))
	copy(frame[5:], msg)

	// Build trailers frame
	trailers := "grpc-status:0\r\n"
	trailersFrame := make([]byte, 5+len(trailers))
	trailersFrame[0] = FlagTrailers
	binary.BigEndian.PutUint32(trailersFrame[1:5], uint32(len(trailers)))
	copy(trailersFrame[5:], trailers)

	// Combine frames
	response := append(frame, trailersFrame...)

	// Encode if text mode
	if textMode {
		encoded := base64.StdEncoding.EncodeToString(response)
		response = []byte(encoded)
		w.Header().Set("Content-Type", ContentTypeGRPCWebText)
	} else {
		w.Header().Set("Content-Type", ContentTypeGRPCWebProto)
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(response)))
	w.WriteHeader(http.StatusOK)

	n, err := w.Write(response)
	g.stats.BytesSent.Add(int64(n))
	return err
}

func (g *Gateway) writeError(w http.ResponseWriter, contentType string, err error) {
	status := "13" // INTERNAL
	message := err.Error()

	// Check for specific error types
	if strings.Contains(err.Error(), "deadline") || strings.Contains(err.Error(), "timeout") {
		status = "4" // DEADLINE_EXCEEDED
	} else if strings.Contains(err.Error(), "not found") {
		status = "5" // NOT_FOUND
	} else if strings.Contains(err.Error(), "permission") || strings.Contains(err.Error(), "unauthorized") {
		status = "7" // PERMISSION_DENIED
	}

	// Build trailers
	trailers := fmt.Sprintf("grpc-status:%s\r\ngrpc-message:%s\r\n", status, message)
	trailersFrame := make([]byte, 5+len(trailers))
	trailersFrame[0] = FlagTrailers
	binary.BigEndian.PutUint32(trailersFrame[1:5], uint32(len(trailers)))
	copy(trailersFrame[5:], trailers)

	isTextMode := strings.Contains(contentType, "text")
	if isTextMode {
		encoded := base64.StdEncoding.EncodeToString(trailersFrame)
		w.Header().Set("Content-Type", ContentTypeGRPCWebText)
		w.Write([]byte(encoded))
	} else {
		w.Header().Set("Content-Type", ContentTypeGRPCWebProto)
		w.Write(trailersFrame)
	}
}

func (g *Gateway) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	g.stats.WebsocketConnections.Add(1)
	defer g.stats.WebsocketConnections.Add(-1)

	// Record WebSocket connection in Prometheus metrics
	if g.promMetrics != nil {
		g.promMetrics.SetGRPCWebWebsocketConns(int(g.stats.WebsocketConnections.Load()))
		defer func() {
			g.promMetrics.SetGRPCWebWebsocketConns(int(g.stats.WebsocketConnections.Load()))
		}()
	}

	// Validate WebSocket upgrade headers
	if r.Header.Get("Sec-WebSocket-Protocol") == "" {
		http.Error(w, "missing Sec-WebSocket-Protocol header", http.StatusBadRequest)
		return
	}

	// Get the gRPC method from the URL path
	method := r.URL.Path

	// Create stream handler
	streamHandler := g.NewStreamHandler(method, false)

	// Open stream to backend
	ctx := r.Context()
	if g.config.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.config.RequestTimeout)
		defer cancel()
	}

	if err := streamHandler.Open(ctx); err != nil {
		g.logger.Error("failed to open backend stream", map[string]any{"error": err.Error()})
		http.Error(w, "failed to connect to backend", http.StatusBadGateway)
		return
	}
	defer streamHandler.Close()

	// Perform WebSocket upgrade using hijacker
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "WebSocket upgrade not supported", http.StatusInternalServerError)
		return
	}

	conn, bufrw, err := hijacker.Hijack()
	if err != nil {
		g.logger.Error("websocket hijack failed", map[string]any{"error": err.Error()})
		http.Error(w, "WebSocket upgrade failed", http.StatusInternalServerError)
		return
	}
	defer conn.Close()

	// Send WebSocket upgrade response
	acceptKey := computeWebSocketAcceptKey(r.Header.Get("Sec-WebSocket-Key"))
	response := fmt.Sprintf(
		"HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: %s\r\n"+
			"Sec-WebSocket-Protocol: grpc-websockets\r\n\r\n",
		acceptKey,
	)
	if _, err := bufrw.WriteString(response); err != nil {
		return
	}
	if err := bufrw.Flush(); err != nil {
		return
	}

	// Create WebSocket connection wrapper
	wsConn := &webSocketConn{
		conn:    conn,
		bufrw:   bufrw,
		handler: streamHandler,
	}

	// Run bidirectional message loop
	wsConn.run(ctx)
}

// webSocketConn wraps a hijacked connection for WebSocket communication.
type webSocketConn struct {
	conn    net.Conn
	bufrw   *bufio.ReadWriter
	handler *StreamHandler
	mu      sync.Mutex
}

// run handles bidirectional WebSocket communication.
func (ws *webSocketConn) run(ctx context.Context) {
	var wg sync.WaitGroup
	done := make(chan struct{})

	// Read from WebSocket, send to backend
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)

		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			// Read WebSocket frame
			frame, err := ws.readFrame()
			if err != nil {
				return
			}

			// Send to backend stream
			if err := ws.handler.Send(frame); err != nil {
				return
			}
		}
	}()

	// Read from backend, write to WebSocket
	wg.Add(1)
	go func() {
		defer wg.Done()

		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			default:
			}

			// Receive from backend stream
			data, err := ws.handler.Recv()
			if err != nil {
				return
			}

			// Write WebSocket frame
			if err := ws.writeFrame(data); err != nil {
				return
			}
		}
	}()

	wg.Wait()
}

// readFrame reads a WebSocket frame.
func (ws *webSocketConn) readFrame() ([]byte, error) {
	// Read frame header (2 bytes minimum)
	header := make([]byte, 2)
	if _, err := io.ReadFull(ws.bufrw, header); err != nil {
		return nil, err
	}

	// Parse header
	// fin := header[0]&0x80 != 0
	// opcode := header[0] & 0x0F
	masked := header[1]&0x80 != 0
	payloadLen := int(header[1] & 0x7F)

	// Extended payload length
	if payloadLen == 126 {
		extLen := make([]byte, 2)
		if _, err := io.ReadFull(ws.bufrw, extLen); err != nil {
			return nil, err
		}
		payloadLen = int(binary.BigEndian.Uint16(extLen))
	} else if payloadLen == 127 {
		extLen := make([]byte, 8)
		if _, err := io.ReadFull(ws.bufrw, extLen); err != nil {
			return nil, err
		}
		payloadLen = int(binary.BigEndian.Uint64(extLen))
	}

	// Read masking key if present
	var maskKey [4]byte
	if masked {
		if _, err := io.ReadFull(ws.bufrw, maskKey[:]); err != nil {
			return nil, err
		}
	}

	// Read payload
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(ws.bufrw, payload); err != nil {
		return nil, err
	}

	// Unmask payload if needed
	if masked {
		for i := range payload {
			payload[i] ^= maskKey[i%4]
		}
	}

	return payload, nil
}

// writeFrame writes a WebSocket frame.
func (ws *webSocketConn) writeFrame(data []byte) error {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	// Frame header: FIN + opcode (binary)
	header := []byte{0x82}

	// Payload length
	payloadLen := len(data)
	if payloadLen <= 125 {
		header = append(header, byte(payloadLen))
	} else if payloadLen <= 65535 {
		header = append(header, 126)
		lenBytes := make([]byte, 2)
		binary.BigEndian.PutUint16(lenBytes, uint16(payloadLen))
		header = append(header, lenBytes...)
	} else {
		header = append(header, 127)
		lenBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(lenBytes, uint64(payloadLen))
		header = append(header, lenBytes...)
	}

	// Write header and payload
	if _, err := ws.bufrw.Write(header); err != nil {
		return err
	}
	if _, err := ws.bufrw.Write(data); err != nil {
		return err
	}
	return ws.bufrw.Flush()
}

// computeWebSocketAcceptKey computes the Sec-WebSocket-Accept key.
func computeWebSocketAcceptKey(clientKey string) string {
	const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	h := sha1.New()
	h.Write([]byte(clientKey + wsGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func isWebSocketRequest(r *http.Request) bool {
	return strings.ToLower(r.Header.Get("Upgrade")) == "websocket"
}

func extractGRPCErrorCode(err error) string {
	errMsg := err.Error()
	if strings.Contains(errMsg, "deadline") || strings.Contains(errMsg, "timeout") {
		return "DEADLINE_EXCEEDED"
	}
	if strings.Contains(errMsg, "not found") {
		return "NOT_FOUND"
	}
	if strings.Contains(errMsg, "permission") || strings.Contains(errMsg, "unauthorized") {
		return "PERMISSION_DENIED"
	}
	if strings.Contains(errMsg, "unavailable") {
		return "UNAVAILABLE"
	}
	return "INTERNAL"
}

func parseGRPCTimeout(timeout string) (time.Duration, error) {
	if len(timeout) < 2 {
		return 0, fmt.Errorf("invalid timeout format")
	}

	value := timeout[:len(timeout)-1]
	unit := timeout[len(timeout)-1]

	v, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, err
	}

	switch unit {
	case 'H':
		return time.Duration(v) * time.Hour, nil
	case 'M':
		return time.Duration(v) * time.Minute, nil
	case 'S':
		return time.Duration(v) * time.Second, nil
	case 'm':
		return time.Duration(v) * time.Millisecond, nil
	case 'u':
		return time.Duration(v) * time.Microsecond, nil
	case 'n':
		return time.Duration(v) * time.Nanosecond, nil
	default:
		return 0, fmt.Errorf("unknown timeout unit: %c", unit)
	}
}

// GetStats returns gateway statistics.
func (g *Gateway) GetStats() map[string]int64 {
	return map[string]int64{
		"requests_total":        g.stats.RequestsTotal.Load(),
		"requests_succeeded":    g.stats.RequestsSucceeded.Load(),
		"requests_failed":       g.stats.RequestsFailed.Load(),
		"bytes_received":        g.stats.BytesReceived.Load(),
		"bytes_sent":            g.stats.BytesSent.Load(),
		"streams_opened":        g.stats.StreamsOpened.Load(),
		"streams_closed":        g.stats.StreamsClosed.Load(),
		"websocket_connections": g.stats.WebsocketConnections.Load(),
		"avg_latency_ms":        g.stats.AvgLatencyMs.Load(),
	}
}

// StreamHandler handles bidirectional streaming for gRPC-Web.
type StreamHandler struct {
	gateway    *Gateway
	method     string
	conn       BackendConn
	stream     ClientStream
	textMode   bool
	startTime  time.Time
	recvBuffer bytes.Buffer
	mu         sync.Mutex
}

// NewStreamHandler creates a new stream handler.
func (g *Gateway) NewStreamHandler(method string, textMode bool) *StreamHandler {
	return &StreamHandler{
		gateway:  g,
		method:   method,
		textMode: textMode,
	}
}

// Open opens the stream connection.
func (h *StreamHandler) Open(ctx context.Context) error {
	h.gateway.mu.RLock()
	backend := h.gateway.backend
	h.gateway.mu.RUnlock()

	if backend == nil {
		return fmt.Errorf("no backend configured")
	}

	conn, err := backend.Dial(ctx, h.gateway.config.BackendAddr)
	if err != nil {
		return fmt.Errorf("dialing backend: %w", err)
	}
	h.conn = conn

	stream, err := conn.NewStream(ctx, h.method)
	if err != nil {
		conn.Close()
		return fmt.Errorf("opening stream: %w", err)
	}
	h.stream = stream
	h.startTime = time.Now()

	h.gateway.stats.StreamsOpened.Add(1)

	// Record stream opened in Prometheus metrics
	if h.gateway.promMetrics != nil {
		h.gateway.promMetrics.SetGRPCWebStreamsActive("bidirectional", int(h.gateway.stats.StreamsOpened.Load()-h.gateway.stats.StreamsClosed.Load()))
	}
	return nil
}

// Send sends a message on the stream.
func (h *StreamHandler) Send(data []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.stream == nil {
		return fmt.Errorf("stream not open")
	}

	// Decode if text mode
	if h.textMode {
		decoded, err := base64.StdEncoding.DecodeString(string(data))
		if err != nil {
			return fmt.Errorf("decoding base64: %w", err)
		}
		data = decoded
	}

	// Parse frame
	msg, err := h.gateway.parseFrame(data)
	if err != nil {
		return fmt.Errorf("parsing frame: %w", err)
	}

	return h.stream.Send(msg)
}

// Recv receives a message from the stream.
func (h *StreamHandler) Recv() ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.stream == nil {
		return nil, fmt.Errorf("stream not open")
	}

	msg, err := h.stream.Recv()
	if err != nil {
		return nil, err
	}

	// Build frame
	frame := make([]byte, 5+len(msg))
	frame[0] = FlagData
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(msg)))
	copy(frame[5:], msg)

	// Encode if text mode
	if h.textMode {
		return []byte(base64.StdEncoding.EncodeToString(frame)), nil
	}
	return frame, nil
}

// Close closes the stream.
func (h *StreamHandler) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.gateway.stats.StreamsClosed.Add(1)
	duration := time.Since(h.startTime)

	// Record stream metrics in Prometheus
	if h.gateway.promMetrics != nil {
		h.gateway.promMetrics.RecordGRPCWebStream(h.method, "bidirectional", duration)
		h.gateway.promMetrics.SetGRPCWebStreamsActive("bidirectional", int(h.gateway.stats.StreamsOpened.Load()-h.gateway.stats.StreamsClosed.Load()))
	}

	if h.stream != nil {
		h.stream.Close()
	}
	if h.conn != nil {
		return h.conn.Close()
	}
	return nil
}

// SimpleBackendDialer implements BackendDialer using HTTP/2.
type SimpleBackendDialer struct {
	client *http.Client
}

// NewSimpleBackendDialer creates a new simple backend dialer.
func NewSimpleBackendDialer() *SimpleBackendDialer {
	return &SimpleBackendDialer{
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// Dial dials a backend gRPC server.
func (d *SimpleBackendDialer) Dial(ctx context.Context, addr string) (BackendConn, error) {
	return &simpleBackendConn{
		addr:   addr,
		client: d.client,
	}, nil
}

type simpleBackendConn struct {
	addr   string
	client *http.Client
}

func (c *simpleBackendConn) Invoke(ctx context.Context, method string, req []byte, opts ...CallOption) ([]byte, error) {
	// Build gRPC frame
	frame := make([]byte, 5+len(req))
	frame[0] = 0 // No compression
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(req)))
	copy(frame[5:], req)

	// Create request
	url := fmt.Sprintf("http://%s%s", c.addr, method)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(frame))
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/grpc")
	httpReq.Header.Set("TE", "trailers")

	// Send request
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("sending request: %w", err)
	}
	defer resp.Body.Close()

	// Read response
	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
	if err != nil {
		return nil, fmt.Errorf("reading response: %w", err)
	}

	// Parse gRPC frame
	if len(body) < 5 {
		return nil, fmt.Errorf("response too short")
	}

	length := binary.BigEndian.Uint32(body[1:5])
	if int(length) > len(body)-5 {
		return nil, fmt.Errorf("frame length mismatch")
	}

	return body[5 : 5+length], nil
}

func (c *simpleBackendConn) NewStream(ctx context.Context, method string, opts ...CallOption) (ClientStream, error) {
	return nil, fmt.Errorf("streaming not supported in simple dialer")
}

func (c *simpleBackendConn) Close() error {
	return nil
}
