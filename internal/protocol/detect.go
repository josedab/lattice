// Package protocol provides automatic protocol detection and routing
// for multi-protocol support including HTTP, gRPC, gRPC-Web, GraphQL,
// WebSocket, and more.
package protocol

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// Protocol represents a detected protocol type.
type Protocol string

const (
	ProtocolHTTP1     Protocol = "http/1.1"
	ProtocolHTTP2     Protocol = "http/2"
	ProtocolGRPC      Protocol = "grpc"
	ProtocolGRPCWeb   Protocol = "grpc-web"
	ProtocolGraphQL   Protocol = "graphql"
	ProtocolWebSocket Protocol = "websocket"
	ProtocolTCP       Protocol = "tcp"
	ProtocolTLS       Protocol = "tls"
	ProtocolHTTP3     Protocol = "http/3"
	ProtocolQUIC      Protocol = "quic"
	ProtocolUnknown   Protocol = "unknown"
)

// Detector provides automatic protocol detection.
type Detector struct {
	config       *DetectorConfig
	handlers     sync.Map // map[Protocol]Handler
	stats        *DetectorStats
	promMetrics  *observability.NextGenMetrics
	listenerName string
}

// DetectorConfig configures the protocol detector.
type DetectorConfig struct {
	// Read timeout for detection
	ReadTimeout time.Duration

	// Maximum bytes to read for detection
	MaxPeekBytes int

	// Enable TLS detection
	EnableTLSDetection bool

	// Enable HTTP/2 prior knowledge detection
	EnableH2CDetection bool

	// Default protocol if detection fails
	DefaultProtocol Protocol

	// Custom detection rules
	CustomRules []DetectionRule
}

// DetectorStats tracks detection statistics.
type DetectorStats struct {
	TotalDetections atomic.Int64
	HTTP1Detected   atomic.Int64
	HTTP2Detected   atomic.Int64
	GRPCDetected    atomic.Int64
	GRPCWebDetected atomic.Int64
	GraphQLDetected atomic.Int64
	WebSocketDetected atomic.Int64
	TLSDetected     atomic.Int64
	UnknownDetected atomic.Int64
	DetectionErrors atomic.Int64
}

// Handler handles requests for a specific protocol.
type Handler interface {
	ServeProtocol(ctx context.Context, conn net.Conn, protocol Protocol) error
}

// HandlerFunc is a function adapter for Handler.
type HandlerFunc func(ctx context.Context, conn net.Conn, protocol Protocol) error

func (f HandlerFunc) ServeProtocol(ctx context.Context, conn net.Conn, protocol Protocol) error {
	return f(ctx, conn, protocol)
}

// DetectionRule represents a custom detection rule.
type DetectionRule struct {
	Name     string
	Protocol Protocol
	Matcher  func(peek []byte, conn net.Conn) bool
	Priority int
}

// NewDetector creates a new protocol detector.
func NewDetector(config *DetectorConfig) *Detector {
	if config == nil {
		config = &DetectorConfig{
			ReadTimeout:        5 * time.Second,
			MaxPeekBytes:       1024,
			EnableTLSDetection: true,
			EnableH2CDetection: true,
			DefaultProtocol:    ProtocolHTTP1,
		}
	}

	return &Detector{
		config:       config,
		stats:        &DetectorStats{},
		listenerName: "main",
	}
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (d *Detector) SetMetricsCollector(m *observability.NextGenMetrics, listenerName string) {
	d.promMetrics = m
	if listenerName != "" {
		d.listenerName = listenerName
	}
}

// RegisterHandler registers a handler for a protocol.
func (d *Detector) RegisterHandler(protocol Protocol, handler Handler) {
	d.handlers.Store(protocol, handler)
}

// Detect detects the protocol from the connection.
func (d *Detector) Detect(conn net.Conn) (Protocol, []byte, error) {
	start := time.Now()
	d.stats.TotalDetections.Add(1)

	// Set read deadline
	if d.config.ReadTimeout > 0 {
		conn.SetReadDeadline(time.Now().Add(d.config.ReadTimeout))
		defer conn.SetReadDeadline(time.Time{})
	}

	// Peek at the connection
	peek := make([]byte, d.config.MaxPeekBytes)
	n, err := conn.Read(peek)
	if err != nil && err != io.EOF {
		d.stats.DetectionErrors.Add(1)
		if d.promMetrics != nil {
			d.promMetrics.RecordProtocolDetectionError(d.listenerName, "read_error")
		}
		return ProtocolUnknown, nil, fmt.Errorf("reading from connection: %w", err)
	}
	peek = peek[:n]

	// Try custom rules first (sorted by priority)
	for _, rule := range d.config.CustomRules {
		if rule.Matcher(peek, conn) {
			d.recordDetection(rule.Protocol)
			d.recordPrometheusMetrics(rule.Protocol, start)
			return rule.Protocol, peek, nil
		}
	}

	// TLS detection
	if d.config.EnableTLSDetection && isTLSHandshake(peek) {
		d.stats.TLSDetected.Add(1)
		d.recordPrometheusMetrics(ProtocolTLS, start)
		return ProtocolTLS, peek, nil
	}

	// HTTP/2 prior knowledge (PRI * HTTP/2.0)
	if d.config.EnableH2CDetection && isHTTP2Preface(peek) {
		d.stats.HTTP2Detected.Add(1)
		d.recordPrometheusMetrics(ProtocolHTTP2, start)
		return ProtocolHTTP2, peek, nil
	}

	// gRPC detection
	if isGRPC(peek) {
		d.stats.GRPCDetected.Add(1)
		d.recordPrometheusMetrics(ProtocolGRPC, start)
		return ProtocolGRPC, peek, nil
	}

	// HTTP request detection
	if isHTTPRequest(peek) {
		protocol, data, err := d.detectHTTPProtocol(peek)
		if err == nil {
			d.recordPrometheusMetrics(protocol, start)
		}
		return protocol, data, err
	}

	// Default protocol
	d.stats.UnknownDetected.Add(1)
	d.recordPrometheusMetrics(d.config.DefaultProtocol, start)
	return d.config.DefaultProtocol, peek, nil
}

func (d *Detector) recordPrometheusMetrics(protocol Protocol, start time.Time) {
	if d.promMetrics != nil {
		d.promMetrics.RecordProtocolDetection(string(protocol), d.listenerName, time.Since(start))
	}
}

func (d *Detector) detectHTTPProtocol(peek []byte) (Protocol, []byte, error) {
	// Parse HTTP headers to determine specific protocol
	headers := parseHTTPHeaders(peek)

	// Check for WebSocket upgrade
	if isWebSocketUpgrade(headers) {
		d.stats.WebSocketDetected.Add(1)
		return ProtocolWebSocket, peek, nil
	}

	// Check for gRPC-Web
	if isGRPCWeb(headers) {
		d.stats.GRPCWebDetected.Add(1)
		return ProtocolGRPCWeb, peek, nil
	}

	// Check for GraphQL
	if isGraphQL(peek, headers) {
		d.stats.GraphQLDetected.Add(1)
		return ProtocolGraphQL, peek, nil
	}

	// Default to HTTP/1.1
	d.stats.HTTP1Detected.Add(1)
	return ProtocolHTTP1, peek, nil
}

func (d *Detector) recordDetection(protocol Protocol) {
	switch protocol {
	case ProtocolHTTP1:
		d.stats.HTTP1Detected.Add(1)
	case ProtocolHTTP2:
		d.stats.HTTP2Detected.Add(1)
	case ProtocolGRPC:
		d.stats.GRPCDetected.Add(1)
	case ProtocolGRPCWeb:
		d.stats.GRPCWebDetected.Add(1)
	case ProtocolGraphQL:
		d.stats.GraphQLDetected.Add(1)
	case ProtocolWebSocket:
		d.stats.WebSocketDetected.Add(1)
	case ProtocolTLS:
		d.stats.TLSDetected.Add(1)
	default:
		d.stats.UnknownDetected.Add(1)
	}
}

// Handle detects and handles the connection.
func (d *Detector) Handle(ctx context.Context, conn net.Conn) error {
	protocol, peek, err := d.Detect(conn)
	if err != nil {
		return fmt.Errorf("detecting protocol: %w", err)
	}

	// Create a buffered connection with peeked data
	bufferedConn := &bufferedConn{
		Conn:   conn,
		reader: io.MultiReader(bytes.NewReader(peek), conn),
	}

	// Get handler
	handler, ok := d.handlers.Load(protocol)
	if !ok {
		// Try fallback to default protocol handler
		handler, ok = d.handlers.Load(d.config.DefaultProtocol)
		if !ok {
			return fmt.Errorf("no handler for protocol: %s", protocol)
		}
	}

	return handler.(Handler).ServeProtocol(ctx, bufferedConn, protocol)
}

// GetStats returns detection statistics.
func (d *Detector) GetStats() map[string]int64 {
	return map[string]int64{
		"total_detections":   d.stats.TotalDetections.Load(),
		"http1_detected":     d.stats.HTTP1Detected.Load(),
		"http2_detected":     d.stats.HTTP2Detected.Load(),
		"grpc_detected":      d.stats.GRPCDetected.Load(),
		"grpc_web_detected":  d.stats.GRPCWebDetected.Load(),
		"graphql_detected":   d.stats.GraphQLDetected.Load(),
		"websocket_detected": d.stats.WebSocketDetected.Load(),
		"tls_detected":       d.stats.TLSDetected.Load(),
		"unknown_detected":   d.stats.UnknownDetected.Load(),
		"detection_errors":   d.stats.DetectionErrors.Load(),
	}
}

// bufferedConn wraps a connection with prepended data.
type bufferedConn struct {
	net.Conn
	reader io.Reader
}

func (c *bufferedConn) Read(p []byte) (n int, err error) {
	return c.reader.Read(p)
}

// Detection helper functions

func isTLSHandshake(data []byte) bool {
	if len(data) < 5 {
		return false
	}
	// TLS record: content type (22=handshake), version (0x0301-0x0303), length
	return data[0] == 0x16 && data[1] == 0x03 && (data[2] >= 0x00 && data[2] <= 0x03)
}

func isHTTP2Preface(data []byte) bool {
	// HTTP/2 connection preface: "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	preface := []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	return len(data) >= len(preface) && bytes.Equal(data[:len(preface)], preface)
}

func isGRPC(data []byte) bool {
	// gRPC uses HTTP/2, check for gRPC content type in headers
	if isHTTP2Preface(data) {
		return true // Could be gRPC, need more context
	}

	// Check for gRPC binary frame (5-byte header: compressed flag + 4-byte length)
	if len(data) >= 5 {
		// First byte is compression flag (0 or 1)
		if data[0] <= 1 {
			// Check if length is reasonable
			length := uint32(data[1])<<24 | uint32(data[2])<<16 | uint32(data[3])<<8 | uint32(data[4])
			return length < 4*1024*1024 // Max 4MB message
		}
	}

	return false
}

func isHTTPRequest(data []byte) bool {
	// Check for HTTP method at the start
	methods := []string{"GET ", "POST ", "PUT ", "DELETE ", "HEAD ", "OPTIONS ", "PATCH ", "CONNECT ", "TRACE "}
	for _, method := range methods {
		if len(data) >= len(method) && string(data[:len(method)]) == method {
			return true
		}
	}
	return false
}

func isWebSocketUpgrade(headers map[string]string) bool {
	upgrade := strings.ToLower(headers["upgrade"])
	connection := strings.ToLower(headers["connection"])
	return upgrade == "websocket" && strings.Contains(connection, "upgrade")
}

func isGRPCWeb(headers map[string]string) bool {
	contentType := strings.ToLower(headers["content-type"])
	return strings.HasPrefix(contentType, "application/grpc-web")
}

func isGraphQL(data []byte, headers map[string]string) bool {
	// Check Content-Type
	contentType := strings.ToLower(headers["content-type"])
	if strings.Contains(contentType, "application/graphql") {
		return true
	}

	// Check for GraphQL path
	if headers["path"] == "/graphql" || strings.HasSuffix(headers["path"], "/graphql") {
		return true
	}

	// Check for GraphQL query structure in body
	body := string(data)
	if strings.Contains(body, `"query"`) || strings.Contains(body, `"mutation"`) {
		return true
	}

	return false
}

func parseHTTPHeaders(data []byte) map[string]string {
	headers := make(map[string]string)

	reader := bufio.NewReader(bytes.NewReader(data))

	// Read request line
	line, err := reader.ReadString('\n')
	if err != nil {
		return headers
	}

	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	if len(parts) >= 2 {
		headers["method"] = parts[0]
		headers["path"] = parts[1]
	}

	// Read headers
	for {
		line, err := reader.ReadString('\n')
		if err != nil || line == "\r\n" || line == "\n" {
			break
		}

		line = strings.TrimSpace(line)
		if idx := strings.Index(line, ":"); idx > 0 {
			key := strings.ToLower(strings.TrimSpace(line[:idx]))
			value := strings.TrimSpace(line[idx+1:])
			headers[key] = value
		}
	}

	return headers
}

// MultiProtocolListener listens for connections and routes based on protocol.
type MultiProtocolListener struct {
	listener net.Listener
	detector *Detector
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewMultiProtocolListener creates a new multi-protocol listener.
func NewMultiProtocolListener(listener net.Listener, detector *Detector) *MultiProtocolListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &MultiProtocolListener{
		listener: listener,
		detector: detector,
		ctx:      ctx,
		cancel:   cancel,
	}
}

// Start starts accepting connections.
func (l *MultiProtocolListener) Start() {
	l.wg.Add(1)
	go l.acceptLoop()
}

func (l *MultiProtocolListener) acceptLoop() {
	defer l.wg.Done()

	for {
		conn, err := l.listener.Accept()
		if err != nil {
			select {
			case <-l.ctx.Done():
				return
			default:
				continue
			}
		}

		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			defer conn.Close()

			if err := l.detector.Handle(l.ctx, conn); err != nil {
				// Log error
			}
		}()
	}
}

// Stop stops the listener.
func (l *MultiProtocolListener) Stop() error {
	l.cancel()
	err := l.listener.Close()
	l.wg.Wait()
	return err
}

// ProtocolRouter routes HTTP requests based on detected protocol.
type ProtocolRouter struct {
	detector   *Detector
	handlers   map[Protocol]http.Handler
	defaultHandler http.Handler
	mu         sync.RWMutex
}

// NewProtocolRouter creates a new protocol router.
func NewProtocolRouter(detector *Detector) *ProtocolRouter {
	return &ProtocolRouter{
		detector: detector,
		handlers: make(map[Protocol]http.Handler),
	}
}

// Handle registers a handler for a protocol.
func (r *ProtocolRouter) Handle(protocol Protocol, handler http.Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[protocol] = handler
}

// SetDefault sets the default handler.
func (r *ProtocolRouter) SetDefault(handler http.Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defaultHandler = handler
}

// ServeHTTP implements http.Handler.
func (r *ProtocolRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	protocol := r.detectHTTPProtocol(req)

	r.mu.RLock()
	handler, ok := r.handlers[protocol]
	if !ok {
		handler = r.defaultHandler
	}
	r.mu.RUnlock()

	if handler != nil {
		handler.ServeHTTP(w, req)
	} else {
		http.Error(w, "No handler for protocol", http.StatusNotImplemented)
	}
}

func (r *ProtocolRouter) detectHTTPProtocol(req *http.Request) Protocol {
	// Check for WebSocket upgrade
	if strings.ToLower(req.Header.Get("Upgrade")) == "websocket" {
		return ProtocolWebSocket
	}

	// Check for gRPC-Web
	contentType := strings.ToLower(req.Header.Get("Content-Type"))
	if strings.HasPrefix(contentType, "application/grpc-web") {
		return ProtocolGRPCWeb
	}

	// Check for gRPC
	if strings.HasPrefix(contentType, "application/grpc") {
		return ProtocolGRPC
	}

	// Check for GraphQL
	if req.URL.Path == "/graphql" || strings.HasSuffix(req.URL.Path, "/graphql") {
		return ProtocolGraphQL
	}
	if strings.Contains(contentType, "application/graphql") {
		return ProtocolGraphQL
	}

	// Check HTTP version
	if req.ProtoMajor == 2 {
		return ProtocolHTTP2
	}

	return ProtocolHTTP1
}

// ContentTypeDetector detects protocol from Content-Type header.
type ContentTypeDetector struct {
	rules []ContentTypeRule
}

// ContentTypeRule maps content type to protocol.
type ContentTypeRule struct {
	ContentType string
	Protocol    Protocol
	Prefix      bool // Match as prefix
}

// NewContentTypeDetector creates a new content type detector.
func NewContentTypeDetector() *ContentTypeDetector {
	return &ContentTypeDetector{
		rules: []ContentTypeRule{
			{ContentType: "application/grpc-web", Protocol: ProtocolGRPCWeb, Prefix: true},
			{ContentType: "application/grpc", Protocol: ProtocolGRPC, Prefix: true},
			{ContentType: "application/graphql", Protocol: ProtocolGraphQL, Prefix: true},
			{ContentType: "application/json", Protocol: ProtocolHTTP1, Prefix: true},
		},
	}
}

// AddRule adds a detection rule.
func (d *ContentTypeDetector) AddRule(rule ContentTypeRule) {
	d.rules = append(d.rules, rule)
}

// Detect detects protocol from content type.
func (d *ContentTypeDetector) Detect(contentType string) Protocol {
	contentType = strings.ToLower(contentType)

	for _, rule := range d.rules {
		if rule.Prefix {
			if strings.HasPrefix(contentType, rule.ContentType) {
				return rule.Protocol
			}
		} else {
			if contentType == rule.ContentType {
				return rule.Protocol
			}
		}
	}

	return ProtocolUnknown
}

// SNIDetector detects protocol from TLS SNI.
type SNIDetector struct {
	rules map[string]Protocol
	mu    sync.RWMutex
}

// NewSNIDetector creates a new SNI detector.
func NewSNIDetector() *SNIDetector {
	return &SNIDetector{
		rules: make(map[string]Protocol),
	}
}

// AddRule adds a SNI to protocol mapping.
func (d *SNIDetector) AddRule(sni string, protocol Protocol) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rules[sni] = protocol
}

// Detect detects protocol from SNI.
func (d *SNIDetector) Detect(sni string) Protocol {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if protocol, ok := d.rules[sni]; ok {
		return protocol
	}

	// Try wildcard matching
	parts := strings.Split(sni, ".")
	for i := 0; i < len(parts); i++ {
		wildcard := "*." + strings.Join(parts[i+1:], ".")
		if protocol, ok := d.rules[wildcard]; ok {
			return protocol
		}
	}

	return ProtocolUnknown
}

// ProtocolNegotiator negotiates protocols for ALPN.
type ProtocolNegotiator struct {
	preferred []string
	supported map[string]bool
}

// NewProtocolNegotiator creates a new protocol negotiator.
func NewProtocolNegotiator(protocols []string) *ProtocolNegotiator {
	supported := make(map[string]bool)
	for _, p := range protocols {
		supported[p] = true
	}

	return &ProtocolNegotiator{
		preferred: protocols,
		supported: supported,
	}
}

// Negotiate negotiates a protocol from client proposals.
func (n *ProtocolNegotiator) Negotiate(clientProtos []string) string {
	// Try to match in order of server preference
	for _, p := range n.preferred {
		for _, cp := range clientProtos {
			if p == cp {
				return p
			}
		}
	}

	// Fall back to first client protocol if supported
	for _, cp := range clientProtos {
		if n.supported[cp] {
			return cp
		}
	}

	return ""
}

// GetPreferred returns preferred protocols for ALPN.
func (n *ProtocolNegotiator) GetPreferred() []string {
	return n.preferred
}

// ProtocolMetrics provides metrics for protocol detection.
type ProtocolMetrics struct {
	detector *Detector
}

// NewProtocolMetrics creates protocol metrics.
func NewProtocolMetrics(detector *Detector) *ProtocolMetrics {
	return &ProtocolMetrics{detector: detector}
}

// GetMetrics returns current metrics.
func (m *ProtocolMetrics) GetMetrics() map[string]interface{} {
	stats := m.detector.GetStats()

	total := float64(stats["total_detections"])
	if total == 0 {
		total = 1 // Avoid division by zero
	}

	return map[string]interface{}{
		"total":      stats["total_detections"],
		"by_protocol": map[string]interface{}{
			"http1":     stats["http1_detected"],
			"http2":     stats["http2_detected"],
			"grpc":      stats["grpc_detected"],
			"grpc_web":  stats["grpc_web_detected"],
			"graphql":   stats["graphql_detected"],
			"websocket": stats["websocket_detected"],
			"tls":       stats["tls_detected"],
			"unknown":   stats["unknown_detected"],
		},
		"percentages": map[string]float64{
			"http1":     float64(stats["http1_detected"]) / total * 100,
			"http2":     float64(stats["http2_detected"]) / total * 100,
			"grpc":      float64(stats["grpc_detected"]) / total * 100,
			"grpc_web":  float64(stats["grpc_web_detected"]) / total * 100,
			"graphql":   float64(stats["graphql_detected"]) / total * 100,
			"websocket": float64(stats["websocket_detected"]) / total * 100,
		},
		"error_rate": float64(stats["detection_errors"]) / total * 100,
	}
}
