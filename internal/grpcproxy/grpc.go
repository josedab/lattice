package grpcproxy

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// StreamType represents the type of gRPC stream.
type StreamType int

const (
	StreamUnary StreamType = iota
	StreamServerStreaming
	StreamClientStreaming
	StreamBidirectional
)

func (s StreamType) String() string {
	switch s {
	case StreamUnary:
		return "unary"
	case StreamServerStreaming:
		return "server_streaming"
	case StreamClientStreaming:
		return "client_streaming"
	case StreamBidirectional:
		return "bidirectional"
	default:
		return "unknown"
	}
}

// Gateway is the main gRPC gateway/proxy.
type Gateway struct {
	config   *GatewayConfig
	services sync.Map // map[string]*ServiceDescriptor
	pool     *ConnectionPool
	stats    *GatewayStats
	running  atomic.Bool
}

// GatewayConfig configures the gRPC gateway.
type GatewayConfig struct {
	// Listen address for gRPC
	ListenAddr string

	// Enable gRPC-Web support
	EnableGRPCWeb bool

	// Enable REST transcoding
	EnableTranscoding bool

	// Default timeout for RPCs
	DefaultTimeout time.Duration

	// Max message size
	MaxMessageSize int

	// Max concurrent streams per connection
	MaxConcurrentStreams int

	// Keepalive settings
	KeepaliveTime    time.Duration
	KeepaliveTimeout time.Duration

	// Load balancer type
	LoadBalancer string

	// Retry configuration
	MaxRetries    int
	RetryBackoff  time.Duration
	RetryableCode []int
}

// DefaultGatewayConfig returns sensible defaults.
func DefaultGatewayConfig() *GatewayConfig {
	return &GatewayConfig{
		ListenAddr:           ":50051",
		EnableGRPCWeb:        true,
		EnableTranscoding:    true,
		DefaultTimeout:       30 * time.Second,
		MaxMessageSize:       4 * 1024 * 1024, // 4MB
		MaxConcurrentStreams: 100,
		KeepaliveTime:        30 * time.Second,
		KeepaliveTimeout:     10 * time.Second,
		LoadBalancer:         "round_robin",
		MaxRetries:           3,
		RetryBackoff:         100 * time.Millisecond,
		RetryableCode:        []int{14}, // UNAVAILABLE
	}
}

// GatewayStats tracks gateway statistics.
type GatewayStats struct {
	TotalRPCs       atomic.Int64
	UnaryRPCs       atomic.Int64
	StreamingRPCs   atomic.Int64
	SuccessfulRPCs  atomic.Int64
	FailedRPCs      atomic.Int64
	ActiveStreams   atomic.Int64
	TranscodedCalls atomic.Int64
	GRPCWebCalls    atomic.Int64
	BytesSent       atomic.Int64
	BytesReceived   atomic.Int64
	AvgLatencyNs    atomic.Int64
}

// NewGateway creates a new gRPC gateway.
func NewGateway(config *GatewayConfig) *Gateway {
	if config == nil {
		config = DefaultGatewayConfig()
	}

	return &Gateway{
		config: config,
		pool:   NewConnectionPool(config.MaxConcurrentStreams),
		stats:  &GatewayStats{},
	}
}

// ServiceDescriptor describes a gRPC service.
type ServiceDescriptor struct {
	Name     string                       `json:"name"`
	Package  string                       `json:"package"`
	Methods  map[string]*MethodDescriptor `json:"methods"`
	Backends []string                     `json:"backends"`
}

// MethodDescriptor describes a gRPC method.
type MethodDescriptor struct {
	Name        string        `json:"name"`
	FullName    string        `json:"full_name"`
	StreamType  StreamType    `json:"stream_type"`
	InputType   string        `json:"input_type"`
	OutputType  string        `json:"output_type"`
	HTTPBinding *HTTPBinding  `json:"http_binding,omitempty"`
	Timeout     time.Duration `json:"timeout,omitempty"`
	RetryPolicy *RetryPolicy  `json:"retry_policy,omitempty"`
}

// HTTPBinding describes HTTP-to-gRPC mapping.
type HTTPBinding struct {
	Method      string            `json:"method"`  // GET, POST, PUT, DELETE, PATCH
	Pattern     string            `json:"pattern"` // URL pattern with path params
	Body        string            `json:"body"`    // "*" for whole body, field name, or empty
	PathParams  map[string]string `json:"path_params,omitempty"`
	QueryParams []string          `json:"query_params,omitempty"`
}

// RetryPolicy configures retry behavior.
type RetryPolicy struct {
	MaxRetries        int           `json:"max_retries"`
	InitialBackoff    time.Duration `json:"initial_backoff"`
	MaxBackoff        time.Duration `json:"max_backoff"`
	BackoffMultiplier float64       `json:"backoff_multiplier"`
	RetryableStatus   []int         `json:"retryable_status"`
}

// RegisterService registers a gRPC service.
func (g *Gateway) RegisterService(desc *ServiceDescriptor) error {
	if desc.Name == "" {
		return fmt.Errorf("service name is required")
	}

	fullName := desc.Name
	if desc.Package != "" {
		fullName = desc.Package + "." + desc.Name
	}

	g.services.Store(fullName, desc)
	return nil
}

// UnregisterService unregisters a service.
func (g *Gateway) UnregisterService(name string) {
	g.services.Delete(name)
}

// GetService returns a service descriptor.
func (g *Gateway) GetService(name string) *ServiceDescriptor {
	if svc, ok := g.services.Load(name); ok {
		return svc.(*ServiceDescriptor)
	}
	return nil
}

// ListServices returns all registered services.
func (g *Gateway) ListServices() []*ServiceDescriptor {
	var services []*ServiceDescriptor
	g.services.Range(func(key, value interface{}) bool {
		services = append(services, value.(*ServiceDescriptor))
		return true
	})
	return services
}

// Start starts the gateway.
func (g *Gateway) Start(ctx context.Context) error {
	if g.running.Swap(true) {
		return fmt.Errorf("gateway already running")
	}

	// Start connection pool maintenance
	go g.pool.Maintain(ctx)

	return nil
}

// Stop stops the gateway.
func (g *Gateway) Stop() error {
	if !g.running.Swap(false) {
		return fmt.Errorf("gateway not running")
	}

	g.pool.Close()
	return nil
}

// HandleRPC handles a gRPC call.
func (g *Gateway) HandleRPC(ctx context.Context, call *RPCCall) (*RPCResponse, error) {
	start := time.Now()
	g.stats.TotalRPCs.Add(1)

	// Find service and method
	svc := g.GetService(call.Service)
	if svc == nil {
		g.stats.FailedRPCs.Add(1)
		return nil, fmt.Errorf("service not found: %s", call.Service)
	}

	method, ok := svc.Methods[call.Method]
	if !ok {
		g.stats.FailedRPCs.Add(1)
		return nil, fmt.Errorf("method not found: %s/%s", call.Service, call.Method)
	}

	// Apply timeout
	timeout := g.config.DefaultTimeout
	if method.Timeout > 0 {
		timeout = method.Timeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Track stream type
	switch method.StreamType {
	case StreamUnary:
		g.stats.UnaryRPCs.Add(1)
	default:
		g.stats.StreamingRPCs.Add(1)
	}

	// Select backend
	backend := g.selectBackend(svc.Backends)
	if backend == "" {
		g.stats.FailedRPCs.Add(1)
		return nil, fmt.Errorf("no available backends for %s", call.Service)
	}

	// Forward the call
	resp, err := g.forwardRPC(ctx, backend, call, method)

	// Record metrics
	latency := time.Since(start)
	g.stats.AvgLatencyNs.Store(latency.Nanoseconds())

	if err != nil {
		g.stats.FailedRPCs.Add(1)
		return nil, err
	}

	g.stats.SuccessfulRPCs.Add(1)
	if len(call.Payload) > 0 {
		g.stats.BytesReceived.Add(int64(len(call.Payload)))
	}
	if len(resp.Payload) > 0 {
		g.stats.BytesSent.Add(int64(len(resp.Payload)))
	}

	return resp, nil
}

func (g *Gateway) selectBackend(backends []string) string {
	if len(backends) == 0 {
		return ""
	}
	// Simple round-robin (in production, use proper load balancer)
	return backends[time.Now().UnixNano()%int64(len(backends))]
}

func (g *Gateway) forwardRPC(ctx context.Context, backend string, call *RPCCall, method *MethodDescriptor) (*RPCResponse, error) {
	// Get connection from pool
	conn, err := g.pool.Get(ctx, backend)
	if err != nil {
		return nil, fmt.Errorf("failed to get connection: %w", err)
	}
	defer g.pool.Put(backend, conn)

	// Forward based on stream type
	switch method.StreamType {
	case StreamUnary:
		return g.forwardUnary(ctx, conn, call)
	case StreamServerStreaming:
		return g.forwardServerStream(ctx, conn, call)
	case StreamClientStreaming:
		return g.forwardClientStream(ctx, conn, call)
	case StreamBidirectional:
		return g.forwardBidiStream(ctx, conn, call)
	default:
		return nil, fmt.Errorf("unsupported stream type: %v", method.StreamType)
	}
}

func (g *Gateway) forwardUnary(ctx context.Context, conn *Connection, call *RPCCall) (*RPCResponse, error) {
	// Simulate forwarding (in production, use actual gRPC client)
	return &RPCResponse{
		Status:   0, // OK
		Payload:  call.Payload,
		Headers:  call.Headers,
		Trailers: make(map[string]string),
	}, nil
}

func (g *Gateway) forwardServerStream(ctx context.Context, conn *Connection, call *RPCCall) (*RPCResponse, error) {
	g.stats.ActiveStreams.Add(1)
	defer g.stats.ActiveStreams.Add(-1)

	return &RPCResponse{
		Status:   0,
		IsStream: true,
		StreamID: generateStreamID(),
	}, nil
}

func (g *Gateway) forwardClientStream(ctx context.Context, conn *Connection, call *RPCCall) (*RPCResponse, error) {
	g.stats.ActiveStreams.Add(1)
	defer g.stats.ActiveStreams.Add(-1)

	return &RPCResponse{
		Status:   0,
		IsStream: true,
		StreamID: generateStreamID(),
	}, nil
}

func (g *Gateway) forwardBidiStream(ctx context.Context, conn *Connection, call *RPCCall) (*RPCResponse, error) {
	g.stats.ActiveStreams.Add(1)
	defer g.stats.ActiveStreams.Add(-1)

	return &RPCResponse{
		Status:   0,
		IsStream: true,
		StreamID: generateStreamID(),
	}, nil
}

// GetStats returns gateway statistics.
func (g *Gateway) GetStats() map[string]int64 {
	return map[string]int64{
		"total_rpcs":       g.stats.TotalRPCs.Load(),
		"unary_rpcs":       g.stats.UnaryRPCs.Load(),
		"streaming_rpcs":   g.stats.StreamingRPCs.Load(),
		"successful_rpcs":  g.stats.SuccessfulRPCs.Load(),
		"failed_rpcs":      g.stats.FailedRPCs.Load(),
		"active_streams":   g.stats.ActiveStreams.Load(),
		"transcoded_calls": g.stats.TranscodedCalls.Load(),
		"grpc_web_calls":   g.stats.GRPCWebCalls.Load(),
		"bytes_sent":       g.stats.BytesSent.Load(),
		"bytes_received":   g.stats.BytesReceived.Load(),
		"avg_latency_ns":   g.stats.AvgLatencyNs.Load(),
	}
}

// RPCCall represents a gRPC call.
type RPCCall struct {
	Service  string            `json:"service"`
	Method   string            `json:"method"`
	Headers  map[string]string `json:"headers,omitempty"`
	Payload  []byte            `json:"payload,omitempty"`
	Deadline time.Time         `json:"deadline,omitempty"`
}

// RPCResponse represents a gRPC response.
type RPCResponse struct {
	Status   int               `json:"status"`
	Message  string            `json:"message,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
	Trailers map[string]string `json:"trailers,omitempty"`
	Payload  []byte            `json:"payload,omitempty"`
	IsStream bool              `json:"is_stream,omitempty"`
	StreamID string            `json:"stream_id,omitempty"`
}

// Connection represents a gRPC connection.
type Connection struct {
	ID        string
	Backend   string
	CreatedAt time.Time
	LastUsed  time.Time
	Active    bool
	Streams   int32
}

// ConnectionPool manages gRPC connections.
type ConnectionPool struct {
	connections sync.Map // map[string][]*Connection
	maxStreams  int
	mu          sync.RWMutex
}

// NewConnectionPool creates a new connection pool.
func NewConnectionPool(maxStreams int) *ConnectionPool {
	if maxStreams <= 0 {
		maxStreams = 100
	}
	return &ConnectionPool{
		maxStreams: maxStreams,
	}
}

// Get gets a connection for a backend.
func (p *ConnectionPool) Get(ctx context.Context, backend string) (*Connection, error) {
	// Check for existing connection
	if conns, ok := p.connections.Load(backend); ok {
		connList := conns.([]*Connection)
		for _, conn := range connList {
			if conn.Active && int(conn.Streams) < p.maxStreams {
				atomic.AddInt32(&conn.Streams, 1)
				conn.LastUsed = time.Now()
				return conn, nil
			}
		}
	}

	// Create new connection
	conn := &Connection{
		ID:        generateConnID(),
		Backend:   backend,
		CreatedAt: time.Now(),
		LastUsed:  time.Now(),
		Active:    true,
		Streams:   1,
	}

	p.mu.Lock()
	existing, _ := p.connections.LoadOrStore(backend, []*Connection{})
	connList := existing.([]*Connection)
	connList = append(connList, conn)
	p.connections.Store(backend, connList)
	p.mu.Unlock()

	return conn, nil
}

// Put returns a connection to the pool.
func (p *ConnectionPool) Put(backend string, conn *Connection) {
	atomic.AddInt32(&conn.Streams, -1)
}

// Close closes all connections.
func (p *ConnectionPool) Close() {
	p.connections.Range(func(key, value interface{}) bool {
		connList := value.([]*Connection)
		for _, conn := range connList {
			conn.Active = false
		}
		return true
	})
}

// Maintain runs connection maintenance.
func (p *ConnectionPool) Maintain(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.cleanup()
		}
	}
}

func (p *ConnectionPool) cleanup() {
	p.connections.Range(func(key, value interface{}) bool {
		connList := value.([]*Connection)
		var active []*Connection
		for _, conn := range connList {
			if conn.Active && time.Since(conn.LastUsed) < 5*time.Minute {
				active = append(active, conn)
			}
		}
		if len(active) > 0 {
			p.connections.Store(key, active)
		} else {
			p.connections.Delete(key)
		}
		return true
	})
}

// GRPCWebHandler handles gRPC-Web requests.
type GRPCWebHandler struct {
	gateway *Gateway
	config  *GRPCWebConfig
	stats   *GRPCWebStats
}

// GRPCWebConfig configures gRPC-Web handling.
type GRPCWebConfig struct {
	// Allow credentials (CORS)
	AllowCredentials bool

	// Allowed origins
	AllowedOrigins []string

	// Max request size
	MaxRequestSize int64

	// Enable text mode (base64)
	EnableTextMode bool
}

// GRPCWebStats tracks gRPC-Web statistics.
type GRPCWebStats struct {
	Requests      atomic.Int64
	BinaryMode    atomic.Int64
	TextMode      atomic.Int64
	CORSPreflight atomic.Int64
}

// NewGRPCWebHandler creates a new gRPC-Web handler.
func NewGRPCWebHandler(gateway *Gateway, config *GRPCWebConfig) *GRPCWebHandler {
	if config == nil {
		config = &GRPCWebConfig{
			AllowCredentials: false,
			AllowedOrigins:   []string{"*"},
			MaxRequestSize:   4 * 1024 * 1024,
			EnableTextMode:   true,
		}
	}

	return &GRPCWebHandler{
		gateway: gateway,
		config:  config,
		stats:   &GRPCWebStats{},
	}
}

// ServeHTTP handles HTTP requests for gRPC-Web.
func (h *GRPCWebHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.stats.Requests.Add(1)

	// Handle CORS preflight
	if r.Method == http.MethodOptions {
		h.stats.CORSPreflight.Add(1)
		h.handleCORS(w, r)
		return
	}

	// Set CORS headers
	h.setCORSHeaders(w, r)

	// Check content type
	contentType := r.Header.Get("Content-Type")
	isTextMode := strings.Contains(contentType, "application/grpc-web-text")

	if isTextMode {
		h.stats.TextMode.Add(1)
	} else {
		h.stats.BinaryMode.Add(1)
	}

	// Parse the path to get service/method
	service, method, err := parseGRPCWebPath(r.URL.Path)
	if err != nil {
		http.Error(w, "invalid gRPC-Web path", http.StatusBadRequest)
		return
	}

	// Read request body
	body, err := io.ReadAll(io.LimitReader(r.Body, h.config.MaxRequestSize))
	if err != nil {
		http.Error(w, "failed to read request", http.StatusBadRequest)
		return
	}

	// Decode gRPC-Web frame
	payload, err := decodeGRPCWebFrame(body, isTextMode)
	if err != nil {
		http.Error(w, "invalid gRPC-Web frame", http.StatusBadRequest)
		return
	}

	// Create RPC call
	call := &RPCCall{
		Service: service,
		Method:  method,
		Headers: extractHeaders(r.Header),
		Payload: payload,
	}

	// Forward to gateway
	ctx := r.Context()
	resp, err := h.gateway.HandleRPC(ctx, call)
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Encode response
	responseFrame := encodeGRPCWebFrame(resp.Payload, resp.Trailers, isTextMode)

	// Set response headers
	if isTextMode {
		w.Header().Set("Content-Type", "application/grpc-web-text+proto")
	} else {
		w.Header().Set("Content-Type", "application/grpc-web+proto")
	}

	w.Header().Set("grpc-status", fmt.Sprintf("%d", resp.Status))
	if resp.Message != "" {
		w.Header().Set("grpc-message", resp.Message)
	}

	w.Write(responseFrame)
}

func (h *GRPCWebHandler) handleCORS(w http.ResponseWriter, r *http.Request) {
	h.setCORSHeaders(w, r)
	w.WriteHeader(http.StatusNoContent)
}

func (h *GRPCWebHandler) setCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return
	}

	// Check if wildcard is configured
	hasWildcard := false
	for _, o := range h.config.AllowedOrigins {
		if o == "*" {
			hasWildcard = true
			break
		}
	}

	if hasWildcard {
		// Wildcard origin: set literal "*" and never combine with credentials
		w.Header().Set("Access-Control-Allow-Origin", "*")
	} else {
		// Validate against whitelist
		allowed := false
		for _, o := range h.config.AllowedOrigins {
			if o == origin {
				allowed = true
				break
			}
		}
		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			if h.config.AllowCredentials {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
		}
	}

	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Grpc-Web, X-User-Agent")
	w.Header().Set("Access-Control-Expose-Headers", "grpc-status, grpc-message")
}

// GetStats returns gRPC-Web handler statistics.
func (h *GRPCWebHandler) GetStats() map[string]int64 {
	return map[string]int64{
		"requests":       h.stats.Requests.Load(),
		"binary_mode":    h.stats.BinaryMode.Load(),
		"text_mode":      h.stats.TextMode.Load(),
		"cors_preflight": h.stats.CORSPreflight.Load(),
	}
}

// Transcoder handles REST to gRPC transcoding.
type Transcoder struct {
	gateway  *Gateway
	bindings sync.Map // map[string]*TranscodeBinding
	stats    *TranscoderStats
}

// TranscodeBinding maps an HTTP route to a gRPC method.
type TranscodeBinding struct {
	Pattern     *regexp.Regexp
	HTTPMethod  string
	Service     string
	Method      string
	PathParams  []string
	QueryParams []string
	BodyField   string
}

// TranscoderStats tracks transcoder statistics.
type TranscoderStats struct {
	Requests  atomic.Int64
	Matched   atomic.Int64
	Unmatched atomic.Int64
	Errors    atomic.Int64
}

// NewTranscoder creates a new REST-to-gRPC transcoder.
func NewTranscoder(gateway *Gateway) *Transcoder {
	return &Transcoder{
		gateway: gateway,
		stats:   &TranscoderStats{},
	}
}

// AddBinding adds a transcoding binding.
func (t *Transcoder) AddBinding(binding *TranscodeBinding) error {
	key := binding.HTTPMethod + ":" + binding.Pattern.String()
	t.bindings.Store(key, binding)
	return nil
}

// Match finds a binding for an HTTP request.
func (t *Transcoder) Match(method, path string) (*TranscodeBinding, map[string]string) {
	var result *TranscodeBinding
	var params map[string]string

	t.bindings.Range(func(key, value interface{}) bool {
		binding := value.(*TranscodeBinding)
		if binding.HTTPMethod != method {
			return true
		}

		if matches := binding.Pattern.FindStringSubmatch(path); matches != nil {
			result = binding
			params = make(map[string]string)
			for i, name := range binding.PathParams {
				if i+1 < len(matches) {
					params[name] = matches[i+1]
				}
			}
			return false
		}
		return true
	})

	return result, params
}

// ServeHTTP handles HTTP requests for transcoding.
func (t *Transcoder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.stats.Requests.Add(1)

	// Match binding
	binding, pathParams := t.Match(r.Method, r.URL.Path)
	if binding == nil {
		t.stats.Unmatched.Add(1)
		http.Error(w, "no matching gRPC method", http.StatusNotFound)
		return
	}

	t.stats.Matched.Add(1)

	// Build request message
	message, err := t.buildMessage(r, binding, pathParams)
	if err != nil {
		t.stats.Errors.Add(1)
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	// Create RPC call
	call := &RPCCall{
		Service: binding.Service,
		Method:  binding.Method,
		Headers: extractHeaders(r.Header),
		Payload: message,
	}

	// Forward to gateway
	ctx := r.Context()
	resp, err := t.gateway.HandleRPC(ctx, call)
	if err != nil {
		t.stats.Errors.Add(1)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	// Convert response to JSON
	w.Header().Set("Content-Type", "application/json")

	// Map gRPC status to HTTP status
	httpStatus := grpcToHTTPStatus(resp.Status)
	w.WriteHeader(httpStatus)

	// Write response body
	if len(resp.Payload) > 0 {
		// Attempt to detect if payload is already JSON by checking first byte
		trimmed := resp.Payload
		for len(trimmed) > 0 && (trimmed[0] == ' ' || trimmed[0] == '\n') {
			trimmed = trimmed[1:]
		}
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
			// Payload appears to be JSON — write directly
			w.Write(resp.Payload)
		} else {
			// Binary payload — wrap in JSON envelope with base64 encoding
			encoded := base64.StdEncoding.EncodeToString(resp.Payload)
			json.NewEncoder(w).Encode(map[string]string{
				"data": encoded,
			})
		}
	}
}

func (t *Transcoder) buildMessage(r *http.Request, binding *TranscodeBinding, pathParams map[string]string) ([]byte, error) {
	message := make(map[string]interface{})

	// Add path parameters
	for name, value := range pathParams {
		message[name] = value
	}

	// Add query parameters
	for _, param := range binding.QueryParams {
		if value := r.URL.Query().Get(param); value != "" {
			message[param] = value
		}
	}

	// Add body
	if binding.BodyField == "*" {
		// Whole body maps to message
		if r.Body != nil {
			var body map[string]interface{}
			if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
				for k, v := range body {
					message[k] = v
				}
			}
		}
	} else if binding.BodyField != "" {
		// Specific field
		if r.Body != nil {
			var body interface{}
			if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
				message[binding.BodyField] = body
			}
		}
	}

	return json.Marshal(message)
}

// GetStats returns transcoder statistics.
func (t *Transcoder) GetStats() map[string]int64 {
	return map[string]int64{
		"requests":  t.stats.Requests.Load(),
		"matched":   t.stats.Matched.Load(),
		"unmatched": t.stats.Unmatched.Load(),
		"errors":    t.stats.Errors.Load(),
	}
}

// StreamManager manages gRPC streams.
type StreamManager struct {
	streams sync.Map // map[string]*Stream
	stats   *StreamStats
}

// Stream represents an active gRPC stream.
type Stream struct {
	ID         string
	Service    string
	Method     string
	StreamType StreamType
	StartTime  time.Time
	Messages   int64
	Bytes      int64
	Active     bool
	send       chan []byte
	recv       chan []byte
	done       chan struct{}
	mu         sync.Mutex
}

// StreamStats tracks stream statistics.
type StreamStats struct {
	Active       atomic.Int64
	Total        atomic.Int64
	MessagesSent atomic.Int64
	MessagesRecv atomic.Int64
	BytesSent    atomic.Int64
	BytesRecv    atomic.Int64
}

// NewStreamManager creates a new stream manager.
func NewStreamManager() *StreamManager {
	return &StreamManager{
		stats: &StreamStats{},
	}
}

// CreateStream creates a new stream.
func (m *StreamManager) CreateStream(service, method string, streamType StreamType) *Stream {
	stream := &Stream{
		ID:         generateStreamID(),
		Service:    service,
		Method:     method,
		StreamType: streamType,
		StartTime:  time.Now(),
		Active:     true,
		send:       make(chan []byte, 100),
		recv:       make(chan []byte, 100),
		done:       make(chan struct{}),
	}

	m.streams.Store(stream.ID, stream)
	m.stats.Active.Add(1)
	m.stats.Total.Add(1)

	return stream
}

// GetStream returns a stream by ID.
func (m *StreamManager) GetStream(id string) *Stream {
	if s, ok := m.streams.Load(id); ok {
		return s.(*Stream)
	}
	return nil
}

// CloseStream closes a stream.
func (m *StreamManager) CloseStream(id string) {
	if s, ok := m.streams.LoadAndDelete(id); ok {
		stream := s.(*Stream)
		stream.mu.Lock()
		stream.Active = false
		close(stream.done)
		stream.mu.Unlock()
		m.stats.Active.Add(-1)
	}
}

// Send sends a message on a stream.
func (s *Stream) Send(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.Active {
		return fmt.Errorf("stream closed")
	}

	select {
	case s.send <- data:
		s.Messages++
		s.Bytes += int64(len(data))
		return nil
	case <-s.done:
		return fmt.Errorf("stream closed")
	}
}

// Recv receives a message from a stream.
func (s *Stream) Recv() ([]byte, error) {
	select {
	case data := <-s.recv:
		return data, nil
	case <-s.done:
		return nil, fmt.Errorf("stream closed")
	}
}

// Close closes the stream.
func (s *Stream) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.Active {
		s.Active = false
		close(s.done)
	}
}

// GetStats returns stream manager statistics.
func (m *StreamManager) GetStats() map[string]int64 {
	return map[string]int64{
		"active":        m.stats.Active.Load(),
		"total":         m.stats.Total.Load(),
		"messages_sent": m.stats.MessagesSent.Load(),
		"messages_recv": m.stats.MessagesRecv.Load(),
		"bytes_sent":    m.stats.BytesSent.Load(),
		"bytes_recv":    m.stats.BytesRecv.Load(),
	}
}

// MethodBalancer implements per-RPC load balancing.
type MethodBalancer struct {
	backends sync.Map // map[string]*BackendState
	strategy string
}

// BackendState tracks backend health and load.
type BackendState struct {
	Address    string
	Healthy    bool
	Weight     int
	ActiveRPCs int32
	TotalRPCs  int64
	Errors     int64
	AvgLatency int64
	LastCheck  time.Time
}

// NewMethodBalancer creates a new method balancer.
func NewMethodBalancer(strategy string) *MethodBalancer {
	if strategy == "" {
		strategy = "round_robin"
	}
	return &MethodBalancer{
		strategy: strategy,
	}
}

// AddBackend adds a backend.
func (b *MethodBalancer) AddBackend(address string, weight int) {
	b.backends.Store(address, &BackendState{
		Address: address,
		Healthy: true,
		Weight:  weight,
	})
}

// RemoveBackend removes a backend.
func (b *MethodBalancer) RemoveBackend(address string) {
	b.backends.Delete(address)
}

// Select selects a backend for an RPC.
func (b *MethodBalancer) Select() string {
	var candidates []*BackendState

	b.backends.Range(func(key, value interface{}) bool {
		state := value.(*BackendState)
		if state.Healthy {
			candidates = append(candidates, state)
		}
		return true
	})

	if len(candidates) == 0 {
		return ""
	}

	switch b.strategy {
	case "least_active":
		return b.selectLeastActive(candidates)
	case "weighted":
		return b.selectWeighted(candidates)
	default: // round_robin
		return candidates[time.Now().UnixNano()%int64(len(candidates))].Address
	}
}

func (b *MethodBalancer) selectLeastActive(candidates []*BackendState) string {
	var selected *BackendState
	minActive := int32(^uint32(0) >> 1)

	for _, c := range candidates {
		active := atomic.LoadInt32(&c.ActiveRPCs)
		if active < minActive {
			minActive = active
			selected = c
		}
	}

	if selected != nil {
		return selected.Address
	}
	return ""
}

func (b *MethodBalancer) selectWeighted(candidates []*BackendState) string {
	totalWeight := 0
	for _, c := range candidates {
		totalWeight += c.Weight
	}

	if totalWeight == 0 {
		return candidates[0].Address
	}

	r := int(time.Now().UnixNano() % int64(totalWeight))
	for _, c := range candidates {
		r -= c.Weight
		if r < 0 {
			return c.Address
		}
	}

	return candidates[0].Address
}

// RecordRPC records an RPC result.
func (b *MethodBalancer) RecordRPC(address string, latency time.Duration, err error) {
	if state, ok := b.backends.Load(address); ok {
		s := state.(*BackendState)
		atomic.AddInt32(&s.ActiveRPCs, -1)
		s.TotalRPCs++
		s.AvgLatency = (s.AvgLatency + latency.Microseconds()) / 2
		if err != nil {
			s.Errors++
		}
	}
}

// MarkUnhealthy marks a backend as unhealthy.
func (b *MethodBalancer) MarkUnhealthy(address string) {
	if state, ok := b.backends.Load(address); ok {
		state.(*BackendState).Healthy = false
	}
}

// MarkHealthy marks a backend as healthy.
func (b *MethodBalancer) MarkHealthy(address string) {
	if state, ok := b.backends.Load(address); ok {
		state.(*BackendState).Healthy = true
	}
}

// Helper functions
func parseGRPCWebPath(path string) (string, string, error) {
	// Path format: /package.Service/Method
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid gRPC path: %s", path)
	}
	return parts[0], parts[1], nil
}

func extractHeaders(h http.Header) map[string]string {
	result := make(map[string]string)
	for key, values := range h {
		lowerKey := strings.ToLower(key)
		if len(values) > 0 && strings.HasPrefix(lowerKey, "grpc-") {
			result[lowerKey] = values[0]
		}
	}
	return result
}

func decodeGRPCWebFrame(data []byte, isTextMode bool) ([]byte, error) {
	if len(data) < 5 {
		return nil, fmt.Errorf("frame too short")
	}

	// If text mode, base64 decode first
	if isTextMode {
		// Simplified - in production use proper base64 decoding
		return data, nil
	}

	// Frame format: 1 byte flags + 4 bytes length + payload
	// flags := data[0]
	length := binary.BigEndian.Uint32(data[1:5])

	if len(data) < int(5+length) {
		return nil, fmt.Errorf("incomplete frame")
	}

	return data[5 : 5+length], nil
}

func encodeGRPCWebFrame(payload []byte, trailers map[string]string, isTextMode bool) []byte {
	var buf bytes.Buffer

	// Data frame
	buf.WriteByte(0) // flags: 0 = data
	length := make([]byte, 4)
	binary.BigEndian.PutUint32(length, uint32(len(payload)))
	buf.Write(length)
	buf.Write(payload)

	// Trailer frame
	if len(trailers) > 0 {
		var trailerBuf bytes.Buffer
		for k, v := range trailers {
			trailerBuf.WriteString(k)
			trailerBuf.WriteString(": ")
			trailerBuf.WriteString(v)
			trailerBuf.WriteString("\r\n")
		}

		buf.WriteByte(0x80) // flags: trailer
		trailerData := trailerBuf.Bytes()
		binary.BigEndian.PutUint32(length, uint32(len(trailerData)))
		buf.Write(length)
		buf.Write(trailerData)
	}

	return buf.Bytes()
}

func grpcToHTTPStatus(grpcStatus int) int {
	switch grpcStatus {
	case 0: // OK
		return http.StatusOK
	case 1: // CANCELLED
		return 499 // Client Closed Request
	case 2: // UNKNOWN
		return http.StatusInternalServerError
	case 3: // INVALID_ARGUMENT
		return http.StatusBadRequest
	case 4: // DEADLINE_EXCEEDED
		return http.StatusGatewayTimeout
	case 5: // NOT_FOUND
		return http.StatusNotFound
	case 6: // ALREADY_EXISTS
		return http.StatusConflict
	case 7: // PERMISSION_DENIED
		return http.StatusForbidden
	case 8: // RESOURCE_EXHAUSTED
		return http.StatusTooManyRequests
	case 9: // FAILED_PRECONDITION
		return http.StatusBadRequest
	case 10: // ABORTED
		return http.StatusConflict
	case 11: // OUT_OF_RANGE
		return http.StatusBadRequest
	case 12: // UNIMPLEMENTED
		return http.StatusNotImplemented
	case 13: // INTERNAL
		return http.StatusInternalServerError
	case 14: // UNAVAILABLE
		return http.StatusServiceUnavailable
	case 15: // DATA_LOSS
		return http.StatusInternalServerError
	case 16: // UNAUTHENTICATED
		return http.StatusUnauthorized
	default:
		return http.StatusInternalServerError
	}
}

func generateStreamID() string {
	return fmt.Sprintf("stream-%d", time.Now().UnixNano())
}

func generateConnID() string {
	return fmt.Sprintf("conn-%d", time.Now().UnixNano())
}
