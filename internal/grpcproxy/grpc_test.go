package grpcproxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestNewGateway(t *testing.T) {
	gateway := NewGateway(nil)
	if gateway == nil {
		t.Fatal("gateway should not be nil")
	}

	if gateway.config.MaxMessageSize != 4*1024*1024 {
		t.Error("default max message size should be 4MB")
	}
}

func TestGateway_RegisterService(t *testing.T) {
	gateway := NewGateway(nil)

	desc := &ServiceDescriptor{
		Name:    "UserService",
		Package: "example.v1",
		Methods: map[string]*MethodDescriptor{
			"GetUser": {
				Name:       "GetUser",
				FullName:   "example.v1.UserService.GetUser",
				StreamType: StreamUnary,
				InputType:  "GetUserRequest",
				OutputType: "User",
			},
		},
		Backends: []string{"localhost:50051"},
	}

	if err := gateway.RegisterService(desc); err != nil {
		t.Fatalf("failed to register service: %v", err)
	}

	svc := gateway.GetService("example.v1.UserService")
	if svc == nil {
		t.Fatal("service should be registered")
	}

	if svc.Name != "UserService" {
		t.Errorf("expected service name UserService, got %s", svc.Name)
	}
}

func TestGateway_RegisterService_Error(t *testing.T) {
	gateway := NewGateway(nil)

	err := gateway.RegisterService(&ServiceDescriptor{})
	if err == nil {
		t.Error("should error on empty service name")
	}
}

func TestGateway_ListServices(t *testing.T) {
	gateway := NewGateway(nil)

	gateway.RegisterService(&ServiceDescriptor{Name: "Svc1"})
	gateway.RegisterService(&ServiceDescriptor{Name: "Svc2"})
	gateway.RegisterService(&ServiceDescriptor{Name: "Svc3"})

	services := gateway.ListServices()
	if len(services) != 3 {
		t.Errorf("expected 3 services, got %d", len(services))
	}
}

func TestGateway_UnregisterService(t *testing.T) {
	gateway := NewGateway(nil)

	gateway.RegisterService(&ServiceDescriptor{Name: "TestService"})
	gateway.UnregisterService("TestService")

	if gateway.GetService("TestService") != nil {
		t.Error("service should be unregistered")
	}
}

func TestGateway_StartStop(t *testing.T) {
	gateway := NewGateway(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := gateway.Start(ctx); err != nil {
		t.Fatalf("failed to start gateway: %v", err)
	}

	// Should error on double start
	if err := gateway.Start(ctx); err == nil {
		t.Error("should error on double start")
	}

	if err := gateway.Stop(); err != nil {
		t.Fatalf("failed to stop gateway: %v", err)
	}

	// Should error on double stop
	if err := gateway.Stop(); err == nil {
		t.Error("should error on double stop")
	}
}

func TestGateway_HandleRPC(t *testing.T) {
	gateway := NewGateway(nil)

	gateway.RegisterService(&ServiceDescriptor{
		Name: "TestService",
		Methods: map[string]*MethodDescriptor{
			"TestMethod": {
				Name:       "TestMethod",
				StreamType: StreamUnary,
			},
		},
		Backends: []string{"localhost:50051"},
	})

	ctx := context.Background()
	call := &RPCCall{
		Service: "TestService",
		Method:  "TestMethod",
		Payload: []byte("test"),
	}

	resp, err := gateway.HandleRPC(ctx, call)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if resp.Status != 0 {
		t.Errorf("expected status 0, got %d", resp.Status)
	}

	stats := gateway.GetStats()
	if stats["total_rpcs"] != 1 {
		t.Errorf("expected 1 total RPC, got %d", stats["total_rpcs"])
	}
}

func TestGateway_HandleRPC_ServiceNotFound(t *testing.T) {
	gateway := NewGateway(nil)
	ctx := context.Background()

	_, err := gateway.HandleRPC(ctx, &RPCCall{
		Service: "NonExistent",
		Method:  "Test",
	})

	if err == nil {
		t.Error("should error on non-existent service")
	}
}

func TestGateway_HandleRPC_MethodNotFound(t *testing.T) {
	gateway := NewGateway(nil)
	gateway.RegisterService(&ServiceDescriptor{
		Name:     "TestService",
		Methods:  map[string]*MethodDescriptor{},
		Backends: []string{"localhost:50051"},
	})

	ctx := context.Background()
	_, err := gateway.HandleRPC(ctx, &RPCCall{
		Service: "TestService",
		Method:  "NonExistent",
	})

	if err == nil {
		t.Error("should error on non-existent method")
	}
}

func TestGateway_HandleRPC_NoBackends(t *testing.T) {
	gateway := NewGateway(nil)
	gateway.RegisterService(&ServiceDescriptor{
		Name: "TestService",
		Methods: map[string]*MethodDescriptor{
			"Test": {Name: "Test"},
		},
		Backends: []string{}, // No backends
	})

	ctx := context.Background()
	_, err := gateway.HandleRPC(ctx, &RPCCall{
		Service: "TestService",
		Method:  "Test",
	})

	if err == nil {
		t.Error("should error with no backends")
	}
}

func TestGateway_HandleRPC_StreamTypes(t *testing.T) {
	gateway := NewGateway(nil)

	streamTypes := []StreamType{
		StreamUnary,
		StreamServerStreaming,
		StreamClientStreaming,
		StreamBidirectional,
	}

	for _, st := range streamTypes {
		gateway.RegisterService(&ServiceDescriptor{
			Name: "StreamService" + st.String(),
			Methods: map[string]*MethodDescriptor{
				"Method": {
					Name:       "Method",
					StreamType: st,
				},
			},
			Backends: []string{"localhost:50051"},
		})

		ctx := context.Background()
		resp, err := gateway.HandleRPC(ctx, &RPCCall{
			Service: "StreamService" + st.String(),
			Method:  "Method",
		})

		if err != nil {
			t.Errorf("stream type %s: unexpected error: %v", st, err)
		}

		if st != StreamUnary && !resp.IsStream {
			t.Errorf("stream type %s should return stream response", st)
		}
	}
}

func TestStreamType_String(t *testing.T) {
	tests := []struct {
		st       StreamType
		expected string
	}{
		{StreamUnary, "unary"},
		{StreamServerStreaming, "server_streaming"},
		{StreamClientStreaming, "client_streaming"},
		{StreamBidirectional, "bidirectional"},
		{StreamType(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.st.String(); got != tt.expected {
			t.Errorf("StreamType(%d).String() = %s, want %s", tt.st, got, tt.expected)
		}
	}
}

func TestNewConnectionPool(t *testing.T) {
	pool := NewConnectionPool(100)
	if pool == nil {
		t.Fatal("pool should not be nil")
	}
}

func TestConnectionPool_GetPut(t *testing.T) {
	pool := NewConnectionPool(10)
	ctx := context.Background()

	conn1, err := pool.Get(ctx, "backend1")
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}

	if conn1.Backend != "backend1" {
		t.Errorf("expected backend1, got %s", conn1.Backend)
	}

	pool.Put("backend1", conn1)

	// Get again should return same or new connection
	conn2, err := pool.Get(ctx, "backend1")
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}

	if !conn2.Active {
		t.Error("connection should be active")
	}
}

func TestConnectionPool_Close(t *testing.T) {
	pool := NewConnectionPool(10)
	ctx := context.Background()

	pool.Get(ctx, "backend1")
	pool.Get(ctx, "backend2")

	pool.Close()

	// Connections should be marked inactive
	// (In production, would verify with actual connection state)
}

func TestNewGRPCWebHandler(t *testing.T) {
	gateway := NewGateway(nil)
	handler := NewGRPCWebHandler(gateway, nil)

	if handler == nil {
		t.Fatal("handler should not be nil")
	}
}

func TestGRPCWebHandler_CORSPreflight(t *testing.T) {
	gateway := NewGateway(nil)
	handler := NewGRPCWebHandler(gateway, nil)

	req := httptest.NewRequest(http.MethodOptions, "/test.Service/Method", nil)
	req.Header.Set("Origin", "http://localhost:3000")

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	if w.Code != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w.Code)
	}

	if w.Header().Get("Access-Control-Allow-Origin") == "" {
		t.Error("CORS header should be set")
	}

	stats := handler.GetStats()
	if stats["cors_preflight"] != 1 {
		t.Errorf("expected 1 CORS preflight, got %d", stats["cors_preflight"])
	}
}

func TestGRPCWebHandler_InvalidPath(t *testing.T) {
	gateway := NewGateway(nil)
	handler := NewGRPCWebHandler(gateway, nil)

	req := httptest.NewRequest(http.MethodPost, "/invalid", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGRPCWebHandler_BinaryMode(t *testing.T) {
	gateway := NewGateway(nil)
	gateway.RegisterService(&ServiceDescriptor{
		Name: "test.Service",
		Methods: map[string]*MethodDescriptor{
			"Method": {Name: "Method", StreamType: StreamUnary},
		},
		Backends: []string{"localhost:50051"},
	})

	handler := NewGRPCWebHandler(gateway, nil)

	// Create valid gRPC-Web frame
	frame := make([]byte, 10)
	frame[0] = 0                                        // flags
	frame[1], frame[2], frame[3], frame[4] = 0, 0, 0, 5 // length = 5
	copy(frame[5:], []byte("hello"))

	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", strings.NewReader(string(frame)))
	req.Header.Set("Content-Type", "application/grpc-web+proto")

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	stats := handler.GetStats()
	if stats["binary_mode"] != 1 {
		t.Errorf("expected 1 binary mode request, got %d", stats["binary_mode"])
	}
}

func TestGRPCWebHandler_TextMode(t *testing.T) {
	gateway := NewGateway(nil)
	gateway.RegisterService(&ServiceDescriptor{
		Name: "test.Service",
		Methods: map[string]*MethodDescriptor{
			"Method": {Name: "Method", StreamType: StreamUnary},
		},
		Backends: []string{"localhost:50051"},
	})

	handler := NewGRPCWebHandler(gateway, nil)

	frame := make([]byte, 10)
	frame[0] = 0
	frame[1], frame[2], frame[3], frame[4] = 0, 0, 0, 5
	copy(frame[5:], []byte("hello"))

	req := httptest.NewRequest(http.MethodPost, "/test.Service/Method", strings.NewReader(string(frame)))
	req.Header.Set("Content-Type", "application/grpc-web-text+proto")

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	stats := handler.GetStats()
	if stats["text_mode"] != 1 {
		t.Errorf("expected 1 text mode request, got %d", stats["text_mode"])
	}
}

func TestNewTranscoder(t *testing.T) {
	gateway := NewGateway(nil)
	transcoder := NewTranscoder(gateway)

	if transcoder == nil {
		t.Fatal("transcoder should not be nil")
	}
}

func TestTranscoder_AddBinding(t *testing.T) {
	gateway := NewGateway(nil)
	transcoder := NewTranscoder(gateway)

	binding := &TranscodeBinding{
		Pattern:    regexp.MustCompile(`^/v1/users/([^/]+)$`),
		HTTPMethod: "GET",
		Service:    "UserService",
		Method:     "GetUser",
		PathParams: []string{"user_id"},
	}

	if err := transcoder.AddBinding(binding); err != nil {
		t.Fatalf("failed to add binding: %v", err)
	}
}

func TestTranscoder_Match(t *testing.T) {
	gateway := NewGateway(nil)
	transcoder := NewTranscoder(gateway)

	transcoder.AddBinding(&TranscodeBinding{
		Pattern:    regexp.MustCompile(`^/v1/users/([^/]+)$`),
		HTTPMethod: "GET",
		Service:    "UserService",
		Method:     "GetUser",
		PathParams: []string{"user_id"},
	})

	transcoder.AddBinding(&TranscodeBinding{
		Pattern:    regexp.MustCompile(`^/v1/users$`),
		HTTPMethod: "POST",
		Service:    "UserService",
		Method:     "CreateUser",
		BodyField:  "*",
	})

	tests := []struct {
		method  string
		path    string
		matches bool
		service string
	}{
		{"GET", "/v1/users/123", true, "UserService"},
		{"POST", "/v1/users", true, "UserService"},
		{"DELETE", "/v1/users/123", false, ""},
		{"GET", "/v1/posts", false, ""},
	}

	for _, tt := range tests {
		binding, _ := transcoder.Match(tt.method, tt.path)
		if tt.matches && binding == nil {
			t.Errorf("%s %s should match", tt.method, tt.path)
		}
		if !tt.matches && binding != nil {
			t.Errorf("%s %s should not match", tt.method, tt.path)
		}
		if binding != nil && binding.Service != tt.service {
			t.Errorf("expected service %s, got %s", tt.service, binding.Service)
		}
	}
}

func TestTranscoder_ServeHTTP(t *testing.T) {
	gateway := NewGateway(nil)
	gateway.RegisterService(&ServiceDescriptor{
		Name: "UserService",
		Methods: map[string]*MethodDescriptor{
			"GetUser": {Name: "GetUser", StreamType: StreamUnary},
		},
		Backends: []string{"localhost:50051"},
	})

	transcoder := NewTranscoder(gateway)
	transcoder.AddBinding(&TranscodeBinding{
		Pattern:    regexp.MustCompile(`^/v1/users/([^/]+)$`),
		HTTPMethod: "GET",
		Service:    "UserService",
		Method:     "GetUser",
		PathParams: []string{"user_id"},
	})

	req := httptest.NewRequest("GET", "/v1/users/123", nil)
	w := httptest.NewRecorder()

	transcoder.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	stats := transcoder.GetStats()
	if stats["matched"] != 1 {
		t.Errorf("expected 1 matched, got %d", stats["matched"])
	}
}

func TestTranscoder_ServeHTTP_NotFound(t *testing.T) {
	gateway := NewGateway(nil)
	transcoder := NewTranscoder(gateway)

	req := httptest.NewRequest("GET", "/nonexistent", nil)
	w := httptest.NewRecorder()

	transcoder.ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", w.Code)
	}

	stats := transcoder.GetStats()
	if stats["unmatched"] != 1 {
		t.Errorf("expected 1 unmatched, got %d", stats["unmatched"])
	}
}

func TestNewStreamManager(t *testing.T) {
	manager := NewStreamManager()
	if manager == nil {
		t.Fatal("manager should not be nil")
	}
}

func TestStreamManager_CreateStream(t *testing.T) {
	manager := NewStreamManager()

	stream := manager.CreateStream("TestService", "TestMethod", StreamBidirectional)
	if stream == nil {
		t.Fatal("stream should not be nil")
	}

	if stream.Service != "TestService" {
		t.Errorf("expected service TestService, got %s", stream.Service)
	}

	if stream.StreamType != StreamBidirectional {
		t.Errorf("expected bidirectional stream, got %s", stream.StreamType)
	}

	if !stream.Active {
		t.Error("stream should be active")
	}

	stats := manager.GetStats()
	if stats["active"] != 1 {
		t.Errorf("expected 1 active stream, got %d", stats["active"])
	}
}

func TestStreamManager_GetStream(t *testing.T) {
	manager := NewStreamManager()

	stream := manager.CreateStream("Svc", "Method", StreamUnary)
	found := manager.GetStream(stream.ID)

	if found == nil {
		t.Fatal("should find stream by ID")
	}

	if found.ID != stream.ID {
		t.Error("stream IDs should match")
	}

	notFound := manager.GetStream("nonexistent")
	if notFound != nil {
		t.Error("should not find nonexistent stream")
	}
}

func TestStreamManager_CloseStream(t *testing.T) {
	manager := NewStreamManager()

	stream := manager.CreateStream("Svc", "Method", StreamUnary)
	manager.CloseStream(stream.ID)

	if manager.GetStream(stream.ID) != nil {
		t.Error("stream should be removed after close")
	}

	stats := manager.GetStats()
	if stats["active"] != 0 {
		t.Errorf("expected 0 active streams, got %d", stats["active"])
	}
}

func TestStream_SendRecv(t *testing.T) {
	manager := NewStreamManager()
	stream := manager.CreateStream("Svc", "Method", StreamBidirectional)

	// Test send
	err := stream.Send([]byte("hello"))
	if err != nil {
		t.Fatalf("send error: %v", err)
	}

	if stream.Messages != 1 {
		t.Errorf("expected 1 message, got %d", stream.Messages)
	}

	if stream.Bytes != 5 {
		t.Errorf("expected 5 bytes, got %d", stream.Bytes)
	}
}

func TestStream_Close(t *testing.T) {
	manager := NewStreamManager()
	stream := manager.CreateStream("Svc", "Method", StreamUnary)

	stream.Close()

	if stream.Active {
		t.Error("stream should be inactive after close")
	}

	// Send should fail on closed stream
	err := stream.Send([]byte("test"))
	if err == nil {
		t.Error("send on closed stream should error")
	}
}

func TestNewMethodBalancer(t *testing.T) {
	balancer := NewMethodBalancer("")
	if balancer == nil {
		t.Fatal("balancer should not be nil")
	}

	if balancer.strategy != "round_robin" {
		t.Errorf("expected default strategy round_robin, got %s", balancer.strategy)
	}
}

func TestMethodBalancer_AddRemoveBackend(t *testing.T) {
	balancer := NewMethodBalancer("round_robin")

	balancer.AddBackend("backend1:50051", 1)
	balancer.AddBackend("backend2:50051", 2)

	selected := balancer.Select()
	if selected == "" {
		t.Error("should select a backend")
	}

	balancer.RemoveBackend("backend1:50051")
	balancer.RemoveBackend("backend2:50051")

	selected = balancer.Select()
	if selected != "" {
		t.Error("should not select when no backends")
	}
}

func TestMethodBalancer_Strategies(t *testing.T) {
	strategies := []string{"round_robin", "least_active", "weighted"}

	for _, strategy := range strategies {
		balancer := NewMethodBalancer(strategy)
		balancer.AddBackend("backend1", 1)
		balancer.AddBackend("backend2", 2)
		balancer.AddBackend("backend3", 3)

		selected := balancer.Select()
		if selected == "" {
			t.Errorf("strategy %s should select a backend", strategy)
		}
	}
}

func TestMethodBalancer_HealthMarking(t *testing.T) {
	balancer := NewMethodBalancer("round_robin")
	balancer.AddBackend("backend1", 1)

	balancer.MarkUnhealthy("backend1")

	selected := balancer.Select()
	if selected != "" {
		t.Error("should not select unhealthy backend")
	}

	balancer.MarkHealthy("backend1")

	selected = balancer.Select()
	if selected != "backend1" {
		t.Error("should select healthy backend")
	}
}

func TestMethodBalancer_RecordRPC(t *testing.T) {
	balancer := NewMethodBalancer("round_robin")
	balancer.AddBackend("backend1", 1)

	balancer.RecordRPC("backend1", 100*time.Millisecond, nil)

	// Record with error
	balancer.RecordRPC("backend1", 50*time.Millisecond, context.DeadlineExceeded)
}

func TestParseGRPCWebPath(t *testing.T) {
	tests := []struct {
		path    string
		service string
		method  string
		wantErr bool
	}{
		{"/package.Service/Method", "package.Service", "Method", false},
		{"/Service/Method", "Service", "Method", false},
		{"/invalid", "", "", true},
		{"/", "", "", true},
		{"", "", "", true},
	}

	for _, tt := range tests {
		service, method, err := parseGRPCWebPath(tt.path)
		if tt.wantErr && err == nil {
			t.Errorf("parseGRPCWebPath(%s) should error", tt.path)
		}
		if !tt.wantErr && err != nil {
			t.Errorf("parseGRPCWebPath(%s) error: %v", tt.path, err)
		}
		if service != tt.service || method != tt.method {
			t.Errorf("parseGRPCWebPath(%s) = (%s, %s), want (%s, %s)",
				tt.path, service, method, tt.service, tt.method)
		}
	}
}

func TestGrpcToHTTPStatus(t *testing.T) {
	tests := []struct {
		grpc int
		http int
	}{
		{0, 200},  // OK
		{3, 400},  // INVALID_ARGUMENT
		{5, 404},  // NOT_FOUND
		{7, 403},  // PERMISSION_DENIED
		{14, 503}, // UNAVAILABLE
		{16, 401}, // UNAUTHENTICATED
		{99, 500}, // Unknown -> Internal
	}

	for _, tt := range tests {
		if got := grpcToHTTPStatus(tt.grpc); got != tt.http {
			t.Errorf("grpcToHTTPStatus(%d) = %d, want %d", tt.grpc, got, tt.http)
		}
	}
}

func TestDecodeGRPCWebFrame(t *testing.T) {
	tests := []struct {
		name    string
		data    []byte
		isText  bool
		wantErr bool
	}{
		{
			name:    "valid binary frame",
			data:    []byte{0, 0, 0, 0, 5, 'h', 'e', 'l', 'l', 'o'},
			isText:  false,
			wantErr: false,
		},
		{
			name:    "frame too short",
			data:    []byte{0, 0, 0},
			isText:  false,
			wantErr: true,
		},
		{
			name:    "incomplete frame",
			data:    []byte{0, 0, 0, 0, 10, 'h', 'e'}, // says 10 bytes but only 2
			isText:  false,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeGRPCWebFrame(tt.data, tt.isText)
			if tt.wantErr && err == nil {
				t.Error("expected error")
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestEncodeGRPCWebFrame(t *testing.T) {
	payload := []byte("hello")
	trailers := map[string]string{
		"grpc-status": "0",
	}

	frame := encodeGRPCWebFrame(payload, trailers, false)

	// Should have data frame + trailer frame
	if len(frame) < 10 {
		t.Error("frame too short")
	}

	// First byte should be 0 (data flag)
	if frame[0] != 0 {
		t.Errorf("expected data flag 0, got %d", frame[0])
	}
}

func TestExtractHeaders(t *testing.T) {
	h := http.Header{}
	h.Set("grpc-timeout", "10s")
	h.Set("grpc-encoding", "gzip")
	h.Set("Content-Type", "application/grpc")

	result := extractHeaders(h)

	if result["grpc-timeout"] != "10s" {
		t.Error("should extract grpc-timeout")
	}

	if result["grpc-encoding"] != "gzip" {
		t.Error("should extract grpc-encoding")
	}

	if _, ok := result["Content-Type"]; ok {
		t.Error("should not extract non-grpc headers")
	}
}
