package protocol

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestNewDetector(t *testing.T) {
	config := &DetectorConfig{
		ReadTimeout:        5 * time.Second,
		MaxPeekBytes:       1024,
		EnableTLSDetection: true,
		EnableH2CDetection: true,
		DefaultProtocol:    ProtocolHTTP1,
	}

	detector := NewDetector(config)
	if detector == nil {
		t.Fatal("NewDetector returned nil")
	}

	if detector.config != config {
		t.Error("config not set correctly")
	}
}

func TestNewDetector_DefaultConfig(t *testing.T) {
	detector := NewDetector(nil)
	if detector == nil {
		t.Fatal("NewDetector with nil config returned nil")
	}

	if detector.config == nil {
		t.Fatal("default config not created")
	}

	// Check defaults
	if detector.config.ReadTimeout != 5*time.Second {
		t.Errorf("Default ReadTimeout: got %v, want %v", detector.config.ReadTimeout, 5*time.Second)
	}

	if detector.config.MaxPeekBytes != 1024 {
		t.Errorf("Default MaxPeekBytes: got %d, want 1024", detector.config.MaxPeekBytes)
	}

	if detector.config.DefaultProtocol != ProtocolHTTP1 {
		t.Errorf("Default protocol: got %s, want %s", detector.config.DefaultProtocol, ProtocolHTTP1)
	}
}

func TestDetector_RegisterHandler(t *testing.T) {
	detector := NewDetector(nil)

	handler := HandlerFunc(func(ctx context.Context, conn net.Conn, protocol Protocol) error {
		return nil
	})

	detector.RegisterHandler(ProtocolHTTP1, handler)

	// Verify handler registered
	h, ok := detector.handlers.Load(ProtocolHTTP1)
	if !ok {
		t.Fatal("handler not registered")
	}

	if h == nil {
		t.Error("handler is nil")
	}
}

func TestProtocolConstants(t *testing.T) {
	tests := []struct {
		protocol Protocol
		expected string
	}{
		{ProtocolHTTP1, "http/1.1"},
		{ProtocolHTTP2, "http/2"},
		{ProtocolGRPC, "grpc"},
		{ProtocolGRPCWeb, "grpc-web"},
		{ProtocolGraphQL, "graphql"},
		{ProtocolWebSocket, "websocket"},
		{ProtocolTCP, "tcp"},
		{ProtocolTLS, "tls"},
		{ProtocolHTTP3, "http/3"},
		{ProtocolQUIC, "quic"},
		{ProtocolUnknown, "unknown"},
	}

	for _, tt := range tests {
		t.Run(string(tt.protocol), func(t *testing.T) {
			if string(tt.protocol) != tt.expected {
				t.Errorf("Protocol constant: got %s, want %s", tt.protocol, tt.expected)
			}
		})
	}
}

func TestDetector_GetStats(t *testing.T) {
	detector := NewDetector(nil)

	stats := detector.GetStats()
	if stats == nil {
		t.Fatal("GetStats() returned nil")
	}
}

func TestDetectorStats_AtomicOperations(t *testing.T) {
	stats := &DetectorStats{}

	stats.TotalDetections.Add(100)
	stats.HTTP1Detected.Add(40)
	stats.HTTP2Detected.Add(30)
	stats.GRPCDetected.Add(20)
	stats.UnknownDetected.Add(10)

	if stats.TotalDetections.Load() != 100 {
		t.Errorf("TotalDetections: got %d, want 100", stats.TotalDetections.Load())
	}

	if stats.HTTP1Detected.Load() != 40 {
		t.Errorf("HTTP1Detected: got %d, want 40", stats.HTTP1Detected.Load())
	}

	if stats.HTTP2Detected.Load() != 30 {
		t.Errorf("HTTP2Detected: got %d, want 30", stats.HTTP2Detected.Load())
	}

	if stats.GRPCDetected.Load() != 20 {
		t.Errorf("GRPCDetected: got %d, want 20", stats.GRPCDetected.Load())
	}

	if stats.UnknownDetected.Load() != 10 {
		t.Errorf("UnknownDetected: got %d, want 10", stats.UnknownDetected.Load())
	}
}

func TestNewMultiProtocolListener(t *testing.T) {
	// Create a simple listener for testing
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	defer listener.Close()

	detector := NewDetector(nil)
	mpl := NewMultiProtocolListener(listener, detector)

	if mpl == nil {
		t.Fatal("NewMultiProtocolListener returned nil")
	}

	if mpl.detector != detector {
		t.Error("detector not set correctly")
	}
}

func TestNewProtocolRouter(t *testing.T) {
	detector := NewDetector(nil)
	router := NewProtocolRouter(detector)

	if router == nil {
		t.Fatal("NewProtocolRouter returned nil")
	}
}

func TestProtocolRouter_Handle(t *testing.T) {
	detector := NewDetector(nil)
	router := NewProtocolRouter(detector)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	router.Handle(ProtocolHTTP1, handler)

	// Test by making a request - we can't directly access handlers map
	// Just verify no panic occurred during Handle
}

func TestProtocolRouter_SetDefault(t *testing.T) {
	detector := NewDetector(nil)
	router := NewProtocolRouter(detector)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	router.SetDefault(handler)

	if router.defaultHandler == nil {
		t.Error("default handler not set")
	}
}

func TestDetectionRule(t *testing.T) {
	rule := DetectionRule{
		Name:     "custom-protocol",
		Protocol: Protocol("custom"),
		Matcher: func(peek []byte, conn net.Conn) bool {
			return len(peek) > 0 && peek[0] == 0xFF
		},
		Priority: 100,
	}

	// Test matcher
	if !rule.Matcher([]byte{0xFF, 0x00}, nil) {
		t.Error("Matcher should match bytes starting with 0xFF")
	}

	if rule.Matcher([]byte{0x00, 0xFF}, nil) {
		t.Error("Matcher should not match bytes not starting with 0xFF")
	}
}

func TestDetector_CustomRules(t *testing.T) {
	customRule := DetectionRule{
		Name:     "custom",
		Protocol: Protocol("custom-proto"),
		Matcher: func(peek []byte, conn net.Conn) bool {
			return len(peek) >= 4 && string(peek[:4]) == "CUST"
		},
		Priority: 100,
	}

	config := &DetectorConfig{
		ReadTimeout:     5 * time.Second,
		MaxPeekBytes:    1024,
		DefaultProtocol: ProtocolHTTP1,
		CustomRules:     []DetectionRule{customRule},
	}

	detector := NewDetector(config)

	if len(detector.config.CustomRules) != 1 {
		t.Errorf("Expected 1 custom rule, got %d", len(detector.config.CustomRules))
	}
}

func TestNewContentTypeDetector(t *testing.T) {
	detector := NewContentTypeDetector()
	if detector == nil {
		t.Fatal("NewContentTypeDetector returned nil")
	}
}

func TestContentTypeDetector_AddRule(t *testing.T) {
	detector := NewContentTypeDetector()
	initialRules := len(detector.rules)

	rule := ContentTypeRule{
		ContentType: "application/custom",
		Protocol:    Protocol("custom"),
	}

	detector.AddRule(rule)

	// Verify rule added (may have built-in rules already)
	if len(detector.rules) != initialRules+1 {
		t.Errorf("Expected %d rules, got %d", initialRules+1, len(detector.rules))
	}
}

func TestContentTypeDetector_Detect(t *testing.T) {
	detector := NewContentTypeDetector()

	tests := []struct {
		contentType string
		want        Protocol
	}{
		{"application/grpc", ProtocolGRPC},
		{"application/grpc-web", ProtocolGRPCWeb},
		{"application/graphql", ProtocolGraphQL},
		{"application/json", ProtocolHTTP1},
		{"unknown/type", ProtocolUnknown}, // Returns unknown for unrecognized types
	}

	for _, tt := range tests {
		t.Run(tt.contentType, func(t *testing.T) {
			got := detector.Detect(tt.contentType)
			if got != tt.want {
				t.Errorf("Detect(%s) = %s, want %s", tt.contentType, got, tt.want)
			}
		})
	}
}

func TestNewSNIDetector(t *testing.T) {
	detector := NewSNIDetector()
	if detector == nil {
		t.Fatal("NewSNIDetector returned nil")
	}
}

func TestSNIDetector_AddRule(t *testing.T) {
	detector := NewSNIDetector()

	detector.AddRule("*.example.com", ProtocolHTTP2)

	// Verify rule added
	if len(detector.rules) != 1 {
		t.Errorf("Expected 1 rule, got %d", len(detector.rules))
	}
}

func TestSNIDetector_Detect(t *testing.T) {
	detector := NewSNIDetector()
	detector.AddRule("grpc.example.com", ProtocolGRPC)
	detector.AddRule("web.example.com", ProtocolHTTP2)

	tests := []struct {
		sni  string
		want Protocol
	}{
		{"grpc.example.com", ProtocolGRPC},
		{"web.example.com", ProtocolHTTP2},
		{"unknown.example.com", ProtocolUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.sni, func(t *testing.T) {
			got := detector.Detect(tt.sni)
			if got != tt.want {
				t.Errorf("Detect(%s) = %s, want %s", tt.sni, got, tt.want)
			}
		})
	}
}

func TestNewProtocolNegotiator(t *testing.T) {
	protocols := []string{"h2", "http/1.1"}
	negotiator := NewProtocolNegotiator(protocols)

	if negotiator == nil {
		t.Fatal("NewProtocolNegotiator returned nil")
	}

	preferred := negotiator.GetPreferred()
	if len(preferred) != 2 {
		t.Errorf("Expected 2 protocols, got %d", len(preferred))
	}
}

func TestProtocolNegotiator_Negotiate(t *testing.T) {
	negotiator := NewProtocolNegotiator([]string{"h2", "http/1.1"})

	tests := []struct {
		name         string
		clientProtos []string
		want         string
	}{
		{"prefer h2", []string{"h2", "http/1.1"}, "h2"},
		{"only http/1.1", []string{"http/1.1"}, "http/1.1"},
		{"no match", []string{"spdy/3.1"}, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := negotiator.Negotiate(tt.clientProtos)
			if got != tt.want {
				t.Errorf("Negotiate(%v) = %s, want %s", tt.clientProtos, got, tt.want)
			}
		})
	}
}

func TestProtocolNegotiator_GetPreferred(t *testing.T) {
	protocols := []string{"h2", "http/1.1"}
	negotiator := NewProtocolNegotiator(protocols)

	preferred := negotiator.GetPreferred()

	if len(preferred) != 2 {
		t.Errorf("Expected 2 protocols, got %d", len(preferred))
	}

	if preferred[0] != "h2" {
		t.Errorf("First preferred should be h2, got %s", preferred[0])
	}
}

func TestNewProtocolMetrics(t *testing.T) {
	detector := NewDetector(nil)
	metrics := NewProtocolMetrics(detector)

	if metrics == nil {
		t.Fatal("NewProtocolMetrics returned nil")
	}
}

func TestProtocolMetrics_GetMetrics(t *testing.T) {
	detector := NewDetector(nil)
	metrics := NewProtocolMetrics(detector)

	m := metrics.GetMetrics()
	if m == nil {
		t.Fatal("GetMetrics() returned nil")
	}
}

func TestHandlerFunc(t *testing.T) {
	called := false
	handler := HandlerFunc(func(ctx context.Context, conn net.Conn, protocol Protocol) error {
		called = true
		return nil
	})

	err := handler.ServeProtocol(context.Background(), nil, ProtocolHTTP1)
	if err != nil {
		t.Errorf("ServeProtocol returned error: %v", err)
	}

	if !called {
		t.Error("handler was not called")
	}
}

