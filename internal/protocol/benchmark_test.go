package protocol

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// mockConn implements net.Conn for testing.
type mockConn struct {
	reader io.Reader
}

func (m *mockConn) Read(b []byte) (n int, err error)   { return m.reader.Read(b) }
func (m *mockConn) Write(b []byte) (n int, err error)  { return len(b), nil }
func (m *mockConn) Close() error                       { return nil }
func (m *mockConn) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (m *mockConn) RemoteAddr() net.Addr               { return &net.TCPAddr{} }
func (m *mockConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockConn) SetReadDeadline(t time.Time) error  { return nil }
func (m *mockConn) SetWriteDeadline(t time.Time) error { return nil }

// BenchmarkDetectHTTP1 benchmarks HTTP/1.1 detection.
func BenchmarkDetectHTTP1(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:  5 * time.Second,
		MaxPeekBytes: 4096,
	})

	data := []byte("GET /api/v1/users HTTP/1.1\r\nHost: example.com\r\nUser-Agent: test\r\n\r\n")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		conn := &mockConn{reader: bytes.NewReader(data)}
		detector.Detect(conn)
	}
}

// BenchmarkDetectHTTP2 benchmarks HTTP/2 preface detection.
func BenchmarkDetectHTTP2(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:        5 * time.Second,
		MaxPeekBytes:       4096,
		EnableH2CDetection: true,
	})

	// HTTP/2 connection preface
	data := []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		conn := &mockConn{reader: bytes.NewReader(data)}
		detector.Detect(conn)
	}
}

// BenchmarkDetectTLS benchmarks TLS detection from first bytes.
func BenchmarkDetectTLS(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:        5 * time.Second,
		MaxPeekBytes:       4096,
		EnableTLSDetection: true,
	})

	// TLS ClientHello first bytes (Content type: 0x16, Version: TLS 1.0)
	data := []byte{0x16, 0x03, 0x01, 0x00, 0x05, 0x01, 0x00, 0x00, 0x01, 0x00}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		conn := &mockConn{reader: bytes.NewReader(data)}
		detector.Detect(conn)
	}
}

// BenchmarkDetect_Parallel benchmarks concurrent protocol detection.
func BenchmarkDetect_Parallel(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:  5 * time.Second,
		MaxPeekBytes: 4096,
	})

	data := []byte("GET /api/v1/users HTTP/1.1\r\nHost: example.com\r\n\r\n")

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn := &mockConn{reader: bytes.NewReader(data)}
			detector.Detect(conn)
		}
	})
}

// BenchmarkContentTypeDetector benchmarks content type based detection.
func BenchmarkContentTypeDetector(b *testing.B) {
	detector := NewContentTypeDetector()

	contentTypes := []string{
		"application/grpc-web",
		"application/grpc",
		"application/graphql",
		"application/json",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ct := contentTypes[i%len(contentTypes)]
		detector.Detect(ct)
	}
}

// BenchmarkSNIDetector benchmarks SNI-based detection.
func BenchmarkSNIDetector(b *testing.B) {
	detector := NewSNIDetector()
	detector.AddRule("grpc.example.com", ProtocolGRPC)
	detector.AddRule("api.example.com", ProtocolHTTP1)
	detector.AddRule("*.ws.example.com", ProtocolWebSocket)

	snis := []string{
		"grpc.example.com",
		"api.example.com",
		"chat.ws.example.com",
		"unknown.example.com",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sni := snis[i%len(snis)]
		detector.Detect(sni)
	}
}

// BenchmarkProtocolNegotiator benchmarks ALPN negotiation.
func BenchmarkProtocolNegotiator(b *testing.B) {
	negotiator := NewProtocolNegotiator([]string{"h2", "http/1.1"})

	clientProtos := [][]string{
		{"h2", "http/1.1"},
		{"http/1.1"},
		{"h2"},
		{"h3", "h2", "http/1.1"},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		protos := clientProtos[i%len(clientProtos)]
		negotiator.Negotiate(protos)
	}
}

// BenchmarkProtocolRouterServeHTTP benchmarks protocol routing.
func BenchmarkProtocolRouterServeHTTP(b *testing.B) {
	detector := NewDetector(nil)
	router := NewProtocolRouter(detector)

	// Register handlers
	router.Handle(ProtocolHTTP1, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	router.Handle(ProtocolGRPCWeb, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	router.Handle(ProtocolGraphQL, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("GET", "/api/v1/users", nil)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
	}
}

// BenchmarkProtocolRouterServeHTTP_Parallel benchmarks concurrent protocol routing.
func BenchmarkProtocolRouterServeHTTP_Parallel(b *testing.B) {
	detector := NewDetector(nil)
	router := NewProtocolRouter(detector)

	// Register handlers
	router.Handle(ProtocolHTTP1, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest("GET", "/api/v1/users", nil)
		for pb.Next() {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
		}
	})
}

// BenchmarkGetStats benchmarks statistics retrieval.
func BenchmarkGetStats(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:  5 * time.Second,
		MaxPeekBytes: 4096,
	})

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		detector.GetStats()
	}
}

// BenchmarkMultiProtocol benchmarks detection across multiple protocols.
func BenchmarkMultiProtocol(b *testing.B) {
	detector := NewDetector(&DetectorConfig{
		ReadTimeout:        5 * time.Second,
		MaxPeekBytes:       4096,
		EnableTLSDetection: true,
		EnableH2CDetection: true,
	})

	testCases := [][]byte{
		[]byte("GET / HTTP/1.1\r\n\r\n"),
		[]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
		{0x16, 0x03, 0x01, 0x00, 0x05},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		data := testCases[i%len(testCases)]
		conn := &mockConn{reader: bytes.NewReader(data)}
		detector.Detect(conn)
	}
}
