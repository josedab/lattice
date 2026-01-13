package grpcweb

import (
	"bytes"
	"net/http/httptest"
	"testing"
	"time"
)

// BenchmarkGatewayServeHTTP benchmarks gRPC-Web request handling.
func BenchmarkGatewayServeHTTP(b *testing.B) {
	gateway := NewGateway(&GatewayConfig{
		BackendAddr:       "localhost:9090",
		AllowedOrigins:    []string{"*"},
		MaxMessageSize:    4 * 1024 * 1024,
		RequestTimeout:    30 * time.Second,
		EnableWebsocket:   false,
		EnableStreaming:   false,
		EnableCompression: false,
	})

	// Create a test request
	body := bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f})
	req := httptest.NewRequest("POST", "/grpc.test.TestService/Method", body)
	req.Header.Set("Content-Type", "application/grpc-web")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		gateway.ServeHTTP(w, req)
	}
}

// BenchmarkGatewayServeHTTP_Parallel benchmarks concurrent gRPC-Web request handling.
func BenchmarkGatewayServeHTTP_Parallel(b *testing.B) {
	gateway := NewGateway(&GatewayConfig{
		BackendAddr:       "localhost:9090",
		AllowedOrigins:    []string{"*"},
		MaxMessageSize:    4 * 1024 * 1024,
		RequestTimeout:    30 * time.Second,
		EnableWebsocket:   false,
		EnableStreaming:   false,
		EnableCompression: false,
	})

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		body := bytes.NewReader([]byte{0x00, 0x00, 0x00, 0x00, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f})
		req := httptest.NewRequest("POST", "/grpc.test.TestService/Method", body)
		req.Header.Set("Content-Type", "application/grpc-web")

		for pb.Next() {
			w := httptest.NewRecorder()
			gateway.ServeHTTP(w, req)
		}
	})
}

// BenchmarkFrameDecoding benchmarks gRPC-Web frame decoding.
func BenchmarkFrameDecoding(b *testing.B) {
	// Encoded gRPC-Web frame: flag + 4 byte length + payload
	frame := []byte{0x00, 0x00, 0x00, 0x00, 0x05, 0x68, 0x65, 0x6c, 0x6c, 0x6f}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		decodeFrame(frame)
	}
}

// BenchmarkFrameEncoding benchmarks gRPC-Web frame encoding.
func BenchmarkFrameEncoding(b *testing.B) {
	payload := []byte("hello")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		encodeFrame(0x00, payload)
	}
}

// BenchmarkContentTypeDetection benchmarks content type detection.
func BenchmarkContentTypeDetection(b *testing.B) {
	gateway := NewGateway(nil)

	contentTypes := []string{
		"application/grpc-web",
		"application/grpc-web+proto",
		"application/grpc-web-text",
		"application/grpc-web-text+proto",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		ct := contentTypes[i%len(contentTypes)]
		gateway.isGRPCWebContentType(ct)
	}
}

// BenchmarkCORSHandling benchmarks CORS preflight handling.
func BenchmarkCORSHandling(b *testing.B) {
	gateway := NewGateway(&GatewayConfig{
		BackendAddr: "localhost:9090",
		AllowedOrigins: []string{
			"http://localhost:3000",
			"https://app.example.com",
		},
		MaxMessageSize: 4 * 1024 * 1024,
		RequestTimeout: 30 * time.Second,
	})

	req := httptest.NewRequest("OPTIONS", "/grpc.test.TestService/Method", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "Content-Type")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		gateway.handleCORS(w, req)
	}
}

// BenchmarkOriginValidation benchmarks origin validation.
func BenchmarkOriginValidation(b *testing.B) {
	gateway := NewGateway(&GatewayConfig{
		BackendAddr: "localhost:9090",
		AllowedOrigins: []string{
			"http://localhost:3000",
			"https://app.example.com",
			"https://api.example.com",
			"https://admin.example.com",
		},
		MaxMessageSize: 4 * 1024 * 1024,
	})

	origins := []string{
		"http://localhost:3000",
		"https://app.example.com",
		"https://unknown.com",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		origin := origins[i%len(origins)]
		gateway.isAllowedOrigin(origin)
	}
}

// BenchmarkGetStats benchmarks statistics retrieval.
func BenchmarkGetStats(b *testing.B) {
	gateway := NewGateway(&GatewayConfig{
		BackendAddr:    "localhost:9090",
		AllowedOrigins: []string{"*"},
		MaxMessageSize: 4 * 1024 * 1024,
	})

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		gateway.GetStats()
	}
}

// Helper functions for benchmarks

// decodeFrame decodes a gRPC-Web frame.
func decodeFrame(data []byte) (byte, []byte, error) {
	if len(data) < 5 {
		return 0, nil, nil
	}
	flag := data[0]
	length := uint32(data[1])<<24 | uint32(data[2])<<16 | uint32(data[3])<<8 | uint32(data[4])
	if len(data) < int(5+length) {
		return 0, nil, nil
	}
	return flag, data[5 : 5+length], nil
}

// encodeFrame encodes a gRPC-Web frame.
func encodeFrame(flag byte, payload []byte) []byte {
	length := uint32(len(payload))
	frame := make([]byte, 5+len(payload))
	frame[0] = flag
	frame[1] = byte(length >> 24)
	frame[2] = byte(length >> 16)
	frame[3] = byte(length >> 8)
	frame[4] = byte(length)
	copy(frame[5:], payload)
	return frame
}
