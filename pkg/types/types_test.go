package types

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestProtocol_String(t *testing.T) {
	tests := []struct {
		p    Protocol
		want string
	}{
		{ProtocolHTTP1, "HTTP/1.1"},
		{ProtocolHTTP2, "HTTP/2"},
		{ProtocolGRPC, "gRPC"},
		{ProtocolTCP, "TCP"},
		{ProtocolHTTP3, "HTTP/3"},
		{ProtocolWebSocket, "WebSocket"},
		{Protocol(999), "Unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.p.String(); got != tt.want {
				t.Errorf("Protocol(%d).String() = %q, want %q", tt.p, got, tt.want)
			}
		})
	}
}

func TestLoadBalancerType_String(t *testing.T) {
	tests := []struct {
		lb   LoadBalancerType
		want string
	}{
		{LoadBalancerRoundRobin, "round_robin"},
		{LoadBalancerLeastRequest, "least_request"},
		{LoadBalancerRandom, "random"},
		{LoadBalancerRingHash, "ring_hash"},
		{LoadBalancerMaglev, "maglev"},
		{LoadBalancerType(999), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.lb.String(); got != tt.want {
				t.Errorf("LoadBalancerType(%d).String() = %q, want %q", tt.lb, got, tt.want)
			}
		})
	}
}

func TestClusterType_String(t *testing.T) {
	tests := []struct {
		ct   ClusterType
		want string
	}{
		{ClusterTypeStatic, "STATIC"},
		{ClusterTypeStrictDNS, "STRICT_DNS"},
		{ClusterTypeLogicalDNS, "LOGICAL_DNS"},
		{ClusterTypeEDS, "EDS"},
		{ClusterType(999), "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.ct.String(); got != tt.want {
				t.Errorf("ClusterType(%d).String() = %q, want %q", tt.ct, got, tt.want)
			}
		})
	}
}

func TestHashPolicyType_String(t *testing.T) {
	tests := []struct {
		hp   HashPolicyType
		want string
	}{
		{HashPolicySourceIP, "source_ip"},
		{HashPolicyHeader, "header"},
		{HashPolicyCookie, "cookie"},
		{HashPolicyQueryParam, "query_param"},
		{HashPolicyType(999), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.hp.String(); got != tt.want {
				t.Errorf("HashPolicyType(%d).String() = %q, want %q", tt.hp, got, tt.want)
			}
		})
	}
}

func TestFilterStatus_Values(t *testing.T) {
	// Verify enum values are stable (used as return values in filter chain)
	if FilterContinue != 0 {
		t.Errorf("FilterContinue = %d, want 0", FilterContinue)
	}
	if FilterStop != 1 {
		t.Errorf("FilterStop = %d, want 1", FilterStop)
	}
	if FilterStopAndBuffer != 2 {
		t.Errorf("FilterStopAndBuffer = %d, want 2", FilterStopAndBuffer)
	}
}

func TestClusterType_Values(t *testing.T) {
	// Verify enum ordering is stable (used in config parsing)
	if ClusterTypeStatic != 0 {
		t.Errorf("ClusterTypeStatic = %d, want 0", ClusterTypeStatic)
	}
	if ClusterTypeStrictDNS != 1 {
		t.Errorf("ClusterTypeStrictDNS = %d, want 1", ClusterTypeStrictDNS)
	}
	if ClusterTypeLogicalDNS != 2 {
		t.Errorf("ClusterTypeLogicalDNS = %d, want 2", ClusterTypeLogicalDNS)
	}
	if ClusterTypeEDS != 3 {
		t.Errorf("ClusterTypeEDS = %d, want 3", ClusterTypeEDS)
	}
}

func TestTLSConfig_LoadCertificate(t *testing.T) {
	// Generate a self-signed certificate for testing
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")

	generateTestCert(t, certFile, keyFile)

	t.Run("valid certificate", func(t *testing.T) {
		cfg := &TLSConfig{CertFile: certFile, KeyFile: keyFile}
		cert, err := cfg.LoadCertificate()
		if err != nil {
			t.Fatalf("LoadCertificate() error = %v", err)
		}
		if cert == nil {
			t.Fatal("LoadCertificate() returned nil cert")
		}
	})

	t.Run("missing cert file", func(t *testing.T) {
		cfg := &TLSConfig{CertFile: "/nonexistent/cert.pem", KeyFile: keyFile}
		_, err := cfg.LoadCertificate()
		if err == nil {
			t.Fatal("expected error for missing cert file")
		}
	})

	t.Run("missing key file", func(t *testing.T) {
		cfg := &TLSConfig{CertFile: certFile, KeyFile: "/nonexistent/key.pem"}
		_, err := cfg.LoadCertificate()
		if err == nil {
			t.Fatal("expected error for missing key file")
		}
	})
}

// generateTestCert creates a self-signed cert/key pair for testing.
func generateTestCert(t *testing.T, certFile, keyFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate key: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(time.Hour),
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("failed to create certificate: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	if err := os.WriteFile(certFile, certPEM, 0600); err != nil {
		t.Fatalf("failed to write cert file: %v", err)
	}

	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("failed to marshal key: %v", err)
	}

	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(keyFile, keyPEM, 0600); err != nil {
		t.Fatalf("failed to write key file: %v", err)
	}
}
