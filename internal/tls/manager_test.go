package tls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestCertificateManager_NewManager tests creating a new certificate manager.
func TestCertificateManager_NewManager(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	if cm == nil {
		t.Fatal("expected certificate manager to be created")
	}
}

// TestCertificateManager_InvalidCert tests creating manager with invalid cert.
func TestCertificateManager_InvalidCert(t *testing.T) {
	cfg := &Config{
		CertFile: "/nonexistent/cert.pem",
		KeyFile:  "/nonexistent/key.pem",
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for invalid certificate")
	}
}

// TestCertificateManager_GetServerTLSConfig tests server TLS config.
func TestCertificateManager_GetServerTLSConfig(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)

	cfg := &Config{
		CertFile:      certFile,
		KeyFile:       keyFile,
		ALPNProtocols: []string{"h2", "http/1.1"},
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tlsConfig := cm.GetServerTLSConfig()

	if tlsConfig == nil {
		t.Fatal("expected TLS config")
	}

	if tlsConfig.MinVersion != tls.VersionTLS12 {
		t.Error("expected TLS 1.2 minimum")
	}

	if len(tlsConfig.NextProtos) != 2 {
		t.Errorf("expected 2 ALPN protocols, got %d", len(tlsConfig.NextProtos))
	}
}

// TestCertificateManager_GetClientTLSConfig tests client TLS config.
func TestCertificateManager_GetClientTLSConfig(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tlsConfig := cm.GetClientTLSConfig()

	if tlsConfig == nil {
		t.Fatal("expected TLS config")
	}

	if tlsConfig.MinVersion != tls.VersionTLS12 {
		t.Error("expected TLS 1.2 minimum")
	}

	if len(tlsConfig.Certificates) != 1 {
		t.Error("expected client certificate to be included")
	}
}

// TestCertificateManager_mTLS tests mTLS configuration.
func TestCertificateManager_mTLS(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)
	caFile := generateTestCA(t, certDir)

	cfg := &Config{
		CertFile:          certFile,
		KeyFile:           keyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tlsConfig := cm.GetServerTLSConfig()

	if tlsConfig.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Error("expected RequireAndVerifyClientCert")
	}

	if tlsConfig.ClientCAs == nil {
		t.Error("expected ClientCAs to be set")
	}
}

// TestCertificateManager_GetCertificateExpiry tests getting certificate expiry.
func TestCertificateManager_GetCertificateExpiry(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	expiry, err := cm.GetCertificateExpiry()
	if err != nil {
		t.Fatalf("failed to get certificate expiry: %v", err)
	}

	if expiry.IsZero() {
		t.Error("expected non-zero expiry")
	}

	// Should be in the future
	if expiry.Before(time.Now()) {
		t.Error("expected expiry to be in the future")
	}
}

// TestCertificateManager_OnRotation tests rotation callback.
func TestCertificateManager_OnRotation(t *testing.T) {
	certDir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, certDir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	called := false
	cm.OnRotation(func(newCert *tls.Certificate) {
		called = true
	})

	// Force rotation
	err = cm.ForceRotation()
	if err != nil {
		t.Fatalf("failed to force rotation: %v", err)
	}

	if !called {
		t.Error("expected rotation callback to be called")
	}
}

// TestMatchSPIFFEPattern tests SPIFFE ID pattern matching.
func TestMatchSPIFFEPattern(t *testing.T) {
	tests := []struct {
		pattern  string
		spiffeID string
		expected bool
	}{
		{
			pattern:  "spiffe://cluster.local/ns/default/sa/myapp",
			spiffeID: "spiffe://cluster.local/ns/default/sa/myapp",
			expected: true,
		},
		{
			pattern:  "spiffe://cluster.local/ns/*/sa/*",
			spiffeID: "spiffe://cluster.local/ns/default/sa/myapp",
			expected: true,
		},
		{
			pattern:  "spiffe://cluster.local/ns/*/sa/*",
			spiffeID: "spiffe://cluster.local/ns/production/sa/frontend",
			expected: true,
		},
		{
			pattern:  "spiffe://cluster.local/ns/default/sa/*",
			spiffeID: "spiffe://cluster.local/ns/production/sa/myapp",
			expected: false,
		},
		{
			pattern:  "spiffe://other.local/ns/*/sa/*",
			spiffeID: "spiffe://cluster.local/ns/default/sa/myapp",
			expected: false,
		},
		{
			pattern:  "spiffe://cluster.local/ns/default/sa/myapp",
			spiffeID: "spiffe://cluster.local/ns/default/sa/otherapp",
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.pattern+"_"+tt.spiffeID, func(t *testing.T) {
			result := matchSPIFFEPattern(tt.pattern, tt.spiffeID)
			if result != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, result)
			}
		})
	}
}

// Helper functions for generating test certificates

func generateTestCertificates(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Test"},
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("failed to create certificate: %v", err)
	}

	// Write cert
	certFile = filepath.Join(dir, "cert.pem")
	certOut, err := os.Create(certFile)
	if err != nil {
		t.Fatalf("failed to create cert file: %v", err)
	}
	pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	certOut.Close()

	// Write key
	keyFile = filepath.Join(dir, "key.pem")
	keyOut, err := os.Create(keyFile)
	if err != nil {
		t.Fatalf("failed to create key file: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("failed to marshal private key: %v", err)
	}
	pem.Encode(keyOut, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	keyOut.Close()

	return certFile, keyFile
}

func generateTestCA(t *testing.T, dir string) string {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate CA key: %v", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Test CA"},
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("failed to create CA certificate: %v", err)
	}

	caFile := filepath.Join(dir, "ca.pem")
	caOut, err := os.Create(caFile)
	if err != nil {
		t.Fatalf("failed to create CA file: %v", err)
	}
	pem.Encode(caOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	caOut.Close()

	return caFile
}

// OCSP Stapling Tests

func TestCertificateManager_OCSPConfig(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	// Test with OCSP disabled (default)
	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}
	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// OCSP response should be nil when disabled
	if cm.GetOCSPResponse() != nil {
		t.Error("expected nil OCSP response when disabled")
	}

	// Test with OCSP enabled
	cfg = &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
		OCSPRefreshInterval: 30 * time.Minute,
		OCSPTimeout:         5 * time.Second,
	}
	cm, err = NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// OCSP response will be nil because test cert has no OCSP responder
	// but the configuration should be set correctly
	if cm.config.OCSPRefreshInterval != 30*time.Minute {
		t.Error("expected OCSPRefreshInterval to be 30 minutes")
	}
	if cm.config.OCSPTimeout != 5*time.Second {
		t.Error("expected OCSPTimeout to be 5 seconds")
	}
}

func TestCertificateManager_OCSPDefaults(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	// Test that defaults are applied
	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
		// Leave OCSPRefreshInterval and OCSPTimeout at zero
	}
	_, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Verify defaults were applied
	if cfg.OCSPRefreshInterval != 1*time.Hour {
		t.Errorf("expected default OCSPRefreshInterval of 1 hour, got %v", cfg.OCSPRefreshInterval)
	}
	if cfg.OCSPTimeout != 10*time.Second {
		t.Errorf("expected default OCSPTimeout of 10 seconds, got %v", cfg.OCSPTimeout)
	}
}

func TestCertificateManager_IsOCSPValid(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
	}
	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// OCSP should be invalid when no response is stored
	if cm.IsOCSPValid() {
		t.Error("expected OCSP to be invalid when no response is stored")
	}

	// Simulate storing an OCSP response with future next update
	mockResponse := []byte("mock-ocsp-response")
	cm.ocspResponse.Store(&mockResponse)
	cm.ocspMu.Lock()
	cm.ocspNextCheck = time.Now().Add(1 * time.Hour)
	cm.ocspMu.Unlock()

	if !cm.IsOCSPValid() {
		t.Error("expected OCSP to be valid with future next update")
	}

	// Simulate expired OCSP response
	cm.ocspMu.Lock()
	cm.ocspNextCheck = time.Now().Add(-1 * time.Hour)
	cm.ocspMu.Unlock()

	if cm.IsOCSPValid() {
		t.Error("expected OCSP to be invalid with past next update")
	}
}

func TestCertificateManager_GetCertificateWithOCSP(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
	}
	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Get certificate without OCSP response
	cert, err := cm.getCertificate(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cert.OCSPStaple) != 0 {
		t.Error("expected no OCSP staple when none is stored")
	}

	// Store mock OCSP response
	mockResponse := []byte("mock-ocsp-staple")
	cm.ocspResponse.Store(&mockResponse)

	// Get certificate with OCSP response
	cert, err = cm.getCertificate(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(cert.OCSPStaple) != "mock-ocsp-staple" {
		t.Error("expected OCSP staple to be included in certificate")
	}
}

func TestCertificateManager_GetOCSPNextUpdate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
	}
	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Initially should be zero
	if !cm.GetOCSPNextUpdate().IsZero() {
		t.Error("expected zero next update initially")
	}

	// Set next update
	expectedTime := time.Now().Add(1 * time.Hour)
	cm.ocspMu.Lock()
	cm.ocspNextCheck = expectedTime
	cm.ocspMu.Unlock()

	if cm.GetOCSPNextUpdate() != expectedTime {
		t.Error("expected next update to match set value")
	}
}
