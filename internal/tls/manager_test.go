package tls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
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

// Certificate Validity Tests

func TestCertificateManager_ExpiredCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateExpiredCertificate(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for expired certificate")
	}
	if err != nil && !containsString(err.Error(), "expired") {
		t.Errorf("expected error message to mention 'expired', got: %v", err)
	}
}

func TestCertificateManager_NotYetValidCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateFutureCertificate(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for not-yet-valid certificate")
	}
	if err != nil && !containsString(err.Error(), "not yet valid") {
		t.Errorf("expected error message to mention 'not yet valid', got: %v", err)
	}
}

func TestCertificateManager_EmptyCertificateChain(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateEmptyCertificate(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for empty certificate chain")
	}
}

// Logger Tests

func TestCertificateManager_WithLogger(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	logger := &mockLogger{}

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
		Logger:   logger,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Force rotation to trigger logging
	err = cm.ForceRotation()
	if err != nil {
		t.Fatalf("failed to force rotation: %v", err)
	}

	// Check that info was logged
	if logger.infoCalls == 0 {
		t.Error("expected logger.Info to be called during rotation")
	}
}

func TestCertificateManager_WithoutLogger(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
		// No logger set
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// These should not panic even without logger
	cm.logDebug("test", map[string]any{"key": "value"})
	cm.logInfo("test")
	cm.logWarn("test", map[string]any{"key": "value"})
	cm.logError("test", map[string]any{"key": "value"})
}

// Helper function to check substring
func containsString(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsSubstring(s, substr))
}

func containsSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// Mock logger for testing
type mockLogger struct {
	debugCalls int
	infoCalls  int
	warnCalls  int
	errorCalls int
}

func (m *mockLogger) Debug(msg string, fields map[string]any) {
	m.debugCalls++
}

func (m *mockLogger) Info(msg string, fields ...map[string]any) {
	m.infoCalls++
}

func (m *mockLogger) Warn(msg string, fields map[string]any) {
	m.warnCalls++
}

func (m *mockLogger) Error(msg string, fields map[string]any) {
	m.errorCalls++
}

// Helper functions for generating test certificates with specific validity periods

func generateExpiredCertificate(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}

	// Certificate that expired yesterday
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Test"},
		},
		NotBefore:             time.Now().Add(-48 * time.Hour),
		NotAfter:              time.Now().Add(-24 * time.Hour), // Expired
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
	certFile = filepath.Join(dir, "expired_cert.pem")
	certOut, err := os.Create(certFile)
	if err != nil {
		t.Fatalf("failed to create cert file: %v", err)
	}
	pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	certOut.Close()

	// Write key
	keyFile = filepath.Join(dir, "expired_key.pem")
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

func generateFutureCertificate(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}

	// Certificate that starts tomorrow
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Test"},
		},
		NotBefore:             time.Now().Add(24 * time.Hour), // Starts tomorrow
		NotAfter:              time.Now().Add(48 * time.Hour),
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
	certFile = filepath.Join(dir, "future_cert.pem")
	certOut, err := os.Create(certFile)
	if err != nil {
		t.Fatalf("failed to create cert file: %v", err)
	}
	pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	certOut.Close()

	// Write key
	keyFile = filepath.Join(dir, "future_key.pem")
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

func generateEmptyCertificate(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}

	// Write empty cert file
	certFile = filepath.Join(dir, "empty_cert.pem")
	certOut, err := os.Create(certFile)
	if err != nil {
		t.Fatalf("failed to create cert file: %v", err)
	}
	certOut.Close()

	// Write key
	keyFile = filepath.Join(dir, "empty_key.pem")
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

// Rotation and OCSP tests

func TestCertificateManager_StartRotation(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:         certFile,
		KeyFile:          keyFile,
		RotationInterval: 50 * time.Millisecond, // Very short for testing
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	var rotationCount atomic.Int32
	cm.OnRotation(func(newCert *tls.Certificate) {
		rotationCount.Add(1)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Start rotation in goroutine
	go cm.StartRotation(ctx)

	// Wait for context to expire
	<-ctx.Done()

	// Should have rotated at least once
	if rotationCount.Load() < 1 {
		t.Errorf("expected at least 1 rotation, got %d", rotationCount.Load())
	}
}

func TestCertificateManager_StartRotation_NoInterval(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:         certFile,
		KeyFile:          keyFile,
		RotationInterval: 0, // No rotation
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// StartRotation should return immediately when interval is 0
	done := make(chan struct{})
	go func() {
		cm.StartRotation(context.Background())
		close(done)
	}()

	select {
	case <-done:
		// Good, it returned immediately
	case <-time.After(100 * time.Millisecond):
		t.Error("expected StartRotation to return immediately when interval is 0")
	}
}

func TestCertificateManager_StopRotation(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:         certFile,
		KeyFile:          keyFile,
		RotationInterval: 10 * time.Millisecond,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	ctx := context.Background()

	// Start rotation
	done := make(chan struct{})
	go func() {
		cm.StartRotation(ctx)
		close(done)
	}()

	// Give it time to start
	time.Sleep(20 * time.Millisecond)

	// Stop rotation
	cm.StopRotation()

	// Should return within reasonable time
	select {
	case <-done:
		// Good
	case <-time.After(100 * time.Millisecond):
		t.Error("expected StartRotation to return after StopRotation")
	}
}

func TestCertificateManager_rotateCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
		Logger:   &mockLogger{},
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	rotated := false
	cm.OnRotation(func(newCert *tls.Certificate) {
		rotated = true
	})

	// Call rotateCertificate directly
	cm.rotateCertificate()

	if !rotated {
		t.Error("expected rotation callback to be called")
	}
}

func TestCertificateManager_rotateCertificate_Error(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	logger := &mockLogger{}
	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
		Logger:   logger,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Remove the cert file to cause an error
	os.Remove(certFile)

	// rotateCertificate should log error but not panic
	cm.rotateCertificate()

	if logger.errorCalls == 0 {
		t.Error("expected error to be logged")
	}
}

func TestCertificateManager_StartOCSPRefresh(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: true,
		OCSPRefreshInterval: 50 * time.Millisecond,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	// StartOCSPRefresh should run without panicking
	go cm.StartOCSPRefresh(ctx)

	// Wait for context
	<-ctx.Done()
}

func TestCertificateManager_StartOCSPRefresh_Disabled(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:            certFile,
		KeyFile:             keyFile,
		OCSPStaplingEnabled: false, // Disabled
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	done := make(chan struct{})
	go func() {
		cm.StartOCSPRefresh(context.Background())
		close(done)
	}()

	// Should return immediately when disabled
	select {
	case <-done:
		// Good
	case <-time.After(100 * time.Millisecond):
		t.Error("expected StartOCSPRefresh to return immediately when disabled")
	}
}

func TestCertificateManager_verifyClientCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)
	caFile := generateTestCA(t, dir)

	cfg := &Config{
		CertFile:          certFile,
		KeyFile:           keyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
		AllowedSPIFFEIDs:  []string{"spiffe://cluster.local/ns/*/sa/*"},
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Test with empty allowed list (should pass)
	cm.config.AllowedSPIFFEIDs = nil
	err = cm.verifyClientCertificate(nil, nil)
	if err != nil {
		t.Errorf("expected no error with empty allowed list, got %v", err)
	}

	// Test with allowed list but no verified chains
	cm.config.AllowedSPIFFEIDs = []string{"spiffe://cluster.local/ns/*/sa/*"}
	err = cm.verifyClientCertificate(nil, nil)
	if err == nil {
		t.Error("expected error with no verified chains")
	}

	// Test with empty verified chains
	err = cm.verifyClientCertificate(nil, [][]*x509.Certificate{})
	if err == nil {
		t.Error("expected error with empty verified chains")
	}

	// Test with empty chain in verified chains
	err = cm.verifyClientCertificate(nil, [][]*x509.Certificate{{}})
	if err == nil {
		t.Error("expected error with empty chain")
	}
}

func TestCertificateManager_verifyClientCertificate_WithSPIFFE(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)
	caFile := generateTestCA(t, dir)

	cfg := &Config{
		CertFile:          certFile,
		KeyFile:           keyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
		AllowedSPIFFEIDs:  []string{"spiffe://cluster.local/ns/default/sa/myapp"},
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Create a certificate with SPIFFE ID
	spiffeCert := generateCertWithSPIFFE(t, dir, "spiffe://cluster.local/ns/default/sa/myapp")

	// Should pass with matching SPIFFE ID
	err = cm.verifyClientCertificate(nil, [][]*x509.Certificate{{spiffeCert}})
	if err != nil {
		t.Errorf("expected no error with matching SPIFFE ID, got %v", err)
	}

	// Should fail with non-matching SPIFFE ID
	nonMatchingCert := generateCertWithSPIFFE(t, dir, "spiffe://other.local/ns/default/sa/myapp")
	err = cm.verifyClientCertificate(nil, [][]*x509.Certificate{{nonMatchingCert}})
	if err == nil {
		t.Error("expected error with non-matching SPIFFE ID")
	}
}

func TestCertificateManager_matchesSPIFFEID(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
		AllowedSPIFFEIDs: []string{
			"spiffe://cluster.local/ns/default/sa/app1",
			"spiffe://cluster.local/ns/*/sa/app2",
		},
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tests := []struct {
		spiffeID string
		expected bool
	}{
		{"spiffe://cluster.local/ns/default/sa/app1", true},
		{"spiffe://cluster.local/ns/default/sa/app2", true},
		{"spiffe://cluster.local/ns/production/sa/app2", true},
		{"spiffe://cluster.local/ns/default/sa/app3", false},
		{"spiffe://other.local/ns/default/sa/app1", false},
	}

	for _, tt := range tests {
		result := cm.matchesSPIFFEID(tt.spiffeID)
		if result != tt.expected {
			t.Errorf("matchesSPIFFEID(%q) = %v, want %v", tt.spiffeID, result, tt.expected)
		}
	}
}

func TestCertificateManager_loadCACertificates_RootCA(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)
	rootCAFile := generateTestCA(t, dir)

	cfg := &Config{
		CertFile:   certFile,
		KeyFile:    keyFile,
		RootCAFile: rootCAFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	if cm.rootCAs == nil {
		t.Error("expected rootCAs to be set")
	}
}

func TestCertificateManager_loadCACertificates_InvalidClientCA(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:     certFile,
		KeyFile:      keyFile,
		ClientCAFile: "/nonexistent/ca.pem",
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for invalid client CA file")
	}
}

func TestCertificateManager_loadCACertificates_InvalidRootCA(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:   certFile,
		KeyFile:    keyFile,
		RootCAFile: "/nonexistent/root.pem",
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for invalid root CA file")
	}
}

func TestCertificateManager_loadCACertificates_InvalidPEM(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	// Create an invalid PEM file
	invalidCAFile := filepath.Join(dir, "invalid_ca.pem")
	os.WriteFile(invalidCAFile, []byte("not valid PEM data"), 0644)

	cfg := &Config{
		CertFile:     certFile,
		KeyFile:      keyFile,
		ClientCAFile: invalidCAFile,
	}

	_, err := NewCertificateManager(cfg)
	if err == nil {
		t.Error("expected error for invalid PEM data")
	}
}

func TestCertificateManager_GetCertificateExpiry_NoCert(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Clear the certificate
	cm.certificate.Store(nil)

	_, err = cm.GetCertificateExpiry()
	if err == nil {
		t.Error("expected error when no certificate is loaded")
	}
}

func TestCertificateManager_getCertificate_NoCert(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Clear the certificate
	cm.certificate.Store(nil)

	_, err = cm.getCertificate(nil)
	if err == nil {
		t.Error("expected error when no certificate is loaded")
	}
}

func TestCertificateManager_GetServerTLSConfig_WithVersions(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:   certFile,
		KeyFile:    keyFile,
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tlsConfig := cm.GetServerTLSConfig()

	if tlsConfig.MinVersion != tls.VersionTLS13 {
		t.Errorf("expected MinVersion TLS 1.3, got %d", tlsConfig.MinVersion)
	}
	if tlsConfig.MaxVersion != tls.VersionTLS13 {
		t.Errorf("expected MaxVersion TLS 1.3, got %d", tlsConfig.MaxVersion)
	}
}

func TestCertificateManager_GetClientTLSConfig_WithVersion(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile:   certFile,
		KeyFile:    keyFile,
		MinVersion: tls.VersionTLS13,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	tlsConfig := cm.GetClientTLSConfig()

	if tlsConfig.MinVersion != tls.VersionTLS13 {
		t.Errorf("expected MinVersion TLS 1.3, got %d", tlsConfig.MinVersion)
	}
}

func TestCertificateManager_GetClientTLSConfig_NoCert(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := generateTestCertificates(t, dir)

	cfg := &Config{
		CertFile: certFile,
		KeyFile:  keyFile,
	}

	cm, err := NewCertificateManager(cfg)
	if err != nil {
		t.Fatalf("failed to create certificate manager: %v", err)
	}

	// Clear certificate
	cm.certificate.Store(nil)

	tlsConfig := cm.GetClientTLSConfig()

	// Should not panic and should have empty certificates
	if len(tlsConfig.Certificates) != 0 {
		t.Error("expected no certificates when none loaded")
	}
}

// Helper to generate certificate with SPIFFE ID
func generateCertWithSPIFFE(t *testing.T, dir, spiffeID string) *x509.Certificate {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}

	// Parse SPIFFE URI
	spiffeURI, err := url.Parse(spiffeID)
	if err != nil {
		t.Fatalf("failed to parse SPIFFE ID: %v", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"Test"},
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		URIs:                  []*url.URL{spiffeURI},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("failed to create certificate: %v", err)
	}

	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		t.Fatalf("failed to parse certificate: %v", err)
	}

	return cert
}
