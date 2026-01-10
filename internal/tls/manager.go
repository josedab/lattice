// Package tls provides TLS/mTLS certificate management with rotation support.
package tls

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ocsp"
)

// Logger defines the logging interface for the certificate manager.
type Logger interface {
	Debug(msg string, fields map[string]any)
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields map[string]any)
	Error(msg string, fields map[string]any)
}

// CertificateManager manages TLS certificates with automatic rotation.
type CertificateManager struct {
	config       *Config
	certificate  atomic.Pointer[tls.Certificate]
	clientCAs    *x509.CertPool
	rootCAs      *x509.CertPool
	mu           sync.RWMutex
	stopRotation chan struct{}
	callbacks    []RotationCallback
	logger       Logger

	// OCSP stapling support
	ocspResponse  atomic.Pointer[[]byte]
	ocspNextCheck time.Time
	ocspMu        sync.Mutex
	httpClient    *http.Client
}

// Config holds certificate manager configuration.
type Config struct {
	// Server certificate
	CertFile string
	KeyFile  string

	// Client CA for mTLS verification
	ClientCAFile string

	// Root CA for upstream verification
	RootCAFile string

	// mTLS settings
	RequireClientCert bool
	AllowedSPIFFEIDs  []string

	// Certificate rotation
	RotationInterval time.Duration

	// TLS version constraints
	MinVersion uint16
	MaxVersion uint16

	// ALPN protocols
	ALPNProtocols []string

	// OCSP stapling settings
	OCSPStaplingEnabled bool          // Enable OCSP stapling
	OCSPRefreshInterval time.Duration // How often to refresh OCSP response (default: 1 hour)
	OCSPTimeout         time.Duration // Timeout for OCSP requests (default: 10 seconds)

	// Logger for certificate manager events (optional)
	Logger Logger
}

// RotationCallback is called when certificates are rotated.
type RotationCallback func(newCert *tls.Certificate)

// NewCertificateManager creates a new certificate manager.
func NewCertificateManager(cfg *Config) (*CertificateManager, error) {
	// Set OCSP defaults
	if cfg.OCSPRefreshInterval == 0 {
		cfg.OCSPRefreshInterval = 1 * time.Hour
	}
	if cfg.OCSPTimeout == 0 {
		cfg.OCSPTimeout = 10 * time.Second
	}

	cm := &CertificateManager{
		config:       cfg,
		stopRotation: make(chan struct{}),
		httpClient: &http.Client{
			Timeout: cfg.OCSPTimeout,
		},
		logger: cfg.Logger,
	}

	// Load initial certificate
	if err := cm.loadCertificate(); err != nil {
		return nil, fmt.Errorf("loading certificate: %w", err)
	}

	// Load CA certificates
	if err := cm.loadCACertificates(); err != nil {
		return nil, fmt.Errorf("loading CA certificates: %w", err)
	}

	// Fetch initial OCSP response if enabled
	if cfg.OCSPStaplingEnabled {
		// Try to fetch OCSP response, but don't fail if it doesn't work
		if err := cm.refreshOCSPResponse(); err != nil {
			cm.logWarn("failed to fetch initial OCSP response", map[string]any{
				"error": err.Error(),
			})
		}
	}

	return cm, nil
}

// loadCertificate loads the server certificate.
func (cm *CertificateManager) loadCertificate() error {
	cert, err := tls.LoadX509KeyPair(cm.config.CertFile, cm.config.KeyFile)
	if err != nil {
		return err
	}

	// Validate certificate is not empty
	if len(cert.Certificate) == 0 {
		return fmt.Errorf("certificate file contains no certificates")
	}

	// Parse and validate the leaf certificate
	x509Cert, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return fmt.Errorf("parsing certificate: %w", err)
	}

	// Validate certificate validity period
	now := time.Now()
	if now.Before(x509Cert.NotBefore) {
		return fmt.Errorf("certificate is not yet valid (NotBefore: %s)", x509Cert.NotBefore.Format(time.RFC3339))
	}
	if now.After(x509Cert.NotAfter) {
		return fmt.Errorf("certificate has expired (NotAfter: %s)", x509Cert.NotAfter.Format(time.RFC3339))
	}

	cm.certificate.Store(&cert)
	return nil
}

// loadCACertificates loads CA certificates for client and root verification.
func (cm *CertificateManager) loadCACertificates() error {
	// Load client CA for mTLS
	if cm.config.ClientCAFile != "" {
		pool := x509.NewCertPool()
		data, err := os.ReadFile(cm.config.ClientCAFile)
		if err != nil {
			return fmt.Errorf("reading client CA file: %w", err)
		}
		if !pool.AppendCertsFromPEM(data) {
			return fmt.Errorf("failed to parse client CA certificates")
		}
		cm.clientCAs = pool
	}

	// Load root CA for upstream verification
	if cm.config.RootCAFile != "" {
		pool := x509.NewCertPool()
		data, err := os.ReadFile(cm.config.RootCAFile)
		if err != nil {
			return fmt.Errorf("reading root CA file: %w", err)
		}
		if !pool.AppendCertsFromPEM(data) {
			return fmt.Errorf("failed to parse root CA certificates")
		}
		cm.rootCAs = pool
	}

	return nil
}

// GetServerTLSConfig returns a TLS config for server-side connections.
func (cm *CertificateManager) GetServerTLSConfig() *tls.Config {
	config := &tls.Config{
		GetCertificate: cm.getCertificate,
		MinVersion:     tls.VersionTLS12,
		NextProtos:     cm.config.ALPNProtocols,
	}

	if cm.config.MinVersion != 0 {
		config.MinVersion = cm.config.MinVersion
	}
	if cm.config.MaxVersion != 0 {
		config.MaxVersion = cm.config.MaxVersion
	}

	// Configure mTLS if required
	if cm.config.RequireClientCert {
		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = cm.clientCAs
		config.VerifyPeerCertificate = cm.verifyClientCertificate
	}

	return config
}

// GetClientTLSConfig returns a TLS config for client-side (upstream) connections.
func (cm *CertificateManager) GetClientTLSConfig() *tls.Config {
	cert := cm.certificate.Load()

	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    cm.rootCAs,
	}

	if cm.config.MinVersion != 0 {
		config.MinVersion = cm.config.MinVersion
	}

	// Include client certificate for mTLS to upstream
	if cert != nil {
		config.Certificates = []tls.Certificate{*cert}
	}

	return config
}

// getCertificate returns the current certificate for TLS connections.
func (cm *CertificateManager) getCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert := cm.certificate.Load()
	if cert == nil {
		return nil, fmt.Errorf("no certificate available")
	}

	// Include OCSP staple if available and enabled
	if cm.config.OCSPStaplingEnabled {
		ocspResp := cm.ocspResponse.Load()
		if ocspResp != nil {
			// Create a copy of the certificate with the OCSP staple
			certWithOCSP := *cert
			certWithOCSP.OCSPStaple = *ocspResp
			return &certWithOCSP, nil
		}
	}

	return cert, nil
}

// verifyClientCertificate verifies the client certificate, including SPIFFE ID validation.
func (cm *CertificateManager) verifyClientCertificate(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
	if len(cm.config.AllowedSPIFFEIDs) == 0 {
		return nil // No SPIFFE validation required
	}

	if len(verifiedChains) == 0 || len(verifiedChains[0]) == 0 {
		return fmt.Errorf("no verified certificate chains")
	}

	cert := verifiedChains[0][0]

	// Check SPIFFE ID in SAN URIs
	for _, uri := range cert.URIs {
		if uri.Scheme == "spiffe" {
			spiffeID := uri.String()
			if cm.matchesSPIFFEID(spiffeID) {
				return nil
			}
		}
	}

	return fmt.Errorf("client SPIFFE ID not in allowed list")
}

// matchesSPIFFEID checks if the SPIFFE ID matches any allowed patterns.
func (cm *CertificateManager) matchesSPIFFEID(spiffeID string) bool {
	for _, pattern := range cm.config.AllowedSPIFFEIDs {
		if matchSPIFFEPattern(pattern, spiffeID) {
			return true
		}
	}
	return false
}

// matchSPIFFEPattern matches a SPIFFE ID against a pattern with wildcards.
func matchSPIFFEPattern(pattern, spiffeID string) bool {
	// Simple wildcard matching
	// Pattern: spiffe://cluster.local/ns/*/sa/*
	// ID: spiffe://cluster.local/ns/default/sa/myapp

	patternParts := strings.Split(pattern, "/")
	idParts := strings.Split(spiffeID, "/")

	if len(patternParts) != len(idParts) {
		return false
	}

	for i, pp := range patternParts {
		if pp == "*" {
			continue
		}
		if pp != idParts[i] {
			return false
		}
	}

	return true
}

// StartRotation starts automatic certificate rotation.
func (cm *CertificateManager) StartRotation(ctx context.Context) {
	if cm.config.RotationInterval <= 0 {
		return
	}

	ticker := time.NewTicker(cm.config.RotationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-cm.stopRotation:
			return
		case <-ticker.C:
			cm.rotateCertificate()
		}
	}
}

// StopRotation stops automatic certificate rotation.
func (cm *CertificateManager) StopRotation() {
	close(cm.stopRotation)
}

// rotateCertificate reloads the certificate from disk.
func (cm *CertificateManager) rotateCertificate() {
	if err := cm.loadCertificate(); err != nil {
		// Log error but don't fail - keep using existing certificate
		cm.logError("failed to rotate certificate", map[string]any{
			"error": err.Error(),
		})
		return
	}

	cm.logInfo("certificate rotated successfully")

	// Notify callbacks
	cert := cm.certificate.Load()
	for _, cb := range cm.callbacks {
		cb(cert)
	}
}

// OnRotation registers a callback for certificate rotation.
func (cm *CertificateManager) OnRotation(cb RotationCallback) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.callbacks = append(cm.callbacks, cb)
}

// ForceRotation forces an immediate certificate rotation.
func (cm *CertificateManager) ForceRotation() error {
	if err := cm.loadCertificate(); err != nil {
		return err
	}

	cm.logInfo("certificate rotated successfully")

	cert := cm.certificate.Load()
	for _, cb := range cm.callbacks {
		cb(cert)
	}

	return nil
}

// GetCertificateExpiry returns the expiry time of the current certificate.
func (cm *CertificateManager) GetCertificateExpiry() (time.Time, error) {
	cert := cm.certificate.Load()
	if cert == nil {
		return time.Time{}, fmt.Errorf("no certificate loaded")
	}

	if len(cert.Certificate) == 0 {
		return time.Time{}, fmt.Errorf("empty certificate chain")
	}

	x509Cert, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return time.Time{}, err
	}

	return x509Cert.NotAfter, nil
}

// OCSP Stapling Support

// StartOCSPRefresh starts automatic OCSP response refresh.
func (cm *CertificateManager) StartOCSPRefresh(ctx context.Context) {
	if !cm.config.OCSPStaplingEnabled {
		return
	}

	ticker := time.NewTicker(cm.config.OCSPRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-cm.stopRotation:
			return
		case <-ticker.C:
			if err := cm.refreshOCSPResponse(); err != nil {
				cm.logWarn("failed to refresh OCSP response", map[string]any{
					"error": err.Error(),
				})
			}
		}
	}
}

// refreshOCSPResponse fetches a fresh OCSP response for the certificate.
func (cm *CertificateManager) refreshOCSPResponse() error {
	cm.ocspMu.Lock()
	defer cm.ocspMu.Unlock()

	cert := cm.certificate.Load()
	if cert == nil {
		return fmt.Errorf("no certificate loaded")
	}

	if len(cert.Certificate) < 2 {
		// Need at least leaf and issuer certificates
		return fmt.Errorf("certificate chain too short for OCSP")
	}

	// Parse the leaf certificate
	leafCert, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return fmt.Errorf("parsing leaf certificate: %w", err)
	}

	// Parse the issuer certificate
	issuerCert, err := x509.ParseCertificate(cert.Certificate[1])
	if err != nil {
		return fmt.Errorf("parsing issuer certificate: %w", err)
	}

	// Get OCSP responder URL
	if len(leafCert.OCSPServer) == 0 {
		return fmt.Errorf("no OCSP server URL in certificate")
	}

	ocspURL := leafCert.OCSPServer[0]

	// Create OCSP request
	ocspReq, err := ocsp.CreateRequest(leafCert, issuerCert, nil)
	if err != nil {
		return fmt.Errorf("creating OCSP request: %w", err)
	}

	// Send OCSP request
	resp, err := cm.sendOCSPRequest(ocspURL, ocspReq)
	if err != nil {
		return fmt.Errorf("sending OCSP request: %w", err)
	}

	// Parse OCSP response
	ocspResp, err := ocsp.ParseResponse(resp, issuerCert)
	if err != nil {
		return fmt.Errorf("parsing OCSP response: %w", err)
	}

	// Verify the response status
	if ocspResp.Status != ocsp.Good {
		return fmt.Errorf("certificate status not good: %d", ocspResp.Status)
	}

	// Store the OCSP response
	cm.ocspResponse.Store(&resp)
	cm.ocspNextCheck = ocspResp.NextUpdate

	cm.logDebug("OCSP response refreshed", map[string]any{
		"next_update": ocspResp.NextUpdate.Format(time.RFC3339),
	})

	return nil
}

// sendOCSPRequest sends an OCSP request and returns the raw response.
func (cm *CertificateManager) sendOCSPRequest(url string, request []byte) ([]byte, error) {
	httpReq, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(request))
	if err != nil {
		return nil, err
	}

	httpReq.Header.Set("Content-Type", "application/ocsp-request")
	httpReq.Header.Set("Accept", "application/ocsp-response")

	httpResp, err := cm.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OCSP request failed with status: %d", httpResp.StatusCode)
	}

	// Read response body (limit to 64KB)
	resp, err := io.ReadAll(io.LimitReader(httpResp.Body, 64*1024))
	if err != nil {
		return nil, fmt.Errorf("reading OCSP response: %w", err)
	}

	return resp, nil
}

// GetOCSPResponse returns the current OCSP response.
func (cm *CertificateManager) GetOCSPResponse() []byte {
	resp := cm.ocspResponse.Load()
	if resp == nil {
		return nil
	}
	return *resp
}

// GetOCSPNextUpdate returns when the OCSP response should be refreshed.
func (cm *CertificateManager) GetOCSPNextUpdate() time.Time {
	cm.ocspMu.Lock()
	defer cm.ocspMu.Unlock()
	return cm.ocspNextCheck
}

// IsOCSPValid checks if the current OCSP response is still valid.
func (cm *CertificateManager) IsOCSPValid() bool {
	resp := cm.ocspResponse.Load()
	if resp == nil {
		return false
	}

	cm.ocspMu.Lock()
	nextCheck := cm.ocspNextCheck
	cm.ocspMu.Unlock()

	return time.Now().Before(nextCheck)
}

// Logging helpers - only log if logger is configured

func (cm *CertificateManager) logDebug(msg string, fields map[string]any) {
	if cm.logger != nil {
		cm.logger.Debug(msg, fields)
	}
}

func (cm *CertificateManager) logInfo(msg string, fields ...map[string]any) {
	if cm.logger != nil {
		cm.logger.Info(msg, fields...)
	}
}

func (cm *CertificateManager) logWarn(msg string, fields map[string]any) {
	if cm.logger != nil {
		cm.logger.Warn(msg, fields)
	}
}

func (cm *CertificateManager) logError(msg string, fields map[string]any) {
	if cm.logger != nil {
		cm.logger.Error(msg, fields)
	}
}
