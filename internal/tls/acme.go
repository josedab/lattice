package tls

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"

	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

// ACMEConfig configures automatic certificate provisioning via ACME (Let's Encrypt).
type ACMEConfig struct {
	// Domains is the list of domains to obtain certificates for.
	Domains []string

	// Email is the contact email for the ACME account.
	Email string

	// CacheDir is the directory to cache certificates.
	// Defaults to "certs" if empty.
	CacheDir string

	// CAEndpoint is the ACME directory URL.
	// Defaults to Let's Encrypt production if empty.
	CAEndpoint string

	// RenewBefore is how long before expiry to renew certificates.
	// Defaults to 30 days.
	RenewBefore time.Duration

	// Logger for ACME events.
	Logger Logger
}

// ACMEProvider manages automatic certificate provisioning via the ACME protocol.
type ACMEProvider struct {
	config  *ACMEConfig
	manager *autocert.Manager
	logger  Logger
	mu      sync.RWMutex

	// Callbacks notified when certificates change
	callbacks []RotationCallback
}

// NewACMEProvider creates a new ACME certificate provider.
func NewACMEProvider(cfg *ACMEConfig) (*ACMEProvider, error) {
	if len(cfg.Domains) == 0 {
		return nil, fmt.Errorf("acme: at least one domain is required")
	}

	if cfg.CacheDir == "" {
		cfg.CacheDir = "certs"
	}

	if cfg.RenewBefore == 0 {
		cfg.RenewBefore = 30 * 24 * time.Hour
	}

	m := &autocert.Manager{
		Prompt:      autocert.AcceptTOS,
		Cache:       autocert.DirCache(cfg.CacheDir),
		HostPolicy:  autocert.HostWhitelist(cfg.Domains...),
		Email:       cfg.Email,
		RenewBefore: cfg.RenewBefore,
	}

	if cfg.CAEndpoint != "" {
		m.Client = &acme.Client{DirectoryURL: cfg.CAEndpoint}
	}

	p := &ACMEProvider{
		config:  cfg,
		manager: m,
		logger:  cfg.Logger,
	}

	return p, nil
}

// GetTLSConfig returns a TLS configuration that automatically provisions certificates.
func (p *ACMEProvider) GetTLSConfig() *tls.Config {
	return &tls.Config{
		GetCertificate: p.getCertificate,
		MinVersion:     tls.VersionTLS12,
		NextProtos:     []string{"h2", "http/1.1", "acme-tls/1"},
	}
}

// getCertificate wraps the autocert manager's GetCertificate with callback notification.
func (p *ACMEProvider) getCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert, err := p.manager.GetCertificate(hello)
	if err != nil {
		return nil, err
	}

	// Notify callbacks of new/renewed certificate
	p.mu.RLock()
	cbs := make([]RotationCallback, len(p.callbacks))
	copy(cbs, p.callbacks)
	p.mu.RUnlock()

	for _, cb := range cbs {
		cb(cert)
	}

	return cert, nil
}

// OnRotation registers a callback for certificate changes.
func (p *ACMEProvider) OnRotation(cb RotationCallback) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.callbacks = append(p.callbacks, cb)
}

// HTTPHandler returns an HTTP handler for ACME HTTP-01 challenges.
// This must be served on port 80 for domain validation.
func (p *ACMEProvider) HTTPHandler(fallback interface{}) interface{} {
	return p.manager.HTTPHandler(nil)
}

// Domains returns the configured domains.
func (p *ACMEProvider) Domains() []string {
	return p.config.Domains
}

// CacheDir returns the certificate cache directory.
func (p *ACMEProvider) CacheDir() string {
	return p.config.CacheDir
}

// StartRenewalMonitor starts a background goroutine that monitors certificate expiry
// and logs renewal events.
func (p *ACMEProvider) StartRenewalMonitor(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.checkRenewalStatus()
			}
		}
	}()
}

func (p *ACMEProvider) checkRenewalStatus() {
	for _, domain := range p.config.Domains {
		hello := &tls.ClientHelloInfo{ServerName: domain}
		cert, err := p.manager.GetCertificate(hello)
		if err != nil {
			p.logError("failed to check certificate", map[string]any{
				"domain": domain,
				"error":  err.Error(),
			})
			continue
		}

		if cert != nil && len(cert.Certificate) > 0 {
			p.logInfo("certificate status check", map[string]any{
				"domain": domain,
			})
		}
	}
}

func (p *ACMEProvider) logInfo(msg string, fields ...map[string]any) {
	if p.logger != nil {
		p.logger.Info(msg, fields...)
	}
}

func (p *ACMEProvider) logError(msg string, fields map[string]any) {
	if p.logger != nil {
		p.logger.Error(msg, fields)
	}
}
