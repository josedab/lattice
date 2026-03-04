package tls

import (
	"crypto/tls"
	"testing"
	"time"
)

func TestNewACMEProvider(t *testing.T) {
	dir := t.TempDir()

	p, err := NewACMEProvider(&ACMEConfig{
		Domains:  []string{"example.com"},
		Email:    "admin@example.com",
		CacheDir: dir,
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}

	if p == nil {
		t.Fatal("expected non-nil provider")
	}

	if len(p.Domains()) != 1 || p.Domains()[0] != "example.com" {
		t.Errorf("unexpected domains: %v", p.Domains())
	}

	if p.CacheDir() != dir {
		t.Errorf("unexpected cache dir: %s", p.CacheDir())
	}
}

func TestNewACMEProvider_NoDomains(t *testing.T) {
	_, err := NewACMEProvider(&ACMEConfig{
		Email: "admin@example.com",
	})
	if err == nil {
		t.Error("expected error with no domains")
	}
}

func TestNewACMEProvider_Defaults(t *testing.T) {
	dir := t.TempDir()

	p, err := NewACMEProvider(&ACMEConfig{
		Domains:  []string{"test.com"},
		CacheDir: dir,
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}

	// RenewBefore should default to 30 days
	if p.config.RenewBefore != 30*24*time.Hour {
		t.Errorf("expected 30 day renewal, got %v", p.config.RenewBefore)
	}
}

func TestNewACMEProvider_CustomCA(t *testing.T) {
	dir := t.TempDir()

	p, err := NewACMEProvider(&ACMEConfig{
		Domains:    []string{"test.com"},
		CacheDir:   dir,
		CAEndpoint: "https://acme-staging-v02.api.letsencrypt.org/directory",
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}

	if p.manager.Client == nil {
		t.Error("expected custom ACME client to be set")
	}
}

func TestACMEProvider_GetTLSConfig(t *testing.T) {
	dir := t.TempDir()

	p, err := NewACMEProvider(&ACMEConfig{
		Domains:  []string{"example.com"},
		CacheDir: dir,
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}

	tlsCfg := p.GetTLSConfig()
	if tlsCfg == nil {
		t.Fatal("expected non-nil TLS config")
	}
	if tlsCfg.GetCertificate == nil {
		t.Error("expected GetCertificate to be set")
	}
	if tlsCfg.MinVersion != 0x0303 { // TLS 1.2
		t.Errorf("expected TLS 1.2 min version, got %d", tlsCfg.MinVersion)
	}
}

func TestACMEProvider_OnRotation(t *testing.T) {
	dir := t.TempDir()

	p, err := NewACMEProvider(&ACMEConfig{
		Domains:  []string{"example.com"},
		CacheDir: dir,
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}

	callbackCount := 0
	p.OnRotation(func(_ *tls.Certificate) {
		callbackCount++
	})

	p.mu.RLock()
	if len(p.callbacks) != 1 {
		t.Errorf("expected 1 callback, got %d", len(p.callbacks))
	}
	p.mu.RUnlock()
}

func TestACMEProvider_DefaultCacheDir(t *testing.T) {
	p, err := NewACMEProvider(&ACMEConfig{
		Domains: []string{"example.com"},
	})
	if err != nil {
		t.Fatalf("NewACMEProvider failed: %v", err)
	}
	if p.CacheDir() != "certs" {
		t.Errorf("expected default cache dir 'certs', got %q", p.CacheDir())
	}
}
