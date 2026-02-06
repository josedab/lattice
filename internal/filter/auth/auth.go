// Package auth implements JWT authentication filter for Lattice.
package auth

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements JWT authentication.
type Filter struct {
	config *Config
	jwks   *JWKS
}

// Config configures authentication.
type Config struct {
	// Issuer is the JWT issuer.
	Issuer string

	// Audiences are the allowed JWT audiences.
	Audiences []string

	// JWKSURI is the URI for JWKS key fetching.
	JWKSURI string

	// PublicKey is a static public key (if not using JWKS).
	PublicKey crypto.PublicKey

	// TokenHeader is the header to extract token from (default: Authorization).
	TokenHeader string

	// TokenCookie is the cookie to extract token from.
	TokenCookie string

	// ClaimsHeaders maps claims to headers.
	ClaimsHeaders map[string]string

	// RequiredClaims are claims that must be present with specific values.
	RequiredClaims map[string]string

	// SkipPaths are paths that skip authentication.
	SkipPaths []string
}

// New creates a new auth filter.
func New(config *Config) *Filter {
	if config.TokenHeader == "" {
		config.TokenHeader = "Authorization"
	}

	f := &Filter{
		config: config,
	}

	if config.JWKSURI != "" {
		f.jwks = NewJWKS(config.JWKSURI)
	}

	return f
}

// NewFromConfig creates an auth filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	authConfig := &Config{}

	if issuer, ok := config["issuer"].(string); ok {
		authConfig.Issuer = issuer
	}
	if jwksURI, ok := config["jwks_uri"].(string); ok {
		authConfig.JWKSURI = jwksURI
	}
	if header, ok := config["token_header"].(string); ok {
		authConfig.TokenHeader = header
	}
	if audiences, ok := config["audiences"].([]any); ok {
		for _, a := range audiences {
			if s, ok := a.(string); ok {
				authConfig.Audiences = append(authConfig.Audiences, s)
			}
		}
	}
	if cookie, ok := config["token_cookie"].(string); ok {
		authConfig.TokenCookie = cookie
	}
	if skipPaths, ok := config["skip_paths"].([]any); ok {
		for _, p := range skipPaths {
			if s, ok := p.(string); ok {
				authConfig.SkipPaths = append(authConfig.SkipPaths, s)
			}
		}
	}
	if claimsHeaders, ok := config["claims_headers"].(map[string]any); ok {
		authConfig.ClaimsHeaders = make(map[string]string)
		for k, v := range claimsHeaders {
			if s, ok := v.(string); ok {
				authConfig.ClaimsHeaders[k] = s
			}
		}
	}
	if requiredClaims, ok := config["required_claims"].(map[string]any); ok {
		authConfig.RequiredClaims = make(map[string]string)
		for k, v := range requiredClaims {
			if s, ok := v.(string); ok {
				authConfig.RequiredClaims[k] = s
			}
		}
	}

	return New(authConfig), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "auth"
}

// OnRequest validates the JWT token.
func (f *Filter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	// Check if path should skip authentication
	cleanPath := path.Clean(reqCtx.Request.URL.Path)
	for _, p := range f.config.SkipPaths {
		if strings.HasPrefix(cleanPath, p) {
			return types.FilterContinue
		}
	}

	// Extract token
	token := f.extractToken(reqCtx.Request)
	if token == "" {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusUnauthorized,
			Header:     make(http.Header),
		}
		reqCtx.Response.Header.Set("WWW-Authenticate", "Bearer")
		return types.FilterStop
	}

	// Validate token
	claims, err := f.validateToken(token)
	if err != nil {
		reqCtx.Response = &http.Response{
			StatusCode: http.StatusForbidden,
			Header:     make(http.Header),
		}
		return types.FilterStop
	}

	// Store claims in context
	reqCtx.Metadata["jwt_claims"] = claims

	// Add claims to headers if configured
	for claim, header := range f.config.ClaimsHeaders {
		if value, ok := claims[claim]; ok {
			// Sanitize header value to prevent header injection
			sanitized := strings.NewReplacer("\r", "", "\n", "").Replace(fmt.Sprintf("%v", value))
			reqCtx.Request.Header.Set(header, sanitized)
		}
	}

	return types.FilterContinue
}

// OnResponse is a no-op for auth filter.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// extractToken extracts the JWT token from the request.
func (f *Filter) extractToken(req *http.Request) string {
	// Try header first
	auth := req.Header.Get(f.config.TokenHeader)
	if auth != "" {
		// Handle Bearer token
		if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			return auth[7:]
		}
		return auth
	}

	// Try cookie
	if f.config.TokenCookie != "" {
		if cookie, err := req.Cookie(f.config.TokenCookie); err == nil {
			return cookie.Value
		}
	}

	return ""
}

// validateToken validates a JWT token.
func (f *Filter) validateToken(tokenString string) (map[string]any, error) {
	parts := strings.Split(tokenString, ".")
	if len(parts) != 3 {
		return nil, errors.New("invalid token format")
	}

	// Decode header
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("decoding header: %w", err)
	}

	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return nil, fmt.Errorf("parsing header: %w", err)
	}

	// Decode claims
	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("decoding claims: %w", err)
	}

	var claims map[string]any
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return nil, fmt.Errorf("parsing claims: %w", err)
	}

	// Validate expiration
	exp, ok := claims["exp"].(float64)
	if !ok {
		return nil, errors.New("missing exp claim")
	}
	if time.Now().Unix() > int64(exp) {
		return nil, errors.New("token expired")
	}

	// Validate issuer
	if f.config.Issuer != "" {
		if iss, ok := claims["iss"].(string); !ok || iss != f.config.Issuer {
			return nil, errors.New("invalid issuer")
		}
	}

	// Validate audience
	if len(f.config.Audiences) > 0 {
		valid := false
		switch aud := claims["aud"].(type) {
		case string:
			for _, a := range f.config.Audiences {
				if a == aud {
					valid = true
					break
				}
			}
		case []interface{}:
			for _, audVal := range aud {
				if audStr, ok := audVal.(string); ok {
					for _, a := range f.config.Audiences {
						if a == audStr {
							valid = true
							break
						}
					}
				}
				if valid {
					break
				}
			}
		}
		if !valid {
			return nil, errors.New("invalid audience")
		}
	}

	// Validate required claims (constant-time comparison)
	for claim, expected := range f.config.RequiredClaims {
		value, ok := claims[claim]
		if !ok || subtle.ConstantTimeCompare([]byte(fmt.Sprintf("%v", value)), []byte(expected)) != 1 {
			return nil, fmt.Errorf("missing or invalid claim: %s", claim)
		}
	}

	// Verify signature
	if err := f.verifySignature(parts, header.Alg, header.Kid); err != nil {
		return nil, fmt.Errorf("signature verification failed: %w", err)
	}

	return claims, nil
}

// verifySignature verifies the JWT signature.
func (f *Filter) verifySignature(parts []string, alg, kid string) error {
	// Get the signing key
	var key crypto.PublicKey
	var err error

	if f.jwks != nil {
		key, err = f.jwks.GetKey(kid)
		if err != nil {
			return err
		}
	} else if f.config.PublicKey != nil {
		key = f.config.PublicKey
	} else {
		return errors.New("no signing key available")
	}

	// Decode signature
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return err
	}

	// Create signing input
	signingInput := parts[0] + "." + parts[1]

	// Verify based on algorithm
	switch alg {
	case "none":
		return errors.New("algorithm 'none' is not allowed")
	case "RS256":
		return verifyRS256(key, signingInput, signature)
	case "RS384":
		return verifyRS384(key, signingInput, signature)
	case "RS512":
		return verifyRS512(key, signingInput, signature)
	default:
		return fmt.Errorf("unsupported algorithm: %s", alg)
	}
}

func verifyRS256(key crypto.PublicKey, input string, sig []byte) error {
	return verifyRSA(key, crypto.SHA256, input, sig)
}

func verifyRS384(key crypto.PublicKey, input string, sig []byte) error {
	return verifyRSA(key, crypto.SHA384, input, sig)
}

func verifyRS512(key crypto.PublicKey, input string, sig []byte) error {
	return verifyRSA(key, crypto.SHA512, input, sig)
}

func verifyRSA(key crypto.PublicKey, hash crypto.Hash, input string, sig []byte) error {
	rsaKey, ok := key.(*rsa.PublicKey)
	if !ok {
		return errors.New("key is not RSA")
	}

	h := hash.New()
	h.Write([]byte(input))
	hashed := h.Sum(nil)

	return rsa.VerifyPKCS1v15(rsaKey, hash, hashed, sig)
}

// JWKS manages JSON Web Key Sets.
type JWKS struct {
	uri       string
	keys      map[string]crypto.PublicKey
	mu        sync.RWMutex
	lastFetch time.Time
	ttl       time.Duration
}

// NewJWKS creates a new JWKS manager.
func NewJWKS(uri string) *JWKS {
	return &JWKS{
		uri:  uri,
		keys: make(map[string]crypto.PublicKey),
		ttl:  1 * time.Hour,
	}
}

// GetKey returns a key by ID.
func (j *JWKS) GetKey(kid string) (crypto.PublicKey, error) {
	j.mu.RLock()
	key, ok := j.keys[kid]
	needsRefresh := time.Since(j.lastFetch) > j.ttl
	j.mu.RUnlock()

	if ok && !needsRefresh {
		return key, nil
	}

	// Refresh keys
	if err := j.refresh(); err != nil {
		if ok {
			// Return cached key if refresh fails
			return key, nil
		}
		return nil, err
	}

	j.mu.RLock()
	defer j.mu.RUnlock()

	key, ok = j.keys[kid]
	if !ok {
		return nil, fmt.Errorf("key not found: %s", kid)
	}

	return key, nil
}

// refresh fetches the latest keys from the JWKS URI.
func (j *JWKS) refresh() error {
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(j.uri)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("JWKS fetch failed: %d", resp.StatusCode)
	}

	var jwks struct {
		Keys []struct {
			Kid string   `json:"kid"`
			Kty string   `json:"kty"`
			N   string   `json:"n"`
			E   string   `json:"e"`
			X5c []string `json:"x5c"`
		} `json:"keys"`
	}

	if err := json.NewDecoder(io.LimitReader(resp.Body, 1024*1024)).Decode(&jwks); err != nil {
		return err
	}

	j.mu.Lock()
	defer j.mu.Unlock()

	for _, key := range jwks.Keys {
		if key.Kty != "RSA" {
			continue
		}

		// Parse from x5c if available
		if len(key.X5c) > 0 {
			certData, err := base64.StdEncoding.DecodeString(key.X5c[0])
			if err != nil {
				continue
			}
			cert, err := x509.ParseCertificate(certData)
			if err != nil {
				continue
			}
			j.keys[key.Kid] = cert.PublicKey
		}
	}

	j.lastFetch = time.Now()
	return nil
}

// LoadPublicKeyFromPEM loads an RSA public key from PEM data.
func LoadPublicKeyFromPEM(pemData []byte) (crypto.PublicKey, error) {
	block, _ := pem.Decode(pemData)
	if block == nil {
		return nil, errors.New("failed to decode PEM")
	}

	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}

	return pub, nil
}
