// Package oauth2 implements OAuth2/OIDC authentication filter for Lattice.
package oauth2

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Filter implements OAuth2/OIDC authentication.
type Filter struct {
	config        *Config
	discovery     *OIDCDiscovery
	httpClient    *http.Client
	tokenCache    *tokenCache
	stateStore    *stateStore
	discoveryOnce sync.Once
	discoveryErr  error
}

// Config configures OAuth2/OIDC authentication.
type Config struct {
	// Provider settings
	ProviderURL  string // OIDC discovery URL (e.g., https://accounts.google.com)
	ClientID     string
	ClientSecret string

	// Manual endpoints (used if ProviderURL not set)
	AuthorizationEndpoint string
	TokenEndpoint         string
	UserinfoEndpoint      string
	IntrospectionEndpoint string
	JwksURI               string

	// Redirect settings
	RedirectURI    string // Callback URL
	PostLoginPath  string // Where to redirect after successful login
	PostLogoutPath string // Where to redirect after logout

	// Token settings
	Scopes         []string
	Audiences      []string
	RequiredClaims map[string]string

	// Cookie settings
	SessionCookieName   string
	SessionCookieSecure bool
	SessionCookieDomain string
	SessionMaxAge       time.Duration

	// Token handling
	UseAccessToken bool // Forward access token to upstream
	UseIDToken     bool // Validate ID token
	TokenCacheTTL  time.Duration

	// Path configuration
	LoginPath    string // Path to initiate login (default: /oauth2/login)
	CallbackPath string // OAuth callback path (default: /oauth2/callback)
	LogoutPath   string // Path to logout (default: /oauth2/logout)
	SkipPaths    []string

	// Introspection (for opaque tokens)
	IntrospectTokens bool
}

// OIDCDiscovery represents the OIDC discovery document.
type OIDCDiscovery struct {
	Issuer                string   `json:"issuer"`
	AuthorizationEndpoint string   `json:"authorization_endpoint"`
	TokenEndpoint         string   `json:"token_endpoint"`
	UserinfoEndpoint      string   `json:"userinfo_endpoint"`
	JwksURI               string   `json:"jwks_uri"`
	IntrospectionEndpoint string   `json:"introspection_endpoint,omitempty"`
	EndSessionEndpoint    string   `json:"end_session_endpoint,omitempty"`
	ScopesSupported       []string `json:"scopes_supported"`
	ClaimsSupported       []string `json:"claims_supported"`
}

// TokenResponse represents an OAuth2 token response.
type TokenResponse struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
	RefreshToken string `json:"refresh_token,omitempty"`
	IDToken      string `json:"id_token,omitempty"`
	Scope        string `json:"scope,omitempty"`
}

// IntrospectionResponse represents a token introspection response.
type IntrospectionResponse struct {
	Active    bool   `json:"active"`
	Scope     string `json:"scope,omitempty"`
	ClientID  string `json:"client_id,omitempty"`
	Username  string `json:"username,omitempty"`
	TokenType string `json:"token_type,omitempty"`
	Exp       int64  `json:"exp,omitempty"`
	Iat       int64  `json:"iat,omitempty"`
	Sub       string `json:"sub,omitempty"`
	Aud       string `json:"aud,omitempty"`
	Iss       string `json:"iss,omitempty"`
}

// Session represents an authenticated user session.
type Session struct {
	Subject      string
	AccessToken  string
	RefreshToken string
	IDToken      string
	ExpiresAt    time.Time
	Claims       map[string]any
}

// New creates a new OAuth2/OIDC filter.
func New(config *Config) *Filter {
	if config.LoginPath == "" {
		config.LoginPath = "/oauth2/login"
	}
	if config.CallbackPath == "" {
		config.CallbackPath = "/oauth2/callback"
	}
	if config.LogoutPath == "" {
		config.LogoutPath = "/oauth2/logout"
	}
	if config.SessionCookieName == "" {
		config.SessionCookieName = "lattice_session"
	}
	if config.SessionMaxAge == 0 {
		config.SessionMaxAge = 24 * time.Hour
	}
	if config.TokenCacheTTL == 0 {
		config.TokenCacheTTL = 5 * time.Minute
	}
	if len(config.Scopes) == 0 {
		config.Scopes = []string{"openid", "profile", "email"}
	}
	if config.PostLoginPath == "" {
		config.PostLoginPath = "/"
	}
	if config.PostLogoutPath == "" {
		config.PostLogoutPath = "/"
	}

	return &Filter{
		config:     config,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		tokenCache: newTokenCache(config.TokenCacheTTL),
		stateStore: newStateStore(10 * time.Minute),
	}
}

// NewFromConfig creates an OAuth2 filter from configuration.
func NewFromConfig(config map[string]any) (types.Filter, error) {
	oauth2Config := &Config{}

	if v, ok := config["provider_url"].(string); ok {
		oauth2Config.ProviderURL = v
	}
	if v, ok := config["client_id"].(string); ok {
		oauth2Config.ClientID = v
	}
	if v, ok := config["client_secret"].(string); ok {
		oauth2Config.ClientSecret = v
	}
	if v, ok := config["redirect_uri"].(string); ok {
		oauth2Config.RedirectURI = v
	}
	if v, ok := config["scopes"].([]interface{}); ok {
		for _, s := range v {
			if str, ok := s.(string); ok {
				oauth2Config.Scopes = append(oauth2Config.Scopes, str)
			}
		}
	}
	if v, ok := config["skip_paths"].([]interface{}); ok {
		for _, p := range v {
			if str, ok := p.(string); ok {
				oauth2Config.SkipPaths = append(oauth2Config.SkipPaths, str)
			}
		}
	}
	if v, ok := config["introspect_tokens"].(bool); ok {
		oauth2Config.IntrospectTokens = v
	}

	return New(oauth2Config), nil
}

// Name returns the filter name.
func (f *Filter) Name() string {
	return "oauth2"
}

// OnRequest handles OAuth2/OIDC authentication.
func (f *Filter) OnRequest(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	path := reqCtx.Request.URL.Path

	// Handle OAuth2 endpoints
	switch path {
	case f.config.LoginPath:
		return f.handleLogin(reqCtx)
	case f.config.CallbackPath:
		return f.handleCallback(ctx, reqCtx)
	case f.config.LogoutPath:
		return f.handleLogout(reqCtx)
	}

	// Skip authentication for configured paths
	for _, skipPath := range f.config.SkipPaths {
		if strings.HasPrefix(path, skipPath) {
			return types.FilterContinue
		}
	}

	// Check for existing session
	session, err := f.getSession(reqCtx.Request)
	if err != nil || session == nil {
		// No valid session, redirect to login
		return f.redirectToLogin(reqCtx)
	}

	// Check if token needs refresh
	if session.ExpiresAt.Before(time.Now()) {
		if session.RefreshToken != "" {
			newSession, err := f.refreshToken(ctx, session.RefreshToken)
			if err != nil {
				// Refresh failed, redirect to login
				return f.redirectToLogin(reqCtx)
			}
			session = newSession
			f.setSessionCookie(reqCtx, session)
		} else {
			return f.redirectToLogin(reqCtx)
		}
	}

	// Store session info in context
	reqCtx.Metadata["oauth2_session"] = session
	reqCtx.Metadata["oauth2_subject"] = session.Subject
	reqCtx.Metadata["oauth2_claims"] = session.Claims

	// Forward access token to upstream if configured
	if f.config.UseAccessToken && session.AccessToken != "" {
		reqCtx.Request.Header.Set("Authorization", "Bearer "+session.AccessToken)
	}

	// Add user info headers
	if session.Subject != "" {
		reqCtx.Request.Header.Set("X-User-ID", session.Subject)
	}
	if email, ok := session.Claims["email"].(string); ok {
		reqCtx.Request.Header.Set("X-User-Email", email)
	}

	return types.FilterContinue
}

// OnResponse is a no-op for OAuth2 filter.
func (f *Filter) OnResponse(_ context.Context, _ *types.RequestContext) types.FilterStatus {
	return types.FilterContinue
}

// handleLogin initiates the OAuth2 authorization flow.
func (f *Filter) handleLogin(ctx *types.RequestContext) types.FilterStatus {
	if err := f.ensureDiscovery(); err != nil {
		return f.sendError(ctx, http.StatusInternalServerError, "Failed to discover OIDC endpoints")
	}

	// Generate state parameter
	state := generateRandomString(32)

	// Store state with return URL
	returnURL := ctx.Request.URL.Query().Get("return_url")
	if returnURL == "" {
		returnURL = f.config.PostLoginPath
	}
	f.stateStore.Set(state, returnURL)

	// Build authorization URL
	authURL := f.buildAuthorizationURL(state)

	ctx.Response = &http.Response{
		StatusCode: http.StatusTemporaryRedirect,
		Header:     make(http.Header),
	}
	ctx.Response.Header.Set("Location", authURL)

	return types.FilterStop
}

// handleCallback handles the OAuth2 callback.
func (f *Filter) handleCallback(ctx context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	query := reqCtx.Request.URL.Query()

	// Check for error
	if errCode := query.Get("error"); errCode != "" {
		errDesc := query.Get("error_description")
		return f.sendError(reqCtx, http.StatusUnauthorized, fmt.Sprintf("OAuth2 error: %s - %s", errCode, errDesc))
	}

	// Validate state
	state := query.Get("state")
	returnURL, ok := f.stateStore.Get(state)
	if !ok {
		return f.sendError(reqCtx, http.StatusBadRequest, "Invalid or expired state parameter")
	}
	f.stateStore.Delete(state)

	// Exchange code for tokens
	code := query.Get("code")
	if code == "" {
		return f.sendError(reqCtx, http.StatusBadRequest, "Missing authorization code")
	}

	tokenResp, err := f.exchangeCode(ctx, code)
	if err != nil {
		return f.sendError(reqCtx, http.StatusInternalServerError, "Failed to exchange authorization code")
	}

	// Create session
	session, err := f.createSession(ctx, tokenResp)
	if err != nil {
		return f.sendError(reqCtx, http.StatusInternalServerError, "Failed to create session")
	}

	// Set session cookie and redirect
	f.setSessionCookie(reqCtx, session)

	reqCtx.Response = &http.Response{
		StatusCode: http.StatusTemporaryRedirect,
		Header:     make(http.Header),
	}
	reqCtx.Response.Header.Set("Location", returnURL)

	return types.FilterStop
}

// handleLogout handles logout.
func (f *Filter) handleLogout(ctx *types.RequestContext) types.FilterStatus {
	// Clear session cookie
	f.clearSessionCookie(ctx)

	// Redirect to post-logout URL
	ctx.Response = &http.Response{
		StatusCode: http.StatusTemporaryRedirect,
		Header:     make(http.Header),
	}
	ctx.Response.Header.Set("Location", f.config.PostLogoutPath)

	return types.FilterStop
}

// redirectToLogin redirects to the login page.
func (f *Filter) redirectToLogin(ctx *types.RequestContext) types.FilterStatus {
	returnURL := url.QueryEscape(ctx.Request.URL.String())
	loginURL := fmt.Sprintf("%s?return_url=%s", f.config.LoginPath, returnURL)

	ctx.Response = &http.Response{
		StatusCode: http.StatusTemporaryRedirect,
		Header:     make(http.Header),
	}
	ctx.Response.Header.Set("Location", loginURL)

	return types.FilterStop
}

// ensureDiscovery fetches the OIDC discovery document if needed.
func (f *Filter) ensureDiscovery() error {
	if f.config.ProviderURL == "" {
		// Use manual configuration
		f.discovery = &OIDCDiscovery{
			AuthorizationEndpoint: f.config.AuthorizationEndpoint,
			TokenEndpoint:         f.config.TokenEndpoint,
			UserinfoEndpoint:      f.config.UserinfoEndpoint,
			JwksURI:               f.config.JwksURI,
			IntrospectionEndpoint: f.config.IntrospectionEndpoint,
		}
		return nil
	}

	f.discoveryOnce.Do(func() {
		discoveryURL := strings.TrimSuffix(f.config.ProviderURL, "/") + "/.well-known/openid-configuration"

		resp, err := f.httpClient.Get(discoveryURL)
		if err != nil {
			f.discoveryErr = fmt.Errorf("fetching discovery document: %w", err)
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			f.discoveryErr = fmt.Errorf("discovery returned status %d", resp.StatusCode)
			return
		}

		f.discovery = &OIDCDiscovery{}
		if err := json.NewDecoder(resp.Body).Decode(f.discovery); err != nil {
			f.discoveryErr = fmt.Errorf("decoding discovery document: %w", err)
			return
		}
	})

	return f.discoveryErr
}

// buildAuthorizationURL builds the OAuth2 authorization URL.
func (f *Filter) buildAuthorizationURL(state string) string {
	params := url.Values{}
	params.Set("response_type", "code")
	params.Set("client_id", f.config.ClientID)
	params.Set("redirect_uri", f.config.RedirectURI)
	params.Set("scope", strings.Join(f.config.Scopes, " "))
	params.Set("state", state)

	return f.discovery.AuthorizationEndpoint + "?" + params.Encode()
}

// exchangeCode exchanges an authorization code for tokens.
func (f *Filter) exchangeCode(ctx context.Context, code string) (*TokenResponse, error) {
	data := url.Values{}
	data.Set("grant_type", "authorization_code")
	data.Set("code", code)
	data.Set("redirect_uri", f.config.RedirectURI)
	data.Set("client_id", f.config.ClientID)
	data.Set("client_secret", f.config.ClientSecret)

	req, err := http.NewRequestWithContext(ctx, "POST", f.discovery.TokenEndpoint, strings.NewReader(data.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := f.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1*1024*1024)) // 1MB limit for error bodies
		return nil, fmt.Errorf("token exchange failed: %d - %s", resp.StatusCode, string(body))
	}

	tokenResp := &TokenResponse{}
	if err := json.NewDecoder(resp.Body).Decode(tokenResp); err != nil {
		return nil, err
	}

	return tokenResp, nil
}

// refreshToken refreshes an access token.
func (f *Filter) refreshToken(ctx context.Context, refreshToken string) (*Session, error) {
	data := url.Values{}
	data.Set("grant_type", "refresh_token")
	data.Set("refresh_token", refreshToken)
	data.Set("client_id", f.config.ClientID)
	data.Set("client_secret", f.config.ClientSecret)

	req, err := http.NewRequestWithContext(ctx, "POST", f.discovery.TokenEndpoint, strings.NewReader(data.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := f.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("token refresh failed: %d", resp.StatusCode)
	}

	tokenResp := &TokenResponse{}
	if err := json.NewDecoder(resp.Body).Decode(tokenResp); err != nil {
		return nil, err
	}

	return f.createSession(ctx, tokenResp)
}

// createSession creates a session from a token response.
func (f *Filter) createSession(ctx context.Context, tokenResp *TokenResponse) (*Session, error) {
	session := &Session{
		AccessToken:  tokenResp.AccessToken,
		RefreshToken: tokenResp.RefreshToken,
		IDToken:      tokenResp.IDToken,
		ExpiresAt:    time.Now().Add(time.Duration(tokenResp.ExpiresIn) * time.Second),
		Claims:       make(map[string]any),
	}

	// Parse ID token if present
	if tokenResp.IDToken != "" {
		claims, err := f.parseIDToken(tokenResp.IDToken)
		if err == nil {
			session.Claims = claims
			if sub, ok := claims["sub"].(string); ok {
				session.Subject = sub
			}
		}
	}

	// Fetch userinfo if no ID token or need additional claims
	if session.Subject == "" && f.discovery.UserinfoEndpoint != "" {
		userinfo, err := f.fetchUserinfo(ctx, tokenResp.AccessToken)
		if err == nil {
			for k, v := range userinfo {
				session.Claims[k] = v
			}
			if sub, ok := userinfo["sub"].(string); ok {
				session.Subject = sub
			}
		}
	}

	return session, nil
}

// parseIDToken parses claims from an ID token.
func (f *Filter) parseIDToken(idToken string) (map[string]any, error) {
	parts := strings.Split(idToken, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("invalid ID token format")
	}

	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, err
	}

	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, err
	}

	return claims, nil
}

// fetchUserinfo fetches user information from the userinfo endpoint.
func (f *Filter) fetchUserinfo(ctx context.Context, accessToken string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", f.discovery.UserinfoEndpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := f.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("userinfo request failed: %d", resp.StatusCode)
	}

	var userinfo map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&userinfo); err != nil {
		return nil, err
	}

	return userinfo, nil
}

// getSession retrieves the session from the request.
func (f *Filter) getSession(req *http.Request) (*Session, error) {
	cookie, err := req.Cookie(f.config.SessionCookieName)
	if err != nil {
		return nil, err
	}

	// Decode session from cookie value
	sessionData, err := base64.RawURLEncoding.DecodeString(cookie.Value)
	if err != nil {
		return nil, err
	}

	session := &Session{}
	if err := json.Unmarshal(sessionData, session); err != nil {
		return nil, err
	}

	return session, nil
}

// setSessionCookie sets the session cookie.
func (f *Filter) setSessionCookie(ctx *types.RequestContext, session *Session) {
	sessionData, _ := json.Marshal(session)
	cookieValue := base64.RawURLEncoding.EncodeToString(sessionData)

	cookie := &http.Cookie{
		Name:     f.config.SessionCookieName,
		Value:    cookieValue,
		Path:     "/",
		HttpOnly: true,
		Secure:   f.config.SessionCookieSecure,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(f.config.SessionMaxAge.Seconds()),
	}

	if f.config.SessionCookieDomain != "" {
		cookie.Domain = f.config.SessionCookieDomain
	}

	if ctx.Response == nil {
		ctx.Response = &http.Response{Header: make(http.Header)}
	}
	ctx.Response.Header.Add("Set-Cookie", cookie.String())
}

// clearSessionCookie clears the session cookie.
func (f *Filter) clearSessionCookie(ctx *types.RequestContext) {
	cookie := &http.Cookie{
		Name:     f.config.SessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		MaxAge:   -1,
	}

	if ctx.Response == nil {
		ctx.Response = &http.Response{Header: make(http.Header)}
	}
	ctx.Response.Header.Add("Set-Cookie", cookie.String())
}

// sendError sends an error response.
func (f *Filter) sendError(ctx *types.RequestContext, status int, message string) types.FilterStatus {
	ctx.Response = &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
	}
	ctx.Metadata["error"] = message
	return types.FilterStop
}

// tokenCache caches token introspection results.
type tokenCache struct {
	mu    sync.RWMutex
	items map[string]*tokenCacheEntry
	ttl   time.Duration
}

type tokenCacheEntry struct {
	response  *IntrospectionResponse
	expiresAt time.Time
}

func newTokenCache(ttl time.Duration) *tokenCache {
	tc := &tokenCache{
		items: make(map[string]*tokenCacheEntry),
		ttl:   ttl,
	}
	go tc.cleanup()
	return tc
}

func (c *tokenCache) Get(token string) (*IntrospectionResponse, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, ok := c.items[token]
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.response, true
}

func (c *tokenCache) Set(token string, resp *IntrospectionResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.items[token] = &tokenCacheEntry{
		response:  resp,
		expiresAt: time.Now().Add(c.ttl),
	}
}

func (c *tokenCache) cleanup() {
	ticker := time.NewTicker(time.Minute)
	for range ticker.C {
		c.mu.Lock()
		now := time.Now()
		for k, v := range c.items {
			if now.After(v.expiresAt) {
				delete(c.items, k)
			}
		}
		c.mu.Unlock()
	}
}

// stateStore stores OAuth2 state parameters.
type stateStore struct {
	mu    sync.RWMutex
	items map[string]*stateEntry
	ttl   time.Duration
}

type stateEntry struct {
	returnURL string
	expiresAt time.Time
}

func newStateStore(ttl time.Duration) *stateStore {
	ss := &stateStore{
		items: make(map[string]*stateEntry),
		ttl:   ttl,
	}
	go ss.cleanup()
	return ss
}

func (s *stateStore) Set(state, returnURL string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.items[state] = &stateEntry{
		returnURL: returnURL,
		expiresAt: time.Now().Add(s.ttl),
	}
}

func (s *stateStore) Get(state string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.items[state]
	if !ok || time.Now().After(entry.expiresAt) {
		return "", false
	}
	return entry.returnURL, true
}

func (s *stateStore) Delete(state string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, state)
}

func (s *stateStore) cleanup() {
	ticker := time.NewTicker(time.Minute)
	for range ticker.C {
		s.mu.Lock()
		now := time.Now()
		for k, v := range s.items {
			if now.After(v.expiresAt) {
				delete(s.items, k)
			}
		}
		s.mu.Unlock()
	}
}

// generateRandomString generates a cryptographically secure random string.
func generateRandomString(length int) string {
	bytes := make([]byte, length)
	rand.Read(bytes)
	return base64.RawURLEncoding.EncodeToString(bytes)[:length]
}
