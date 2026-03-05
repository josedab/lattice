package config

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

// SecretResolver resolves secret references to their actual values.
// Implementations can support different secret backends like environment
// variables, files, HashiCorp Vault, AWS Secrets Manager, etc.
type SecretResolver interface {
	// Resolve takes a secret reference and returns the secret value.
	// The reference format is backend-specific.
	Resolve(ref string) (string, error)

	// Name returns the name of this resolver for logging/debugging.
	Name() string
}

// secretRefPattern matches ${SECRET:name} or ${ENV:name} or ${FILE:path} patterns.
var secretRefPattern = regexp.MustCompile(`\$\{(SECRET|ENV|FILE):([^}]+)\}`)

// EnvSecretResolver resolves secrets from environment variables.
// Reference format: ${ENV:VARIABLE_NAME}
type EnvSecretResolver struct {
	// Prefix is prepended to all variable names (optional).
	Prefix string
}

// NewEnvSecretResolver creates a new environment variable secret resolver.
// An optional prefix can be provided to namespace environment variables.
func NewEnvSecretResolver(prefix string) *EnvSecretResolver {
	return &EnvSecretResolver{Prefix: prefix}
}

// Name returns the resolver name.
func (r *EnvSecretResolver) Name() string {
	return "env"
}

// Resolve looks up the secret in environment variables.
func (r *EnvSecretResolver) Resolve(ref string) (string, error) {
	varName := r.Prefix + ref
	value := os.Getenv(varName)
	if value == "" {
		return "", fmt.Errorf("environment variable %s not set", varName)
	}
	return value, nil
}

// FileSecretResolver resolves secrets from files.
// Reference format: ${FILE:/path/to/secret}
// Useful for Kubernetes secrets mounted as files.
type FileSecretResolver struct {
	// BasePath is prepended to all file paths (optional).
	BasePath string
}

// NewFileSecretResolver creates a new file-based secret resolver.
func NewFileSecretResolver(basePath string) *FileSecretResolver {
	return &FileSecretResolver{BasePath: basePath}
}

// Name returns the resolver name.
func (r *FileSecretResolver) Name() string {
	return "file"
}

// Resolve reads the secret from a file.
func (r *FileSecretResolver) Resolve(ref string) (string, error) {
	path := ref
	if r.BasePath != "" {
		path = r.BasePath + "/" + ref
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading secret file %s: %w", path, err)
	}

	// Trim whitespace (newlines, spaces, tabs common in secret files and k8s mounts)
	return strings.TrimSpace(string(data)), nil
}

// CompositeSecretResolver combines multiple resolvers, trying each in order.
type CompositeSecretResolver struct {
	resolvers     []SecretResolver
	typeResolvers map[string]SecretResolver
}

// NewCompositeSecretResolver creates a resolver that tries each resolver in order.
// The first resolver to successfully resolve a secret wins.
func NewCompositeSecretResolver(resolvers ...SecretResolver) *CompositeSecretResolver {
	c := &CompositeSecretResolver{
		resolvers:     resolvers,
		typeResolvers: make(map[string]SecretResolver),
	}
	// Set up default type resolvers for ${TYPE:value} syntax
	c.typeResolvers["ENV"] = NewEnvSecretResolver("")
	c.typeResolvers["FILE"] = NewFileSecretResolver("")
	c.typeResolvers["SECRET"] = NewEnvSecretResolver("")
	return c
}

// RegisterResolver adds a new resolver type for ${TYPE:value} syntax.
func (c *CompositeSecretResolver) RegisterResolver(refType string, resolver SecretResolver) {
	c.typeResolvers[refType] = resolver
}

// Name returns the resolver name.
func (c *CompositeSecretResolver) Name() string {
	return "composite"
}

// Resolve tries each resolver in order until one succeeds.
func (c *CompositeSecretResolver) Resolve(ref string) (string, error) {
	// Try each resolver in order
	var lastErr error
	for _, resolver := range c.resolvers {
		value, err := resolver.Resolve(ref)
		if err == nil {
			return value, nil
		}
		lastErr = err
	}

	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("no resolver could resolve: %s", ref)
}

// ResolveTyped resolves a reference in ${TYPE:value} format.
func (c *CompositeSecretResolver) ResolveTyped(ref string) (string, error) {
	parts := strings.SplitN(ref, ":", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("invalid secret reference format: %s (expected TYPE:value)", ref)
	}

	refType := parts[0]
	refValue := parts[1]

	resolver, ok := c.typeResolvers[refType]
	if !ok {
		return "", fmt.Errorf("unknown secret type: %s", refType)
	}

	return resolver.Resolve(refValue)
}

// ResolveString resolves all secret references in a string.
// Secret references are in the format ${TYPE:reference}.
func (c *CompositeSecretResolver) ResolveString(s string) (string, error) {
	var lastErr error
	result := secretRefPattern.ReplaceAllStringFunc(s, func(match string) string {
		// Extract the reference without ${ and }
		inner := match[2 : len(match)-1]
		value, err := c.ResolveTyped(inner)
		if err != nil {
			lastErr = err
			return match // Keep original on error
		}
		return value
	})

	if lastErr != nil {
		return result, lastErr
	}
	return result, nil
}

// ResolveSecrets resolves all secret references in the configuration.
// This should be called after loading the configuration from YAML.
func (cfg *Config) ResolveSecrets(resolver SecretResolver) error {
	composite, ok := resolver.(*CompositeSecretResolver)
	if !ok {
		composite = NewCompositeSecretResolver()
	}

	var err error

	// Resolve secrets in TLS configurations
	for i := range cfg.StaticResources.Listeners {
		for j := range cfg.StaticResources.Listeners[i].FilterChains {
			fc := &cfg.StaticResources.Listeners[i].FilterChains[j]
			if fc.TLS != nil {
				if fc.TLS.CertFile, err = composite.ResolveString(fc.TLS.CertFile); err != nil {
					return fmt.Errorf("resolving TLS cert file: %w", err)
				}
				if fc.TLS.KeyFile, err = composite.ResolveString(fc.TLS.KeyFile); err != nil {
					return fmt.Errorf("resolving TLS key file: %w", err)
				}
				if fc.TLS.CAFile != "" {
					if fc.TLS.CAFile, err = composite.ResolveString(fc.TLS.CAFile); err != nil {
						return fmt.Errorf("resolving TLS CA file: %w", err)
					}
				}
			}
		}
	}

	// Resolve secrets in xDS/ADS configuration
	if cfg.DynamicResources.ADS != nil {
		for i := range cfg.DynamicResources.ADS.GRPCServices {
			svc := &cfg.DynamicResources.ADS.GRPCServices[i]
			if svc.TLS != nil {
				if svc.TLS.CertFile, err = composite.ResolveString(svc.TLS.CertFile); err != nil {
					return fmt.Errorf("resolving xDS TLS cert file: %w", err)
				}
				if svc.TLS.KeyFile, err = composite.ResolveString(svc.TLS.KeyFile); err != nil {
					return fmt.Errorf("resolving xDS TLS key file: %w", err)
				}
			}
		}
	}

	return nil
}

// MaskSecrets returns a copy of the string with secret references masked.
// Useful for logging configuration without exposing secrets.
func MaskSecrets(s string) string {
	return secretRefPattern.ReplaceAllString(s, "${$1:***}")
}

// SecretValue wraps a sensitive value that can be explicitly zeroed from memory.
// It stores the value as []byte internally so it can be overwritten, unlike
// immutable Go strings. Call Zero() when the secret is no longer needed.
type SecretValue struct {
	data []byte
}

// NewSecretValue creates a new secret value.
func NewSecretValue(value string) *SecretValue {
	b := make([]byte, len(value))
	copy(b, value)
	return &SecretValue{data: b}
}

// Value returns the actual secret value as a string.
func (s *SecretValue) Value() string {
	if s == nil || s.data == nil {
		return ""
	}
	return string(s.data)
}

// Zero overwrites the secret data in memory with zeros.
// After calling Zero, Value() returns an empty string.
func (s *SecretValue) Zero() {
	if s == nil || s.data == nil {
		return
	}
	for i := range s.data {
		s.data[i] = 0
	}
	s.data = nil
}

// String returns a masked representation of the secret.
func (s *SecretValue) String() string {
	if s == nil || len(s.data) == 0 {
		return ""
	}
	return "***"
}

// MarshalJSON masks the secret value in JSON output.
func (s *SecretValue) MarshalJSON() ([]byte, error) {
	if s == nil || len(s.data) == 0 {
		return []byte(`""`), nil
	}
	return []byte(`"***"`), nil
}

// UnmarshalJSON loads the secret value from JSON.
func (s *SecretValue) UnmarshalJSON(data []byte) error {
	// Remove quotes
	value := string(data)
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		value = value[1 : len(value)-1]
	}
	s.data = make([]byte, len(value))
	copy(s.data, value)
	return nil
}

// secretPattern matches ${SECRET:name} pattern for HasSecretReference.
var secretPattern = regexp.MustCompile(`\$\{SECRET:[^}]+\}`)

// HasSecretReference checks if the string contains any secret references.
func HasSecretReference(s string) bool {
	return secretPattern.MatchString(s)
}

// ResolveSecrets is a standalone function to resolve secret references in a string.
// If resolver is nil, returns the original string unchanged.
func ResolveSecrets(input string, resolver SecretResolver) (string, error) {
	if resolver == nil {
		return input, nil
	}

	var lastErr error
	result := secretPattern.ReplaceAllStringFunc(input, func(match string) string {
		// Extract the reference without ${SECRET: and }
		inner := match[9 : len(match)-1] // Skip "${SECRET:" and "}"
		value, err := resolver.Resolve(inner)
		if err != nil {
			lastErr = err
			return match
		}
		return value
	})

	if lastErr != nil {
		return result, lastErr
	}
	return result, nil
}

// SecretResolverConfig configures how secrets are resolved.
type SecretResolverConfig struct {
	// EnvPrefix is prepended to environment variable names.
	EnvPrefix string
	// FileBasePath is the base path for file-based secrets.
	FileBasePath string
	// Priority defines the order in which resolvers are tried.
	// Valid values: "env", "file"
	Priority []string
}

// DefaultSecretResolverConfig returns the default secret resolver configuration.
func DefaultSecretResolverConfig() *SecretResolverConfig {
	return &SecretResolverConfig{
		EnvPrefix:    "LATTICE_SECRET_",
		FileBasePath: "/run/secrets",
		Priority:     []string{"env", "file"},
	}
}

// NewSecretResolverFromConfig creates a secret resolver from configuration.
// If cfg is nil, uses default configuration.
func NewSecretResolverFromConfig(cfg *SecretResolverConfig) SecretResolver {
	if cfg == nil {
		cfg = DefaultSecretResolverConfig()
	}

	// If no priority or single priority, return single resolver
	if len(cfg.Priority) == 0 {
		return NewEnvSecretResolver(cfg.EnvPrefix)
	}
	if len(cfg.Priority) == 1 {
		switch cfg.Priority[0] {
		case "file":
			return NewFileSecretResolver(cfg.FileBasePath)
		default:
			return NewEnvSecretResolver(cfg.EnvPrefix)
		}
	}

	// Multiple resolvers - create composite
	var resolvers []SecretResolver
	for _, p := range cfg.Priority {
		switch p {
		case "env":
			resolvers = append(resolvers, NewEnvSecretResolver(cfg.EnvPrefix))
		case "file":
			resolvers = append(resolvers, NewFileSecretResolver(cfg.FileBasePath))
		}
	}

	return NewCompositeSecretResolver(resolvers...)
}
