package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEnvSecretResolver_Resolve(t *testing.T) {
	// Set up test environment variable
	os.Setenv("TEST_SECRET_VAR", "test-value-123")
	defer os.Unsetenv("TEST_SECRET_VAR")

	resolver := NewEnvSecretResolver("")

	tests := []struct {
		name    string
		ref     string
		want    string
		wantErr bool
	}{
		{
			name: "existing variable",
			ref:  "TEST_SECRET_VAR",
			want: "test-value-123",
		},
		{
			name:    "non-existing variable",
			ref:     "NON_EXISTING_VAR",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolver.Resolve(tt.ref)
			if (err != nil) != tt.wantErr {
				t.Errorf("Resolve() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("Resolve() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFileSecretResolver_Resolve(t *testing.T) {
	// Create temp directory and secret file
	tmpDir := t.TempDir()
	secretFile := filepath.Join(tmpDir, "secret")
	if err := os.WriteFile(secretFile, []byte("file-secret-value\n"), 0600); err != nil {
		t.Fatalf("failed to write secret file: %v", err)
	}

	tests := []struct {
		name     string
		basePath string
		ref      string
		want     string
		wantErr  bool
	}{
		{
			name: "absolute path",
			ref:  secretFile,
			want: "file-secret-value",
		},
		{
			name:     "with base path",
			basePath: tmpDir,
			ref:      "secret",
			want:     "file-secret-value",
		},
		{
			name:    "non-existing file",
			ref:     "/non/existing/path",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := NewFileSecretResolver(tt.basePath)
			got, err := resolver.Resolve(tt.ref)
			if (err != nil) != tt.wantErr {
				t.Errorf("Resolve() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("Resolve() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCompositeSecretResolver_Resolve(t *testing.T) {
	// Set up test environment variable
	os.Setenv("COMPOSITE_TEST_VAR", "env-value")
	defer os.Unsetenv("COMPOSITE_TEST_VAR")

	// Create temp secret file
	tmpDir := t.TempDir()
	secretFile := filepath.Join(tmpDir, "secret")
	if err := os.WriteFile(secretFile, []byte("file-value"), 0600); err != nil {
		t.Fatalf("failed to write secret file: %v", err)
	}

	envResolver := NewEnvSecretResolver("")
	fileResolver := NewFileSecretResolver(tmpDir)
	resolver := NewCompositeSecretResolver(envResolver, fileResolver)

	tests := []struct {
		name    string
		ref     string
		want    string
		wantErr bool
	}{
		{
			name: "env resolver succeeds",
			ref:  "COMPOSITE_TEST_VAR",
			want: "env-value",
		},
		{
			name: "file resolver succeeds when env fails",
			ref:  "secret",
			want: "file-value",
		},
		{
			name:    "both fail",
			ref:     "nonexistent",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolver.Resolve(tt.ref)
			if (err != nil) != tt.wantErr {
				t.Errorf("Resolve() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("Resolve() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCompositeSecretResolver_ResolveTyped(t *testing.T) {
	os.Setenv("TYPED_TEST_VAR", "typed-env-value")
	defer os.Unsetenv("TYPED_TEST_VAR")

	// Create temp secret file
	tmpDir := t.TempDir()
	secretFile := filepath.Join(tmpDir, "typed_secret")
	if err := os.WriteFile(secretFile, []byte("typed-file-value"), 0600); err != nil {
		t.Fatalf("failed to write secret file: %v", err)
	}

	resolver := NewCompositeSecretResolver()
	resolver.RegisterResolver("FILE", NewFileSecretResolver(tmpDir))

	tests := []struct {
		name    string
		ref     string
		want    string
		wantErr bool
	}{
		{
			name: "env reference",
			ref:  "ENV:TYPED_TEST_VAR",
			want: "typed-env-value",
		},
		{
			name: "file reference",
			ref:  "FILE:typed_secret",
			want: "typed-file-value",
		},
		{
			name: "secret reference (defaults to env)",
			ref:  "SECRET:TYPED_TEST_VAR",
			want: "typed-env-value",
		},
		{
			name:    "unknown type",
			ref:     "UNKNOWN:value",
			wantErr: true,
		},
		{
			name:    "invalid format",
			ref:     "invalid-format",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolver.ResolveTyped(tt.ref)
			if (err != nil) != tt.wantErr {
				t.Errorf("ResolveTyped() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("ResolveTyped() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCompositeSecretResolver_ResolveString(t *testing.T) {
	os.Setenv("TEST_USER", "admin")
	os.Setenv("TEST_PASS", "secret123")
	defer os.Unsetenv("TEST_USER")
	defer os.Unsetenv("TEST_PASS")

	resolver := NewCompositeSecretResolver()

	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{
			name:  "single reference",
			input: "${ENV:TEST_USER}",
			want:  "admin",
		},
		{
			name:  "multiple references",
			input: "user=${ENV:TEST_USER}&pass=${ENV:TEST_PASS}",
			want:  "user=admin&pass=secret123",
		},
		{
			name:  "no references",
			input: "plain-text-value",
			want:  "plain-text-value",
		},
		{
			name:  "mixed content",
			input: "prefix-${ENV:TEST_USER}-suffix",
			want:  "prefix-admin-suffix",
		},
		{
			name:    "missing variable",
			input:   "${ENV:MISSING_VAR}",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolver.ResolveString(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("ResolveString() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("ResolveString() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMaskSecrets(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "single reference",
			input: "${ENV:PASSWORD}",
			want:  "${ENV:***}",
		},
		{
			name:  "multiple references",
			input: "user=${ENV:USER}&pass=${SECRET:PASS}",
			want:  "user=${ENV:***}&pass=${SECRET:***}",
		},
		{
			name:  "no references",
			input: "plain-text",
			want:  "plain-text",
		},
		{
			name:  "file reference",
			input: "${FILE:/etc/secrets/key}",
			want:  "${FILE:***}",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := MaskSecrets(tt.input)
			if got != tt.want {
				t.Errorf("MaskSecrets() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSecretValue(t *testing.T) {
	t.Run("Value returns actual value", func(t *testing.T) {
		sv := NewSecretValue("my-secret")
		if sv.Value() != "my-secret" {
			t.Errorf("Value() = %v, want my-secret", sv.Value())
		}
	})

	t.Run("String returns masked value", func(t *testing.T) {
		sv := NewSecretValue("my-secret")
		if sv.String() != "***" {
			t.Errorf("String() = %v, want ***", sv.String())
		}
	})

	t.Run("String returns empty for empty value", func(t *testing.T) {
		sv := NewSecretValue("")
		if sv.String() != "" {
			t.Errorf("String() = %v, want empty", sv.String())
		}
	})

	t.Run("MarshalJSON masks value", func(t *testing.T) {
		sv := NewSecretValue("my-secret")
		data, err := sv.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON() error = %v", err)
		}
		if string(data) != `"***"` {
			t.Errorf("MarshalJSON() = %v, want \"***\"", string(data))
		}
	})

	t.Run("UnmarshalJSON loads value", func(t *testing.T) {
		sv := &SecretValue{}
		err := sv.UnmarshalJSON([]byte(`"loaded-secret"`))
		if err != nil {
			t.Fatalf("UnmarshalJSON() error = %v", err)
		}
		if sv.Value() != "loaded-secret" {
			t.Errorf("Value() = %v, want loaded-secret", sv.Value())
		}
	})
}

func TestConfig_ResolveSecrets(t *testing.T) {
	os.Setenv("TLS_CERT_PATH", "/etc/ssl/cert.pem")
	os.Setenv("TLS_KEY_PATH", "/etc/ssl/key.pem")
	defer os.Unsetenv("TLS_CERT_PATH")
	defer os.Unsetenv("TLS_KEY_PATH")

	cfg := &Config{
		StaticResources: StaticResources{
			Listeners: []ListenerConfig{
				{
					Name:    "test-listener",
					Address: "0.0.0.0",
					Port:    443,
					FilterChains: []FilterChainConfig{
						{
							Name: "test-chain",
							TLS: &TLSConfig{
								CertFile: "${ENV:TLS_CERT_PATH}",
								KeyFile:  "${ENV:TLS_KEY_PATH}",
							},
						},
					},
				},
			},
		},
	}

	resolver := NewCompositeSecretResolver()
	err := cfg.ResolveSecrets(resolver)
	if err != nil {
		t.Fatalf("ResolveSecrets() error = %v", err)
	}

	tls := cfg.StaticResources.Listeners[0].FilterChains[0].TLS
	if tls.CertFile != "/etc/ssl/cert.pem" {
		t.Errorf("CertFile = %v, want /etc/ssl/cert.pem", tls.CertFile)
	}
	if tls.KeyFile != "/etc/ssl/key.pem" {
		t.Errorf("KeyFile = %v, want /etc/ssl/key.pem", tls.KeyFile)
	}
}

func TestEnvSecretResolver_Name(t *testing.T) {
	resolver := NewEnvSecretResolver("")
	if resolver.Name() != "env" {
		t.Errorf("Name() = %v, want env", resolver.Name())
	}
}

func TestFileSecretResolver_Name(t *testing.T) {
	resolver := NewFileSecretResolver("")
	if resolver.Name() != "file" {
		t.Errorf("Name() = %v, want file", resolver.Name())
	}
}

func TestCompositeSecretResolver_Name(t *testing.T) {
	resolver := NewCompositeSecretResolver()
	if resolver.Name() != "composite" {
		t.Errorf("Name() = %v, want composite", resolver.Name())
	}
}

func TestCompositeSecretResolver_RegisterResolver(t *testing.T) {
	resolver := NewCompositeSecretResolver()

	// Create a custom resolver
	customResolver := &mockResolver{value: "custom-value"}
	resolver.RegisterResolver("CUSTOM", customResolver)

	got, err := resolver.ResolveTyped("CUSTOM:anything")
	if err != nil {
		t.Fatalf("ResolveTyped() error = %v", err)
	}
	if got != "custom-value" {
		t.Errorf("ResolveTyped() = %v, want custom-value", got)
	}
}

type mockResolver struct {
	value string
}

func (m *mockResolver) Name() string {
	return "mock"
}

func (m *mockResolver) Resolve(ref string) (string, error) {
	return m.value, nil
}
