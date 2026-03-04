package filter

import (
	"testing"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// TestManager_RegisterFactory tests custom filter factory registration.
func TestManager_RegisterFactory(t *testing.T) {
	manager := NewManager()

	customFactory := func(config map[string]any) (types.Filter, error) {
		return &mockFilter{name: "custom"}, nil
	}

	manager.RegisterFactory("custom", customFactory)

	configs := []FilterConfig{
		{Type: "custom", Config: nil},
	}

	chain, err := manager.CreateChain("test", configs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if chain == nil {
		t.Fatal("expected chain")
	}
}

// TestManager_CreateChain_UnknownType tests that unknown filter types return an error.
func TestManager_CreateChain_UnknownType(t *testing.T) {
	manager := NewManager()

	configs := []FilterConfig{
		{Type: "nonexistent", Config: nil},
	}

	// Unknown filter types now return an error for explicit misconfiguration detection
	chain, err := manager.CreateChain("test", configs)
	if err == nil {
		t.Fatal("expected error for unknown filter type")
	}
	if chain != nil {
		t.Fatal("expected nil chain on error")
	}
}
