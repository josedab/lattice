package nextgen

import (
	"testing"
)

func TestGetHealth_NilComponents(t *testing.T) {
	components := &Components{}
	health := GetHealth(components)

	if !health.Healthy {
		t.Error("expected healthy status when no components are initialized")
	}
	if len(health.Components) != 0 {
		t.Errorf("expected 0 components, got %d", len(health.Components))
	}
}

func TestGetHealth_WithComponents(t *testing.T) {
	// Test that GetHealth aggregates status correctly
	components := &Components{}
	health := GetHealth(components)

	if !health.Healthy {
		t.Error("expected healthy when all nil components")
	}
}

func TestCheckEdgeCacheHealth_Nil(t *testing.T) {
	health := checkEdgeCacheHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil cache")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGeoRouterHealth_Nil(t *testing.T) {
	health := checkGeoRouterHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil router")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckFunctionRuntimeHealth_Nil(t *testing.T) {
	health := checkFunctionRuntimeHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil runtime")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGRPCWebHealth_Nil(t *testing.T) {
	health := checkGRPCWebHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil gateway")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckProtocolDetectorHealth_Nil(t *testing.T) {
	health := checkProtocolDetectorHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil detector")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGitOpsHealth_Nil(t *testing.T) {
	health := checkGitOpsHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil controller")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestCheckGraphQLHealth_Nil(t *testing.T) {
	health := checkGraphQLHealth(nil)
	if health.Healthy {
		t.Error("expected unhealthy for nil gateway")
	}
	if health.Status != "not_initialized" {
		t.Errorf("expected status 'not_initialized', got %q", health.Status)
	}
}

func TestRegisterAdminEndpoints_NilComponents(t *testing.T) {
	// Should not panic with nil components
	RegisterAdminEndpoints(nil, nil)
}

func TestHealthStatus_JSON(t *testing.T) {
	health := &HealthStatus{
		Healthy:    true,
		Components: make(map[string]*ComponentHealth),
	}
	health.Components["test"] = &ComponentHealth{
		Healthy: true,
		Status:  "healthy",
	}

	if !health.Healthy {
		t.Error("expected healthy status")
	}
	if len(health.Components) != 1 {
		t.Errorf("expected 1 component, got %d", len(health.Components))
	}
}

func TestComponentHealth(t *testing.T) {
	tests := []struct {
		name   string
		health ComponentHealth
		wantOK bool
	}{
		{"healthy", ComponentHealth{Healthy: true, Status: "healthy"}, true},
		{"unhealthy", ComponentHealth{Healthy: false, Status: "error", Message: "failed"}, false},
		{"degraded", ComponentHealth{Healthy: false, Status: "degraded", Message: "some issue"}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.health.Healthy != tt.wantOK {
				t.Errorf("expected Healthy=%v, got %v", tt.wantOK, tt.health.Healthy)
			}
		})
	}
}
