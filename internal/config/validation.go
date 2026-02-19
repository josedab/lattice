package config

import (
	"fmt"
	"os"
	"strings"
)

// ValidationResult contains the results of semantic config validation.
type ValidationResult struct {
	Errors   []string
	Warnings []string
}

// IsValid returns true if no errors were found.
func (r *ValidationResult) IsValid() bool {
	return len(r.Errors) == 0
}

// Validate performs semantic validation on the configuration.
// It checks for logical consistency beyond YAML structure.
func Validate(cfg *Config) *ValidationResult {
	result := &ValidationResult{}

	// Check clusters have endpoints
	for _, c := range cfg.StaticResources.Clusters {
		if c.LoadAssignment == nil || len(c.LoadAssignment.Endpoints) == 0 {
			result.Warnings = append(result.Warnings,
				fmt.Sprintf("cluster %q has no endpoints configured", c.Name))
		} else {
			for i, ep := range c.LoadAssignment.Endpoints {
				if ep.Address == "" {
					result.Errors = append(result.Errors,
						fmt.Sprintf("cluster %q endpoint[%d] has empty address", c.Name, i))
				}
			}
		}
	}

	// Check listener port conflicts
	ports := make(map[uint16]string)
	for _, l := range cfg.StaticResources.Listeners {
		if l.Port == 0 {
			result.Errors = append(result.Errors,
				fmt.Sprintf("listener %q has port 0", l.Name))
			continue
		}
		if existing, ok := ports[l.Port]; ok {
			result.Errors = append(result.Errors,
				fmt.Sprintf("port %d conflict between listeners %q and %q", l.Port, existing, l.Name))
		}
		ports[l.Port] = l.Name
	}

	// Check TLS cert files exist
	for _, l := range cfg.StaticResources.Listeners {
		for _, fc := range l.FilterChains {
			if fc.TLS != nil {
				checkFileExists(result, fc.TLS.CertFile, "TLS cert", l.Name)
				checkFileExists(result, fc.TLS.KeyFile, "TLS key", l.Name)
				if fc.TLS.CAFile != "" {
					checkFileExists(result, fc.TLS.CAFile, "TLS CA", l.Name)
				}
			}
		}
	}

	// Check admin address is set
	if cfg.Admin.Address == "" {
		result.Warnings = append(result.Warnings, "admin address is empty — admin API will not be available")
	}

	return result
}

func checkFileExists(result *ValidationResult, path, kind, listener string) {
	if path == "" {
		return
	}
	// Ignore secret references
	if strings.HasPrefix(path, "${") {
		return
	}
	if _, err := os.Stat(path); err != nil {
		result.Warnings = append(result.Warnings,
			fmt.Sprintf("listener %q: %s file %q not found: %v", listener, kind, path, err))
	}
}

// String returns a human-readable summary of validation results.
func (r *ValidationResult) String() string {
	if r.IsValid() && len(r.Warnings) == 0 {
		return "Configuration is valid."
	}

	var b strings.Builder
	for _, e := range r.Errors {
		fmt.Fprintf(&b, "ERROR: %s\n", e)
	}
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "WARNING: %s\n", w)
	}
	return b.String()
}
