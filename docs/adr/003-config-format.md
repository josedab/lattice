# ADR-003: Configuration Format

## Status

Accepted

## Context

Lattice requires configuration for listeners, routes, clusters, filters, TLS, health checks, and observability. The configuration needs to be:

- Human-readable and editable
- Compatible with Kubernetes ConfigMaps
- Supportive of environment variable substitution
- Validated at startup

Options considered:

1. **YAML** — Widely used in cloud-native tooling (Kubernetes, Docker Compose, Envoy)
2. **TOML** — Simpler than YAML, used by some Go projects
3. **JSON** — Universal but verbose and no comments
4. **HCL** — HashiCorp Configuration Language, used by Terraform
5. **Environment variables only** — Simple but limited for complex configurations

## Decision

We chose **YAML** as the primary configuration format, with environment variable override support via `getEnv()` helpers.

Key design choices:
- YAML parsed with `gopkg.in/yaml.v3` for robust handling
- Configuration is validated at startup with clear error messages
- Dynamic updates supported via xDS protocol (control plane) and Admin API
- Environment variables can override specific settings for 12-factor app compatibility
- Example configurations provided in `configs/` directory

## Consequences

**Positive:**
- Familiar to operators already using Kubernetes, Envoy, or similar tools
- Supports comments for documentation inline with config
- Natural fit for Kubernetes ConfigMap mounting
- Rich data structures (maps, lists, nested objects) without verbosity of JSON
- Strong Go library support

**Negative:**
- YAML whitespace sensitivity can cause subtle bugs
- Complex YAML features (anchors, merge keys) can be confusing
- Requires careful validation since YAML is permissive with types
- Multiple valid representations for the same data
