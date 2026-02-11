# ADR-001: Filter Chain Design

## Status

Accepted

## Context

Lattice needs an extensible mechanism to process HTTP requests and responses as they flow through the proxy. Common operations include rate limiting, authentication, CORS handling, retries, and request/response transformation.

We needed to decide between:

1. **Hardcoded middleware stack** — fixed set of processing stages built into the proxy
2. **Plugin-based architecture** — dynamically loaded plugins (e.g., Go plugins, shared libraries)
3. **Filter chain pattern** — ordered list of filters that can intercept and modify requests/responses

## Decision

We chose the **filter chain pattern** inspired by Envoy's filter architecture:

- Filters implement a `Filter` interface with `OnRequest()` and `OnResponse()` methods
- Filters return `FilterContinue` to pass to the next filter or `FilterStop` to halt processing
- A `Chain` executes filters in order for requests and in reverse order for responses
- A `Manager` acts as a factory registry, creating filter chains from configuration
- Built-in filters are registered at startup; custom filters can be added via the WASM plugin system

Key design choices:
- Filters are stateless per-request (shared state uses atomic operations or sync primitives)
- Filter order matters and is explicitly configured
- Response processing runs in reverse order to maintain proper nesting semantics
- Each filter can short-circuit the chain by returning `FilterStop`

## Consequences

**Positive:**
- Clear separation of concerns — each filter handles one responsibility
- Easy to add new filters without modifying existing code
- Configurable per-route filter chains
- Natural extension point for WASM plugins
- Testable in isolation

**Negative:**
- Filter ordering bugs can be subtle and hard to diagnose
- Performance overhead from interface dispatch on every request
- Shared state between filters requires careful synchronization
