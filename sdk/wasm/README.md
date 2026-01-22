# Lattice Wasm Plugin SDK

Build custom filters for [Lattice](https://github.com/lattice-proxy/lattice) using WebAssembly. Write plugins in any language that compiles to Wasm — Rust, AssemblyScript, TinyGo, and more.

## Overview

Lattice plugins run as WebAssembly modules inside the proxy, giving you:

- **Custom request/response processing** — authenticate, transform, rate-limit, or route traffic
- **Language flexibility** — use Rust, AssemblyScript, or any Wasm-compatible language
- **Safety** — plugins execute in a sandboxed runtime (wazero) with no CGO
- **Hot reload** — update plugins without restarting the proxy
- **Shared state** — store cross-request data accessible from any plugin instance

## Quick Start (Rust)

### Prerequisites

- [Rust](https://rustup.rs/) with the `wasm32-unknown-unknown` target:
  ```bash
  rustup target add wasm32-unknown-unknown
  ```

### 1. Create a new plugin

```bash
cargo new --lib my-plugin
cd my-plugin
```

Add to `Cargo.toml`:

```toml
[lib]
crate-type = ["cdylib"]

[profile.release]
lto = true
opt-level = "s"

[dependencies]
lattice-wasm-sdk = { path = "../path/to/lattice/sdk/wasm/rust" }
```

### 2. Implement the plugin

Edit `src/lib.rs`:

```rust
use lattice_wasm_sdk::*;

#[no_mangle]
pub extern "C" fn on_request() -> i32 {
    let path = get_request_path();
    log_info(&format!("Processing request to {}", path));

    // Add a custom header
    set_request_header("X-Plugin", "my-plugin");

    FILTER_CONTINUE  // Continue to next filter
}

#[no_mangle]
pub extern "C" fn on_response() -> i32 {
    set_response_header("X-Powered-By", "lattice-wasm");
    FILTER_CONTINUE
}
```

### 3. Build

```bash
cargo build --target wasm32-unknown-unknown --release
# Output: target/wasm32-unknown-unknown/release/my_plugin.wasm
```

### 4. Load in Lattice

Add to your Lattice configuration:

```yaml
static_resources:
  listeners:
    - name: http_listener
      address: "0.0.0.0"
      port: 8080
      filter_chains:
        - filters:
            - name: my-plugin
              type: wasm
              config:
                path: /plugins/my_plugin.wasm
                # Optional plugin-specific config (accessible via get_config)
                allowed_paths: "/api,/v1"
```

## Plugin Lifecycle

Each request flows through two exported functions:

| Function | When Called | Return Value |
|----------|-----------|--------------|
| `on_request()` | Before forwarding to upstream | `0` = continue, `1` = stop |
| `on_response()` | Before sending response to client | `0` = continue, `1` = stop |

Returning `FILTER_STOP` (`1`) short-circuits the filter chain. For example, returning `1` from `on_request` sends the response immediately without forwarding to the upstream.

## SDK API Reference

### Request Functions

| Function | Description |
|----------|-------------|
| `get_request_path() -> String` | Get the request URL path |
| `get_request_method() -> String` | Get the HTTP method (GET, POST, etc.) |
| `get_request_header(key) -> Option<String>` | Get a request header value |
| `set_request_header(key, value) -> bool` | Set or add a request header |
| `get_request_body() -> Vec<u8>` | Get the request body bytes |

### Response Functions

| Function | Description |
|----------|-------------|
| `set_response_status(code)` | Set the HTTP response status code |
| `get_response_header(key) -> Option<String>` | Get a response header value |
| `set_response_header(key, value) -> bool` | Set or add a response header |

### Shared State

Cross-request state is scoped to the plugin runtime. Use it for counters, caches, or rate-limit windows.

| Function | Description |
|----------|-------------|
| `get_shared(key) -> Option<Vec<u8>>` | Read shared data by key |
| `set_shared(key, value) -> bool` | Write shared data by key |

### Configuration

| Function | Description |
|----------|-------------|
| `get_config(key) -> Option<String>` | Read a config value set in the Lattice YAML |

### Logging

| Function | Level |
|----------|-------|
| `log_trace(msg)` | TRACE |
| `log_debug(msg)` | DEBUG |
| `log_info(msg)` | INFO |
| `log_warn(msg)` | WARN |
| `log_error(msg)` | ERROR |

### Utilities

| Function | Description |
|----------|-------------|
| `current_time_millis() -> u64` | Current time in milliseconds since epoch |

## Examples

### JWT Authentication

See [`examples/wasm-plugins/auth-plugin/`](../../examples/wasm-plugins/auth-plugin/) for a complete example that:
- Skips authentication for health check endpoints
- Validates Bearer token format and JWT structure
- Returns 401 with `WWW-Authenticate` header on failure
- Adds `X-Auth-Verified` header for upstream services

### Sliding Window Rate Limiter

See [`examples/wasm-plugins/rate-limit-plugin/`](../../examples/wasm-plugins/rate-limit-plugin/) for an example that:
- Identifies clients by `X-Forwarded-For` or `X-Real-IP` header
- Implements a sliding window counter using shared state
- Returns 429 with `Retry-After` and `X-RateLimit-*` headers
- Reads the rate limit from plugin config with a configurable default

## Plugin Development Tips

- **Keep plugins small** — `opt-level = "s"` and LTO reduce binary size significantly
- **Avoid panics** — a panic in Wasm terminates the module instance; use pattern matching instead of `unwrap()`
- **Use shared state sparingly** — it is held in memory for the lifetime of the runtime
- **Buffer size** — the SDK uses a 4KB buffer for string values; keep header values under this limit
- **Test locally** — use `cargo test` with mock implementations before deploying to Lattice

## AssemblyScript Support

The `sdk/wasm/assemblyscript/` directory is reserved for an AssemblyScript SDK. Contributions welcome — see [CONTRIBUTING.md](../../CONTRIBUTING.md).

## License

Apache 2.0 — see [LICENSE](../../LICENSE).
