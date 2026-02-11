# WebAssembly Plugin Examples

Example plugins demonstrating the Lattice Wasm plugin system. Each plugin is written in Rust using the [Lattice Wasm SDK](../../sdk/wasm/rust/).

## Plugins

| Plugin | Description |
|--------|-------------|
| [auth-plugin](auth-plugin/) | JWT authentication — validates `Authorization: Bearer <token>` headers and rejects unauthenticated requests |
| [rate-limit-plugin](rate-limit-plugin/) | Sliding-window rate limiter using shared state across requests with configurable limits per client IP |

## Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) 1.70+
- `wasm32-wasi` target: `rustup target add wasm32-wasi`

## Building

```bash
# Build a single plugin
cd auth-plugin
cargo build --target wasm32-wasi --release

# The compiled .wasm file will be at:
# target/wasm32-wasi/release/auth_plugin.wasm
```

## Loading Plugins

Add the plugin to your Lattice configuration:

```yaml
static_resources:
  listeners:
    - name: http
      address: "0.0.0.0"
      port: 8080
      filter_chains:
        - filters:
            - name: wasm_auth
              type: wasm
              config:
                path: "/path/to/auth_plugin.wasm"
                config: {}
```

## Writing Your Own Plugin

1. Create a new Rust library with `cargo init --lib my-plugin`
2. Set `crate-type = ["cdylib"]` in `Cargo.toml`
3. Add the SDK dependency: `lattice-wasm-sdk = { path = "../../sdk/wasm/rust" }`
4. Implement `on_request()` and/or `on_response()` exported functions
5. Return `FILTER_CONTINUE` (0) to pass the request through or `FILTER_STOP` (1) to halt processing

### Available Host Functions

| Function | Description |
|----------|-------------|
| `get_request_header(name)` | Get a request header value |
| `set_request_header(name, value)` | Set or add a request header |
| `get_request_path()` | Get the request URL path |
| `get_request_method()` | Get the HTTP method |
| `set_response_status(code)` | Set the response status code |
| `set_response_header(name, value)` | Set a response header |
| `get_shared(key)` | Get shared data (persists across requests) |
| `set_shared(key, value)` | Store shared data |
| `get_config(key)` | Read plugin configuration values |
| `log_info(msg)` / `log_warn(msg)` / `log_error(msg)` | Log at various levels |
| `current_time_millis()` | Current time in milliseconds |

See the [Lattice Wasm SDK documentation](../../sdk/wasm/rust/) for the full API reference.
