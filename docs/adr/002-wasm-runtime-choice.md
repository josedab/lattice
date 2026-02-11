# ADR-002: WebAssembly Runtime Choice

## Status

Accepted

## Context

Lattice supports extending proxy behavior through WebAssembly (WASM) plugins. Users can write filters in Rust, AssemblyScript, or any language that compiles to WASM. We needed to choose a WASM runtime for the Go host.

Options considered:

1. **Wazero** — Pure Go WebAssembly runtime, no CGO required
2. **Wasmtime-go** — Go bindings for the Wasmtime runtime (requires CGO)
3. **Wasmer-go** — Go bindings for the Wasmer runtime (requires CGO)

## Decision

We chose **Wazero** (`tetratelabs/wazero`) as the WASM runtime.

Key reasons:
- **No CGO dependency** — Builds with `CGO_ENABLED=0`, enabling fully static binaries and simple cross-compilation
- **Pure Go** — No external C/C++ dependencies to manage, simpler build and deployment
- **WASI support** — Implements WASI preview 1 for system interface compatibility
- **Active maintenance** — Maintained by Tetrate, widely used in the Go ecosystem
- **Good performance** — Competitive with CGO-based runtimes for our use case (filter execution)

## Consequences

**Positive:**
- Static binary compilation — critical for our distroless Docker image
- Cross-platform builds without toolchain complexity
- No shared library dependencies at runtime
- Simpler CI/CD pipeline (no CGO build environment needed)

**Negative:**
- Slightly lower peak throughput compared to Wasmtime for compute-heavy WASM modules
- Smaller ecosystem compared to Wasmtime/Wasmer
- Must track Wazero releases for spec compliance updates
