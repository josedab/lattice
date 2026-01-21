// Package wasm provides WebAssembly plugin support for Lattice, enabling
// custom request and response processing through Wasm modules.
//
// The package uses [wazero] as a pure-Go Wasm runtime (no CGO required)
// and implements the Lattice filter interface so Wasm plugins integrate
// seamlessly into the filter chain.
//
// # Architecture
//
// The package has three main components:
//
//   - [Runtime] manages the wazero engine, compiles Wasm modules, and
//     registers host functions that plugins call.
//   - [WasmFilter] implements [types.Filter] and bridges HTTP requests/
//     responses to the Wasm module's on_request/on_response exports.
//   - [PluginManager] handles plugin loading, hot-reload via file
//     watching, and lifecycle management.
//
// # Plugin Contract
//
// Wasm plugins must export one or both of these functions:
//
//	on_request()  -> i32   // Called before forwarding to upstream
//	on_response() -> i32   // Called before sending response to client
//
// Return 0 (FILTER_CONTINUE) to pass the request along, or 1
// (FILTER_STOP) to short-circuit the filter chain.
//
// # Host Functions
//
// The runtime exposes host functions that plugins import:
//
//   - get_request_header / set_request_header — read and modify request headers
//   - get_request_path / get_request_method — inspect request metadata
//   - set_response_status / set_response_header — control the response
//   - get_shared_data / set_shared_data — cross-request shared state
//   - get_config — read plugin configuration from Lattice YAML
//   - log — structured logging at configurable levels
//
// # Usage
//
// Load and execute a plugin:
//
//	rt, _ := wasm.NewRuntime(ctx)
//	defer rt.Close(ctx)
//
//	rt.LoadModule(ctx, &wasm.ModuleConfig{
//	    Name: "auth",
//	    Path: "/plugins/auth.wasm",
//	})
//
//	mgr := wasm.NewPluginManager(rt, logger)
//	mgr.LoadPlugin(ctx, &wasm.Plugin{
//	    Name: "auth",
//	    Path: "/plugins/auth.wasm",
//	    HotReload: true,
//	})
//
// See the sdk/wasm/ directory for language-specific SDKs (Rust,
// AssemblyScript) used to build plugins.
//
// [wazero]: https://wazero.io
package wasm
