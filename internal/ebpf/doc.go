// Package ebpf provides eBPF-based acceleration for the Lattice proxy.
// It enables kernel-level load balancing, packet filtering, and metrics
// collection on Linux 4.15+ systems.
//
// EXPERIMENTAL: This package is experimental and its API may change.
// eBPF acceleration requires Linux with kernel ≥5.7. On other platforms,
// operations are simulated and have no performance effect.
package ebpf
