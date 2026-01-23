// Package autopilot implements ML-driven auto-tuning of service mesh configuration.
//
// Auto-Pilot continuously monitors traffic patterns and performance metrics,
// then automatically adjusts routing weights, circuit breaker thresholds,
// and retry policies to optimize mesh behavior.
//
// Key components:
//   - Engine: Orchestrates the auto-tuning loop
//   - MetricsCollector: Gathers real-time performance signals
//   - Optimizer: Applies optimization algorithms to configuration
//   - Recommender: Generates and validates configuration changes
package autopilot
