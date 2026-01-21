// Package hedging implements request hedging for reducing tail latency.
// It sends duplicate requests to multiple backends and uses the first
// successful response, cancelling the remaining in-flight requests.
package hedging
