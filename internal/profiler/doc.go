// Package profiler will implement the Phase 2 deterministic multi-scale
// profiling engine for seismo (ADR-003).
//
// Planned capabilities:
//   - Zoom 0 Run MRI generation with automatic idle-gap folding
//   - Deterministic anomaly extraction (first root error, loop windows, token cliffs,
//     p95 latency outliers, context bloat, cache-miss spikes)
//   - Zoom 1 episode segmentation and weighted compressed state-transition graphs
//   - Zoom 2 narrowed dual-currency flamegraph and critical-path aggregation
package profiler
