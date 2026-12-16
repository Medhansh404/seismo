// Package profiler implements the Phase 1 deterministic multi-day profiling
// engine for seismo (ADR-0003 & ADR-0004).
//
// Key capabilities:
//   - Header-First trace loading (JSONL, JSON array, and wrapped JSON) with O(1)
//     span and parent-child indexing.
//   - Zoom 0 Run MRI generation (Triage, FormatTriageCompact) with automatic
//     idle-gap folding, folded-active-time MRI strips, workflow-shape
//     classification, and strict <=300-token compact summaries.
//   - Deterministic extraction of all 6 ADR-0003 anomalies: first_root_error,
//     loop_window, token_cliff, p95_outlier, context_bloat, and cache_miss_spike.
//   - Zoom 1 episode segmentation, weighted compressed state-transition graphs,
//     breakdown tables (by model, kind, node), hotspot ranking, causal error
//     deduplication, and trace-to-trace regression diffs.
//   - Zoom 2 critical-path analysis, narrowed dual-currency flamegraphs, and
//     payload-free structural span inspection.
package profiler
