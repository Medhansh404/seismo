# `seismo` Agent-Nativeness Evaluation & Ablation Harness

> **Status:** Planned for **Phase 5** (see [ADR-004](../docs/adr/0004-agent-nativeness-protocol-and-benchmark.md)).

This directory will house the reproducible benchmark suite and ablation harness used to measure how effectively debugging agents diagnose real-world agent failures using `seismo` compared against raw observability backend APIs and MCP servers.

## Planned Directory Structure

```text
eval/
├── README.md        # Harness overview, corpus taxonomy, and metrics (this file)
├── corpus/          # Synthetic & anonymized multi-scale trace fixtures (JSONL/OTLP)
├── scenarios/       # Ground-truth fault specifications and grading rubrics
├── runners/         # Headless evaluation drivers (raw MCP vs seismo CLI/MCP)
└── reports/         # Aggregated comparison tables and ablation artifacts
```

## Benchmark Corpus Categories

1. **Deep Tool Loops** — Repetitive tool-call cycles burning tokens across dozens of iterations without converging.
2. **Silent Tool Failures** — HTTP 200 / `status=ok` tool responses whose payloads contain soft errors that derail downstream reasoning.
3. **Cache-Busting Prompts** — Dynamic prefix mutations causing prompt-cache hit ratio collapses and unexpected cost spikes.
4. **P95 Latency Outliers** — Tail-latency stalls buried inside otherwise healthy multi-agent fan-outs.
5. **Multi-Day Idle + Spike Runs** — Long-horizon autonomous traces (10k–100k+ spans) dominated by idle wait gaps punctuated by short error bursts.

## Core Metrics

| Metric | Definition | Target Direction |
| --- | --- | --- |
| **Tokens-to-Diagnosis** | Total prompt + tool-result tokens consumed before identifying the root cause. | Lower is better |
| **Turns-to-Diagnosis** | Number of agent reasoning/tool round-trips required to isolate the culprit span. | Lower is better |
| **Wall-Time-to-Diagnosis** | End-to-end elapsed time from triage start to verified diagnosis. | Lower is better |
| **Root-Cause Accuracy** | Exact-match / rubric-verified identification of culprit span, failure mode, and fix. | Higher is better |
| **Schema Overhead** | Static token footprint of MCP tool definitions (`<1,000` tokens target). | Lower is better |

## Ablation Matrix

Each scenario is evaluated across both older and frontier LLMs under controlled tool configurations:

- **Baseline (Raw Backend MCP/API):** Unfiltered trace/span dumps directly from upstream observability backends.
- **`seismo` Zoom 0 Only:** Run MRI summary + anomaly bookmarks without drill-down.
- **`seismo` Full Progressive Zoom (Zoom 0 → 3):** MRI triage, episode/state-graph compression, narrowed flamegraph, and redacted payload slices.
- **No-Redaction vs Default-Redacted Slices:** Verifies that default-on PII/secret redaction preserves diagnostic accuracy.
