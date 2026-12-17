# `seismo` Agent-Nativeness Evaluation & Ablation Harness

> **Status:** Implemented in **Phase 5** (see [ADR-004](../docs/adr/0004-agent-nativeness-protocol-and-benchmark.md) and the [Baseline Ablation Scorecard](reports/baseline_ablation.md)).

This directory houses the reproducible benchmark suite and ablation harness used to measure how effectively debugging agents diagnose real-world agent failures using `seismo` compared against raw observability backend APIs and MCP servers.

## Directory Structure

```text
eval/
├── README.md        # Harness overview, corpus taxonomy, CLI usage, and metrics (this file)
├── corpus/          # Synthetic multi-scale trace fixtures across 5 fault archetypes (JSONL)
├── scenarios/       # Ground-truth fault specifications and grading rubrics (JSON)
└── reports/         # Generated ablation scorecards (Markdown + JSON)
    └── baseline_ablation.md
```

## Quickstart Commands

```bash
# List all benchmark scenarios and ground-truth rubrics
seismo eval list --scenarios eval/scenarios
seismo eval list --scenarios eval/scenarios --json

# Run the deterministic offline ablation suite across all 5 configs and 3 agent tiers
seismo eval run --scenarios eval/scenarios --mode offline \
  --out-md eval/reports/baseline_ablation.md \
  --out-json eval/reports/baseline_ablation.json

# Run a targeted offline subset as JSON
seismo eval run --scenarios eval/scenarios --mode offline \
  --configs raw_backend_mcp,seismo_full_redacted \
  --profiles legacy_small,frontier \
  --json

# Run live LLM evaluations (reads OPENAI_API_KEY, ANTHROPIC_API_KEY, or GEMINI_API_KEY)
seismo eval run --scenarios eval/scenarios --mode live --provider openai --model gpt-4o
seismo eval run --scenarios eval/scenarios --mode live --provider anthropic --model claude-sonnet-4-20250514
seismo eval run --scenarios eval/scenarios --mode live --provider gemini --model gemini-2.5-pro
```

## Benchmark Corpus Categories

1. **Deep Tool Loops** (`deep_tool_loop`) — Repetitive tool-call cycles burning tokens across dozens of iterations without converging.
2. **Silent Tool Failures** (`silent_tool_failure`) — HTTP 200 / `status=ok` tool responses whose payloads contain soft errors that derail downstream reasoning.
3. **Cache-Busting Prompts** (`cache_busting_prompt`) — Dynamic prefix mutations causing prompt-cache hit ratio collapses and unexpected cost spikes.
4. **P95 Latency Outliers** (`p95_latency_outlier`) — Tail-latency stalls buried inside otherwise healthy multi-agent fan-outs.
5. **Multi-Day Idle + Spike Runs** (`multiday_idle_spike`) — Long-horizon autonomous traces dominated by idle wait gaps punctuated by short error bursts.

## Ablation Matrix (5 Tool Configurations)

Each scenario is evaluated across model tiers (`legacy_small`, `mid_tier`, `frontier` in offline mode, or any live provider/model) under five controlled tool configurations:

1. **`raw_backend_mcp`** — Baseline simulating an unfiltered upstream observability CRUD MCP (~2,600–3,200 schema tokens, returning full raw span JSON including payloads).
2. **`seismo_triage_only`** — `seismo` Zoom 0 Run MRI summary + anomaly bookmarks only (`<= 300` tokens, no drill-down tools).
3. **`seismo_no_bookmarks`** — All 10 `seismo` progressive-zoom tools with Zoom 0 anomaly bookmarks stripped, measuring the turn/token value of deterministic bookmarking.
4. **`seismo_full_redacted`** — Full `seismo` progressive zoom (Zoom 0 → 3) with default-on outbound PII/secret redaction enabled on `slice`.
5. **`seismo_full_unredacted`** — Full `seismo` progressive zoom with `no_redact=true` on `slice`, verifying that default redaction preserves root-cause accuracy.

## Core Metrics & Agent-Nativeness Score (`ANS`)

| Metric | Definition | Target Direction |
| --- | --- | --- |
| **Root-Cause Accuracy** | Rubric score: `0.50` exact culprit span match + `0.30` failure mode match + `0.20` required keyword coverage. | Higher is better |
| **Tokens-to-Diagnosis** | Total prompt + tool-result tokens consumed before identifying the root cause. | Lower is better |
| **Turns-to-Diagnosis** | Number of agent reasoning/tool round-trips required to isolate the culprit span. | Lower is better |
| **Wall-Time-to-Diagnosis** | End-to-end elapsed time from triage start to verified diagnosis. | Lower is better |
| **Schema Overhead** | Static token footprint of MCP tool definitions (`< 1,000` tokens target). | Lower is better |
| **Agent-Nativeness Score (`ANS`)** | Composite `0–100` score: `55*accuracy + 25*tokenEfficiency + 10*turnEfficiency + 10*schemaScore` (clamped to `[0, 100]`). | Higher is better |

See [reports/baseline_ablation.md](reports/baseline_ablation.md) for the latest reproducible baseline ablation results.
