# ADR-0003: Multi-Scale Long-Horizon Trace Profiling (Header-First + Zoom 0–3)

- **Status**: Accepted
- **Date**: 2026-12-16

## Context

Early LLM applications executed short, single-turn or 3–5 step chains that fit comfortably in a traditional distributed-tracing Gantt chart. Modern autonomous agents—such as coding agents, research agents, and background workflow orchestrators—behave very differently:

- Runs span **hours to multiple days** and generate **10,000 to 100,000+ spans**.
- **99% of wall-clock time** is often spent in idle wait gaps (human-in-the-loop approvals, webhook callbacks, rate-limit backoffs, or scheduled wakeups), compressing actual LLM and tool execution into sub-pixel slivers on a linear time axis.
- Deeply nested, repetitive tool-calling loops produce unskimmable vertical span waterfalls where a human cannot spot the structural bottleneck and a debugging agent cannot fit the trace into its context window.
- Eagerly fetching and retaining full prompt, completion, and RAG/tool payloads for 10,000+ spans causes **multi-gigabyte memory blowups** in local tools/browsers and exhausts agent token budgets on the very first read.

Both **human engineers** and **debugging agents** need a profiling model that scales smoothly from a 3-day run overview down to a single culprit prompt diff without ever loading irrelevant payloads.

## Decision

### 1. Header-First Storage (~200 Bytes/Span) + Lazy Payload Blobs (`PayloadRef`)

`seismo` strictly separates lightweight structural metadata from heavy payload bodies in its canonical domain model (`internal/model/trace.go`):

- **`SpanHeader` (~200 bytes/span)**: Holds only the fields required for structural indexing, cost/token/latency aggregation, anomaly detection, and flamegraph rendering:
  - Identity & hierarchy: `SpanID`, `TraceID`, `ParentSpanID`, `Name`, `Kind` (`llm`, `tool`, `agent`, `workflow`, `retrieval`, `guardrail`, `wait`, `unknown`), `WorkflowNode`
  - Model & provider: `Model`, `Provider`
  - Timing: `StartTime`, `EndTime`, `TTFTMs`
  - Usage & economics: `TokenUsage` (`Input`, `Output`, `Reasoning`, `CachedInput`, `UncachedInput`), `CostUSD`
  - Health: `Status` (`ok`, `error`, `unset`), `ErrorSignature`
  - Compact `Attributes` and a lazy pointer **`PayloadRef`** (`Backend`, `TraceID`, `SpanID`, `InputBytes`, `OutputBytes`, `Loaded`)
- **Memory footprint**: At ~200 bytes per span, a 100,000-span run occupies ~20 MB in memory, allowing instant local indexing, SQL/statistical aggregation, and 60fps rendering.
- **Lazy Payload Dereferencing**: Raw prompt, completion, and tool-output blobs are **never** fetched during Zoom 0, Zoom 1, or Zoom 2. They are fetched on demand from the upstream connector or local OTLP store via `PayloadRef` only when a user or agent explicitly requests a Zoom 3 slice. An ephemeral RAM-only bounded LRU payload cache, singleflight request coalescing, and async lookahead prefetching accelerate repeated and neighboring reads without ever persisting payloads to disk ([ADR-0002](0002-security-and-pii-redaction-model.md)). Backends may implement an optional `BatchPayloadFetcher` push-down for multi-span reads, and local JSONL files use O(1) byte-offset indexing.
- **Lossless, Reliable Header Loading**: Long-horizon trace ingestion pairs fast concurrent fetching with lossless completeness—adapting, retrying, and checkpointing through slow or intermittently failing upstream backends (Langfuse, OTel, etc.) rather than failing early or silently truncating—and only surfaces an explicit partial/error state (never marking a load or cache complete) when the connected backend is genuinely down or unrecoverable.

### 2. Unified Zoom 0–3 Progressive Profiling Model

The Web UI, CLI, and MCP server share the exact same four-level progressive disclosure hierarchy:

#### Zoom 0 — Run MRI (`TraceSummary`)

A fixed-budget, birds-eye diagnostic summary of the entire run:

- **Wall-Time vs. Active-Time with Idle-Gap Folding**: Automatically detects and folds long periods of inactivity into structured `IdleGap` records (`Start`, `End`, `Duration`, `Reason`), presenting `WallDuration` alongside `ActiveDuration` so active bursts are immediately legible.
- **Workflow Shape Classification**: Classifies the run as `static_dag`, `dynamic_agent`, or `hybrid` (`WorkflowShape`) so downstream aggregations adapt to the agent's execution topology.
- **Synchronized Statistical Strips**: Time-aligned sparkline/strip views over folded active time tracking:
  - Token burn rate
  - Context-window growth
  - Error bursts
  - p95 latency drift
  - Loop entropy (repetition density)
- **Auto-Extracted `AnomalyBookmark`s**: Deterministic detectors automatically surface high-signal jump targets (`Kind`, `SpanID`, `EpisodeID`, `Timestamp`, `Summary`, `Severity`) for:
  - `first_root_error` — earliest causal failure before downstream cascades
  - `loop_window` — sustained repetitive tool/agent cycle
  - `token_cliff` — sudden step-function jump in token consumption
  - `p95_outlier` — severe latency or TTFT tail spike
  - `context_bloat` — monotonic prompt-size growth approaching context limits
  - `cache_miss_spike` — sharp drop in prompt-cache hit ratio

#### Zoom 1 — Episodes & Compressed State Graph (`Episode`, `StateEdge`)

Breaks a long-horizon run into navigable behavioral units:

- **Automatic `Episode` Segmentation**: Partitions active execution into ordered `Episode` segments (`ID`, `Index`, `Label`, `Start`, `End`, `ActiveDuration`, `SpanCount`, `Tokens`, `CostUSD`, `ErrorCount`) across idle-gap boundaries, phase transitions, or workflow milestones.
- **Weighted Compressed State-Transition Graph (`StateEdge`)**: Collapses thousands of repeated span invocations into a compact directed graph of state transitions (`From`, `To`, `Count`, `TotalTokens`, `TotalCostUSD`, `ErrorCount`, `P95DurationMs`). A 400-iteration retry loop becomes a single high-weight self-loop or 2-node cycle edge instead of 400 identical waterfall rows.

#### Zoom 2 — Narrowed Flamegraph & Critical Path

- A **60fps HTML5 Canvas/WebGL dual-currency flamegraph** scoped to a selected `Episode`, time window, or `AnomalyBookmark` neighborhood.
- Supports instant currency toggling between **Time** (duration / critical path) and **Tokens/Cost** (economic hotspots), alongside structural span inspection (`span` command/tool) without loading raw payloads.

#### Zoom 3 — Redacted Payload Slice

- Supports **bounded multi-span sliding-window & between-spans slicing**: either centered around a target span via `before`/`after` neighbors, or over an inclusive chronological range `[span_id .. to_span]`. Hard caps enforce span count (default `10`, max `25`) and total bytes (default `16KB`, max `256KB`) alongside line bounds.
- Defaults to **signal-first compact readable rendering** in both CLI and MCP (thinking/reasoning, input with system-prompt deduplication, output/tool-calls, error, and metadata) to avoid noisy escaped JSON-in-JSON; structured JSON remains opt-in.
- Performs **bounded recursive extraction** inside unknown span schemas (iterative walk over nested JSON, attributes, metadata, and events; max depth `8` / `256` nodes) plus **priority-ordered child-span descent** (default depth `3`, guided by header `PayloadRef` byte hints and error status) when a wrapper span is empty.
- Reuses an **ephemeral RAM-only bounded LRU payload cache** with singleflight coalescing, async lookahead prefetching, optional `BatchPayloadFetcher` push-down, O(1) JSONL byte-offset indexing, and per-call latency tracking. Payloads are never persisted to disk and always pass through the default-on outbound PII/secret redactor ([ADR-0002](0002-security-and-pii-redaction-model.md)).

## Alternatives Considered

- **Traditional DOM-based Gantt / Span Waterfall**: Rejected. DOM rendering stalls above ~2,000–5,000 nodes, linear wall-clock axes collapse active work in multi-day runs, and flat span trees obscure repeated loops.
- **Eager Full-Payload Ingestion into Local SQLite/DuckDB**: Rejected. Downloading gigabytes of raw prompt/RAG payloads before showing a summary introduces unacceptable startup latency, wastes upstream API quota, and violates our ephemeral-by-default security posture ([ADR-0002](0002-security-and-pii-redaction-model.md)).
- **Separate Data Models for UI vs. Agent MCP**: Rejected. Maintaining one model for human visualizations and another for agent tools causes drift; unifying both on Zoom 0–3 ensures a human and an agent debugging the same run see identical episodes, bookmarks, and state edges.

## Consequences

- **Positive**:
  - Multi-day, 100k-span runs open in milliseconds with predictable ~20 MB header memory.
  - Idle-gap folding and `AnomalyBookmark`s eliminate manual scrolling to find where a run went wrong.
  - Compressed state graphs make agent loops and cost-dominant transitions immediately obvious to both humans and LLMs.
  - Dual-currency flamegraphs unify latency profiling and token/cost profiling in a single mental model.
  - Bounded multi-span Zoom 3 slices with compact rendering, RAM-only LRU caching, and child-span descent cut redundant fetches and avoid noisy JSON-in-JSON while keeping payloads ephemeral.
- **Negative / Trade-offs**:
  - Analytical queries over raw prompt *text* (e.g., full-text regex search across all 100k prompts) cannot run locally without fetching payloads.
  - Heuristic thresholds for `IdleGap`, `Episode` segmentation, and `AnomalyBookmark` detectors require careful tuning across diverse agent workloads.
- **Mitigations**:
  - Keep `ErrorSignature`, `WorkflowNode`, `TokenUsage`, and key structural attributes in `SpanHeader` so 95%+ of root-cause triage requires zero payload fetches.
  - Validate anomaly detector precision and recall against the reproducible benchmark corpus in `eval/` ([ADR-0004](0004-agent-nativeness-protocol-and-benchmark.md)).
