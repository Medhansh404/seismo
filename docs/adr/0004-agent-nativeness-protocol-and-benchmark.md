# ADR-0004: Agent-Nativeness Protocol, Token Budgets, and Evaluation Suite

- **Status**: Accepted
- **Date**: 2026-12-16

## Context

Coding and debugging agents (such as Claude Code, Codex, Cursor, and Antigravity) are primary users of `seismo` alongside human engineers. However, most existing observability MCP servers are thin wrappers over raw backend APIs (`get_trace`, `list_spans`) that dump raw JSON span arrays and full prompt/tool payloads directly into the debugging agent's context window.

This naive approach fails in practice:

1. **Schema bloat**: Verbose MCP tool schemas consume thousands of tokens on every turn before the agent even calls a tool.
2. **Context poisoning**: A single raw trace fetch on a 500-span agent run can inject 50k–200k tokens of raw prompts and repetitive JSON into the context window, degrading reasoning quality and inflating debugging cost.
3. **Unverified claims**: Without an objective benchmark, "agent-friendly observability" remains a marketing claim rather than a measurable engineering property.

## Decision

### 1. Dual CLI + MCP Functional Parity

Every profiling capability in `seismo` is exposed with **1:1 functional parity** across both the CLI (`seismo <cmd>` with human-readable and `--json` output) and the `stdio` MCP server (`seismo mcp`), backed by the same `internal/profiler` engine:

| Primitive | Zoom Level | Purpose |
| --- | --- | --- |
| `triage` | Zoom 0 | Run MRI: wall vs. active time, folded `IdleGap`s, `WorkflowShape`, and auto-extracted `AnomalyBookmark`s. |
| `profile` | Zoom 0–1 | Aggregated cost, token, cache-hit, and latency breakdown by model, provider, tool, or workflow node. |
| `hotspots` | Zoom 1 | Ranked top offenders by token burn, cost, duration, p95 latency, or cache misses. |
| `errors` | Zoom 1 | Deduplicated `ErrorSignature` groups with counts, first occurrence, and causal chains. |
| `episodes` | Zoom 1 | Ordered list of `Episode` segments with active duration, span count, tokens, cost, and error counts. |
| `graph` | Zoom 1 | Compressed weighted state-transition graph (`StateEdge`) collapsing loops and repeated transitions. |
| `diff` | Zoom 0–1 | Structural regression diff between two runs or episodes (tokens, cost, p95 latency, cache hit ratio, state-graph deltas). |
| `span` | Zoom 2 | Structural `SpanHeader` detail and parent/child/sibling neighborhood for a target span (no raw payload). |
| `slice` | Zoom 3 | Compact readable (or `format=json`), bounded, PII/secret-redacted payload slice for one span, a `before`/`after` window, or a `[span_id .. to_span]` range (`max_spans`, `depth`) with recursive extraction and child descent via lazy `PayloadRef`. |
| `sql` | Zoom 1–2 | Read-only analytical SQL query over `SpanHeader` metadata tables without loading raw payload blobs. |

Maintaining parity ensures that coding agents operating in shell-only environments (CLI) and MCP-enabled environments get identical progressive-disclosure ergonomics, token efficiency, and redaction guarantees.

### 2. Strict Token-Efficiency Budgets

Token efficiency is treated as a hard architectural invariant, enforced by automated tests:

- **MCP Tool Schema Budget (`< 1,000` tokens total)**: The combined token count of all `seismo` MCP tool names, descriptions, and JSON Schema parameter definitions MUST stay strictly under **1,000 tokens**. Descriptions are terse, unambiguous, and avoid redundant prose.
- **Zoom 0 Digest Budget (`<= 300` tokens, zero raw prompt text)**: The `triage` output MUST fit within **300 tokens** and contain **zero** raw prompt, completion, or tool-body text. It provides only structural metrics, idle-gap summaries, episode counts, and `AnomalyBookmark` pointers so the agent can decide which Zoom 1/2/3 tool to call next.
- **Bounded Zoom 3 Slices**: `slice` defaults to compact readable output (`format=json` opt-in) to avoid escaped JSON-in-JSON overhead, supports multi-span window/range slicing (`to_span`, `before`, `after`, `max_spans`, `depth`) with recursive extraction and priority-ordered child-span descent, and enforces explicit line, span-count, and total-byte caps so a misbehaving payload can never flood an agent's context window. Per-call latency and token footprint are benchmarked alongside the `< 1,000`-token 10-tool MCP schema budget.

### 3. Reproducible Agent-Nativeness Evaluation & Ablation Suite (`eval/`)

`seismo` includes a versioned, reproducible evaluation and ablation suite under `eval/` to empirically verify that progressive profiling outperforms raw backend MCPs:

- **Benchmark Corpus**: Synthetic and anonymized realistic traces covering five canonical long-horizon failure archetypes:
  1. **Deep tool loops**: Runaway retry or reflection cycles inflating token burn.
  2. **Silent tool failures**: Tool spans returning `status=ok` / HTTP 200 while hiding error messages or empty payloads in the body.
  3. **Cache-busting prompts**: Subtle dynamic prefixes (e.g., timestamps or shuffled keys) collapsing prompt-cache hit ratios.
  4. **p95 latency outliers**: Intermittent tail-latency and TTFT regressions hidden inside otherwise healthy runs.
  5. **Multi-day idle+spike runs**: Long-horizon runs with hours of idle wait gaps punctuated by acute token or error spikes.
- **Core Metrics**:
  - **Tokens-to-diagnosis**: Total input + output tokens consumed by the debugging agent to identify the root cause.
  - **Turns-to-diagnosis**: Number of tool-call round-trips required.
  - **Wall-time-to-diagnosis**: End-to-end latency to reach a verified answer.
  - **Root-cause accuracy**: Exact match of culprit span/episode and failure mechanism against a deterministic ground-truth rubric.
- **Cross-Model & Ablation Matrix**:
  - Evaluated across both **older/smaller models** and **frontier LLMs** to verify that `seismo`'s structured Zoom 0–3 guidance lifts weaker models rather than relying solely on frontier reasoning.
  - Compares **raw backend MCPs** (baseline) against **full `seismo`**, plus targeted ablations (e.g., disabling Zoom 0 `AnomalyBookmark`s, disabling `StateEdge` graph compression, or removing `slice` bounds) to quantify each component's contribution.

## Alternatives Considered

- **MCP-only interface (no CLI parity)**: Rejected. Many coding agents and CI pipelines prefer shell CLI execution over MCP, and human engineers rely on the CLI for quick terminal triage and scripting.
- **Single mega-tool (`query_trace`) with free-form natural language input**: Rejected. Free-form wrappers obscure progressive disclosure, encourage unbounded responses, and make deterministic caching and ablation testing harder.
- **Ad-hoc manual demos instead of a formal `eval/` suite**: Rejected. Without a repeatable benchmark corpus and token-budget tests, schema bloat and noisy outputs inevitably creep in over time.

## Consequences

- **Positive**:
  - Coding agents diagnose long-horizon trace failures in a fraction of the tokens and turns required by raw observability MCPs.
  - Hard token budgets (`< 1,000` schema tokens, `<= 300` Zoom 0 tokens) prevent context-window bloat from regressing across releases.
  - The `eval/` harness provides transparent, reproducible proof of value across model tiers.
- **Negative / Trade-offs**:
  - Keeping all 10 MCP tool definitions under 1,000 total tokens requires disciplined schema design and concise parameter naming.
  - Maintaining parity between CLI flags and MCP tool parameters adds a small amount of boilerplate whenever new profiling capabilities are introduced.
- **Mitigations**:
  - Generate or validate CLI and MCP parameter schemas from shared Go request structs in `internal/profiler`.
  - Run automated schema-token and Zoom-0-digest budget checks in CI alongside the `eval/` suite.
