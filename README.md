# seismo

**AI Agent & LLM Telemetry Profiler (`pprof` + Perfetto for AI Agents)**

[![CI](https://github.com/Medhansh404/seismo/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/Medhansh404/seismo/actions/workflows/ci.yml)
[![Go 1.25+](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Zero External Deps](https://img.shields.io/badge/Dependencies-0%20external-brightgreen)](go.mod)
[![Discussions](https://img.shields.io/badge/Community-Discussions-purple?logo=github)](https://github.com/Medhansh404/seismo/discussions)
[![Issues](https://img.shields.io/github/issues/Medhansh404/seismo)](https://github.com/Medhansh404/seismo/issues)

`seismo` is a single-binary, zero-dependency Go telemetry profiler that turns noisy, long-horizon multi-day AI agent and LLM traces from **Langfuse**, **LangSmith**, **MLflow**, **ClickHouse**, **Tempo**, and **OpenTelemetry** into compact, deterministic diagnostics. It gives debugging agents a `<1,000`-token `stdio` MCP server and CLI, and gives human engineers a fast, loopback-only 60fps Canvas2D UI — with zero instrumentation migration.

> [!NOTE]
> **Active Pilot (`develop`):** `seismo` is currently in pilot testing against real production and multi-day agent traces before cutting `v0.1.0` on `main`. Have an idea, a messy trace pattern, a backend request, or friction to report? Share it in [GitHub Discussions](https://github.com/Medhansh404/seismo/discussions) or [open an issue](https://github.com/Medhansh404/seismo/issues/new/choose).

---

## Why seismo?

Modern AI agents generate telemetry that breaks traditional observability tools:

- **Noisy raw MCP/API dumps waste agent context tokens.** Handing a debugging agent raw JSON trace dumps from observability backends burns tens of thousands of tokens on unindexed payloads before the agent even locates the failing span.
- **Multi-day, 50k–100k+ span long-horizon traces break Gantt charts.** Autonomous workflows spend 99% of wall-time in idle wait gaps and repeat tool loops hundreds of times, turning classic span waterfalls into unusable walls of vertical noise for both humans and agents.
- **Fragmented observability stacks.** Teams already run Langfuse, LangSmith, MLflow, ClickHouse, or OpenTelemetry backends (Jaeger, Tempo, Phoenix) across Google ADK, Claude Agent SDK, OpenAI Agents SDK, LangChain, and CrewAI. Replacing existing instrumentation is a non-starter.

`seismo` connects read-only to your existing backends—or ingests OTLP directly—and profiles traces progressively using a **Header-First** store and **Multi-Scale Statistical Zoom**.

---

## Architecture Overview

```text
+---------------------------------------------------+     +-------------------------------------------------+
|      External Read-Only Pull Adapters             |     |           Local OTLP Receiver                   |
|  Langfuse | LangSmith | MLflow | Tempo |          |     |  OTLP/HTTP JSON (127.0.0.1:4318)                |
|  ClickHouse                                       |     |  Google ADK, Claude Agent SDK, OpenAI Agents    |
+-------------------------+-------------------------+     |  SDK, LangChain, CrewAI                         |
                          |                               +------------------------+------------------------+
                          +---------------------------+----------------------------+
                                                      v
                       +-------------------------------------------------------------+
                       |   Header-First Store & Deterministic Profiler Engine        |
                       |   - ~200B/span structural headers (RAM-first cache)         |
                       |   - Lazy PayloadRef fetch + default-on PII/secret redactor  |
                       |   - Idle-gap folding, episodes, state graph, anomaly index  |
                       +------------------------------+------------------------------+
                                                      |
                        +-----------------------------+-----------------------------+
                        v                                                           v
   +-----------------------------------------+               +-----------------------------------------+
   |         Dual CLI & stdio MCP            |               |   Embedded 127.0.0.1 Canvas2D UI        |
   |  <1,000-token schema, 10 parity tools   |               |  Session-token protected, anti-DNS-     |
   |  (`triage`, `profile`, `hotspots`,      |               |  rebinding, 60fps dual-currency         |
   |   `episodes`, `graph`, `slice`, `sql`)  |               |  flamegraphs, context flow & SQL tab    |
   +-----------------------------------------+               +-----------------------------------------+
```

---

## Supported Backends & Agent Frameworks

| Category | Supported Integrations | Mode |
| :--- | :--- | :--- |
| **LLM Observability** | **Langfuse** (Cloud & Self-Hosted), **LangSmith**, **MLflow** | Read-only REST pull (`--backend`) |
| **OTel & Analytics Stores** | **Grafana Tempo**, **ClickHouse** | Read-only HTTP pull (`--backend`) |
| **Direct Ingestion** | **OpenTelemetry** (`OTLP/HTTP`), local JSONL traces | Loopback receiver (`seismo ingest otlp`) or `--file` |
| **Agent Frameworks & SDKs** | **Google ADK**, **Claude Agent SDK**, **OpenAI Agents SDK**, **LangChain**, **CrewAI** | Via your existing backend or local OTLP |

---

## Quickstart

Requires Go 1.25+ (Go standard library only — zero external Go or Node dependencies).

### 1. Install

```bash
# Install directly from develop
go install github.com/Medhansh404/seismo/cmd/seismo@develop

# Or clone and build locally
git clone -b develop https://github.com/Medhansh404/seismo.git
cd seismo
make build   # produces ./bin/seismo
make bench   # runs profiler & ingest benchmarks with allocation stats
```

### 2. Try It on the Included Multi-Day Trace Fixture

```bash
# Compact Zoom 0 triage (<= 300 tokens, zero raw prompt dumps)
./bin/seismo triage --file testdata/traces/multiday_agent.jsonl

# Launch the loopback-only 60fps Canvas2D UI (flamegraph, context flow tree, state graph, SQL)
./bin/seismo ui --file testdata/traces/multiday_agent.jsonl
```

### 3. Connect to Remote Langfuse (Read-Only)

`seismo` only issues read-only `GET` requests against Langfuse's public API and never modifies upstream traces.

```bash
export LANGFUSE_BASE_URL="https://cloud.langfuse.com"   # or your self-hosted Langfuse URL
export LANGFUSE_PUBLIC_KEY="<your-langfuse-public-key>"
export LANGFUSE_SECRET_KEY="<your-langfuse-secret-key>"

# Open the local profiler UI directly on a Langfuse trace (headers in RAM, lazy redacted payloads)
seismo ui --backend langfuse --trace <trace-id>

# Run instant Zoom 0 triage in the terminal
seismo ingest pull --backend langfuse --trace <trace-id> --triage

# Fetch a bounded, PII-redacted compact slice for one culprit span (or use --json)
seismo slice --backend langfuse --trace <trace-id> --id <span-id>

# Slice a window around an error (3 spans before and after) or between two errors
seismo slice --backend langfuse --trace <trace-id> --id <err> --around 3
seismo slice --backend langfuse --trace <trace-id> --id <err1> --to-id <err2>
```

*(LangSmith, MLflow, Tempo, and ClickHouse work the same way via `--backend langsmith|mlflow|tempo|clickhouse`.)*

### 4. Connect to Any AI Coding Agent (`stdio` MCP Server)

Add `seismo mcp` to your MCP client configuration (Claude Code, Cursor, Antigravity, etc.):

```json
{
  "mcpServers": {
    "seismo": {
      "command": "/absolute/path/to/seismo",
      "args": ["mcp"],
      "env": {
        "LANGFUSE_BASE_URL": "https://cloud.langfuse.com",
        "LANGFUSE_PUBLIC_KEY": "<your-langfuse-public-key>",
        "LANGFUSE_SECRET_KEY": "<your-langfuse-secret-key>"
      }
    }
  }
}
```

Then ask your agent to *"triage Langfuse trace `<trace-id>` using seismo"* — it caches trace headers in memory across follow-up calls (`hotspots`, `errors`, `graph`, `span`, `slice`, `sql`) while keeping total MCP tool schema overhead under 1,000 tokens.

### 5. CLI & MCP Command Reference

All 10 analytical commands share 1:1 parity between CLI and `stdio` MCP:

| Command | Purpose |
| :--- | :--- |
| `triage` | Compact Zoom 0 Run MRI digest (`<= 300` tokens): active vs. wall time, idle gaps, top anomalies |
| `profile` | Full breakdown by model, span kind, node, critical path, and state graph |
| `hotspots` | Top spans/nodes ranked by `tokens`, `cost`, `duration`, `p95`, `cache_misses`, or `errors` |
| `errors` | Deduplicated error groups with counts and earliest root-cause attribution |
| `episodes` | Active execution bursts segmented across folded idle gaps |
| `graph` | Compressed state-transition graph showing loops, token share, cost, and error edges |
| `diff` | Structural and economic regression diff between `base` and `head` traces |
| `span` | Zoom 2 metadata, self-time, self-tokens, and parent/child links for one span (no payload) |
| `slice` | Zoom 3 bounded, default-redacted compact payload slice for one span, `--around` window, or `--to-id` range (`--json` opt-in) |
| `sql` | Read-only `SELECT` SQL over the 21-column `spans` metadata table |

Additional operational commands: `seismo ingest <pull|otlp>`, `seismo mcp`, `seismo ui`, `seismo analytics <status|enable|disable|show|export|clear>`, and `seismo report [--last-crash] [--out <file>] [--note <text>] [--json] | clear`.

---

## Multi-Scale Statistical Zoom

Instead of dumping raw spans, `seismo` profiles traces across four progressive zoom levels (shared across CLI, MCP, and UI):

| Zoom Level | View | What It Shows |
| :--- | :--- | :--- |
| **Zoom 0** | **Run MRI** | Wall-time vs. active-time with automatic idle-gap folding, synchronized statistical strips (token burn, context growth, error bursts, p95 latency drift, loop entropy), and auto-extracted anomaly bookmarks (`first_root_error`, `loop_window`, `token_cliff`, `p95_outlier`, `context_bloat`, `cache_miss_spike`). Bounded to `<= 300` tokens with zero raw prompt text. |
| **Zoom 1** | **Episodes & Compressed State Graph** | Automatic episode segmentation plus a weighted compressed state-transition graph collapsing repeated steps into edges with call counts, token/cost share, error rates, and p95 latency. |
| **Zoom 2** | **Narrowed Dual-Currency Flamegraph & Context Flow** | Scoped to a single episode or anomaly window; switches cleanly between **Time** and **Tokens/Cost** on the critical path alongside a chronological Context Flow Tree. |
| **Zoom 3** | **Redacted Payload Slice** | On-demand, line-, span-, and byte-bounded compact readable slice around or between culprit spans (`--around`, `--to-id`, `--json` opt-in), with recursive extraction, child-span descent, RAM-only LRU caching, and default-on secret/PII redaction. |

---

## Security & PII Defaults

LLM traces routinely contain user prompts, RAG documents, tool outputs, and accidentally logged credentials. `seismo` treats trace telemetry as sensitive by default:

- **Loopback-only by default (`127.0.0.1`):** Local UI and OTLP listeners bind strictly to loopback and enforce `Host`/`Origin` validation plus a random per-session token to prevent DNS rebinding. Binding `0.0.0.0` is refused without explicit authentication flags.
- **Ephemeral RAM-first cache:** Trace headers live in memory by default with no unencrypted trace dumps written to disk.
- **Zero-port `stdio` MCP default:** Agent integrations run over standard I/O with no open network port.
- **Default-on outbound redaction:** Zoom 3 payload slices automatically redact API keys, JWTs, Bearer tokens, emails, SSNs, and payment card numbers before returning data to an agent or terminal.
- **Read-only upstream API keys:** External adapters require only read-only scopes and never mutate upstream traces.
- **Hardened distroless container:** Includes a minimal distroless [Dockerfile](Dockerfile) for private team VPC deployments.
- **Local-only tool analytics:** `seismo analytics` records allowlist-only CLI/MCP tool usage locally with zero background network calls, zero trace/user/agent identity, and opt-out/deletion via `DO_NOT_TRACK=1`, `SEISMO_NO_ANALYTICS=1`, `seismo analytics disable`, or `seismo analytics clear`.
- **Sanitized crash & issue reporting:** `seismo report` builds secret-redacted, path-stripped diagnostic bundles and pre-filled GitHub issue URLs strictly on explicit user action with zero automatic transmission.

See [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Roadmap

- [x] **Phase 0 — OSS Bootstrap & Core Scaffold:** Repository governance, ADRs, Header-First domain model, outbound PII/secret redactor, CLI skeleton, and CI/build tooling.
- [x] **Phase 1 — Deterministic Profiler Engine:** Idle-gap folding, Run MRI (Zoom 0), Episode segmentation & Compressed State-Transition Graph (Zoom 1), anomaly bookmarking, hotspots, errors, diff, and span inspection.
- [x] **Phase 2 — Ingestion & Bounded Payload Slicing:** Loopback-guarded OTLP/HTTP receiver, Header-First RAM-first store, read-only external pull adapters (Langfuse, LangSmith, MLflow, Tempo, ClickHouse), and default-redacted Zoom 3 payload slicing.
- [x] **Phase 3 — Dual CLI & `stdio` MCP Protocol:** 1:1 parity across CLI and `<1,000`-token `stdio` MCP tools (`triage`, `profile`, `hotspots`, `errors`, `episodes`, `graph`, `diff`, `span`, `slice`, `sql`).
- [x] **Phase 4 — Embedded Local UI & Scalability:** Single-binary `embed.FS` 60fps Canvas2D UI on `127.0.0.1` with session-token + anti-DNS-rebinding guards, dual-currency flamegraphs, chronological Context Flow Tree, and 50k–100k+ span LOD decimation.
- [ ] **Phase 5 — Agent-Nativeness Benchmark (`eval/`):** *(In progress)* Reproducible offline + live multi-provider evaluation and ablation suite comparing tokens-to-diagnosis, turns-to-diagnosis, schema overhead, and root-cause accuracy against raw backend MCPs.

---

## Feedback, Ideas & Contributing

We're actively shaping `seismo` based on real-world agent debugging workflows:

- **Ideas, feature discussions & pilot feedback:** [GitHub Discussions](https://github.com/Medhansh404/seismo/discussions)
- **Bug reports & feature requests:** [GitHub Issues](https://github.com/Medhansh404/seismo/issues/new/choose)
- **Architecture Decision Records:** [docs/adr/README.md](docs/adr/README.md)
- **Contributing Guide:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Security Policy:** [SECURITY.md](SECURITY.md)
- **Code of Conduct:** [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **License:** [Apache License 2.0](LICENSE)
