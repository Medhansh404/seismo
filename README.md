# seismo

**`pprof` + Perfetto for AI Agents — Agent-Native & Human-Minimal Telemetry Profiler.**

`seismo` is a single-binary, Go-based telemetry profiler that turns massive, noisy LLM and autonomous-agent traces into compact, deterministic diagnostics for both debugging agents (via CLI and `stdio` MCP) and human engineers (via a local `127.0.0.1` Canvas/WebGL UI).

---

## Why seismo?

Modern AI agents generate telemetry that breaks traditional observability tools:

- **Noisy raw MCP/API dumps waste agent context tokens.** Handing a debugging agent raw JSON trace dumps from observability backends burns tens of thousands of tokens on unindexed payloads before the agent even locates the failing span.
- **Multi-day, 100k+ span long-horizon traces break Gantt charts.** Autonomous workflows spend 99% of wall-time in idle wait gaps and repeat tool loops hundreds of times, turning classic span waterfalls into unusable walls of vertical noise for both humans and agents.
- **Fragmented observability stacks.** Teams already run Langfuse, LangSmith, MLflow, or OpenTelemetry backends (Jaeger, Tempo, Phoenix) across Google ADK, Claude Agent SDK, OpenAI Agents SDK, LangChain, and CrewAI. Replacing existing instrumentation is a non-starter.

`seismo` connects read-only to your existing backends—or ingests OTLP directly—and profiles traces progressively using a **Header-First** store and **Multi-Scale Statistical Zoom**.

---

## Architecture Overview

```text
+---------------------------------------------------+     +-------------------------------------------------+
|      External Read-Only Pull Adapters             |     |           Local OTLP Receiver                   |
|  Langfuse | LangSmith | MLflow | OTel (Jaeger,    |     |  HTTP/Protobuf + gRPC (127.0.0.1)               |
|  Tempo, Phoenix, etc.)                            |     |  Google ADK, Claude Agent SDK, OpenAI Agents    |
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
   |         Dual CLI & stdio MCP            |               |  Embedded 127.0.0.1 Canvas/WebGL UI     |
   |  Bounded-token digests & progressive    |               |  Session-token protected, anti-DNS-     |
   |  zoom tools (`triage`, `profile`,       |               |  rebinding, 60fps dual-currency         |
   |  `episodes`, `graph`, `slice`, ...)     |               |  flamegraphs (Time <-> Tokens/Cost)     |
   +-----------------------------------------+               +-----------------------------------------+
```

---

## Multi-Scale Statistical Zoom

Instead of dumping raw spans, `seismo` profiles traces across four progressive zoom levels (shared across CLI, MCP, and UI):

| Zoom Level | View | What It Shows |
| :--- | :--- | :--- |
| **Zoom 0** | **Run MRI** | Wall-time vs. active-time with automatic idle-gap folding, synchronized statistical strips (token burn, context growth, error bursts, p95 latency drift, loop entropy), and auto-extracted anomaly bookmarks (`first_root_error`, `loop_window`, `token_cliff`, `p95_outlier`, `context_bloat`, `cache_miss_spike`). Bounded to `<= 300` tokens with zero raw prompt text. |
| **Zoom 1** | **Episodes & Compressed State Graph** | Automatic episode segmentation plus a weighted compressed state-transition graph collapsing repeated steps into edges with call counts, token/cost share, error rates, and p95 latency. |
| **Zoom 2** | **Narrowed Dual-Currency Flamegraph** | Scoped to a single episode or anomaly window; switches cleanly between **Time** and **Tokens/Cost** on the critical path. |
| **Zoom 3** | **Redacted Payload Slice** | On-demand, line/byte-bounded prompt and tool-output slice for culprit spans, with outbound secret and PII redaction enabled by default. |

---

## Security & PII Defaults

LLM traces routinely contain user prompts, RAG documents, tool outputs, and accidentally logged credentials. `seismo` treats trace telemetry as sensitive by default:

- **Loopback-only by default (`127.0.0.1`):** Local UI and OTLP listeners bind strictly to loopback and enforce `Host`/`Origin` validation plus a random per-session token to prevent DNS rebinding. Binding `0.0.0.0` is refused without explicit authentication flags.
- **Ephemeral RAM-first cache:** Trace headers live in memory by default with no unencrypted trace dumps written to disk (opt-in TTL disk cache uses `0600` permissions).
- **Zero-port `stdio` MCP default:** Agent integrations run over standard I/O with no open network port.
- **Default-on outbound redaction:** Zoom 3 payload slices automatically redact API keys, JWTs, Bearer tokens, emails, SSNs, and payment card numbers before returning data to an agent or terminal.
- **Read-only upstream API keys:** External adapters require only read-only scopes and never mutate upstream traces.
- **Private VPC deployment option:** A hardened, distroless Docker image option is planned for private team VPCs.

See [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Quickstart

Requires Go 1.25+ (Go standard library only).

```bash
# Run formatting, vet, tests, and build
make check

# Run race-enabled tests with coverage
make test-race

# Run Zoom 0 triage on a multi-day trace fixture
go run ./cmd/seismo triage --file testdata/traces/multiday_agent.jsonl

# Launch the loopback-only embedded Canvas profiler UI
go run ./cmd/seismo ui --file testdata/traces/multiday_agent.jsonl

# Run the Agent-Nativeness benchmark & ablation suite
go run ./cmd/seismo eval list --scenarios eval/scenarios
go run ./cmd/seismo eval run --scenarios eval/scenarios --mode offline
```

---

## Roadmap

- [x] **Phase 0 — OSS Bootstrap & Core Scaffold (Complete):** Repository governance, ADRs, Header-First domain model, outbound PII/secret redactor, CLI skeleton, and CI/build tooling.
- [x] **Phase 1 — Deterministic Profiler Engine (Complete):** Idle-gap folding, Run MRI (Zoom 0), Episode segmentation & Compressed State-Transition Graph (Zoom 1), anomaly bookmarking, hotspots, errors, diff, and span inspection.
- [x] **Phase 2 — Ingestion & Bounded Payload Slicing (Complete):** Local loopback-guarded OTLP/HTTP receiver, Header-First RAM-first store, read-only external pull adapters (Langfuse, LangSmith, MLflow, Tempo, ClickHouse), and default-redacted Zoom 3 payload slicing.
- [x] **Phase 3 — Dual CLI & `stdio` MCP Protocol (Complete):** Functional parity across CLI and token-budgeted `<1,000`-token `stdio` MCP tools (`triage`, `profile`, `hotspots`, `errors`, `episodes`, `graph`, `diff`, `span`, `slice`, `sql`).
- [x] **Phase 4 — Embedded Local UI & Hardened Container (Complete):** Single-binary `embed.FS` Canvas UI served on `127.0.0.1` with session-token + anti-DNS-rebinding guards, dual-currency flamegraphs (Time <-> Tokens/Cost), and hardened distroless VPC container image.
- [x] **Phase 5 — Agent-Nativeness Benchmark (`eval/`) (Complete):** Reproducible offline + live multi-provider (`openai`, `anthropic`, `gemini`) evaluation and ablation suite (`seismo eval`) comparing tokens-to-diagnosis, turns-to-diagnosis, schema overhead, root-cause accuracy, and Agent-Nativeness Score (`ANS`) against raw backend MCPs.

---

## Documentation & Governance

- **Architecture Decision Records:** [docs/adr/README.md](docs/adr/README.md)
- **Contributing Guide:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Security Policy:** [SECURITY.md](SECURITY.md)
- **Code of Conduct:** [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **License:** [Apache License 2.0](LICENSE)
