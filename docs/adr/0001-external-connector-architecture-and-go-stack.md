# ADR-0001: External Connector Architecture and Go Core Stack

- **Status**: Accepted
- **Date**: 2026-12-16

## Context

Engineering teams building LLM agents already run established observability backends—such as Langfuse, LangSmith, MLflow, Jaeger, Grafana Tempo, and Arize Phoenix—or emit OpenTelemetry (OTel) GenAI traces from diverse agent frameworks including Google ADK, Claude Agent SDK, OpenAI Agents SDK, LangChain, and CrewAI.

A new trace profiler faces two structural risks at adoption time:

1. **Instrumentation friction and SDK sprawl**: Asking teams to migrate off their existing telemetry backend or wrap five rapidly evolving Python/TypeScript agent SDKs with proprietary monkey-patches creates high adoption friction and an unsustainable maintenance burden as upstream SDKs break internal APIs.
2. **Runtime and distribution friction**: `seismo` must run comfortably as a local developer CLI, a zero-port MCP server invoked by coding agents, and an internal VPC container for teams. Heavy runtime dependencies, slow cold starts, or complex virtual-environment setups degrade both developer ergonomics and agent tool-call latency.

## Decision

### 1. Zero-Migration External Read-Only Connectors + Built-In Local OTLP Receiver

`seismo` will **not** ship proprietary monkey-patch wrappers for agent SDKs and will **not** require teams to migrate their primary trace store. Instead, `seismo` adopts a two-path ingestion model:

- **Read-Only External Connectors**: First-class read-only adapters for **Langfuse**, **LangSmith**, **MLflow**, and **OTel-compatible backends (Jaeger, Grafana Tempo, Arize Phoenix)**. Connectors query trace headers and lazily fetch payload blobs on demand (see [ADR-0003](0003-multi-scale-long-horizon-trace-profiling.md)) using read-only API credentials (see [ADR-0002](0002-security-and-pii-redaction-model.md)).
- **Built-In Local OTLP Receiver**: An embedded local OpenTelemetry receiver supporting both **`otlp/http` (`http/protobuf`)** and **`otlp/grpc`** aligned with OpenTelemetry GenAI semantic conventions. Because Google ADK, Claude Agent SDK, OpenAI Agents SDK, LangChain, and CrewAI all emit (or bridge natively to) OTel spans, a single standards-based receiver covers all five ecosystems without maintaining framework-specific monkey-patches.

### 2. Go Core Single Static Binary + Hardened Distroless Container

`seismo` (`github.com/Medhansh404/seismo`, binary `seismo`) is implemented in **Go** (`go 1.25+`) and distributed in two primary forms:

- **Single Static Binary**: Compiled with `CGO_ENABLED=0` for `linux/amd64`, `darwin/arm64`, and other target platforms. The CLI, MCP server, OTLP receiver, profiling engine, and future Canvas/WebGL UI assets (bundled via `embed.FS`) ship inside one self-contained executable with zero runtime dependencies.
- **Hardened Distroless Docker Image**: For private team VPC deployments, `seismo` ships a multi-stage container whose runtime stage uses `gcr.io/distroless/static-debian12:nonroot` (`USER nonroot:nonroot`), containing only the stripped static binary, no shell or package manager, and no exposed ports by default.

## Alternatives Considered

### Language Stack Comparison: Go vs. Rust vs. Python

| Dimension | Go (Chosen) | Rust | Python |
| --- | --- | --- | --- |
| **Readability & PR Auditability** | High. Simple syntax and idiomatic stdlib make security-sensitive PRs (connectors, redactors, HTTP guards) fast for maintainers and enterprise users to audit. | Moderate. Borrow-checker lifetimes, async runtime nuances, and macro-heavy crates raise contributor and reviewer friction. | High for prototypes, but dynamic typing and implicit runtime behavior make large systems harder to audit reliably. |
| **OTel & Cloud-Native Alignment** | Native. OpenTelemetry Collector, Jaeger, Tempo, and core cloud-native networking stacks are written in Go; protobuf/gRPC/HTTP tooling is mature and idiomatic. | Good, though OTel Rust SDKs and semantic convention libraries trail Go in maturity and ecosystem breadth. | Strong for ML/agent SDKs, weaker for high-throughput OTLP receivers and concurrent HTTP/gRPC servers. |
| **CLI & MCP Cold-Start Latency** | **`< 15 ms`**. Instantaneous invocation for both human CLI workflows and coding-agent MCP/CLI tool calls. | **`< 10 ms`**. Comparable or slightly faster than Go. | **100–400+ ms** interpreter + import overhead per CLI invocation; noticeable drag in tight agent loops. |
| **Single Binary & Cross-Compilation** | Trivial (`GOOS`/`GOARCH`, `CGO_ENABLED=0`) with built-in `embed.FS` for static UI assets. | Produces static binaries, but cross-compilation (musl/OpenSSL/C-deps) and link times are heavier in CI. | Requires virtualenvs, `uv`/`pipx`, or fragile PyInstaller bundles; poor fit for a zero-dependency distroless container. |
| **Memory & CPU Performance** | Very strong. Low overhead for ~200-byte `SpanHeader` slices (100k spans in ~20 MB); predictable GC pauses at this scale. | Best-in-class peak memory and zero GC pauses, at the cost of slower iteration speed. | High per-object memory overhead (often 5–10x Go structs) and GIL contention on CPU-bound aggregation. |

### Proprietary SDK Wrappers vs. External Connectors + OTLP

Building monkey-patch wrappers for Google ADK, Claude Agent SDK, OpenAI Agents SDK, LangChain, and CrewAI was rejected because:

- Upstream agent SDKs ship breaking internal refactors frequently, turning wrapper maintenance into a full-time tax.
- Enterprise teams already have approved observability pipelines and reject adding a second instrumentation library to production services.
- OpenTelemetry GenAI conventions + read-only backend connectors decouple `seismo` from framework internals entirely.

## Consequences

- **Positive**:
  - Teams can profile existing production traces in Langfuse, LangSmith, MLflow, Jaeger, Tempo, or Phoenix immediately with zero code changes.
  - Local development works out of the box with any OTel-emitting agent framework via the built-in OTLP receiver.
  - Single-binary distribution (`< 15 ms` startup) and distroless containers minimize operational and security surface area.
  - High contributor accessibility and fast PR auditability for open-source maintainers.
- **Negative / Trade-offs**:
  - Go's garbage collector and lack of zero-cost abstractions may use slightly more memory than an equivalent Rust implementation under extreme trace volumes.
  - Relying on external backends and OTel conventions means `seismo` must normalize heterogeneous attribute schemas across providers (e.g., differing token/cost field names).
  - Contributors from Python-heavy ML teams must write Go for core engine changes (though evaluation harnesses and agent integrations remain language-agnostic).
- **Mitigations**:
  - Enforce a Header-First data model ([ADR-0003](0003-multi-scale-long-horizon-trace-profiling.md)) so Go heap footprints remain small and predictable even on 100k+ span traces.
  - Isolate provider-specific schema normalization behind clean connector interfaces with golden fixture tests per backend.
