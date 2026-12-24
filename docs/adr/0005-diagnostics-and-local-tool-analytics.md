# ADR-0005: Sanitized Diagnostics Reporting and Local-First Allowlist Tool Analytics

- **Status**: Accepted
- **Date**: 2026-12-24

## Context

`seismo` operates on developer workstations, in coding-agent `stdio` MCP sessions, and through a loopback-only embedded Web UI. As usage grows across heterogeneous trace backends and large runs, two operational needs emerge:

1. **Actionable bug & crash reporting without leaking trace data**: Users encountering panics, HTTP 5xx errors, partial loads, or browser rendering errors need a fast way to gather environment details, recent errors, and stack traces. Asking users to copy raw terminal logs or browser consoles risks pasting API keys, bearer tokens, email addresses, local filesystem paths, URL credentials, or raw LLM prompts into public GitHub issues.
2. **Understanding CLI and MCP tool usage patterns without surveillance**: Maintainers need visibility into which profiling tools (`triage`, `profile`, `hotspots`, `errors`, `episodes`, `graph`, `diff`, `span`, `slice`, `sql`), flag combinations, and transition sequences are used or unused across agent debugging workflows so the MCP surface and token budgets stay focused.

At the same time, [ADR-0002](0002-security-and-pii-redaction-model.md) establishes non-negotiable privacy and security invariants:

- Zero external network calls or third-party telemetry beacons from the CLI, MCP server, or embedded Web UI.
- Strict Content Security Policy (`Content-Security-Policy: default-src 'self'`) with no remote scripts or outbound analytics endpoints.
- Default-on PII and secret redaction via `internal/redact`.
- Hardened local disk storage (`0700` directories, `0600` files, symlink rejection, atomic temp-file + rename writes).
- Zero third-party dependencies in `go.mod`.

## Decision

`seismo` implements **two strictly local, zero-server observability primitives** using only the Go standard library:

### 1. Sanitized Diagnostics & Crash Reporting (`internal/diagnostics`)

- **Schema**: `seismo.diagnostics/v1`.
- **In-memory event ring buffer**: A thread-safe bounded `RingBuffer` (`DefaultRingCapacity = 50`) captures recent diagnostic events across surfaces (`cli`, `mcp`, `ui-server`, `ui-client`) and kinds (`panic`, `http_5xx`, `js_error`, `unhandled_rejection`, `api_error`, `partial_load`, `canvas_error`, `manual`) alongside coarse `EventContext` metadata (`backend_kind`, coarse `span_count_bucket` such as `1k-10k`, `partial`, `active_tab`, `http_status`).
- **Mandatory scrubbing at ingestion and export**:
  - `ScrubText` strips URL credentials (`://user:pass@`), strips query strings (`?token=...`), replaces macOS/Linux/Windows home directory paths (`/Users/<name>/`, `/home/<name>/`, `C:\Users\<name>\`), applies `redact.Default().Redact` (API keys, JWTs, bearer tokens, emails, SSNs, credit cards), and truncates cleanly within a UTF-8 rune cap (default 512 chars).
  - `ScrubStack` applies `ScrubText` rules, strips absolute local paths while preserving relative `github.com/Medhansh404/seismo/...` and Go stdlib/runtime frames, and enforces a strict cap of 20 frames / 4096 bytes.
- **Hardened local crash persistence**: Unrecovered panics are saved under `<configDir>/crashes` (or `<os.UserConfigDir()>/seismo/crashes`) using `0700` directories, `0600` files, `os.Lstat` symlink rejection on parent, directory, and target file, and atomic temp-file + rename writes. Only the newest `MaxCrashFiles = 10` reports are retained; older files are pruned automatically.
- **Zero-server sharing**: `BuildBundle` produces a scrubbed `ReportBundle` with a formatted Markdown summary (`FormatMarkdown`) and a pre-filled GitHub new-issue URL (`BuildGitHubIssueURL`) targeting `https://github.com/Medhansh404/seismo/issues/new?template=bug_report.md&labels=bug&title=...&body=...`, cleanly bounded to `<= 6000` characters. Nothing is ever transmitted automatically; users explicitly choose to open the GitHub link, copy Markdown, or download the JSON bundle.

### 2. Local-First Allowlist-Only CLI/MCP Tool Analytics (`internal/analytics`)

- **Schema**: `seismo.analytics/v1`.
- **Strict closed allowlist (zero free-form strings)**: Stored records contain *only* enumerated tool names (`triage`, `profile`, `hotspots`, `errors`, `episodes`, `graph`, `diff`, `span`, `slice`, `sql`), validated enum flag values (`format`, `hotspots_by`, `slice_mode`, boolean presence flags), coarse UTC date (`YYYY-MM-DD`), ordinal `target_slot`, durations/deltas, coarse error classification (`none`, `bad_args`, `load_error`, `not_found`, `internal`), and normalized `source_kind`. Trace IDs, span IDs, file paths, URLs, SQL text, `clientInfo`, usernames, hostnames, and PIDs are structurally excluded and never accepted or persisted.
- **Ephemeral-HMAC `target_slot` sessionization**:
  - To measure whether consecutive tool calls inspect the same target or switch targets without ever storing a trace ID or file path, each raw `TargetKey` is mapped in memory via an ephemeral keyed HMAC to an ordinal integer (`1`, `2`, ...) scoped strictly to a single session.
  - **MCP (`MCPRecorder`)**: Holds a 32-byte cryptographically random HMAC key exclusively in RAM (never written to disk). The session ID and target-slot table rotate on `ResetSession()` (`initialize`) or after `IdleSessionTimeout = 15m`.
  - **CLI (`Store.RecordCLI`)**: Uses `cli_state.json` (`0600`) to maintain a 15-minute sliding window across invocations with an ephemeral session-only random salt and HMAC-to-slot map that is discarded on session rotation or `Clear()`.
- **Per-session atomic storage**: Sessions are written under `<configDir>/analytics` (or `<os.UserConfigDir()>/seismo/analytics`) as one atomic `0600` JSON file per session (`sessions/<session_id>.json`) inside a `0700` symlink-checked directory, avoiding cross-process lock contention. Storage is pruned beyond `MaxStoredSessions = 200`, and exported summaries cap embedded sessions at `MaxExportSessions = 100` while always reporting all 10 known tools in order.
- **Opt-out and strict zero-write guarantee**: Local analytics are enabled by default when `settings.json` is absent, and disabled immediately when `settings.json` sets `{"enabled": false}`, or when `DO_NOT_TRACK=1|true` or `SEISMO_NO_ANALYTICS=1|true` is set in the environment. When disabled, recording calls are strict no-ops that create **zero directories and zero files**.
- **Zero-server sharing**: `Summary` includes a pre-filled GitHub Discussions URL (`https://github.com/Medhansh404/seismo/discussions/new?category=ideas&title=...&body=...`, bounded to `<= 6000` chars) alongside local Copy and Download actions. No background upload exists.

### 3. Strict CSP Preservation

All Web UI diagnostics and analytics drawers render entirely from embedded local assets and talk exclusively to the authenticated loopback HTTP server (`'self'`). `Content-Security-Policy: default-src 'self'` remains unchanged; GitHub Issue and Discussion sharing occurs strictly via user-clicked standard links/copy/download actions.

## Alternatives Considered

- **Hosted error tracking / telemetry SaaS (e.g., Sentry, PostHog, OTLP phone-home)**: Rejected. Violates ADR-0002's offline-first posture, weakens CSP, introduces third-party dependencies and operational infrastructure, and creates enterprise compliance blockers for regulated environments.
- **Opt-in-only local analytics**: Considered, but rejected for *local-only* non-transmitting storage because nothing ever leaves the workstation unless a user explicitly invokes Copy, Download, or clicks Share, while `DO_NOT_TRACK`, `SEISMO_NO_ANALYTICS`, and a single toggle/CLI command enforce an immediate zero-write opt-out.
- **Persisting hashed trace IDs or raw file paths in analytics**: Rejected. Even unsalted or statically salted hashes of trace IDs or filenames are correlatable across sessions and vulnerable to dictionary/rainbow-table reversal; ephemeral per-session HMAC-derived ordinal `target_slot` integers provide transition fidelity with zero cross-session linkability.
- **Single append-only SQLite or shared JSONL log for CLI/MCP analytics**: Rejected. SQLite violates the zero-dependency `go.mod` constraint, and shared append logs risk cross-process interleaving without OS file locks; one atomic temp-file + rename JSON file per session is race-free with standard library primitives alone.

## Consequences

- **Positive**:
  - Users can file high-signal, pre-scrubbed bug reports and share tool-workflow feedback with one click while maintaining complete visibility and control over every byte shared.
  - Strict allowlist typing and ephemeral-HMAC target slots make accidental leakage of trace content, prompts, or credentials structurally impossible in analytics exports.
  - Preserves ADR-0002 security invariants (`127.0.0.1`, `0700`/`0600` symlink-safe storage, `default-src 'self'` CSP) and zero external Go dependencies.
- **Negative / Trade-offs**:
  - Diagnostics and analytics reach maintainers only when users choose to share them, creating self-selection bias compared to automatic telemetry.
  - Pre-filled GitHub URLs are bounded to `6000` characters to stay within browser and proxy URL limits, requiring JSON download for very large event histories.
  - Regex-based scrubbing in `ScrubText` and `ScrubStack` cannot guarantee catching arbitrary proprietary secret formats outside built-in rules.
- **Mitigations**:
  - Provide Copy Markdown and Download JSON Bundle alongside the bounded GitHub URL so full scrubbed context is always accessible without URL truncation.
  - Keep the exported bundle preview directly visible to users before they click Share, and keep `Clear` commands immediately available for both crash reports and local analytics.
  - Enforce unit and `-race` regression tests covering secret/path/URL scrubbing, symlink rejection, `0600`/`0700` permissions, pruning bounds, and zero-write opt-out guarantees.
