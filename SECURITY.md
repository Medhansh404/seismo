# Security Policy

`seismo` processes LLM and autonomous-agent telemetry—data that frequently contains sensitive user prompts, RAG documents, internal tool outputs, and accidentally logged credentials. Security and privacy are first-class architectural invariants, not optional plugins.

## Threat Model for LLM & Agent Traces

Trace telemetry presents unique risks compared to traditional APM spans:

1. **Prompt & RAG PII leakage:** User inputs, retrieved documents, and tool responses may contain emails, SSNs, payment details, customer records, or proprietary source code.
2. **Accidental secret logging:** Agent tool calls, HTTP headers, or environment dumps often leak API keys (`sk-...`, `AIza...`, `AKIA...`), JWTs, and `Bearer` tokens into span attributes or payloads.
3. **Localhost pivoting & DNS rebinding:** A local web UI bound to `127.0.0.1` can be targeted by malicious browser tabs via DNS rebinding or cross-origin requests if `Host`/`Origin` headers and session authentication are not strictly enforced.
4. **Over-privileged upstream credentials:** Connecting a profiler to Langfuse, LangSmith, MLflow, or OpenTelemetry backends with write-capable keys creates unnecessary blast radius.
5. **Context exfiltration to third-party LLMs:** Returning unredacted payload slices over MCP or CLI to a cloud-hosted debugging agent can inadvertently send secrets and PII to an external model provider.

## Security & Privacy Controls

`seismo` enforces the following non-negotiable defaults (see also [ADR-0002](docs/adr/0002-security-and-pii-redaction-model.md)):

- **Loopback-only binding (`127.0.0.1`):** All local HTTP/UI and OTLP listeners bind strictly to `127.0.0.1` by default. `seismo` refuses to bind `0.0.0.0` or non-loopback interfaces unless explicitly configured with `--auth-token` or `--behind-proxy`.
- **Anti-DNS-rebinding & per-session authentication:** The local HTTP server validates `Host` and `Origin` headers against an explicit loopback allowlist, serves a strict Content-Security-Policy (`default-src 'self'`), and requires a cryptographically random per-launch session token.
- **Zero-port `stdio` MCP default:** The MCP server communicates over standard input/output (`stdio`) by default, exposing no listening network socket.
- **Header-First, ephemeral RAM-first cache:** Trace headers are cached in memory by default with no unencrypted trace dumps written to disk. Opt-in disk caches enforce TTL expiration and `0600` file permissions.
- **Default-on outbound redaction:** Zoom 3 payload slices pass through the outbound secret/PII redactor by default before being emitted to CLI stdout, MCP responses, or UI views. Disabling redaction requires an explicit opt-out flag (`--no-redact`).
- **Read-only upstream API scopes:** External connectors only issue read-only queries against upstream observability backends and never mutate remote traces or datasets. Upstream credentials are read from environment variables or OS credential stores and are never logged or echoed.
- **Ephemeral UI backend credentials:** In-app UI backend credentials are RAM-only by default; optional `0600` local persistence is disabled in `--behind-proxy` or non-loopback mode, and secrets are never echoed back to the browser.
- **Local-only tool analytics:** CLI and MCP tool usage analytics are allowlist-only, stored locally with `0700`/`0600` permissions and symlink rejection, omit trace IDs, paths, payloads, and user/agent identities, make zero automatic network calls, and support opt-out (`DO_NOT_TRACK=1`, `SEISMO_NO_ANALYTICS=1`, `seismo analytics disable`) and deletion (`seismo analytics clear`).
- **Sanitized error reporting:** Crash reports and diagnostic bundles are redacted via `internal/redact`, stripped of local user home paths and URL credentials/queries, stored locally with `0700`/`0600` permissions, and never transmitted automatically; sharing via GitHub issue URLs or JSON export happens only on explicit user action.

## Supported Versions

During pre-1.0 development (`0.x`), security fixes are applied to the latest release on the `main` branch.

## Reporting a Vulnerability

**Please do not report security vulnerabilities via public GitHub issues or pull requests.**

To report a security issue, secret-redaction bypass, or privacy flaw:

1. Use **GitHub Private Vulnerability Reporting** (the **Security** tab -> **Report a vulnerability** on this repository), if enabled.
2. If private vulnerability reporting is unavailable, open a minimal issue titled `Security contact request` without any vulnerability details, and a maintainer will provide a private reporting channel.

Please include in your report:
- A description of the vulnerability and its potential impact.
- Minimal, sanitized reproduction steps (do not include real secrets or customer PII).
- Affected `seismo version` and environment details.

We aim to acknowledge reports within **48 hours** and provide an initial assessment and remediation timeline within **5 business days**. We appreciate responsible disclosure and will credit reporters in release notes unless anonymity is requested.
