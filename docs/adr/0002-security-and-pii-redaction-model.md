# ADR-0002: Security Posture and Default-On PII/Secret Redaction Model

- **Status**: Accepted
- **Date**: 2026-12-16

## Context

LLM and autonomous agent traces are among the most sensitive telemetry streams an engineering organization handles. A single trace routinely contains:

- **End-user prompts and conversation history** containing PII (names, emails, SSNs, financial data, proprietary business queries).
- **Retrieved RAG documents** pulled from internal wikis, source repositories, customer databases, and private knowledge bases.
- **Raw tool inputs and outputs** including SQL query results, HTTP responses, stack traces, and local filesystem snippets.
- **Accidentally logged credentials** such as API keys, OAuth bearer tokens, JWTs, and database connection strings echoed into prompts or tool logs.
- **Backend API keys** configured by the operator so `seismo` can read traces from Langfuse, LangSmith, MLflow, or OTel backends.

Because `seismo` runs on developer workstations, serves a browser UI, and exposes trace data to coding agents over MCP/CLI, it faces concrete threat vectors:

1. **Unauthorized local network exposure**: Binding an unauthenticated UI or receiver to `0.0.0.0` exposes trace payloads to every host on a corporate Wi-Fi or VPC subnet.
2. **DNS rebinding and cross-origin attacks**: A malicious website open in a developer's browser can probe `localhost` ports via DNS rebinding or forged `Origin` requests to exfiltrate trace data.
3. **Secret and PII leakage into debugging agent contexts**: When a coding agent inspects a trace via MCP or CLI, unredacted prompt/tool payloads can leak customer PII or production credentials into third-party LLM APIs.
4. **Disk persistence of sensitive traces**: Unencrypted local caches with world-readable permissions leave sensitive traces on shared machines or backups long after debugging ends.
5. **Over-privileged upstream credentials**: Write-capable backend tokens turn a read-only profiler compromise into trace tampering or deletion.
6. **Cross-Site Scripting (XSS) in the Web UI**: Rendering untrusted prompt or tool output in a browser without strict Content Security Policy (CSP) allows script injection and session theft.

## Decision

`seismo` enforces the following **non-negotiable security controls** by default across the CLI, MCP server, HTTP UI, and container runtime:

### 1. Loopback-Only Network Default (`127.0.0.1`)

All HTTP UI and local OTLP listeners bind strictly to `127.0.0.1` by default. `seismo` never listens on wildcard interfaces out of the box.

### 2. Per-Launch Random Session Token

Every invocation of the local UI server generates a cryptographically random per-launch session token. API and UI endpoints require this token (delivered via header or authenticated session cookie initialized from the launch URL), preventing unauthorized local processes or unauthenticated browser tabs from reading traces.

### 3. Strict `Host` and `Origin` Validation (Anti-DNS-Rebinding)

The HTTP server validates both `Host` and `Origin` headers on incoming requests:

- Requests with a `Host` header outside the allowed loopback set (`127.0.0.1:<port>`, `localhost:<port>`, `[::1]:<port>`) or explicitly configured proxy host are rejected with `403 Forbidden`.
- State-changing or API requests with a mismatched or unauthorized `Origin` header are rejected.

### 4. Explicit Opt-In for Non-Loopback Binding (`0.0.0.0`)

`seismo` **refuses to start** if configured to bind to `0.0.0.0` (or any non-loopback address) unless the operator explicitly passes either:

- `--auth-token <token>` (enforcing bearer authentication on all requests), **or**
- `--behind-proxy` (explicitly acknowledging that an upstream TLS-terminating reverse proxy/IAP enforces authentication and `Host` validation).

### 5. Zero-Port `stdio` MCP Default

`seismo mcp` communicates exclusively over `stdin`/`stdout` by default. It opens zero network sockets, eliminating local port exposure during coding-agent workflows.

### 6. Ephemeral In-Memory Default Cache + Hardened Opt-In Disk Cache

- **Default**: Trace headers and lazily loaded slices are stored strictly in process memory and discarded on exit.
- **Opt-In Disk Cache**: Operators who want cross-invocation caching for large runs must explicitly opt in. Disk cache files enforce a bounded TTL expiration and are created with strict `0600` (owner read/write only) permissions inside a `0700` directory.

### 7. Default-On Outbound Secret & PII Redaction (`internal/redact`)

All Zoom 3 payload slices (and any outbound text derived from raw prompt, completion, or tool bodies) pass through `internal/redact` before reaching the CLI stdout, MCP responses, or UI payloads.

- **Default built-in rules** mask:
  - OpenAI / Anthropic-style API keys (`sk-...`)
  - Google API keys (`AIza...`)
  - AWS access key IDs (`AKIA...`)
  - JSON Web Tokens (`eyJ...`)
  - HTTP `Bearer` authorization headers
  - Email addresses
  - US Social Security Numbers (`\d{3}-\d{2}-\d{4}`)
  - Credit card numbers (13–19 digits with optional spaces or hyphens)
- Operators can extend the redactor with custom regex rules via configuration.
- Disabling redaction requires an explicit `--no-redact` opt-out flag so raw secret/PII exposure can never happen silently.

### 8. Read-Only Upstream API Scopes

External connectors (Langfuse, LangSmith, MLflow, Jaeger, Tempo, Phoenix) issue strictly read-only queries (`GET` / read RPCs). Connector documentation and configuration checks instruct operators to provision read-only API keys and refuse write operations.

### 9. Strict Content Security Policy (CSP)

The embedded Web UI serves strict security headers including:

```http
Content-Security-Policy: default-src 'self'
```

No remote scripts, external fonts, third-party analytics beacons, or inline script execution are permitted. Combined with `embed.FS` static bundling, the UI operates completely offline with zero external network calls.

### 10. Hardened Distroless Runtime Container

Team VPC deployments use `gcr.io/distroless/static-debian12:nonroot` running as `nonroot:nonroot` with no shell, no package manager, and no `EXPOSE`d ports by default.

## Alternatives Considered

- **Opt-in redaction (off by default)**: Rejected. Developers and debugging agents routinely inspect production traces under time pressure; making redaction opt-in guarantees accidental credential leakage into third-party LLM APIs.
- **Binding `0.0.0.0` by default for Docker convenience**: Rejected. Copying a container-friendly default onto developer laptops exposes private traces on shared networks. Requiring `--auth-token` or `--behind-proxy` makes VPC deployment explicit and auditable.
- **Allowing HTTP-based MCP by default**: Rejected. `stdio` MCP requires no port allocation, no firewall rules, and cannot be probed by local browsers.

## Consequences

- **Positive**:
  - Safe-by-default posture suitable for security-conscious enterprises and regulated environments.
  - Debugging agents can inspect Zoom 3 payload slices without silently exfiltrating API keys, JWTs, or common PII.
  - Zero-port MCP and loopback-only UI drastically reduce local attack surface.
- **Negative / Trade-offs**:
  - Regex-based redaction can occasionally produce false positives (e.g., masking a 16-digit synthetic trace ID that resembles a credit card number) or miss non-standard proprietary secret formats.
  - Per-launch session tokens and strict `Host`/`Origin` checks add slight friction when fronting `seismo` behind custom reverse proxies.
- **Mitigations**:
  - Provide `--no-redact` as an explicit, intentional escape hatch for local sanitized fixtures, and support custom `Rule` regex patterns for organization-specific secret formats.
  - Document the `--behind-proxy` reverse-proxy configuration pattern clearly for VPC deployments.
