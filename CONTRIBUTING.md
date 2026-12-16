# Contributing to seismo

Thank you for your interest in contributing to `seismo`! This project is built to be auditable, deterministic, and easy to maintain. Please read these guidelines before opening a pull request.

## Branching Conventions

- **`develop`** is the active integration branch for all phase PRs. Target `develop` for day-to-day feature, fix, chore, docs, and eval pull requests.
- **`main`** is protected and reserved for pilot and release promotions from `develop` once phases are verified end-to-end.

Do not commit directly to `develop` or `main`; create a short-lived branch off `develop` using one of the following prefixes:

- `feat/<short-description>` — new user-facing features, adapters, profiler metrics, or MCP/CLI commands
- `fix/<short-description>` — bug fixes and security/redaction patches
- `chore/<short-description>` — build tooling, CI, dependency updates, and repository hygiene
- `docs/<short-description>` — documentation, README updates, and Architecture Decision Records (`docs/adr/`)
- `eval/<short-description>` — benchmark corpus additions and agent-nativeness evaluation harness changes

## Commit Messages

We follow [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<optional-scope>): <concise imperative summary>
```

Examples:
- `feat(model): add Zoom 0 TraceSummary and AnomalyBookmark types`
- `fix(redact): mask bearer tokens containing base64url padding`
- `docs(adr): record security and PII redaction defaults`
- `chore(ci): enable race detector in unit test workflow`

Keep subject lines under 72 characters and explain *why* in the commit body when the motivation is non-obvious.

## Small PR Policy

- **Keep PRs focused and small.** Aim for a single logical change (ideally `< 400` lines of non-generated code) so maintainers can thoroughly audit every diff—especially around security boundaries, network handlers, and redaction rules.
- **Architectural changes require an ADR.** Before implementing a new storage format, protocol contract, or security boundary, propose or update an ADR in [`docs/adr/`](docs/adr/README.md).
- **Fill out the PR template completely**, including exact verification commands/outputs, security/PII impact, and agent token-budget impact.

## Verification Checklist

Before requesting a review, run all local checks and confirm they pass cleanly:

```bash
make check
go test -race ./...
```

Ensure:
1. Code is formatted with `gofmt` (`gofmt -l .` returns no files).
2. `go vet ./...` reports zero warnings.
3. All unit tests pass with `-race` enabled, and new behavior includes table-driven tests covering edge cases.
4. No real credentials, raw trace dumps, or unredacted PII appear in tests, fixtures, or commit history.

## Go Readability Standards

We optimize for clarity and PR auditability over cleverness:

- Follow [Effective Go](https://go.dev/doc/effective_go) and the [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments).
- Prefer the Go standard library over third-party dependencies unless a dependency solves a substantial, non-trivial problem (e.g., OTLP protobuf/gRPC decoding).
- Keep functions small, flat, and early-returning; avoid deep nesting.
- Handle every error explicitly and wrap errors with context (`fmt.Errorf("...: %w", err)`). Never silently discard errors.
- Avoid global mutable state; pass dependencies and `io.Writer`/`context.Context` explicitly so packages remain deterministic and testable.
- Document all exported packages, types, and functions with concise Go doc comments.
- Keep CLI and MCP responses deterministic and bounded so debugging agents never suffer context blowups.

## Code of Conduct

All contributors and maintainers are expected to uphold our [Code of Conduct](CODE_OF_CONDUCT.md).
