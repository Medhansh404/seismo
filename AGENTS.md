# AGENTS.md

Repository guidelines for human and agent contributors working on `seismo`.

## Code Style & Comments
- **Keep dev comments minimal and human to prevent drift:** never exceed a single-line comment on any type, function, or block, and only comment when intent is non-obvious.
- Prefer concise, direct, human-readable function definitions and clear naming over narrative doc-blocks.
- Format all Go files with `gofmt` and keep `go.mod` free of unnecessary third-party dependencies.

## Branching & Pull Requests
- Target `develop` for all phase PRs (`feat/*`, `fix/*`, `chore/*`, `docs/*`, `eval/*`); never push directly to `main`.
- Use Conventional Commits for commit messages and PR titles.

## Architecture & Security Invariants
- Preserve Header-First storage and lazy Zoom 3 payload loading (`docs/adr/0003-multi-scale-long-horizon-trace-profiling.md`).
- Preserve loopback-only `127.0.0.1` defaults, non-loopback auth guards, read-only external connectors, and default-on outbound PII/secret redaction (`docs/adr/0002-security-and-pii-redaction-model.md`).
- Preserve Zoom 0 (`<= 300` tokens) and MCP schema (`< 1,000` tokens) budgets (`docs/adr/0004-agent-nativeness-protocol-and-benchmark.md`).

## Verification & Secret Hygiene
- Run `make check` and `go test -race -count=1 ./...` before opening or updating any PR.
- Never commit static secret-looking literals in tests or fixtures; construct synthetic test credentials dynamically at runtime.
