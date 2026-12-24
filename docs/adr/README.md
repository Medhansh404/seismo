# Architecture Decision Records (ADRs)

This directory records the foundational architectural decisions for `seismo` (`github.com/Medhansh404/seismo`). Each ADR captures the context, the decision made, the alternatives evaluated, and the resulting consequences so future contributors can understand *why* the system is designed the way it is.

## Index

| ID | Title | Status | Date |
| --- | --- | --- | --- |
| [ADR-0001](0001-external-connector-architecture-and-go-stack.md) | External Connector Architecture and Go Core Stack | Accepted | 2026-12-16 |
| [ADR-0002](0002-security-and-pii-redaction-model.md) | Security Posture and Default-On PII/Secret Redaction Model | Accepted | 2026-12-16 |
| [ADR-0003](0003-multi-scale-long-horizon-trace-profiling.md) | Multi-Scale Long-Horizon Trace Profiling (Header-First + Zoom 0–3) | Accepted | 2026-12-16 |
| [ADR-0004](0004-agent-nativeness-protocol-and-benchmark.md) | Agent-Nativeness Protocol, Token Budgets, and Evaluation Suite | Accepted | 2026-12-16 |
| [ADR-0005](0005-diagnostics-and-local-tool-analytics.md) | Sanitized Diagnostics Reporting and Local-First Allowlist Tool Analytics | Accepted | 2026-12-24 |

## Status Definitions

- **Proposed**: Under active discussion in a PR or issue; not yet binding for implementation.
- **Accepted**: Approved by maintainers and actively governs the codebase.
- **Superseded**: Replaced by a newer ADR. Superseded records remain in the repository for historical context and link to the ADR that replaced them.

## ADR Template

When proposing a significant architectural change, copy the template below into `docs/adr/NNNN-short-kebab-title.md` and add a row to the index table above.

```markdown
# ADR-NNNN: <Title>

- **Status**: Proposed
- **Date**: YYYY-MM-DD

## Context

What problem are we solving? What constraints, failure modes, or operational realities shape the decision?

## Decision

What specific architectural choice are we making? Be concrete about interfaces, invariants, and boundaries.

## Alternatives Considered

What other approaches were evaluated, and why were they rejected? Include candid trade-offs.

## Consequences

- **Positive**: What improves as a result of this decision?
- **Negative / Trade-offs**: What costs, limitations, or technical debt are we accepting?
- **Mitigations**: How do we manage the negative consequences?
```
