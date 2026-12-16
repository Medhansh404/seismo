// Package mcp will implement the Phase 3 zero-port stdio MCP server for
// seismo (ADR-002, ADR-004).
//
// Planned capabilities:
//   - Functional parity with the CLI progressive zoom verbs (triage, profile,
//     hotspots, errors, episodes, graph, diff, span, slice, sql)
//   - Strict token-efficiency budgets (<1,000 tokens total tool schema,
//     <=300 tokens for Zoom 0 digests with zero raw prompt text)
//   - Default-on outbound secret and PII redaction on Zoom 3 payload slices
package mcp
