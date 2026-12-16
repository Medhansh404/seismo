// Package ingest will implement Phase 1 trace ingestion for seismo (ADR-001).
//
// Planned capabilities:
//   - Zero-migration read-only pull adapters for Langfuse, LangSmith, MLflow,
//     and OpenTelemetry backends (Jaeger, Tempo, Phoenix)
//   - Local OTLP receiver (http/protobuf and gRPC) for Google ADK, Claude Agent SDK,
//     OpenAI Agents SDK, LangChain, and CrewAI
//   - Header-First normalization into canonical model.SpanHeader records with
//     lazy model.PayloadRef handles
package ingest
