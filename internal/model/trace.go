// Package model defines the canonical Header-First domain model for seismo
// aligned with ADR-003 (Multi-Scale Long-Horizon Trace Profiling).
package model

import (
	"errors"
	"fmt"
	"time"
)

// SpanKind classifies the semantic role of a span in an agent execution trace.
type SpanKind string

const (
	SpanKindLLM       SpanKind = "llm"
	SpanKindTool      SpanKind = "tool"
	SpanKindAgent     SpanKind = "agent"
	SpanKindWorkflow  SpanKind = "workflow"
	SpanKindRetrieval SpanKind = "retrieval"
	SpanKindGuardrail SpanKind = "guardrail"
	SpanKindWait      SpanKind = "wait"
	SpanKindUnknown   SpanKind = "unknown"
)

// SpanStatus represents the terminal outcome of a span.
type SpanStatus string

const (
	SpanStatusOK    SpanStatus = "ok"
	SpanStatusError SpanStatus = "error"
	SpanStatusUnset SpanStatus = "unset"
)

// WorkflowShape characterizes the structural topology of a trace.
type WorkflowShape string

const (
	WorkflowShapeStaticDAG    WorkflowShape = "static_dag"
	WorkflowShapeDynamicAgent WorkflowShape = "dynamic_agent"
	WorkflowShapeHybrid       WorkflowShape = "hybrid"
)

// TokenUsage captures token accounting for a span, episode, or trace.
// CachedInput and UncachedInput break down Input when reported by the provider.
type TokenUsage struct {
	Input         int64 `json:"input"`
	Output        int64 `json:"output"`
	Reasoning     int64 `json:"reasoning,omitempty"`
	CachedInput   int64 `json:"cached_input,omitempty"`
	UncachedInput int64 `json:"uncached_input,omitempty"`
}

// Total returns total tokens consumed across input, output, and reasoning.
// If Input is unset (0) while CachedInput or UncachedInput is populated,
// their sum is used as the effective input count.
func (t TokenUsage) Total() int64 {
	input := t.Input
	if input == 0 && (t.CachedInput > 0 || t.UncachedInput > 0) {
		input = t.CachedInput + t.UncachedInput
	}
	return input + t.Output + t.Reasoning
}

// CacheHitRatio returns the fraction of input tokens served from prompt cache
// in the range [0.0, 1.0]. Returns 0 when no input tokens are present.
func (t TokenUsage) CacheHitRatio() float64 {
	if t.CachedInput <= 0 {
		return 0
	}
	denom := t.Input
	if denom <= 0 {
		denom = t.CachedInput + t.UncachedInput
	}
	if denom <= 0 {
		return 0
	}
	ratio := float64(t.CachedInput) / float64(denom)
	if ratio > 1 {
		return 1
	}
	return ratio
}

// PayloadRef points to an out-of-band prompt/tool payload blob fetched lazily at Zoom 3.
type PayloadRef struct {
	Backend     string `json:"backend,omitempty"`
	TraceID     string `json:"trace_id,omitempty"`
	SpanID      string `json:"span_id,omitempty"`
	InputBytes  int64  `json:"input_bytes,omitempty"`
	OutputBytes int64  `json:"output_bytes,omitempty"`
	Loaded      bool   `json:"loaded"`
}

// SpanHeader is the lightweight structural span record kept in memory for
// Zoom 0-2 profiling without eagerly loading prompt or tool payloads.
type SpanHeader struct {
	SpanID         string            `json:"span_id"`
	TraceID        string            `json:"trace_id"`
	ParentSpanID   string            `json:"parent_span_id,omitempty"`
	Name           string            `json:"name"`
	Kind           SpanKind          `json:"kind"`
	Model          string            `json:"model,omitempty"`
	Provider       string            `json:"provider,omitempty"`
	StartTime      time.Time         `json:"start_time"`
	EndTime        time.Time         `json:"end_time"`
	TTFTMs         float64           `json:"ttft_ms,omitempty"`
	Tokens         TokenUsage        `json:"tokens"`
	CostUSD        float64           `json:"cost_usd,omitempty"`
	Status         SpanStatus        `json:"status"`
	ErrorSignature string            `json:"error_signature,omitempty"`
	WorkflowNode   string            `json:"workflow_node,omitempty"`
	Attributes     map[string]string `json:"attributes,omitempty"`
	Payload        PayloadRef        `json:"payload"`
}

// Duration returns the elapsed wall-clock duration of the span.
// Returns 0 if either timestamp is zero or EndTime precedes StartTime.
func (s SpanHeader) Duration() time.Duration {
	if s.StartTime.IsZero() || s.EndTime.IsZero() || s.EndTime.Before(s.StartTime) {
		return 0
	}
	return s.EndTime.Sub(s.StartTime)
}

// Validate checks structural invariants required for profiling a SpanHeader.
func (s SpanHeader) Validate() error {
	if s.SpanID == "" {
		return errors.New("span_id is required")
	}
	if s.TraceID == "" {
		return errors.New("trace_id is required")
	}
	if s.StartTime.IsZero() {
		return errors.New("start_time is required")
	}
	if s.EndTime.IsZero() {
		return errors.New("end_time is required")
	}
	if s.EndTime.Before(s.StartTime) {
		return fmt.Errorf("end_time (%s) precedes start_time (%s)", s.EndTime.Format(time.RFC3339Nano), s.StartTime.Format(time.RFC3339Nano))
	}
	if s.TTFTMs < 0 {
		return fmt.Errorf("ttft_ms must be non-negative: %v", s.TTFTMs)
	}
	if s.CostUSD < 0 {
		return fmt.Errorf("cost_usd must be non-negative: %v", s.CostUSD)
	}
	if s.Tokens.Input < 0 || s.Tokens.Output < 0 || s.Tokens.Reasoning < 0 ||
		s.Tokens.CachedInput < 0 || s.Tokens.UncachedInput < 0 {
		return errors.New("token counts must be non-negative")
	}
	return nil
}

// IdleGap represents a folded quiescent interval between active agent episodes.
type IdleGap struct {
	Start    time.Time     `json:"start"`
	End      time.Time     `json:"end"`
	Duration time.Duration `json:"duration"`
	Reason   string        `json:"reason,omitempty"`
}

// Episode represents a contiguous burst of active execution in a long-horizon trace.
type Episode struct {
	ID             string        `json:"id"`
	Index          int           `json:"index"`
	Label          string        `json:"label"`
	Start          time.Time     `json:"start"`
	End            time.Time     `json:"end"`
	ActiveDuration time.Duration `json:"active_duration"`
	SpanCount      int           `json:"span_count"`
	Tokens         TokenUsage    `json:"tokens"`
	CostUSD        float64       `json:"cost_usd"`
	ErrorCount     int           `json:"error_count"`
}

// StateEdge summarizes repeated transitions between two logical states or tools
// in the Zoom 1 compressed state-transition graph.
type StateEdge struct {
	From          string  `json:"from"`
	To            string  `json:"to"`
	Count         int     `json:"count"`
	TotalTokens   int64   `json:"total_tokens"`
	TotalCostUSD  float64 `json:"total_cost_usd"`
	ErrorCount    int     `json:"error_count"`
	P95DurationMs float64 `json:"p95_duration_ms"`
}

// AnomalyKind identifies a deterministic diagnostic anomaly surfaced at Zoom 0.
type AnomalyKind string

const (
	AnomalyFirstRootError AnomalyKind = "first_root_error"
	AnomalyLoopWindow     AnomalyKind = "loop_window"
	AnomalyTokenCliff     AnomalyKind = "token_cliff"
	AnomalyP95Outlier     AnomalyKind = "p95_outlier"
	AnomalyContextBloat   AnomalyKind = "context_bloat"
	AnomalyCacheMissSpike AnomalyKind = "cache_miss_spike"
)

// AnomalyBookmark points directly to a high-signal span or episode for rapid triage.
type AnomalyBookmark struct {
	Kind      AnomalyKind `json:"kind"`
	SpanID    string      `json:"span_id,omitempty"`
	EpisodeID string      `json:"episode_id,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
	Summary   string      `json:"summary"`
	Severity  string      `json:"severity"`
}

// TraceSummary is the Zoom 0 Run MRI digest produced for both humans and debugging agents.
type TraceSummary struct {
	TraceID        string            `json:"trace_id"`
	Source         string            `json:"source"`
	WorkflowShape  WorkflowShape     `json:"workflow_shape"`
	WallDuration   time.Duration     `json:"wall_duration"`
	ActiveDuration time.Duration     `json:"active_duration"`
	IdleGaps       []IdleGap         `json:"idle_gaps,omitempty"`
	SpanCount      int               `json:"span_count"`
	Tokens         TokenUsage        `json:"tokens"`
	CostUSD        float64           `json:"cost_usd"`
	ErrorCount     int               `json:"error_count"`
	Episodes       []Episode         `json:"episodes,omitempty"`
	Anomalies      []AnomalyBookmark `json:"anomalies,omitempty"`
	Approximate    bool              `json:"approximate,omitempty"`
	Partial        bool              `json:"partial,omitempty"`
	ExpectedSpans  int               `json:"expected_spans,omitempty"`
}
