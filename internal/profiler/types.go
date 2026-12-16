package profiler

import (
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

// Config tunes deterministic profiling thresholds for multi-day traces.
// Zero values fall back to DefaultConfig via normalized().
type Config struct {
	IdleGapThreshold        time.Duration
	MRIBuckets              int
	LoopMinRepetitions      int
	LoopWindowSize          int
	TokenCliffMultiplier    float64
	TokenCliffMinTokens     int64
	P95OutlierMultiplier    float64
	P95MinDurationMs        float64
	ContextBloatMinTurns    int
	ContextBloatGrowthRatio float64
	CacheDropBaseline       float64
	CacheDropFloor          float64
	CacheMinInputTokens     int64
}

// DefaultConfig returns sensible defaults calibrated for short and multi-day agent runs.
func DefaultConfig() Config {
	return Config{
		IdleGapThreshold:        5 * time.Minute,
		MRIBuckets:              60,
		LoopMinRepetitions:      4,
		LoopWindowSize:          12,
		TokenCliffMultiplier:    3.0,
		TokenCliffMinTokens:     2000,
		P95OutlierMultiplier:    2.0,
		P95MinDurationMs:        1000.0,
		ContextBloatMinTurns:    4,
		ContextBloatGrowthRatio: 2.0,
		CacheDropBaseline:       0.50,
		CacheDropFloor:          0.15,
		CacheMinInputTokens:     1000,
	}
}

func (c Config) normalized() Config {
	d := DefaultConfig()
	if c.IdleGapThreshold <= 0 {
		c.IdleGapThreshold = d.IdleGapThreshold
	}
	if c.MRIBuckets <= 0 {
		c.MRIBuckets = d.MRIBuckets
	}
	if c.LoopMinRepetitions <= 0 {
		c.LoopMinRepetitions = d.LoopMinRepetitions
	}
	if c.LoopWindowSize <= 0 {
		c.LoopWindowSize = d.LoopWindowSize
	}
	if c.TokenCliffMultiplier <= 0 {
		c.TokenCliffMultiplier = d.TokenCliffMultiplier
	}
	if c.TokenCliffMinTokens <= 0 {
		c.TokenCliffMinTokens = d.TokenCliffMinTokens
	}
	if c.P95OutlierMultiplier <= 0 {
		c.P95OutlierMultiplier = d.P95OutlierMultiplier
	}
	if c.P95MinDurationMs <= 0 {
		c.P95MinDurationMs = d.P95MinDurationMs
	}
	if c.ContextBloatMinTurns <= 0 {
		c.ContextBloatMinTurns = d.ContextBloatMinTurns
	}
	if c.ContextBloatGrowthRatio <= 0 {
		c.ContextBloatGrowthRatio = d.ContextBloatGrowthRatio
	}
	if c.CacheDropBaseline <= 0 {
		c.CacheDropBaseline = d.CacheDropBaseline
	}
	if c.CacheDropFloor <= 0 {
		c.CacheDropFloor = d.CacheDropFloor
	}
	if c.CacheMinInputTokens <= 0 {
		c.CacheMinInputTokens = d.CacheMinInputTokens
	}
	return c
}

// Trace holds a normalized, chronologically sorted Header-First trace with
// O(1) span and parent-child lookups.
type Trace struct {
	TraceID  string
	Source   string
	Spans    []model.SpanHeader
	byID     map[string]int
	children map[string][]int
}

// SpanByID looks up a span header by SpanID in O(1) time.
func (t *Trace) SpanByID(id string) (model.SpanHeader, bool) {
	if t == nil || t.byID == nil {
		return model.SpanHeader{}, false
	}
	idx, ok := t.byID[id]
	if !ok || idx < 0 || idx >= len(t.Spans) {
		return model.SpanHeader{}, false
	}
	return t.Spans[idx], true
}

// Children returns the direct child spans of parentID in chronological order.
func (t *Trace) Children(parentID string) []model.SpanHeader {
	if t == nil || t.children == nil {
		return nil
	}
	idxs := t.children[parentID]
	if len(idxs) == 0 {
		return nil
	}
	out := make([]model.SpanHeader, 0, len(idxs))
	for _, idx := range idxs {
		if idx >= 0 && idx < len(t.Spans) {
			out = append(out, t.Spans[idx])
		}
	}
	return out
}

// StripBucket is one folded-active-time bucket in the Zoom 0 MRI statistical strips.
type StripBucket struct {
	Index           int       `json:"index"`
	Start           time.Time `json:"start"`
	End             time.Time `json:"end"`
	SpanCount       int       `json:"span_count"`
	TokenBurn       int64     `json:"token_burn"`
	CostUSD         float64   `json:"cost_usd"`
	MaxContextInput int64     `json:"max_context_input"`
	ErrorCount      int       `json:"error_count"`
	P95LatencyMs    float64   `json:"p95_latency_ms"`
	LoopDensity     float64   `json:"loop_density"`
	CacheHitRatio   float64   `json:"cache_hit_ratio"`
}

// BreakdownRow summarizes spans grouped by model, kind, provider, or workflow node.
type BreakdownRow struct {
	Key           string           `json:"key"`
	SpanCount     int              `json:"span_count"`
	Tokens        model.TokenUsage `json:"tokens"`
	CostUSD       float64          `json:"cost_usd"`
	CacheHitRatio float64          `json:"cache_hit_ratio"`
	P50DurationMs float64          `json:"p50_duration_ms"`
	P95DurationMs float64          `json:"p95_duration_ms"`
	ErrorCount    int              `json:"error_count"`
	ErrorRate     float64          `json:"error_rate"`
}

// CriticalPathStep is one span on the wall-time critical path.
type CriticalPathStep struct {
	SpanID     string         `json:"span_id"`
	Name       string         `json:"name"`
	Kind       model.SpanKind `json:"kind"`
	DurationMs float64        `json:"duration_ms"`
	SelfMs     float64        `json:"self_ms"`
	Tokens     int64          `json:"tokens"`
	CostUSD    float64        `json:"cost_usd"`
}

// CriticalPath captures the dominant latency chain across the span hierarchy.
type CriticalPath struct {
	TotalDurationMs float64            `json:"total_duration_ms"`
	Steps           []CriticalPathStep `json:"steps"`
}

// FlameNode is a Zoom 2 dual-currency flamegraph entry carrying both time and token/cost metrics.
type FlameNode struct {
	SpanID         string           `json:"span_id"`
	ParentSpanID   string           `json:"parent_span_id,omitempty"`
	Name           string           `json:"name"`
	Kind           model.SpanKind   `json:"kind"`
	Depth          int              `json:"depth"`
	StartOffsetMs  float64          `json:"start_offset_ms"`
	DurationMs     float64          `json:"duration_ms"`
	SelfDurationMs float64          `json:"self_duration_ms"`
	TotalTokens    int64            `json:"total_tokens"`
	SelfTokens     int64            `json:"self_tokens"`
	CostUSD        float64          `json:"cost_usd"`
	Status         model.SpanStatus `json:"status"`
}

// ProfileReport is the Zoom 0-1 aggregated report returned by Profile().
type ProfileReport struct {
	Summary      model.TraceSummary `json:"summary"`
	ByModel      []BreakdownRow     `json:"by_model,omitempty"`
	ByKind       []BreakdownRow     `json:"by_kind,omitempty"`
	ByNode       []BreakdownRow     `json:"by_node,omitempty"`
	Strips       []StripBucket      `json:"strips,omitempty"`
	CriticalPath CriticalPath       `json:"critical_path"`
	StateGraph   []model.StateEdge  `json:"state_graph,omitempty"`
}

// Hotspot identifies a top offending span or logical group for a requested metric.
type Hotspot struct {
	Key        string         `json:"key"`
	SpanID     string         `json:"span_id,omitempty"`
	Kind       model.SpanKind `json:"kind,omitempty"`
	Metric     string         `json:"metric"`
	Value      float64        `json:"value"`
	Tokens     int64          `json:"tokens"`
	CostUSD    float64        `json:"cost_usd"`
	DurationMs float64        `json:"duration_ms"`
	ErrorCount int            `json:"error_count"`
	Count      int            `json:"count"`
}

// ErrorGroup deduplicates failures by ErrorSignature with causal root-cause attribution.
type ErrorGroup struct {
	Signature      string    `json:"signature"`
	Count          int       `json:"count"`
	FirstSpanID    string    `json:"first_span_id"`
	FirstTimestamp time.Time `json:"first_timestamp"`
	EpisodeID      string    `json:"episode_id,omitempty"`
	AffectedNodes  []string  `json:"affected_nodes,omitempty"`
	IsRootCause    bool      `json:"is_root_cause"`
}

// EdgeDelta captures regression or improvement on a single state-graph edge between two runs.
type EdgeDelta struct {
	From            string  `json:"from"`
	To              string  `json:"to"`
	BaseCount       int     `json:"base_count"`
	HeadCount       int     `json:"head_count"`
	DeltaTokens     int64   `json:"delta_tokens"`
	DeltaCostUSD    float64 `json:"delta_cost_usd"`
	DeltaErrorCount int     `json:"delta_error_count"`
}

// TraceDiff summarizes structural and economic regressions between a baseline and candidate trace.
type TraceDiff struct {
	BaseTraceID       string      `json:"base_trace_id"`
	HeadTraceID       string      `json:"head_trace_id"`
	DeltaWallMs       float64     `json:"delta_wall_ms"`
	DeltaActiveMs     float64     `json:"delta_active_ms"`
	DeltaTokens       int64       `json:"delta_tokens"`
	DeltaCostUSD      float64     `json:"delta_cost_usd"`
	DeltaErrors       int         `json:"delta_errors"`
	BaseP95Ms         float64     `json:"base_p95_ms"`
	HeadP95Ms         float64     `json:"head_p95_ms"`
	BaseCacheHitRatio float64     `json:"base_cache_hit_ratio"`
	HeadCacheHitRatio float64     `json:"head_cache_hit_ratio"`
	RegressedEdges    []EdgeDelta `json:"regressed_edges,omitempty"`
}

// SpanRef is a compact structural pointer to a child span.
type SpanRef struct {
	SpanID     string           `json:"span_id"`
	Name       string           `json:"name"`
	Kind       model.SpanKind   `json:"kind"`
	DurationMs float64          `json:"duration_ms"`
	Tokens     int64            `json:"tokens"`
	Status     model.SpanStatus `json:"status"`
}

// SpanDetail is the Zoom 2 structural inspection view for a single span (no raw payload).
type SpanDetail struct {
	Header         model.SpanHeader `json:"header"`
	DurationMs     float64          `json:"duration_ms"`
	SelfDurationMs float64          `json:"self_duration_ms"`
	SelfTokens     int64            `json:"self_tokens"`
	EpisodeID      string           `json:"episode_id,omitempty"`
	ParentName     string           `json:"parent_name,omitempty"`
	ChildCount     int              `json:"child_count"`
	Children       []SpanRef        `json:"children,omitempty"`
	SiblingCount   int              `json:"sibling_count"`
}
