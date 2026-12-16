package profiler

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func makeSpan(id, parent, name string, kind model.SpanKind, start time.Time, dur time.Duration) model.SpanHeader {
	return model.SpanHeader{
		SpanID:       id,
		TraceID:      "trace-test-001",
		ParentSpanID: parent,
		Name:         name,
		Kind:         kind,
		StartTime:    start,
		EndTime:      start.Add(dur),
		Status:       model.SpanStatusOK,
	}
}

func TestMultiDay72HourTraceIdleGapsAndEpisodes(t *testing.T) {
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

	// 5 episodes across 72 hours (4 idle gaps between them):
	// Ep 1: [0h, 0h+3m]          -> 3m active
	// Gap 1: [0h+3m, 18h]        -> 17h57m (wait_span overlaps this gap)
	// Ep 2: [18h, 18h+2m]        -> 2m active (with 1 error)
	// Gap 2: [18h+2m, 36h]       -> 17h58m (idle_gap)
	// Ep 3: [36h, 36h+4m]        -> 4m active (contains parallel overlapping spans)
	// Gap 3: [36h+4m, 54h]       -> 17h56m (wait_span overlaps this gap)
	// Ep 4: [54h, 54h+1m]        -> 1m active
	// Gap 4: [54h+1m, 71h+58m]   -> 17h57m (idle_gap)
	// Ep 5: [71h+58m, 72h]       -> 2m active
	// Total wall = 72h, total active = 3m + 2m + 4m + 1m + 2m = 12m.

	ep1Root := makeSpan("s-ep1-1", "", "ingest_ticket", model.SpanKindWorkflow, base, 3*time.Minute)
	ep1Root.WorkflowNode = "intake"
	ep1Root.Tokens = model.TokenUsage{Input: 1000, Output: 200, CachedInput: 600, UncachedInput: 400}
	ep1Root.CostUSD = 0.01

	wait1 := makeSpan("s-wait-1", "", "await_human_approval", model.SpanKindWait, base.Add(3*time.Minute), 17*time.Hour+57*time.Minute)

	ep2Start := base.Add(18 * time.Hour)
	ep2Root := makeSpan("s-ep2-1", "", "triage_plan", model.SpanKindLLM, ep2Start, 1*time.Minute)
	ep2Root.Tokens = model.TokenUsage{Input: 2000, Output: 400, CachedInput: 1000, UncachedInput: 1000}
	ep2Root.CostUSD = 0.02
	ep2Err := makeSpan("s-ep2-2", "s-ep2-1", "query_db", model.SpanKindTool, ep2Start.Add(1*time.Minute), 1*time.Minute)
	ep2Err.Status = model.SpanStatusError
	ep2Err.ErrorSignature = "db_timeout"
	ep2Err.Tokens = model.TokenUsage{Input: 500, Output: 50}
	ep2Err.CostUSD = 0.005

	ep3Start := base.Add(36 * time.Hour)
	ep3Root := makeSpan("s-ep3-1", "", "research_stage", model.SpanKindAgent, ep3Start, 4*time.Minute)
	ep3Root.WorkflowNode = "research"
	ep3Root.Tokens = model.TokenUsage{Input: 3000, Output: 600}
	ep3Root.CostUSD = 0.03
	// Parallel children inside ep3Root: must NOT double-count active time.
	ep3ChildA := makeSpan("s-ep3-2", "s-ep3-1", "search_docs", model.SpanKindTool, ep3Start.Add(30*time.Second), 2*time.Minute)
	ep3ChildB := makeSpan("s-ep3-3", "s-ep3-1", "search_code", model.SpanKindTool, ep3Start.Add(1*time.Minute), 2*time.Minute)

	wait3 := makeSpan("s-wait-3", "", "scheduled_backoff", model.SpanKindWait, ep3Start.Add(4*time.Minute), 17*time.Hour+56*time.Minute)

	ep4Start := base.Add(54 * time.Hour)
	ep4Root := makeSpan("s-ep4-1", "", "draft_patch", model.SpanKindLLM, ep4Start, 1*time.Minute)
	ep4Root.WorkflowNode = "patch"
	ep4Root.Tokens = model.TokenUsage{Input: 4000, Output: 800}
	ep4Root.CostUSD = 0.04

	ep5Start := base.Add(71*time.Hour + 58*time.Minute)
	ep5Root := makeSpan("s-ep5-1", "", "verify_and_close", model.SpanKindWorkflow, ep5Start, 2*time.Minute)
	ep5Root.WorkflowNode = "verify"
	ep5Root.Tokens = model.TokenUsage{Input: 1500, Output: 300}
	ep5Root.CostUSD = 0.015

	spans := []model.SpanHeader{
		ep1Root, wait1,
		ep2Root, ep2Err,
		ep3Root, ep3ChildA, ep3ChildB, wait3,
		ep4Root,
		ep5Root,
	}

	gaps, wall, active := DetectIdleGaps(spans, 5*time.Minute)
	if wall != 72*time.Hour {
		t.Fatalf("wall duration = %v, want 72h", wall)
	}
	if active != 12*time.Minute {
		t.Fatalf("active duration = %v, want 12m", active)
	}
	if len(gaps) != 4 {
		t.Fatalf("len(gaps) = %d, want 4", len(gaps))
	}

	wantReasons := []string{"wait_span", "idle_gap", "wait_span", "idle_gap"}
	for i, want := range wantReasons {
		if gaps[i].Reason != want {
			t.Errorf("gaps[%d].Reason = %q, want %q", i, gaps[i].Reason, want)
		}
		if gaps[i].Duration < 17*time.Hour {
			t.Errorf("gaps[%d].Duration = %v, want >= 17h", i, gaps[i].Duration)
		}
	}

	episodes := SegmentEpisodes(spans, gaps, DefaultConfig())
	if len(episodes) != 5 {
		t.Fatalf("len(episodes) = %d, want 5", len(episodes))
	}

	wantIDs := []string{"ep-1", "ep-2", "ep-3", "ep-4", "ep-5"}
	wantLabels := []string{"intake", "triage_plan", "research", "patch", "verify"}
	wantActives := []time.Duration{3 * time.Minute, 2 * time.Minute, 4 * time.Minute, 1 * time.Minute, 2 * time.Minute}
	wantCounts := []int{1, 2, 3, 1, 1}

	for i, ep := range episodes {
		if ep.ID != wantIDs[i] || ep.Index != i+1 {
			t.Errorf("episode[%d] ID=%q Index=%d, want ID=%q Index=%d", i, ep.ID, ep.Index, wantIDs[i], i+1)
		}
		if ep.Label != wantLabels[i] {
			t.Errorf("episode[%d].Label = %q, want %q", i, ep.Label, wantLabels[i])
		}
		if ep.ActiveDuration != wantActives[i] {
			t.Errorf("episode[%d].ActiveDuration = %v, want %v", i, ep.ActiveDuration, wantActives[i])
		}
		if ep.SpanCount != wantCounts[i] {
			t.Errorf("episode[%d].SpanCount = %d, want %d", i, ep.SpanCount, wantCounts[i])
		}
	}

	if episodes[1].ErrorCount != 1 {
		t.Errorf("episode[1].ErrorCount = %d, want 1", episodes[1].ErrorCount)
	}
	if episodes[1].Tokens.Total() != 2950 {
		t.Errorf("episode[1].Tokens.Total() = %d, want 2950", episodes[1].Tokens.Total())
	}
	if math.Abs(episodes[1].CostUSD-0.025) > 1e-9 {
		t.Errorf("episode[1].CostUSD = %v, want 0.025", episodes[1].CostUSD)
	}
}

func TestParallelOverlappingSpansUnionMath(t *testing.T) {
	base := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)

	// Overlapping parallel spans:
	// [0s, 10s], [2s, 12s], [5s, 8s] -> union [0s, 12s] = 12s
	// Short gap of 3s (below 5m threshold)
	// [15s, 25s], [20s, 30s] -> union [15s, 30s] = 15s
	// Total wall = 30s, total active union = 27s (NOT 10+10+3+10+10 = 43s).
	spans := []model.SpanHeader{
		makeSpan("s1", "", "worker_a", model.SpanKindTool, base, 10*time.Second),
		makeSpan("s2", "", "worker_b", model.SpanKindTool, base.Add(2*time.Second), 10*time.Second),
		makeSpan("s3", "", "worker_c", model.SpanKindTool, base.Add(5*time.Second), 3*time.Second),
		makeSpan("s4", "", "worker_d", model.SpanKindTool, base.Add(15*time.Second), 10*time.Second),
		makeSpan("s5", "", "worker_e", model.SpanKindTool, base.Add(20*time.Second), 10*time.Second),
	}

	gaps, wall, active := DetectIdleGaps(spans, 5*time.Minute)
	if len(gaps) != 0 {
		t.Fatalf("expected 0 gaps for 3s pause, got %d", len(gaps))
	}
	if wall != 30*time.Second {
		t.Errorf("wall = %v, want 30s", wall)
	}
	if active != 27*time.Second {
		t.Errorf("active = %v, want 27s (union without double counting)", active)
	}

	// All-wait spans fallback: should still compute active duration instead of 0.
	waitOnly := []model.SpanHeader{
		makeSpan("w1", "", "wait_1", model.SpanKindWait, base, 10*time.Minute),
		makeSpan("w2", "", "wait_2", model.SpanKindWait, base.Add(5*time.Minute), 10*time.Minute),
	}
	_, wWall, wActive := DetectIdleGaps(waitOnly, 5*time.Minute)
	if wWall != 15*time.Minute || wActive != 15*time.Minute {
		t.Errorf("wait-only fallback: wall=%v active=%v, want 15m/15m", wWall, wActive)
	}
}

func TestBuildMRIStripsFoldedActiveTime(t *testing.T) {
	base := time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)

	// 3-day trace with 2 active bursts of 6m each (12m total folded active time)
	// separated by a 71h48m idle gap.
	// Using 4 buckets -> each bucket covers 3m of folded active time:
	// Bucket 0: [0m, 3m] in burst 1
	// Bucket 1: [3m, 6m] in burst 1
	// Bucket 2: [0m, 3m] in burst 2 (after folding out 71h48m gap!)
	// Bucket 3: [3m, 6m] in burst 2
	var spans []model.SpanHeader

	// Burst 1, first half (Bucket 0): 4 repeated "search_docs" spans -> LoopDensity = 3/4 = 0.75
	for i := 0; i < 4; i++ {
		st := base.Add(time.Duration(i*30) * time.Second)
		dur := time.Duration(100+i*100) * time.Millisecond // 100, 200, 300, 400 ms
		sp := makeSpan(
			"b0-"+string(rune('a'+i)),
			"",
			"search_docs",
			model.SpanKindTool,
			st,
			dur,
		)
		sp.Tokens = model.TokenUsage{
			Input:         int64(1000 * (i + 1)),
			Output:        100,
			CachedInput:   int64(500 * (i + 1)),
			UncachedInput: int64(500 * (i + 1)),
		}
		sp.CostUSD = 0.01
		spans = append(spans, sp)
	}

	// Burst 1, second half (Bucket 1): 1 error span at 4m
	b1 := makeSpan("b1-a", "", "analyze", model.SpanKindLLM, base.Add(4*time.Minute), 1*time.Minute)
	b1.Status = model.SpanStatusError
	b1.Tokens = model.TokenUsage{Input: 8000, Output: 500, CachedInput: 0, UncachedInput: 8000}
	b1.CostUSD = 0.05
	spans = append(spans, b1)

	// Ensure burst 1 ends at 6m
	b1End := makeSpan("b1-b", "", "checkpoint", model.SpanKindTool, base.Add(5*time.Minute), 1*time.Minute)
	b1End.Tokens = model.TokenUsage{Input: 500, Output: 50}
	spans = append(spans, b1End)

	// Burst 2 starts after 71h48m gap (at 71h54m) and runs to 72h00m (6m long)
	burst2 := base.Add(71*time.Hour + 54*time.Minute)
	b2 := makeSpan("b2-a", "", "plan_fix", model.SpanKindLLM, burst2, 2*time.Minute)
	b2.Tokens = model.TokenUsage{Input: 2000, Output: 400, CachedInput: 1600, UncachedInput: 400}
	b2.CostUSD = 0.02
	spans = append(spans, b2)

	b3 := makeSpan("b3-a", "", "apply_fix", model.SpanKindTool, burst2.Add(4*time.Minute), 2*time.Minute)
	b3.Tokens = model.TokenUsage{Input: 1000, Output: 200}
	b3.CostUSD = 0.01
	spans = append(spans, b3)

	gaps, wall, _ := DetectIdleGaps(spans, 5*time.Minute)
	if wall != 72*time.Hour {
		t.Fatalf("wall = %v, want 72h", wall)
	}
	if len(gaps) != 1 {
		t.Fatalf("len(gaps) = %d, want 1", len(gaps))
	}

	strips := BuildMRIStrips(spans, gaps, 4)
	if len(strips) != 4 {
		t.Fatalf("len(strips) = %d, want 4", len(strips))
	}

	// All 4 buckets should be populated because the 71h48m gap was folded out!
	for i, s := range strips {
		if s.Index != i {
			t.Errorf("strips[%d].Index = %d, want %d", i, s.Index, i)
		}
		if s.SpanCount == 0 {
			t.Errorf("strips[%d].SpanCount = 0, expected folded active time to populate all buckets", i)
		}
	}

	// Check Bucket 0 metrics in detail
	s0 := strips[0]
	if s0.SpanCount != 4 {
		t.Errorf("strips[0].SpanCount = %d, want 4", s0.SpanCount)
	}
	if s0.MaxContextInput != 4000 {
		t.Errorf("strips[0].MaxContextInput = %d, want 4000", s0.MaxContextInput)
	}
	if math.Abs(s0.LoopDensity-0.75) > 1e-9 {
		t.Errorf("strips[0].LoopDensity = %v, want 0.75", s0.LoopDensity)
	}
	if math.Abs(s0.CacheHitRatio-0.5) > 1e-9 {
		t.Errorf("strips[0].CacheHitRatio = %v, want 0.5", s0.CacheHitRatio)
	}
	if s0.P95LatencyMs <= 0 {
		t.Errorf("strips[0].P95LatencyMs = %v, want > 0", s0.P95LatencyMs)
	}
	if math.Abs(s0.CostUSD-0.04) > 1e-9 {
		t.Errorf("strips[0].CostUSD = %v, want 0.04", s0.CostUSD)
	}

	// Check Bucket 1 error count
	if strips[1].ErrorCount != 1 {
		t.Errorf("strips[1].ErrorCount = %d, want 1", strips[1].ErrorCount)
	}
	// Check Bucket 2 cache hit ratio (1600 / 2000 = 0.8)
	if math.Abs(strips[2].CacheHitRatio-0.8) > 1e-9 {
		t.Errorf("strips[2].CacheHitRatio = %v, want 0.8", strips[2].CacheHitRatio)
	}
}

func TestClassifyWorkflowShape(t *testing.T) {
	base := time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC)

	// 1. static_dag: explicit workflow nodes/spans, no repeated LLM/tool cycles.
	staticDAG := []model.SpanHeader{
		func() model.SpanHeader {
			s := makeSpan("d1", "", "extract", model.SpanKindLLM, base, time.Second)
			s.WorkflowNode = "stage_extract"
			return s
		}(),
		func() model.SpanHeader {
			s := makeSpan("d2", "", "transform", model.SpanKindTool, base.Add(time.Second), time.Second)
			s.WorkflowNode = "stage_transform"
			return s
		}(),
		func() model.SpanHeader {
			s := makeSpan("d3", "", "load", model.SpanKindWorkflow, base.Add(2*time.Second), time.Second)
			s.WorkflowNode = "stage_load"
			return s
		}(),
	}
	if got := ClassifyWorkflowShape(staticDAG); got != model.WorkflowShapeStaticDAG {
		t.Errorf("staticDAG shape = %q, want %q", got, model.WorkflowShapeStaticDAG)
	}

	// 2. dynamic_agent: repeated LLM/tool calls, no multi-stage workflow structure.
	dynamicAgent := []model.SpanHeader{
		makeSpan("a1", "", "reason", model.SpanKindLLM, base, time.Second),
		makeSpan("a2", "a1", "search_docs", model.SpanKindTool, base.Add(time.Second), time.Second),
		makeSpan("a3", "", "reason", model.SpanKindLLM, base.Add(2*time.Second), time.Second),
		makeSpan("a4", "a3", "search_docs", model.SpanKindTool, base.Add(3*time.Second), time.Second),
	}
	if got := ClassifyWorkflowShape(dynamicAgent); got != model.WorkflowShapeDynamicAgent {
		t.Errorf("dynamicAgent shape = %q, want %q", got, model.WorkflowShapeDynamicAgent)
	}

	// 3. hybrid: explicit multi-stage workflow AND repeated agent/tool loops.
	hybrid := []model.SpanHeader{
		func() model.SpanHeader {
			s := makeSpan("h1", "", "plan_step", model.SpanKindWorkflow, base, time.Second)
			s.WorkflowNode = "plan"
			return s
		}(),
		func() model.SpanHeader {
			s := makeSpan("h2", "h1", "search_docs", model.SpanKindTool, base.Add(time.Second), time.Second)
			s.WorkflowNode = "research"
			return s
		}(),
		func() model.SpanHeader {
			s := makeSpan("h3", "h1", "search_docs", model.SpanKindTool, base.Add(2*time.Second), time.Second)
			s.WorkflowNode = "research"
			return s
		}(),
		func() model.SpanHeader {
			s := makeSpan("h4", "h1", "synthesize", model.SpanKindLLM, base.Add(3*time.Second), time.Second)
			s.WorkflowNode = "synthesize"
			return s
		}(),
	}
	if got := ClassifyWorkflowShape(hybrid); got != model.WorkflowShapeHybrid {
		t.Errorf("hybrid shape = %q, want %q", got, model.WorkflowShapeHybrid)
	}
}

func TestLoadJSONLFormatsAndNewTrace(t *testing.T) {
	base := time.Date(2026, 3, 5, 12, 0, 0, 0, time.UTC)

	// Intentionally out of chronological order to verify sorting in NewTrace.
	s2 := makeSpan("span-2", "span-1", "child_tool", model.SpanKindTool, base.Add(2*time.Second), time.Second)
	s1 := makeSpan("span-1", "", "root_agent", model.SpanKindAgent, base, 5*time.Second)
	s3 := makeSpan("span-3", "span-1", "child_llm", model.SpanKindLLM, base.Add(1*time.Second), time.Second)

	// Format (a): JSONL with blank lines
	b2, _ := json.Marshal(s2)
	b1, _ := json.Marshal(s1)
	b3, _ := json.Marshal(s3)
	jsonlInput := "\n" + string(b2) + "\n\n" + string(b1) + "\n" + string(b3) + "\n"

	trJSONL, err := LoadJSONL(strings.NewReader(jsonlInput), "mem.jsonl")
	if err != nil {
		t.Fatalf("LoadJSONL(JSONL) failed: %v", err)
	}
	assertLoadedTrace(t, trJSONL, "trace-test-001", "mem.jsonl")

	// Format (b): JSON array
	arrBytes, _ := json.Marshal([]model.SpanHeader{s2, s1, s3})
	trArr, err := LoadJSONL(strings.NewReader(string(arrBytes)), "mem.json")
	if err != nil {
		t.Fatalf("LoadJSONL(JSON array) failed: %v", err)
	}
	assertLoadedTrace(t, trArr, "trace-test-001", "mem.json")

	// Format (c): Wrapped JSON object (both compact and pretty-printed)
	wrapped := struct {
		TraceID string             `json:"trace_id"`
		Source  string             `json:"source"`
		Spans   []model.SpanHeader `json:"spans"`
	}{
		TraceID: "custom-wrapped-id",
		Source:  "langgraph-export",
		Spans:   []model.SpanHeader{s2, s1, s3},
	}
	wrappedCompact, _ := json.Marshal(wrapped)
	trWrapCompact, err := LoadJSONL(strings.NewReader(string(wrappedCompact)), "fallback.json")
	if err != nil {
		t.Fatalf("LoadJSONL(wrapped compact) failed: %v", err)
	}
	assertLoadedTrace(t, trWrapCompact, "custom-wrapped-id", "langgraph-export")

	wrappedPretty, _ := json.MarshalIndent(wrapped, "", "  ")
	trWrapPretty, err := LoadJSONL(strings.NewReader(string(wrappedPretty)), "fallback.json")
	if err != nil {
		t.Fatalf("LoadJSONL(wrapped pretty) failed: %v", err)
	}
	assertLoadedTrace(t, trWrapPretty, "custom-wrapped-id", "langgraph-export")

	// LoadFile round-trip
	tmpPath := filepath.Join(t.TempDir(), "sample.jsonl")
	if err := os.WriteFile(tmpPath, []byte(jsonlInput), 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	trFile, err := LoadFile(tmpPath)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	assertLoadedTrace(t, trFile, "trace-test-001", tmpPath)

	// Invalid span error (EndTime before StartTime)
	badSpan := s1
	badSpan.EndTime = badSpan.StartTime.Add(-1 * time.Second)
	badBytes, _ := json.Marshal(badSpan)
	if _, err := LoadJSONL(strings.NewReader(string(badBytes)+"\n"), "bad.jsonl"); err == nil {
		t.Fatal("expected error for invalid span (end_time precedes start_time), got nil")
	}

	// Invalid span error (missing span_id)
	missingID := s1
	missingID.SpanID = ""
	if _, err := NewTrace("", "mem", []model.SpanHeader{missingID}); err == nil {
		t.Fatal("expected error for span missing span_id, got nil")
	}
}

func assertLoadedTrace(t *testing.T, tr *Trace, wantTraceID, wantSource string) {
	t.Helper()
	if tr.TraceID != wantTraceID {
		t.Errorf("TraceID = %q, want %q", tr.TraceID, wantTraceID)
	}
	if tr.Source != wantSource {
		t.Errorf("Source = %q, want %q", tr.Source, wantSource)
	}
	if len(tr.Spans) != 3 {
		t.Fatalf("len(Spans) = %d, want 3", len(tr.Spans))
	}
	// Chronological order: span-1 (t+0s), span-3 (t+1s), span-2 (t+2s)
	wantOrder := []string{"span-1", "span-3", "span-2"}
	for i, wantID := range wantOrder {
		if tr.Spans[i].SpanID != wantID {
			t.Errorf("Spans[%d].SpanID = %q, want %q", i, tr.Spans[i].SpanID, wantID)
		}
	}
	// O(1) SpanByID lookup
	got, ok := tr.SpanByID("span-3")
	if !ok || got.Name != "child_llm" {
		t.Errorf("SpanByID(span-3) = (%+v, %v), want child_llm/true", got, ok)
	}
	// Chronological Children lookup
	kids := tr.Children("span-1")
	if len(kids) != 2 || kids[0].SpanID != "span-3" || kids[1].SpanID != "span-2" {
		t.Errorf("Children(span-1) = %+v, want [span-3, span-2]", kids)
	}
}
