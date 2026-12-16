package profiler

import (
	"fmt"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func makeFlowSpan(id, parent, name string, kind model.SpanKind, start time.Time, dur time.Duration, inTok, outTok, cachedTok int64, cost float64, status model.SpanStatus) model.SpanHeader {
	return model.SpanHeader{
		SpanID:       id,
		TraceID:      "trace-flow",
		ParentSpanID: parent,
		Name:         name,
		Kind:         kind,
		Model:        "gpt-4o",
		StartTime:    start,
		EndTime:      start.Add(dur),
		Tokens: model.TokenUsage{
			Input:       inTok,
			Output:      outTok,
			CachedInput: cachedTok,
		},
		CostUSD: cost,
		Status:  status,
	}
}

func TestBuildContextFlow_EdgesAndContextDelta(t *testing.T) {
	base := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		makeFlowSpan("root", "", "agent_run", model.SpanKindAgent, base, 5*time.Second, 0, 0, 0, 0, model.SpanStatusOK),
		makeFlowSpan("llm-1", "root", "plan", model.SpanKindLLM, base.Add(100*time.Millisecond), time.Second, 1000, 200, 400, 0.01, model.SpanStatusOK),
		makeFlowSpan("tool-1", "root", "search", model.SpanKindTool, base.Add(1200*time.Millisecond), 500*time.Millisecond, 0, 0, 0, 0, model.SpanStatusOK),
		makeFlowSpan("llm-2", "root", "synthesize", model.SpanKindLLM, base.Add(2000*time.Millisecond), time.Second, 2600, 350, 1300, 0.025, model.SpanStatusError),
	}

	tr, err := NewTrace("trace-flow", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	flow := BuildContextFlow(tr, "", nil, true, 300)
	if flow.TotalSpans != 4 || flow.FoldedSpans != 0 || flow.Truncated {
		t.Fatalf("unexpected flow metadata: total=%d folded=%d truncated=%v", flow.TotalSpans, flow.FoldedSpans, flow.Truncated)
	}
	if len(flow.Nodes) != 4 {
		t.Fatalf("len(Nodes) = %d, want 4", len(flow.Nodes))
	}

	// Verify 1-based chronological sequence and depths.
	wantIDs := []string{"root", "llm-1", "tool-1", "llm-2"}
	wantDepths := []int{0, 1, 1, 1}
	wantDeltas := []int64{0, 0, 0, 1600}
	for i, n := range flow.Nodes {
		if n.ID != wantIDs[i] || n.Seq != i+1 || n.Depth != wantDepths[i] {
			t.Fatalf("node[%d] = {id:%s seq:%d depth:%d}, want {id:%s seq:%d depth:%d}",
				i, n.ID, n.Seq, n.Depth, wantIDs[i], i+1, wantDepths[i])
		}
		if n.ContextDelta != wantDeltas[i] {
			t.Fatalf("node[%d] ContextDelta = %d, want %d", i, n.ContextDelta, wantDeltas[i])
		}
	}

	if flow.Nodes[1].CacheHitRatio != 0.4 {
		t.Fatalf("llm-1 CacheHitRatio = %v, want 0.4", flow.Nodes[1].CacheHitRatio)
	}
	if flow.Nodes[3].CacheHitRatio != 0.5 || flow.Nodes[3].ErrorCount != 1 {
		t.Fatalf("llm-2 unexpected metrics: cache=%v err=%d", flow.Nodes[3].CacheHitRatio, flow.Nodes[3].ErrorCount)
	}

	// Verify both spawn (root->children) and next (sibling X->Y) edges.
	edgeKey := func(from, to, kind string) string { return from + "->" + to + ":" + kind }
	gotEdges := make(map[string]FlowEdge, len(flow.Edges))
	for _, e := range flow.Edges {
		gotEdges[edgeKey(e.From, e.To, e.Kind)] = e
	}
	required := []string{
		"root->llm-1:spawn",
		"root->tool-1:spawn",
		"root->llm-2:spawn",
		"llm-1->tool-1:next",
		"tool-1->llm-2:next",
	}
	for _, k := range required {
		if _, ok := gotEdges[k]; !ok {
			t.Fatalf("missing required edge %q in %+v", k, flow.Edges)
		}
	}
	if !gotEdges["tool-1->llm-2:next"].IsError || gotEdges["tool-1->llm-2:next"].ContextDelta != 1600 {
		t.Fatalf("unexpected llm-2 next edge: %+v", gotEdges["tool-1->llm-2:next"])
	}
}

func TestBuildContextFlow_Fold400Repeats(t *testing.T) {
	base := time.Date(2026, 3, 1, 11, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, 0, 402)
	spans = append(spans, makeFlowSpan("root", "", "agent", model.SpanKindAgent, base, 10*time.Minute, 0, 0, 0, 0, model.SpanStatusOK))

	for i := 0; i < 400; i++ {
		status := model.SpanStatusOK
		if i == 17 || i == 250 {
			status = model.SpanStatusError
		}
		spans = append(spans, makeFlowSpan(
			fmt.Sprintf("poll-%03d", i),
			"root",
			"poll_status",
			model.SpanKindTool,
			base.Add(time.Duration(i+1)*100*time.Millisecond),
			50*time.Millisecond,
			10, 5, 0, 0.001,
			status,
		))
	}
	spans = append(spans, makeFlowSpan("done", "root", "finish", model.SpanKindLLM, base.Add(2*time.Minute), 500*time.Millisecond, 500, 100, 0, 0.01, model.SpanStatusOK))

	tr, err := NewTrace("trace-fold", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	flow := BuildContextFlow(tr, "", nil, true, 300)
	if flow.TotalSpans != 402 {
		t.Fatalf("TotalSpans = %d, want 402", flow.TotalSpans)
	}
	if flow.FoldedSpans != 399 {
		t.Fatalf("FoldedSpans = %d, want 399", flow.FoldedSpans)
	}
	if flow.Truncated {
		t.Fatalf("expected Truncated=false when folded to 3 nodes")
	}
	if len(flow.Nodes) != 3 {
		t.Fatalf("len(Nodes) = %d, want 3", len(flow.Nodes))
	}

	folded := flow.Nodes[1]
	if folded.RepeatCount != 400 {
		t.Fatalf("RepeatCount = %d, want 400", folded.RepeatCount)
	}
	if folded.SpanID != "poll-017" {
		t.Fatalf("SpanID = %q, want poll-017 (first error span in run)", folded.SpanID)
	}
	if folded.InputTokens != 4000 || folded.OutputTokens != 2000 || folded.ErrorCount != 2 {
		t.Fatalf("folded sums mismatch: in=%d out=%d err=%d", folded.InputTokens, folded.OutputTokens, folded.ErrorCount)
	}
	if folded.DurationMs < 19999 || folded.DurationMs > 20001 {
		t.Fatalf("folded DurationMs = %v, want 20000", folded.DurationMs)
	}
	if folded.Status != model.SpanStatusError {
		t.Fatalf("folded Status = %q, want error", folded.Status)
	}

	// Unfolded mode should cap at limit and mark Truncated=true.
	unfolded := BuildContextFlow(tr, "", nil, false, 50)
	if !unfolded.Truncated || len(unfolded.Nodes) != 50 || unfolded.FoldedSpans != 0 {
		t.Fatalf("unfolded mismatch: len=%d folded=%d truncated=%v", len(unfolded.Nodes), unfolded.FoldedSpans, unfolded.Truncated)
	}
}

func TestBuildContextFlow_EpisodeScoping(t *testing.T) {
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		makeFlowSpan("ep1-a", "", "step_a", model.SpanKindLLM, base, time.Second, 500, 100, 0, 0.01, model.SpanStatusOK),
		makeFlowSpan("ep1-b", "ep1-a", "step_b", model.SpanKindTool, base.Add(2*time.Second), time.Second, 0, 0, 0, 0, model.SpanStatusOK),
		makeFlowSpan("ep2-a", "", "step_c", model.SpanKindLLM, base.Add(20*time.Minute), time.Second, 1500, 200, 0, 0.02, model.SpanStatusOK),
	}

	tr, err := NewTrace("trace-ep", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}
	cfg := DefaultConfig()
	gaps, _, _ := DetectIdleGaps(tr.Spans, cfg.IdleGapThreshold)
	eps := SegmentEpisodes(tr.Spans, gaps, cfg)
	if len(eps) != 2 {
		t.Fatalf("expected 2 episodes, got %d", len(eps))
	}

	flow := BuildContextFlow(tr, eps[1].ID, eps, true, 300)
	if flow.TotalSpans != 1 || len(flow.Nodes) != 1 {
		t.Fatalf("expected 1 span in episode 2, got total=%d nodes=%d", flow.TotalSpans, len(flow.Nodes))
	}
	if flow.Nodes[0].SpanID != "ep2-a" || flow.Nodes[0].EpisodeID != eps[1].ID {
		t.Fatalf("unexpected episode 2 node: %+v", flow.Nodes[0])
	}

	missing := BuildContextFlow(tr, "ep-does-not-exist", eps, true, 300)
	if len(missing.Nodes) != 0 || len(missing.Edges) != 0 || missing.TotalSpans != 0 {
		t.Fatalf("expected empty flow for missing episode, got %+v", missing)
	}
}

func TestBuildContextFlow_100kSpansSpeedAndTruncation(t *testing.T) {
	const total = 100_000
	base := time.Date(2026, 3, 1, 13, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, total)
	spans[0] = makeFlowSpan("s-0", "", "root", model.SpanKindAgent, base, time.Hour, 0, 0, 0, 0, model.SpanStatusOK)
	for i := 1; i < total; i++ {
		spans[i] = model.SpanHeader{
			SpanID:       fmt.Sprintf("s-%d", i),
			TraceID:      "trace-100k",
			ParentSpanID: "s-0",
			Name:         fmt.Sprintf("step-%d", i),
			Kind:         model.SpanKindTool,
			StartTime:    base.Add(time.Duration(i) * time.Millisecond),
			EndTime:      base.Add(time.Duration(i+1) * time.Millisecond),
			Status:       model.SpanStatusOK,
		}
	}
	tr := &Trace{TraceID: "trace-100k", Source: "bench", Spans: spans}

	start := time.Now()
	flow := BuildContextFlow(tr, "", nil, true, 300)
	elapsed := time.Since(start)

	if flow.TotalSpans != total {
		t.Fatalf("TotalSpans = %d, want %d", flow.TotalSpans, total)
	}
	if !flow.Truncated || len(flow.Nodes) != 300 {
		t.Fatalf("expected Truncated=true and 300 nodes, got truncated=%v len=%d", flow.Truncated, len(flow.Nodes))
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("BuildContextFlow(100k spans) took %v, expected fast O(n) execution", elapsed)
	}

	// Verify hard cap of 1500 is enforced.
	capped := BuildContextFlow(tr, "", nil, true, 5000)
	if len(capped.Nodes) != hardFlowMaxNodes || !capped.Truncated {
		t.Fatalf("expected hard cap %d, got len=%d truncated=%v", hardFlowMaxNodes, len(capped.Nodes), capped.Truncated)
	}
}
