package profiler

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func TestPercentile(t *testing.T) {
	if got := Percentile(nil, 95); got != 0 {
		t.Fatalf("expected 0 for nil slice, got %v", got)
	}
	if got := Percentile([]float64{}, 50); got != 0 {
		t.Fatalf("expected 0 for empty slice, got %v", got)
	}
	if got := Percentile([]float64{42.5}, 95); got != 42.5 {
		t.Fatalf("expected 42.5 for single element, got %v", got)
	}

	input := []float64{50, 10, 40, 20, 30}
	orig := append([]float64(nil), input...)

	if got := Percentile(input, 0); got != 10 {
		t.Fatalf("p0 = %v, want 10", got)
	}
	if got := Percentile(input, 50); got != 30 {
		t.Fatalf("p50 = %v, want 30", got)
	}
	if got := Percentile(input, 100); got != 50 {
		t.Fatalf("p100 = %v, want 50", got)
	}
	if got := Percentile(input, -10); got != 10 {
		t.Fatalf("p(-10) = %v, want 10", got)
	}
	if got := Percentile(input, 150); got != 50 {
		t.Fatalf("p(150) = %v, want 50", got)
	}
	// p95 on [10,20,30,40,50]: rank = 0.95*4 = 3.8 => 40*0.2 + 50*0.8 = 48.0
	if got := Percentile(input, 95); math.Abs(got-48.0) > 1e-9 {
		t.Fatalf("p95 = %v, want 48.0", got)
	}

	// Verify input slice was not mutated.
	for i := range input {
		if input[i] != orig[i] {
			t.Fatalf("input mutated at index %d: got %v, want %v", i, input[i], orig[i])
		}
	}
}

func TestEstimateTokens(t *testing.T) {
	if got := EstimateTokens(""); got != 0 {
		t.Fatalf("empty string = %d, want 0", got)
	}
	if got := EstimateTokens("a"); got != 1 {
		t.Fatalf("1-char string = %d, want 1", got)
	}
	if got := EstimateTokens(strings.Repeat("x", 35)); got != 10 {
		t.Fatalf("35-char string = %d, want 10", got)
	}
	if got := EstimateTokens(strings.Repeat("x", 36)); got != 11 {
		t.Fatalf("36-char string = %d, want 11", got)
	}
}

func buildSampleTrace(t *testing.T) *Trace {
	t.Helper()
	base := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)

	spans := []model.SpanHeader{
		{
			SpanID:         "root-1",
			TraceID:        "tr-sample",
			Name:           "agent.run",
			Kind:           model.SpanKindWorkflow,
			WorkflowNode:   "agent.run",
			StartTime:      base,
			EndTime:        base.Add(30 * time.Second),
			Tokens:         model.TokenUsage{Input: 3000, Output: 600, CachedInput: 1500, UncachedInput: 1500},
			CostUSD:        0.06,
			Status:         model.SpanStatusError,
			ErrorSignature: "AgentFailed",
		},
		{
			SpanID:       "llm-1",
			TraceID:      "tr-sample",
			ParentSpanID: "root-1",
			Name:         "plan",
			Kind:         model.SpanKindLLM,
			Model:        "gpt-4o",
			WorkflowNode: "planner",
			StartTime:    base.Add(1 * time.Second),
			EndTime:      base.Add(5 * time.Second),
			Tokens:       model.TokenUsage{Input: 2000, Output: 400, CachedInput: 1500, UncachedInput: 500},
			CostUSD:      0.04,
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:         "tool-1",
			TraceID:        "tr-sample",
			ParentSpanID:   "root-1",
			Name:           "search_docs",
			Kind:           model.SpanKindTool,
			WorkflowNode:   "search",
			StartTime:      base.Add(6 * time.Second),
			EndTime:        base.Add(14 * time.Second),
			Tokens:         model.TokenUsage{Input: 500, Output: 100, UncachedInput: 500},
			CostUSD:        0.01,
			Status:         model.SpanStatusError,
			ErrorSignature: "TimeoutError",
		},
		{
			SpanID:       "llm-2",
			TraceID:      "tr-sample",
			ParentSpanID: "root-1",
			Name:         "summarize",
			Kind:         model.SpanKindLLM,
			Model:        "claude-sonnet",
			WorkflowNode: "summarizer",
			StartTime:    base.Add(15 * time.Second),
			EndTime:      base.Add(25 * time.Second),
			Tokens:       model.TokenUsage{Input: 500, Output: 100, UncachedInput: 500},
			CostUSD:      0.01,
			Status:       model.SpanStatusOK,
		},
		// Episode 2 after a 20-minute idle gap.
		{
			SpanID:         "tool-2",
			TraceID:        "tr-sample",
			Name:           "search_docs",
			Kind:           model.SpanKindTool,
			WorkflowNode:   "search",
			StartTime:      base.Add(20*time.Minute + 30*time.Second),
			EndTime:        base.Add(20*time.Minute + 35*time.Second),
			Tokens:         model.TokenUsage{Input: 100, Output: 50, UncachedInput: 100},
			CostUSD:        0.002,
			Status:         model.SpanStatusError,
			ErrorSignature: "TimeoutError",
		},
	}

	tr, err := NewTrace("tr-sample", "test://sample", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}
	return tr
}

func TestTriageAndFormatCompact(t *testing.T) {
	// Nil trace safety.
	if empty := Triage(nil, Config{}); empty.SpanCount != 0 {
		t.Fatalf("expected 0 spans for nil trace, got %d", empty.SpanCount)
	}

	tr := buildSampleTrace(t)
	summary := Triage(tr, DefaultConfig())

	if summary.TraceID != "tr-sample" {
		t.Fatalf("TraceID = %q, want tr-sample", summary.TraceID)
	}
	if summary.SpanCount != 5 {
		t.Fatalf("SpanCount = %d, want 5", summary.SpanCount)
	}
	if summary.ErrorCount != 3 {
		t.Fatalf("ErrorCount = %d, want 3", summary.ErrorCount)
	}
	if len(summary.IdleGaps) != 1 {
		t.Fatalf("IdleGaps = %d, want 1", len(summary.IdleGaps))
	}
	if len(summary.Episodes) != 2 {
		t.Fatalf("Episodes = %d, want 2", len(summary.Episodes))
	}
	if summary.Tokens.Total() != 7350 {
		t.Fatalf("Tokens.Total() = %d, want 7350", summary.Tokens.Total())
	}

	compact := FormatTriageCompact(summary)
	if !strings.Contains(compact, "tr-sample") {
		t.Errorf("compact digest missing trace ID:\n%s", compact)
	}
	if !strings.Contains(compact, "Next: seismo episodes | graph | hotspots | errors | span --id <id>") {
		t.Errorf("compact digest missing next-step hint:\n%s", compact)
	}
	if tok := EstimateTokens(compact); tok > 300 {
		t.Errorf("compact digest exceeded 300 tokens: %d\n%s", tok, compact)
	}
}

func TestProfile(t *testing.T) {
	if empty := Profile(nil, Config{}); empty.Summary.SpanCount != 0 {
		t.Fatalf("expected empty profile for nil trace")
	}

	tr := buildSampleTrace(t)
	rep := Profile(tr, DefaultConfig())

	if rep.Summary.SpanCount != 5 {
		t.Fatalf("Summary.SpanCount = %d, want 5", rep.Summary.SpanCount)
	}
	if len(rep.ByModel) != 2 {
		t.Fatalf("ByModel len = %d, want 2", len(rep.ByModel))
	}
	if rep.ByModel[0].Key != "gpt-4o" {
		t.Errorf("top model = %q, want gpt-4o", rep.ByModel[0].Key)
	}
	if len(rep.ByKind) != 3 {
		t.Fatalf("ByKind len = %d, want 3", len(rep.ByKind))
	}
	if len(rep.ByNode) == 0 {
		t.Fatalf("expected non-empty ByNode breakdown")
	}
	// Verify ByModel sorted by Tokens.Total() desc.
	for i := 1; i < len(rep.ByModel); i++ {
		if rep.ByModel[i].Tokens.Total() > rep.ByModel[i-1].Tokens.Total() {
			t.Errorf("ByModel not sorted desc at %d", i)
		}
	}
	if len(rep.Strips) == 0 {
		t.Errorf("expected non-empty MRI strips")
	}
	if len(rep.CriticalPath.Steps) == 0 {
		t.Errorf("expected non-empty CriticalPath")
	}
	if len(rep.StateGraph) == 0 {
		t.Errorf("expected non-empty StateGraph")
	}
}

func TestHotspots(t *testing.T) {
	tr := buildSampleTrace(t)

	// Default metric (empty -> tokens).
	hs, err := Hotspots(tr, "", 3)
	if err != nil {
		t.Fatalf("Hotspots default error: %v", err)
	}
	if len(hs) != 3 || hs[0].SpanID != "root-1" || hs[0].Metric != "tokens" {
		t.Fatalf("unexpected default hotspots: %+v", hs)
	}

	// Cost metric.
	hs, err = Hotspots(tr, "cost", 2)
	if err != nil || len(hs) != 2 || hs[0].SpanID != "root-1" {
		t.Fatalf("unexpected cost hotspots: err=%v, hs=%+v", err, hs)
	}

	// Duration metric.
	hs, err = Hotspots(tr, "duration", 2)
	if err != nil || len(hs) != 2 || hs[0].SpanID != "root-1" {
		t.Fatalf("unexpected duration hotspots: err=%v, hs=%+v", err, hs)
	}

	// P95 metric (grouped by node).
	hs, err = Hotspots(tr, "p95", 5)
	if err != nil || len(hs) == 0 || hs[0].Key != "agent.run" {
		t.Fatalf("unexpected p95 hotspots: err=%v, hs=%+v", err, hs)
	}

	// Cache misses metric (ranks uncached input tokens).
	hs, err = Hotspots(tr, "cache_misses", 5)
	if err != nil || len(hs) == 0 || hs[0].SpanID != "root-1" || hs[0].Value != 1500 {
		t.Fatalf("unexpected cache_misses hotspots: err=%v, hs=%+v", err, hs)
	}

	// Errors metric (grouped by node).
	hs, err = Hotspots(tr, "errors", 5)
	if err != nil || len(hs) != 2 || hs[0].Key != "search" || hs[0].ErrorCount != 2 {
		t.Fatalf("unexpected errors hotspots: err=%v, hs=%+v", err, hs)
	}

	// Unknown metric returns error.
	if _, err := Hotspots(tr, "bogus_metric", 5); err == nil {
		t.Fatalf("expected error for unknown metric")
	}
}

func TestErrors(t *testing.T) {
	tr := buildSampleTrace(t)
	groups := Errors(tr)

	if len(groups) != 2 {
		t.Fatalf("expected 2 error groups, got %d: %+v", len(groups), groups)
	}
	// tool-1 (TimeoutError) is a child of root-1 (AgentFailed), so TimeoutError is the causal root cause!
	if !groups[0].IsRootCause || groups[0].Signature != "TimeoutError" {
		t.Fatalf("expected TimeoutError as root cause first, got %+v", groups[0])
	}
	if groups[0].Count != 2 || groups[0].FirstSpanID != "tool-1" || groups[0].EpisodeID != "ep-1" {
		t.Errorf("unexpected root error group fields: %+v", groups[0])
	}
	if len(groups[0].AffectedNodes) != 1 || groups[0].AffectedNodes[0] != "search" {
		t.Errorf("unexpected AffectedNodes: %+v", groups[0].AffectedNodes)
	}
	if groups[1].IsRootCause || groups[1].Signature != "AgentFailed" {
		t.Errorf("expected AgentFailed as non-root second group, got %+v", groups[1])
	}
}

func TestDiff(t *testing.T) {
	base := buildSampleTrace(t)

	// Build a regressed head trace with extra tokens, cost, errors, and a looped edge.
	t0 := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)
	headSpans := []model.SpanHeader{
		{
			SpanID:       "h-root",
			TraceID:      "tr-head",
			Name:         "agent.run",
			Kind:         model.SpanKindWorkflow,
			WorkflowNode: "agent.run",
			StartTime:    t0,
			EndTime:      t0.Add(60 * time.Second),
			Tokens:       model.TokenUsage{Input: 10000, Output: 2000, CachedInput: 1000, UncachedInput: 9000},
			CostUSD:      0.25,
			Status:       model.SpanStatusError,
		},
		{
			SpanID:       "h-llm-1",
			TraceID:      "tr-head",
			ParentSpanID: "h-root",
			Name:         "plan",
			Kind:         model.SpanKindLLM,
			Model:        "gpt-4o",
			WorkflowNode: "planner",
			StartTime:    t0.Add(1 * time.Second),
			EndTime:      t0.Add(20 * time.Second),
			Tokens:       model.TokenUsage{Input: 6000, Output: 1000, CachedInput: 500, UncachedInput: 5500},
			CostUSD:      0.15,
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:         "h-tool-1",
			TraceID:        "tr-head",
			ParentSpanID:   "h-root",
			Name:           "search_docs",
			Kind:           model.SpanKindTool,
			WorkflowNode:   "search",
			StartTime:      t0.Add(21 * time.Second),
			EndTime:        t0.Add(55 * time.Second),
			Tokens:         model.TokenUsage{Input: 4000, Output: 1000, UncachedInput: 4000},
			CostUSD:        0.10,
			Status:         model.SpanStatusError,
			ErrorSignature: "RateLimit",
		},
	}
	head, err := NewTrace("tr-head", "test://head", headSpans)
	if err != nil {
		t.Fatalf("NewTrace head failed: %v", err)
	}

	diff := Diff(base, head, DefaultConfig())
	if diff.BaseTraceID != "tr-sample" || diff.HeadTraceID != "tr-head" {
		t.Fatalf("unexpected trace IDs: %+v", diff)
	}
	if diff.DeltaTokens <= 0 {
		t.Errorf("expected positive DeltaTokens, got %d", diff.DeltaTokens)
	}
	if diff.DeltaCostUSD <= 0 {
		t.Errorf("expected positive DeltaCostUSD, got %v", diff.DeltaCostUSD)
	}
	if diff.HeadP95Ms <= diff.BaseP95Ms {
		t.Errorf("expected HeadP95Ms (%v) > BaseP95Ms (%v)", diff.HeadP95Ms, diff.BaseP95Ms)
	}
	if diff.HeadCacheHitRatio >= diff.BaseCacheHitRatio {
		t.Errorf("expected cache hit ratio regression: base=%v head=%v", diff.BaseCacheHitRatio, diff.HeadCacheHitRatio)
	}
	if len(diff.RegressedEdges) == 0 {
		t.Errorf("expected regressed edges in diff")
	}
}

func TestInspectSpan(t *testing.T) {
	tr := buildSampleTrace(t)
	summary := Triage(tr, DefaultConfig())

	detail, err := InspectSpan(tr, "root-1", summary.Episodes)
	if err != nil {
		t.Fatalf("InspectSpan(root-1) failed: %v", err)
	}
	if detail.Header.SpanID != "root-1" {
		t.Fatalf("SpanID = %q, want root-1", detail.Header.SpanID)
	}
	if detail.ChildCount != 3 || len(detail.Children) != 3 {
		t.Fatalf("ChildCount = %d, len(Children) = %d, want 3", detail.ChildCount, len(detail.Children))
	}
	// root-1 is 30s; children cover [1s,5s] (4s) + [6s,14s] (8s) + [15s,25s] (10s) = 22s => self = 8s = 8000ms.
	if math.Abs(detail.SelfDurationMs-8000.0) > 1e-6 {
		t.Errorf("SelfDurationMs = %v, want 8000", detail.SelfDurationMs)
	}
	// root-1 total tokens = 3600; children = 2400 + 600 + 600 = 3600 => self = 0.
	if detail.SelfTokens != 0 {
		t.Errorf("SelfTokens = %d, want 0", detail.SelfTokens)
	}
	if detail.EpisodeID != "ep-1" {
		t.Errorf("EpisodeID = %q, want ep-1", detail.EpisodeID)
	}
	if detail.SiblingCount != 1 {
		t.Errorf("SiblingCount = %d, want 1 (tool-2 is also a root)", detail.SiblingCount)
	}

	childDetail, err := InspectSpan(tr, "llm-1", summary.Episodes)
	if err != nil {
		t.Fatalf("InspectSpan(llm-1) failed: %v", err)
	}
	if childDetail.ParentName != "agent.run" {
		t.Errorf("ParentName = %q, want agent.run", childDetail.ParentName)
	}
	if childDetail.SiblingCount != 2 {
		t.Errorf("SiblingCount = %d, want 2", childDetail.SiblingCount)
	}

	if _, err := InspectSpan(tr, "does-not-exist", summary.Episodes); err == nil {
		t.Errorf("expected error for missing span")
	}
	if _, err := InspectSpan(nil, "root-1", nil); err == nil {
		t.Errorf("expected error for nil trace")
	}
}

func TestTriageCompactTokenBudget(t *testing.T) {
	// Build a 5,000-span trace with 20 episodes and conditions triggering all 6 anomaly kinds.
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	const (
		numEpisodes     = 20
		spansPerEpisode = 250
	)
	spans := make([]model.SpanHeader, 0, numEpisodes*spansPerEpisode)

	for ep := 0; ep < numEpisodes; ep++ {
		epStart := base.Add(time.Duration(ep) * time.Hour) // 1h apart => 20 episodes
		for j := 0; j < spansPerEpisode; j++ {
			st := epStart.Add(time.Duration(j) * 500 * time.Millisecond)
			dur := 200 * time.Millisecond
			kind := model.SpanKindLLM
			name := fmt.Sprintf("step_%d", j%7)
			node := name
			modelName := "gpt-4o"
			inTok := int64(1200)
			outTok := int64(200)
			cached := int64(900)
			uncached := int64(300)
			status := model.SpanStatusOK
			errSig := ""

			// 1. First root error in ep 0
			if ep == 0 && j == 10 {
				status = model.SpanStatusError
				errSig = "UpstreamTimeoutError: connection reset by peer after 30s"
				kind = model.SpanKindTool
				name = "fetch_doc"
				node = "fetch_doc"
			}
			// 2. Loop window in ep 1
			if ep == 1 && j >= 20 && j < 35 {
				kind = model.SpanKindTool
				name = "retry_search"
				node = "retry_search"
			}
			// 3. Token cliff in ep 2
			if ep == 2 && j == 50 {
				inTok = 25000
				outTok = 5000
				cached = 2000
				uncached = 23000
			}
			// 4. P95 latency outlier in ep 3
			if ep == 3 && j == 60 {
				dur = 45 * time.Second
			}
			// 5. Context bloat in ep 4
			if ep == 4 && j >= 10 && j < 20 {
				inTok = int64(1500 + (j-10)*1000)
				cached = inTok / 2
				uncached = inTok - cached
			}
			// 6. Cache miss spike in ep 5
			if ep == 5 && j == 40 {
				inTok = 4000
				cached = 100
				uncached = 3900
			}

			spans = append(spans, model.SpanHeader{
				SpanID:         fmt.Sprintf("sp-%02d-%04d", ep, j),
				TraceID:        "tr-budget-5000-spans-long-identifier",
				Name:           name,
				Kind:           kind,
				Model:          modelName,
				WorkflowNode:   node,
				StartTime:      st,
				EndTime:        st.Add(dur),
				Tokens:         model.TokenUsage{Input: inTok, Output: outTok, CachedInput: cached, UncachedInput: uncached},
				CostUSD:        0.005,
				Status:         status,
				ErrorSignature: errSig,
			})
		}
	}

	tr, err := NewTrace("tr-budget-5000-spans-long-identifier", "test://budget", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	summary := Triage(tr, DefaultConfig())
	if len(summary.Episodes) != numEpisodes {
		t.Fatalf("Episodes = %d, want %d", len(summary.Episodes), numEpisodes)
	}

	// Ensure all 6 anomaly kinds are represented in the summary we format.
	seenKinds := make(map[model.AnomalyKind]bool)
	for _, a := range summary.Anomalies {
		seenKinds[a.Kind] = true
	}
	allKinds := []model.AnomalyKind{
		model.AnomalyFirstRootError,
		model.AnomalyLoopWindow,
		model.AnomalyTokenCliff,
		model.AnomalyP95Outlier,
		model.AnomalyContextBloat,
		model.AnomalyCacheMissSpike,
	}
	for _, k := range allKinds {
		if !seenKinds[k] {
			summary.Anomalies = append(summary.Anomalies, model.AnomalyBookmark{
				Kind:      k,
				SpanID:    "sp-synthetic-bookmark",
				EpisodeID: "ep-1",
				Timestamp: base,
				Severity:  "high",
				Summary:   "Synthetic long anomaly description with extra context to stress the compact formatter budget",
			})
		}
	}

	compact := FormatTriageCompact(summary)
	est := EstimateTokens(compact)
	if est > 300 {
		t.Fatalf("FormatTriageCompact exceeded ADR-0004 budget: %d tokens (> 300)\n%s", est, compact)
	}
	if !strings.Contains(compact, "Next: seismo") {
		t.Errorf("missing next-step hint in compact digest:\n%s", compact)
	}
}

func generate100kTrace(tb testing.TB) *Trace {
	tb.Helper()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	const (
		numEpisodes     = 20
		spansPerEpisode = 5000 // 100,000 total spans across ~3 days
	)
	spans := make([]model.SpanHeader, 0, numEpisodes*spansPerEpisode)
	nodes := []string{"planner", "retrieve", "synthesize", "verify", "tool_exec"}

	for ep := 0; ep < numEpisodes; ep++ {
		epStart := base.Add(time.Duration(ep) * 3 * time.Hour) // ~60h wall span
		rootID := fmt.Sprintf("r-%d", ep)
		spans = append(spans, model.SpanHeader{
			SpanID:       rootID,
			TraceID:      "tr-100k-3day",
			Name:         "episode.root",
			Kind:         model.SpanKindWorkflow,
			WorkflowNode: "episode.root",
			StartTime:    epStart,
			EndTime:      epStart.Add(15 * time.Minute),
			Tokens:       model.TokenUsage{Input: 1000, Output: 200, CachedInput: 600, UncachedInput: 400},
			CostUSD:      0.002,
			Status:       model.SpanStatusOK,
		})
		for j := 1; j < spansPerEpisode; j++ {
			st := epStart.Add(time.Duration(j) * 150 * time.Millisecond)
			node := nodes[j%len(nodes)]
			kind := model.SpanKindLLM
			if j%3 == 0 {
				kind = model.SpanKindTool
			}
			status := model.SpanStatusOK
			errSig := ""
			if j == 2500 {
				status = model.SpanStatusError
				errSig = "TransientError"
			}
			spans = append(spans, model.SpanHeader{
				SpanID:         fmt.Sprintf("s-%d-%d", ep, j),
				TraceID:        "tr-100k-3day",
				ParentSpanID:   rootID,
				Name:           node,
				Kind:           kind,
				Model:          "gpt-4o",
				WorkflowNode:   node,
				StartTime:      st,
				EndTime:        st.Add(100 * time.Millisecond),
				Tokens:         model.TokenUsage{Input: 800, Output: 120, CachedInput: 500, UncachedInput: 300},
				CostUSD:        0.001,
				Status:         status,
				ErrorSignature: errSig,
			})
		}
	}

	tr, err := NewTrace("tr-100k-3day", "bench://100k", spans)
	if err != nil {
		tb.Fatalf("NewTrace(100k) failed: %v", err)
	}
	return tr
}

func TestProfile100kSpansScale(t *testing.T) {
	tr := generate100kTrace(t)
	if len(tr.Spans) != 100000 {
		t.Fatalf("expected 100000 spans, got %d", len(tr.Spans))
	}

	start := time.Now()
	summary := Triage(tr, DefaultConfig())
	edges := BuildStateGraph(tr.Spans)
	hotspots, err := Hotspots(tr, "tokens", 10)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Hotspots failed: %v", err)
	}
	if summary.SpanCount != 100000 {
		t.Fatalf("SpanCount = %d, want 100000", summary.SpanCount)
	}
	if len(summary.Episodes) != 20 {
		t.Fatalf("Episodes = %d, want 20", len(summary.Episodes))
	}
	if len(edges) == 0 {
		t.Fatalf("expected non-empty StateGraph")
	}
	if len(hotspots) != 10 {
		t.Fatalf("expected 10 hotspots, got %d", len(hotspots))
	}
	if est := EstimateTokens(FormatTriageCompact(summary)); est > 300 {
		t.Fatalf("100k compact triage exceeded 300 tokens: %d", est)
	}
	t.Logf("100k-span Triage+StateGraph+Hotspots completed in %s", elapsed)
}

func BenchmarkTriage100kSpans(b *testing.B) {
	tr := generate100kTrace(b)
	cfg := DefaultConfig()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Triage(tr, cfg)
	}
}
