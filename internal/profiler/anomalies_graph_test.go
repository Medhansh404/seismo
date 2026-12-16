package profiler

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func buildTestTrace(spans []model.SpanHeader) *Trace {
	ordered := sortedSpansCopy(spans)
	t := &Trace{
		TraceID:  "trace-test",
		Source:   "unit-test",
		Spans:    ordered,
		byID:     make(map[string]int, len(ordered)),
		children: make(map[string][]int),
	}
	for i, s := range ordered {
		t.byID[s.SpanID] = i
	}
	for i, s := range ordered {
		if s.ParentSpanID != "" {
			if _, ok := t.byID[s.ParentSpanID]; ok {
				t.children[s.ParentSpanID] = append(t.children[s.ParentSpanID], i)
			}
		}
	}
	return t
}

func TestDetectAnomalies_FirstRootErrorVsCascadingParent(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	episodes := []model.Episode{
		{
			ID:    "ep-1",
			Index: 0,
			Start: base,
			End:   base.Add(20 * time.Second),
		},
	}

	spans := []model.SpanHeader{
		{
			SpanID:         "parent-wrapper",
			TraceID:        "t1",
			Name:           "agent.run",
			Kind:           model.SpanKindAgent,
			StartTime:      base,
			EndTime:        base.Add(10 * time.Second),
			Status:         model.SpanStatusError,
			ErrorSignature: "wrapped: downstream failed",
		},
		{
			SpanID:         "mid-wrapper",
			TraceID:        "t1",
			ParentSpanID:   "parent-wrapper",
			Name:           "workflow.step",
			Kind:           model.SpanKindWorkflow,
			StartTime:      base.Add(1 * time.Second),
			EndTime:        base.Add(6 * time.Second),
			Status:         model.SpanStatusError,
			ErrorSignature: "step failed",
		},
		{
			SpanID:         "root-leaf-err",
			TraceID:        "t1",
			ParentSpanID:   "mid-wrapper",
			Name:           "tool.db_query",
			Kind:           model.SpanKindTool,
			StartTime:      base.Add(2 * time.Second),
			EndTime:        base.Add(3 * time.Second),
			Status:         model.SpanStatusError,
			ErrorSignature: "SQLSTATE 42P01: table not found",
		},
		{
			SpanID:         "later-unrelated-err",
			TraceID:        "t1",
			ParentSpanID:   "parent-wrapper",
			Name:           "tool.cleanup",
			Kind:           model.SpanKindTool,
			StartTime:      base.Add(7 * time.Second),
			EndTime:        base.Add(8 * time.Second),
			Status:         model.SpanStatusError,
			ErrorSignature: "cleanup timeout",
		},
	}

	bms := DetectAnomalies(spans, episodes, DefaultConfig())
	if len(bms) != 1 {
		t.Fatalf("expected 1 anomaly bookmark, got %d: %+v", len(bms), bms)
	}
	bm := bms[0]
	if bm.Kind != model.AnomalyFirstRootError {
		t.Fatalf("expected kind %q, got %q", model.AnomalyFirstRootError, bm.Kind)
	}
	if bm.Severity != "critical" {
		t.Fatalf("expected severity critical, got %q", bm.Severity)
	}
	if bm.SpanID != "root-leaf-err" {
		t.Fatalf("expected causal root span root-leaf-err, got %q", bm.SpanID)
	}
	if bm.EpisodeID != "ep-1" {
		t.Fatalf("expected episode ep-1, got %q", bm.EpisodeID)
	}
	if !strings.Contains(bm.Summary, "tool.db_query") || !strings.Contains(bm.Summary, "SQLSTATE 42P01") {
		t.Fatalf("expected summary to include span name and error signature, got %q", bm.Summary)
	}
}

func TestDetectAnomalies_LoopWindow(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("single-node loop ignores wait spans", func(t *testing.T) {
		var spans []model.SpanHeader
		for i := 0; i < 6; i++ {
			st := base.Add(time.Duration(i*2) * time.Second)
			spans = append(spans, model.SpanHeader{
				SpanID:       fmt.Sprintf("search-%d", i),
				TraceID:      "t1",
				Name:         "web_search",
				WorkflowNode: "search_node",
				Kind:         model.SpanKindTool,
				StartTime:    st,
				EndTime:      st.Add(200 * time.Millisecond),
				Tokens:       model.TokenUsage{Input: 100, Output: 50},
				Status:       model.SpanStatusOK,
			})
			// Interleave wait spans that must be ignored by the sliding window.
			spans = append(spans, model.SpanHeader{
				SpanID:    fmt.Sprintf("wait-%d", i),
				TraceID:   "t1",
				Name:      "backoff",
				Kind:      model.SpanKindWait,
				StartTime: st.Add(300 * time.Millisecond),
				EndTime:   st.Add(1500 * time.Millisecond),
				Status:    model.SpanStatusOK,
			})
		}

		bms := DetectAnomalies(spans, nil, DefaultConfig())
		var found *model.AnomalyBookmark
		for i := range bms {
			if bms[i].Kind == model.AnomalyLoopWindow {
				found = &bms[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("expected loop_window anomaly, got %+v", bms)
		}
		if found.Severity != "high" {
			t.Fatalf("expected severity high, got %q", found.Severity)
		}
		if found.SpanID != "search-0" {
			t.Fatalf("expected first span search-0, got %q", found.SpanID)
		}
		if !strings.Contains(found.Summary, "search_node") || !strings.Contains(found.Summary, "6 repetitions") || !strings.Contains(found.Summary, "900 tokens") {
			t.Fatalf("unexpected loop summary: %q", found.Summary)
		}
	})

	t.Run("two-step cycle detected", func(t *testing.T) {
		var spans []model.SpanHeader
		for i := 0; i < 4; i++ {
			stA := base.Add(time.Duration(i*2) * time.Second)
			stB := stA.Add(500 * time.Millisecond)
			spans = append(spans,
				model.SpanHeader{
					SpanID:    fmt.Sprintf("plan-%d", i),
					TraceID:   "t1",
					Name:      "planner",
					Kind:      model.SpanKindLLM,
					StartTime: stA,
					EndTime:   stA.Add(200 * time.Millisecond),
					Tokens:    model.TokenUsage{Input: 200, Output: 100},
					Status:    model.SpanStatusOK,
				},
				model.SpanHeader{
					SpanID:    fmt.Sprintf("tool-%d", i),
					TraceID:   "t1",
					Name:      "grep",
					Kind:      model.SpanKindTool,
					StartTime: stB,
					EndTime:   stB.Add(200 * time.Millisecond),
					Tokens:    model.TokenUsage{Input: 50, Output: 50},
					Status:    model.SpanStatusOK,
				},
			)
		}

		bms := DetectAnomalies(spans, nil, DefaultConfig())
		var found *model.AnomalyBookmark
		for i := range bms {
			if bms[i].Kind == model.AnomalyLoopWindow {
				found = &bms[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("expected loop_window anomaly for 2-step cycle, got %+v", bms)
		}
		if found.SpanID != "plan-0" {
			t.Fatalf("expected first span plan-0, got %q", found.SpanID)
		}
		if !strings.Contains(found.Summary, "planner -> grep") || !strings.Contains(found.Summary, "1600 tokens") {
			t.Fatalf("expected 2-step cycle summary with combined tokens, got %q", found.Summary)
		}
	})
}

func TestDetectAnomalies_TokenCliff(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		{SpanID: "llm-1", TraceID: "t1", Name: "step1", Kind: model.SpanKindLLM, StartTime: base, EndTime: base.Add(100 * time.Millisecond), Tokens: model.TokenUsage{Input: 400, Output: 100}, Status: model.SpanStatusOK},
		{SpanID: "llm-2", TraceID: "t1", Name: "step2", Kind: model.SpanKindLLM, StartTime: base.Add(1 * time.Second), EndTime: base.Add(1100 * time.Millisecond), Tokens: model.TokenUsage{Input: 450, Output: 100}, Status: model.SpanStatusOK},
		{SpanID: "llm-3", TraceID: "t1", Name: "step3", Kind: model.SpanKindLLM, StartTime: base.Add(2 * time.Second), EndTime: base.Add(2100 * time.Millisecond), Tokens: model.TokenUsage{Input: 500, Output: 100}, Status: model.SpanStatusOK},
		{SpanID: "llm-4", TraceID: "t1", Name: "step4", Kind: model.SpanKindLLM, StartTime: base.Add(3 * time.Second), EndTime: base.Add(3100 * time.Millisecond), Tokens: model.TokenUsage{Input: 2200, Output: 300}, Status: model.SpanStatusOK},
		{SpanID: "llm-5", TraceID: "t1", Name: "huge_dump", Kind: model.SpanKindLLM, StartTime: base.Add(4 * time.Second), EndTime: base.Add(4100 * time.Millisecond), Tokens: model.TokenUsage{Input: 5000, Output: 500}, Status: model.SpanStatusOK},
	}

	bms := DetectAnomalies(spans, nil, DefaultConfig())
	var found *model.AnomalyBookmark
	for i := range bms {
		if bms[i].Kind == model.AnomalyTokenCliff {
			found = &bms[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("expected token_cliff anomaly, got %+v", bms)
	}
	if found.Severity != "high" {
		t.Fatalf("expected severity high, got %q", found.Severity)
	}
	if found.SpanID != "llm-5" {
		t.Fatalf("expected sharpest cliff span llm-5, got %q", found.SpanID)
	}
}

func TestDetectAnomalies_P95Outlier(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("duration outlier", func(t *testing.T) {
		var spans []model.SpanHeader
		for i := 0; i < 25; i++ {
			st := base.Add(time.Duration(i) * time.Second)
			spans = append(spans, model.SpanHeader{
				SpanID:    fmt.Sprintf("tool-%d", i),
				TraceID:   "t1",
				Name:      fmt.Sprintf("tool-%d", i),
				Kind:      model.SpanKindTool,
				StartTime: st,
				EndTime:   st.Add(100 * time.Millisecond),
				Status:    model.SpanStatusOK,
			})
		}
		spans = append(spans, model.SpanHeader{
			SpanID:    "tool-slow",
			TraceID:   "t1",
			Name:      "slow_fetch",
			Kind:      model.SpanKindTool,
			StartTime: base.Add(30 * time.Second),
			EndTime:   base.Add(35 * time.Second), // 5000ms
			Status:    model.SpanStatusOK,
		})

		bms := DetectAnomalies(spans, nil, DefaultConfig())
		var found *model.AnomalyBookmark
		for i := range bms {
			if bms[i].Kind == model.AnomalyP95Outlier {
				found = &bms[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("expected p95_outlier anomaly, got %+v", bms)
		}
		if found.Severity != "medium" {
			t.Fatalf("expected severity medium, got %q", found.Severity)
		}
		if found.SpanID != "tool-slow" {
			t.Fatalf("expected span tool-slow, got %q", found.SpanID)
		}
	})

	t.Run("ttft outlier", func(t *testing.T) {
		var spans []model.SpanHeader
		for i := 0; i < 25; i++ {
			st := base.Add(time.Duration(i) * time.Second)
			spans = append(spans, model.SpanHeader{
				SpanID:    fmt.Sprintf("llm-%d", i),
				TraceID:   "t1",
				Name:      fmt.Sprintf("llm-%d", i),
				Kind:      model.SpanKindLLM,
				StartTime: st,
				EndTime:   st.Add(200 * time.Millisecond),
				TTFTMs:    40,
				Tokens:    model.TokenUsage{Input: 200, Output: 50},
				Status:    model.SpanStatusOK,
			})
		}
		spans = append(spans, model.SpanHeader{
			SpanID:    "llm-ttft-spike",
			TraceID:   "t1",
			Name:      "cold_start_llm",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(30 * time.Second),
			EndTime:   base.Add(30*time.Second + 950*time.Millisecond), // under 1000ms duration floor
			TTFTMs:    850,                                             // > max(2*p95TTFT, 500)
			Tokens:    model.TokenUsage{Input: 200, Output: 50},
			Status:    model.SpanStatusOK,
		})

		bms := DetectAnomalies(spans, nil, DefaultConfig())
		var found *model.AnomalyBookmark
		for i := range bms {
			if bms[i].Kind == model.AnomalyP95Outlier {
				found = &bms[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("expected p95_outlier anomaly for TTFT spike, got %+v", bms)
		}
		if found.SpanID != "llm-ttft-spike" {
			t.Fatalf("expected span llm-ttft-spike, got %q", found.SpanID)
		}
		if !strings.Contains(found.Summary, "TTFT") {
			t.Fatalf("expected TTFT in summary, got %q", found.Summary)
		}
	})
}

func TestDetectAnomalies_ContextBloat(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	episodes := []model.Episode{
		{ID: "ep-bloat", Index: 0, Start: base, End: base.Add(10 * time.Second)},
	}

	inputs := []int64{1000, 1500, 2200, 3100, 4500}
	var spans []model.SpanHeader
	for i, in := range inputs {
		st := base.Add(time.Duration(i) * time.Second)
		spans = append(spans, model.SpanHeader{
			SpanID:    fmt.Sprintf("turn-%d", i),
			TraceID:   "t1",
			Name:      fmt.Sprintf("chat-turn-%d", i),
			Kind:      model.SpanKindLLM,
			StartTime: st,
			EndTime:   st.Add(200 * time.Millisecond),
			Tokens:    model.TokenUsage{Input: in, Output: 100},
			Status:    model.SpanStatusOK,
		})
	}

	bms := DetectAnomalies(spans, episodes, DefaultConfig())
	var found *model.AnomalyBookmark
	for i := range bms {
		if bms[i].Kind == model.AnomalyContextBloat {
			found = &bms[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("expected context_bloat anomaly, got %+v", bms)
	}
	if found.Severity != "high" {
		t.Fatalf("expected severity high, got %q", found.Severity)
	}
	if found.SpanID != "turn-4" {
		t.Fatalf("expected peak span turn-4, got %q", found.SpanID)
	}
	if found.EpisodeID != "ep-bloat" {
		t.Fatalf("expected episode ep-bloat, got %q", found.EpisodeID)
	}
}

func TestDetectAnomalies_CacheMissSpike(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		{
			SpanID:    "llm-warm",
			TraceID:   "t1",
			Name:      "turn-1",
			Kind:      model.SpanKindLLM,
			StartTime: base,
			EndTime:   base.Add(100 * time.Millisecond),
			Tokens:    model.TokenUsage{CachedInput: 1600, UncachedInput: 400, Output: 100}, // 80% hit, 2000 input
			Status:    model.SpanStatusOK,
		},
		{
			SpanID:    "llm-small-ignored",
			TraceID:   "t1",
			Name:      "turn-small",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(1 * time.Second),
			EndTime:   base.Add(1100 * time.Millisecond),
			Tokens:    model.TokenUsage{Input: 200, CachedInput: 0, UncachedInput: 200, Output: 20}, // below 1000 min input
			Status:    model.SpanStatusOK,
		},
		{
			SpanID:    "llm-cache-drop",
			TraceID:   "t1",
			Name:      "turn-drop",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(2 * time.Second),
			EndTime:   base.Add(2100 * time.Millisecond),
			Tokens:    model.TokenUsage{CachedInput: 100, UncachedInput: 1900, Output: 100}, // 5% hit
			Status:    model.SpanStatusOK,
		},
		{
			SpanID:    "llm-later-drop",
			TraceID:   "t1",
			Name:      "turn-drop-2",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(3 * time.Second),
			EndTime:   base.Add(3100 * time.Millisecond),
			Tokens:    model.TokenUsage{CachedInput: 0, UncachedInput: 2000, Output: 100}, // 0% hit
			Status:    model.SpanStatusOK,
		},
	}

	bms := DetectAnomalies(spans, nil, DefaultConfig())
	var found *model.AnomalyBookmark
	for i := range bms {
		if bms[i].Kind == model.AnomalyCacheMissSpike {
			found = &bms[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("expected cache_miss_spike anomaly, got %+v", bms)
	}
	if found.Severity != "medium" {
		t.Fatalf("expected severity medium, got %q", found.Severity)
	}
	if found.SpanID != "llm-cache-drop" {
		t.Fatalf("expected first drop span llm-cache-drop, got %q", found.SpanID)
	}
}

func TestDetectAnomalies_DeterministicSorting(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	// Combine a critical error (late timestamp), a high loop (early timestamp), and a medium cache drop.
	var spans []model.SpanHeader
	for i := 0; i < 4; i++ {
		st := base.Add(time.Duration(i) * time.Second)
		cached := int64(1600)
		uncached := int64(400)
		if i == 3 {
			cached = 100
			uncached = 1900
		}
		spans = append(spans, model.SpanHeader{
			SpanID:    fmt.Sprintf("s-%d", i),
			TraceID:   "t1",
			Name:      "repeat_llm",
			Kind:      model.SpanKindLLM,
			StartTime: st,
			EndTime:   st.Add(100 * time.Millisecond),
			Tokens:    model.TokenUsage{CachedInput: cached, UncachedInput: uncached, Output: 50},
			Status:    model.SpanStatusOK,
		})
	}
	spans = append(spans, model.SpanHeader{
		SpanID:         "late-err",
		TraceID:        "t1",
		Name:           "final_tool",
		Kind:           model.SpanKindTool,
		StartTime:      base.Add(10 * time.Second),
		EndTime:        base.Add(10*time.Second + 100*time.Millisecond),
		Status:         model.SpanStatusError,
		ErrorSignature: "boom",
	})

	bms := DetectAnomalies(spans, nil, DefaultConfig())
	if len(bms) < 3 {
		t.Fatalf("expected at least 3 anomalies, got %d: %+v", len(bms), bms)
	}
	if bms[0].Severity != "critical" {
		t.Fatalf("expected critical first, got %+v", bms)
	}
	for i := 1; i < len(bms); i++ {
		if severityRank(bms[i].Severity) < severityRank(bms[i-1].Severity) {
			t.Fatalf("bookmarks not sorted by severity: %+v", bms)
		}
	}
}

func TestBuildStateGraph_Compresses400IterationLoop(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		{
			SpanID:       "root",
			TraceID:      "t1",
			Name:         "orchestrator",
			WorkflowNode: "agent",
			Kind:         model.SpanKindAgent,
			StartTime:    base,
			EndTime:      base.Add(400 * time.Second),
			Status:       model.SpanStatusOK,
		},
	}

	for i := 0; i < 400; i++ {
		st := base.Add(time.Duration(i) * time.Second)
		dur := 100 * time.Millisecond
		status := model.SpanStatusOK
		if i == 399 {
			dur = 500 * time.Millisecond
			status = model.SpanStatusError
		}
		spans = append(spans, model.SpanHeader{
			SpanID:       fmt.Sprintf("iter-%03d", i),
			TraceID:      "t1",
			ParentSpanID: "root",
			Name:         "search_tool",
			Kind:         model.SpanKindTool,
			StartTime:    st,
			EndTime:      st.Add(dur),
			Tokens:       model.TokenUsage{Input: 80, Output: 20},
			CostUSD:      0.001,
			Status:       status,
		})
	}

	edges := BuildStateGraph(spans)
	if len(edges) != 2 {
		t.Fatalf("expected 400-iteration loop under parent to compress into 2 edges, got %d: %+v", len(edges), edges)
	}

	// Sorted by TotalTokens desc: search_tool -> search_tool (399 * 100 = 39900) before agent -> search_tool (100).
	loopEdge := edges[0]
	if loopEdge.From != "search_tool" || loopEdge.To != "search_tool" {
		t.Fatalf("expected top edge search_tool -> search_tool, got %s -> %s", loopEdge.From, loopEdge.To)
	}
	if loopEdge.Count != 399 {
		t.Fatalf("expected loop edge count 399, got %d", loopEdge.Count)
	}
	if loopEdge.TotalTokens != 39900 {
		t.Fatalf("expected loop edge total tokens 39900, got %d", loopEdge.TotalTokens)
	}
	if loopEdge.ErrorCount != 1 {
		t.Fatalf("expected loop edge error count 1, got %d", loopEdge.ErrorCount)
	}
	if math.Abs(loopEdge.TotalCostUSD-0.399) > 1e-6 {
		t.Fatalf("expected loop edge cost ~0.399, got %f", loopEdge.TotalCostUSD)
	}
	if loopEdge.P95DurationMs < 99.0 || loopEdge.P95DurationMs > 101.0 {
		t.Fatalf("expected loop edge p95 ~100ms, got %f", loopEdge.P95DurationMs)
	}

	entryEdge := edges[1]
	if entryEdge.From != "agent" || entryEdge.To != "search_tool" || entryEdge.Count != 1 {
		t.Fatalf("expected second edge agent -> search_tool (count 1), got %+v", entryEdge)
	}
}

func TestComputeCriticalPath_ParallelSiblings(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	spans := []model.SpanHeader{
		{
			SpanID:    "root",
			TraceID:   "t1",
			Name:      "agent.run",
			Kind:      model.SpanKindAgent,
			StartTime: base,
			EndTime:   base.Add(1000 * time.Millisecond),
			Status:    model.SpanStatusOK,
		},
		{
			SpanID:       "fast",
			TraceID:      "t1",
			ParentSpanID: "root",
			Name:         "fast_tool",
			Kind:         model.SpanKindTool,
			StartTime:    base.Add(10 * time.Millisecond),
			EndTime:      base.Add(210 * time.Millisecond), // 200ms, overlaps with slow
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:       "slow",
			TraceID:      "t1",
			ParentSpanID: "root",
			Name:         "slow_branch",
			Kind:         model.SpanKindWorkflow,
			StartTime:    base.Add(10 * time.Millisecond),
			EndTime:      base.Add(910 * time.Millisecond), // 900ms
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:       "slow_llm",
			TraceID:      "t1",
			ParentSpanID: "slow",
			Name:         "gpt-5",
			Kind:         model.SpanKindLLM,
			StartTime:    base.Add(20 * time.Millisecond),
			EndTime:      base.Add(820 * time.Millisecond), // 800ms
			Tokens:       model.TokenUsage{Input: 1000, Output: 200},
			CostUSD:      0.02,
			Status:       model.SpanStatusOK,
		},
	}

	tr := buildTestTrace(spans)
	cp := ComputeCriticalPath(tr)

	if math.Abs(cp.TotalDurationMs-1000.0) > 1e-6 {
		t.Fatalf("expected total duration 1000ms, got %f", cp.TotalDurationMs)
	}
	if len(cp.Steps) != 3 {
		t.Fatalf("expected 3 critical path steps, got %d: %+v", len(cp.Steps), cp.Steps)
	}
	wantIDs := []string{"root", "slow", "slow_llm"}
	wantSelf := []float64{100.0, 100.0, 800.0}
	for i := range wantIDs {
		if cp.Steps[i].SpanID != wantIDs[i] {
			t.Fatalf("step %d: expected SpanID %q, got %q", i, wantIDs[i], cp.Steps[i].SpanID)
		}
		if math.Abs(cp.Steps[i].SelfMs-wantSelf[i]) > 1e-6 {
			t.Fatalf("step %d (%s): expected SelfMs %.1f, got %.1f", i, wantIDs[i], wantSelf[i], cp.Steps[i].SelfMs)
		}
	}
}

func TestBuildFlamegraph_DualCurrencyAndEpisodeFilter(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	episodes := []model.Episode{
		{ID: "ep-1", Index: 0, Start: base, End: base.Add(2 * time.Second)},
		{ID: "ep-2", Index: 1, Start: base.Add(10 * time.Second), End: base.Add(15 * time.Second)},
	}

	spans := []model.SpanHeader{
		{
			SpanID:    "root",
			TraceID:   "t1",
			Name:      "workflow",
			Kind:      model.SpanKindWorkflow,
			StartTime: base,
			EndTime:   base.Add(1000 * time.Millisecond),
			// Container span with 0 own tokens; should roll up children's tokens.
			Status: model.SpanStatusOK,
		},
		{
			SpanID:       "child-a",
			TraceID:      "t1",
			ParentSpanID: "root",
			Name:         "llm-a",
			Kind:         model.SpanKindLLM,
			StartTime:    base.Add(100 * time.Millisecond),
			EndTime:      base.Add(600 * time.Millisecond), // 500ms
			Tokens:       model.TokenUsage{Input: 800, Output: 200},
			CostUSD:      0.01,
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:       "child-b",
			TraceID:      "t1",
			ParentSpanID: "root",
			Name:         "llm-b",
			Kind:         model.SpanKindLLM,
			StartTime:    base.Add(400 * time.Millisecond),
			EndTime:      base.Add(800 * time.Millisecond), // overlaps child-a by 200ms; union is [100, 800] = 700ms
			Tokens:       model.TokenUsage{Input: 400, Output: 100},
			CostUSD:      0.005,
			Status:       model.SpanStatusOK,
		},
		{
			SpanID:    "ep2-span",
			TraceID:   "t1",
			Name:      "later-llm",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(11 * time.Second),
			EndTime:   base.Add(12 * time.Second),
			Tokens:    model.TokenUsage{Input: 300, Output: 50},
			CostUSD:   0.003,
			Status:    model.SpanStatusOK,
		},
	}

	tr := buildTestTrace(spans)

	// Full trace flamegraph.
	allNodes := BuildFlamegraph(tr, "", episodes)
	if len(allNodes) != 4 {
		t.Fatalf("expected 4 flame nodes, got %d", len(allNodes))
	}
	byID := make(map[string]FlameNode, len(allNodes))
	for _, n := range allNodes {
		byID[n.SpanID] = n
	}

	root := byID["root"]
	if root.Depth != 0 || root.StartOffsetMs != 0 {
		t.Fatalf("unexpected root depth/offset: %+v", root)
	}
	// Root duration 1000ms minus union of children [100,800] (700ms) = 300ms.
	if math.Abs(root.SelfDurationMs-300.0) > 1e-6 {
		t.Fatalf("expected root SelfDurationMs 300, got %f", root.SelfDurationMs)
	}
	if root.TotalTokens != 1500 || root.SelfTokens != 0 {
		t.Fatalf("expected root TotalTokens=1500 SelfTokens=0, got %d / %d", root.TotalTokens, root.SelfTokens)
	}
	if math.Abs(root.CostUSD-0.015) > 1e-6 {
		t.Fatalf("expected root rolled-up CostUSD 0.015, got %f", root.CostUSD)
	}

	childA := byID["child-a"]
	if childA.Depth != 1 || childA.TotalTokens != 1000 || childA.SelfTokens != 1000 {
		t.Fatalf("unexpected child-a node: %+v", childA)
	}

	// Episode-filtered flamegraph.
	ep2Nodes := BuildFlamegraph(tr, "ep-2", episodes)
	if len(ep2Nodes) != 1 {
		t.Fatalf("expected 1 node in ep-2, got %d: %+v", len(ep2Nodes), ep2Nodes)
	}
	if ep2Nodes[0].SpanID != "ep2-span" || ep2Nodes[0].StartOffsetMs != 0 || ep2Nodes[0].Depth != 0 {
		t.Fatalf("unexpected ep-2 node: %+v", ep2Nodes[0])
	}
}
