package profiler

import (
	"fmt"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func makeWindowTrace(t *testing.T, n int) *Trace {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, n)
	for i := range n {
		start := base.Add(time.Duration(i) * time.Second)
		spans[i] = model.SpanHeader{
			SpanID:    fmt.Sprintf("sp-%03d", i),
			TraceID:   "tr-window",
			Name:      fmt.Sprintf("step-%d", i),
			Kind:      model.SpanKindLLM,
			StartTime: start,
			EndTime:   start.Add(500 * time.Millisecond),
			Status:    model.SpanStatusOK,
		}
	}
	tr, err := NewTrace("tr-window", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}
	return tr
}

func TestSelectSpanWindowValidation(t *testing.T) {
	tr := makeWindowTrace(t, 5)

	cases := []struct {
		name  string
		trace *Trace
		opts  WindowOptions
	}{
		{name: "nil trace", trace: nil, opts: WindowOptions{SpanID: "sp-000"}},
		{name: "empty span_id", trace: tr, opts: WindowOptions{}},
		{name: "missing anchor", trace: tr, opts: WindowOptions{SpanID: "missing"}},
		{name: "missing to_span_id", trace: tr, opts: WindowOptions{SpanID: "sp-001", ToSpanID: "missing"}},
		{name: "unindexed trace", trace: &Trace{Spans: tr.Spans}, opts: WindowOptions{SpanID: "sp-000"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := SelectSpanWindow(tc.trace, tc.opts); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestSelectSpanWindowAnchorAndBounds(t *testing.T) {
	tr := makeWindowTrace(t, 15)

	win, err := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-005", Before: 2, After: 3})
	if err != nil {
		t.Fatalf("SelectSpanWindow failed: %v", err)
	}
	if win.StartIndex != 3 || win.EndIndex != 8 || win.TotalMatched != 6 || win.Truncated {
		t.Fatalf("unexpected window bounds: %+v", win)
	}
	if len(win.Spans) != 6 || win.Spans[0].SpanID != "sp-003" || win.Spans[5].SpanID != "sp-008" {
		t.Fatalf("unexpected spans: len=%d first=%s last=%s", len(win.Spans), win.Spans[0].SpanID, win.Spans[len(win.Spans)-1].SpanID)
	}
	if win.PrevSpanID != "sp-002" || win.NextSpanID != "sp-009" {
		t.Fatalf("unexpected cursors: prev=%q next=%q", win.PrevSpanID, win.NextSpanID)
	}

	// Mutating returned slice must not affect trace.Spans.
	win.Spans[0].Name = "mutated"
	if tr.Spans[3].Name == "mutated" {
		t.Fatalf("returned Spans aliased trace.Spans")
	}

	// Clamping at edges and negative before/after.
	edgeStart, err := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-000", Before: -5, After: -2})
	if err != nil {
		t.Fatalf("edgeStart failed: %v", err)
	}
	if edgeStart.StartIndex != 0 || edgeStart.EndIndex != 0 || edgeStart.PrevSpanID != "" || edgeStart.NextSpanID != "sp-001" {
		t.Fatalf("unexpected edgeStart: %+v", edgeStart)
	}

	edgeEnd, err := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-014", Before: 1, After: 10})
	if err != nil {
		t.Fatalf("edgeEnd failed: %v", err)
	}
	if edgeEnd.StartIndex != 13 || edgeEnd.EndIndex != 14 || edgeEnd.PrevSpanID != "sp-012" || edgeEnd.NextSpanID != "" {
		t.Fatalf("unexpected edgeEnd: %+v", edgeEnd)
	}
}

func TestSelectSpanWindowRangeAndTruncation(t *testing.T) {
	tr := makeWindowTrace(t, 40)

	// Reversed ToSpanID order should normalize lo/hi.
	win, err := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-020", ToSpanID: "sp-005", Before: 2, After: 2})
	if err != nil {
		t.Fatalf("reversed range failed: %v", err)
	}
	// lo=5, hi=20 -> expanded 3..22 (20 matched), default max 10 -> 3..12.
	if win.StartIndex != 3 || win.EndIndex != 12 || win.TotalMatched != 20 || !win.Truncated {
		t.Fatalf("unexpected truncated range: %+v", win)
	}
	if win.AnchorSpanID != "sp-020" || win.ToSpanID != "sp-005" {
		t.Fatalf("unexpected anchor metadata: %+v", win)
	}
	if win.PrevSpanID != "sp-002" || win.NextSpanID != "sp-013" {
		t.Fatalf("unexpected cursors: prev=%q next=%q", win.PrevSpanID, win.NextSpanID)
	}

	// MaxSpans above HardWindowMaxSpans clamps to HardWindowMaxSpans.
	hardWin, err := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-000", After: 39, MaxSpans: 100})
	if err != nil {
		t.Fatalf("hard clamp failed: %v", err)
	}
	if len(hardWin.Spans) != HardWindowMaxSpans || hardWin.TotalMatched != 40 || !hardWin.Truncated {
		t.Fatalf("expected hard clamp to %d, got len=%d total=%d trunc=%v", HardWindowMaxSpans, len(hardWin.Spans), hardWin.TotalMatched, hardWin.Truncated)
	}
	if hardWin.NextSpanID != "sp-025" || hardWin.PrevSpanID != "" {
		t.Fatalf("unexpected hardWin cursors: prev=%q next=%q", hardWin.PrevSpanID, hardWin.NextSpanID)
	}
}

func TestSelectSpanWindowSlidingNavigation(t *testing.T) {
	tr := makeWindowTrace(t, 12)
	var visited []string
	cursor := "sp-000"
	for cursor != "" {
		win, err := SelectSpanWindow(tr, WindowOptions{SpanID: cursor, After: 4, MaxSpans: 5})
		if err != nil {
			t.Fatalf("slide failed at %s: %v", cursor, err)
		}
		for _, sp := range win.Spans {
			visited = append(visited, sp.SpanID)
		}
		cursor = win.NextSpanID
	}
	if len(visited) != 12 {
		t.Fatalf("expected 12 visited spans, got %d", len(visited))
	}
	for i, id := range visited {
		want := fmt.Sprintf("sp-%03d", i)
		if id != want {
			t.Fatalf("visited[%d] = %s, want %s", i, id, want)
		}
	}
}

func TestSelectLookaheadSpans(t *testing.T) {
	tr := makeWindowTrace(t, 20)

	if got := SelectLookaheadSpans(nil, SpanWindow{}, 4); got != nil {
		t.Fatalf("expected nil for nil trace, got %v", got)
	}
	if got := SelectLookaheadSpans(tr, SpanWindow{StartIndex: 5, EndIndex: 8}, 0); got != nil {
		t.Fatalf("expected nil for count=0, got %v", got)
	}

	// Middle window: count=4 -> 4 forward + 2 backward.
	win, _ := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-008", Before: 1, After: 1})
	got := SelectLookaheadSpans(tr, win, 4)
	want := []string{"sp-010", "sp-011", "sp-012", "sp-013", "sp-006", "sp-005"}
	if len(got) != len(want) {
		t.Fatalf("got %d lookahead spans, want %d", len(got), len(want))
	}
	for i, id := range want {
		if got[i].SpanID != id {
			t.Fatalf("lookahead[%d] = %s, want %s", i, got[i].SpanID, id)
		}
	}

	// count=1 in middle: forward only.
	gotOne := SelectLookaheadSpans(tr, win, 1)
	if len(gotOne) != 1 || gotOne[0].SpanID != "sp-010" {
		t.Fatalf("unexpected count=1 lookahead: %+v", gotOne)
	}

	// Near end of trace: 1 forward + 3 backward (remaining budget).
	endWin, _ := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-018"})
	gotEnd := SelectLookaheadSpans(tr, endWin, 4)
	wantEnd := []string{"sp-019", "sp-017", "sp-016", "sp-015"}
	if len(gotEnd) != len(wantEnd) {
		t.Fatalf("got %d end lookahead spans, want %d", len(gotEnd), len(wantEnd))
	}
	for i, id := range wantEnd {
		if gotEnd[i].SpanID != id {
			t.Fatalf("end lookahead[%d] = %s, want %s", i, gotEnd[i].SpanID, id)
		}
	}

	// Whole trace in window -> nil.
	fullWin, _ := SelectSpanWindow(tr, WindowOptions{SpanID: "sp-000", After: 19, MaxSpans: 25})
	if gotFull := SelectLookaheadSpans(tr, fullWin, 4); gotFull != nil {
		t.Fatalf("expected nil when full trace in window, got %d", len(gotFull))
	}
}

func TestSelectDescendantsPriorityAndChronology(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mk := func(id, parent string, offsetSec int, status model.SpanStatus, inBytes, outBytes int64) model.SpanHeader {
		st := base.Add(time.Duration(offsetSec) * time.Second)
		return model.SpanHeader{
			SpanID:       id,
			TraceID:      "tr-desc",
			ParentSpanID: parent,
			Name:         id,
			Kind:         model.SpanKindTool,
			StartTime:    st,
			EndTime:      st.Add(100 * time.Millisecond),
			Status:       status,
			Payload: model.PayloadRef{
				InputBytes:  inBytes,
				OutputBytes: outBytes,
			},
		}
	}

	// Place depth-2 "t1-early" before depth-1 "t1-late" to verify chronological order within a tier.
	spans := []model.SpanHeader{
		mk("root", "", 0, model.SpanStatusOK, 0, 0),
		mk("t4-child", "root", 1, model.SpanStatusOK, 0, 0),
		mk("t1-early", "t4-child", 2, model.SpanStatusError, 128, 0),
		mk("t2-payload", "root", 3, model.SpanStatusOK, 0, 64),
		mk("t3-err", "root", 4, model.SpanStatusError, 0, 0),
		mk("t1-late", "root", 5, model.SpanStatusError, 0, 32),
		mk("t4-deep", "t2-payload", 6, model.SpanStatusOK, 0, 0),
	}

	tr, err := NewTrace("tr-desc", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	got := SelectDescendants(tr, "root", 3, 10, nil)
	wantOrder := []struct {
		id    string
		depth int
	}{
		{"t1-early", 2},
		{"t1-late", 1},
		{"t2-payload", 1},
		{"t3-err", 1},
		{"t4-child", 1},
		{"t4-deep", 2},
	}
	if len(got) != len(wantOrder) {
		t.Fatalf("got %d descendants, want %d", len(got), len(wantOrder))
	}
	for i, w := range wantOrder {
		if got[i].Span.SpanID != w.id || got[i].Depth != w.depth {
			t.Fatalf("got[%d] = (%s, depth=%d), want (%s, depth=%d)", i, got[i].Span.SpanID, got[i].Depth, w.id, w.depth)
		}
	}

	// Limit respected.
	limited := SelectDescendants(tr, "root", 3, 2, nil)
	if len(limited) != 2 || limited[0].Span.SpanID != "t1-early" || limited[1].Span.SpanID != "t1-late" {
		t.Fatalf("unexpected limited descendants: %+v", limited)
	}

	// Exclude skips excluded IDs while still traversing their children.
	excl := map[string]struct{}{"t4-child": {}, "t1-late": {}}
	filtered := SelectDescendants(tr, "root", 3, 10, excl)
	if len(filtered) != 4 || filtered[0].Span.SpanID != "t1-early" {
		t.Fatalf("unexpected excluded descendants: %+v", filtered)
	}
	for _, c := range filtered {
		if c.Span.SpanID == "t4-child" || c.Span.SpanID == "t1-late" {
			t.Fatalf("excluded span %s appeared in result", c.Span.SpanID)
		}
	}
}

func TestSelectDescendantsGuardsDepthAndCycles(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, 10)
	for i := range spans {
		parent := ""
		if i > 0 {
			parent = fmt.Sprintf("d-%d", i-1)
		}
		st := base.Add(time.Duration(i) * time.Second)
		spans[i] = model.SpanHeader{
			SpanID:       fmt.Sprintf("d-%d", i),
			TraceID:      "tr-depth",
			ParentSpanID: parent,
			Name:         fmt.Sprintf("d-%d", i),
			Kind:         model.SpanKindAgent,
			StartTime:    st,
			EndTime:      st.Add(10 * time.Millisecond),
			Status:       model.SpanStatusOK,
		}
	}
	tr, err := NewTrace("tr-depth", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	// Guard clauses.
	if SelectDescendants(nil, "d-0", 3, 5, nil) != nil {
		t.Fatalf("expected nil for nil trace")
	}
	if SelectDescendants(tr, "", 3, 5, nil) != nil {
		t.Fatalf("expected nil for empty spanID")
	}
	if SelectDescendants(tr, "d-0", 0, 5, nil) != nil {
		t.Fatalf("expected nil for maxDepth=0")
	}
	if SelectDescendants(tr, "d-0", 3, 0, nil) != nil {
		t.Fatalf("expected nil for limit=0")
	}

	// Clamp maxDepth to HardDescentDepth (6).
	clamped := SelectDescendants(tr, "d-0", 20, 20, nil)
	if len(clamped) != HardDescentDepth {
		t.Fatalf("expected %d descendants (HardDescentDepth), got %d", HardDescentDepth, len(clamped))
	}
	if clamped[len(clamped)-1].Depth != HardDescentDepth || clamped[len(clamped)-1].Span.SpanID != "d-6" {
		t.Fatalf("unexpected deepest descendant: %+v", clamped[len(clamped)-1])
	}

	// Inject cycle d-2 -> d-0 and d-2 -> d-1 to verify termination and deduplication.
	tr.children["d-2"] = append(tr.children["d-2"], 0, 1)
	cyclic := SelectDescendants(tr, "d-0", 6, 20, nil)
	if len(cyclic) != HardDescentDepth {
		t.Fatalf("cycle affected descendant count: got %d, want %d", len(cyclic), HardDescentDepth)
	}
}
