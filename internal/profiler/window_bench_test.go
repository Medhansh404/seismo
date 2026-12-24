package profiler

import (
	"fmt"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func buildBenchTrace100k(b *testing.B) *Trace {
	b.Helper()
	const n = 100_000
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, n)
	for i := range n {
		parent := ""
		if i > 0 {
			// Wide tree: each parent has up to 8 children, creating realistic bounded subtrees.
			parent = fmt.Sprintf("sp-%06d", (i-1)/8)
		}
		st := base.Add(time.Duration(i) * time.Millisecond)
		status := model.SpanStatusOK
		if i%97 == 0 {
			status = model.SpanStatusError
		}
		var inBytes int64
		if i%5 == 0 {
			inBytes = 256
		}
		spans[i] = model.SpanHeader{
			SpanID:       fmt.Sprintf("sp-%06d", i),
			TraceID:      "tr-bench-100k",
			ParentSpanID: parent,
			Name:         "op",
			Kind:         model.SpanKindTool,
			StartTime:    st,
			EndTime:      st.Add(5 * time.Millisecond),
			Status:       status,
			Payload:      model.PayloadRef{InputBytes: inBytes},
		}
	}
	tr, err := NewTrace("tr-bench-100k", "bench", spans)
	if err != nil {
		b.Fatalf("NewTrace failed: %v", err)
	}
	return tr
}

func BenchmarkSelectSpanWindow_100kSpans(b *testing.B) {
	tr := buildBenchTrace100k(b)
	opts := WindowOptions{
		SpanID:   "sp-050000",
		Before:   5,
		After:    5,
		MaxSpans: DefaultWindowMaxSpans,
	}

	b.ResetTimer()
	for range b.N {
		win, err := SelectSpanWindow(tr, opts)
		if err != nil || len(win.Spans) != DefaultWindowMaxSpans {
			b.Fatalf("unexpected window: err=%v len=%d", err, len(win.Spans))
		}
	}
}

func BenchmarkSelectDescendants_100kSpans(b *testing.B) {
	tr := buildBenchTrace100k(b)
	exclude := map[string]struct{}{"sp-000001": {}, "sp-000002": {}}

	b.ResetTimer()
	for range b.N {
		got := SelectDescendants(tr, "sp-000000", DefaultDescentDepth, 10, exclude)
		if len(got) != 10 {
			b.Fatalf("unexpected descendants len=%d", len(got))
		}
	}
}
