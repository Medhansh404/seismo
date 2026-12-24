package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func BenchmarkLocalFileSlice_ColdVsIndexed_50kSpans(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "trace_50k.jsonl")

	f, err := os.Create(path)
	if err != nil {
		b.Fatalf("create jsonl: %v", err)
	}
	for i := 0; i < 50000; i++ {
		_, err := fmt.Fprintf(f, `{"span_id":"sp-%05d","trace_id":"tr-50k","input":"prompt payload number %d","output":"completion response number %d"}`+"\n", i, i, i)
		if err != nil {
			f.Close()
			b.Fatalf("write jsonl: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		b.Fatalf("close jsonl: %v", err)
	}

	target := "sp-49999"

	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			idx := NewPayloadFileIndex()
			got, err := idx.LoadPayloads(path, []string{target})
			if err != nil || len(got) != 1 {
				b.Fatalf("cold load failed: len=%d err=%v", len(got), err)
			}
		}
	})

	b.Run("indexed", func(b *testing.B) {
		idx := NewPayloadFileIndex()
		if _, err := idx.LoadPayloads(path, []string{target}); err != nil {
			b.Fatalf("warm index failed: %v", err)
		}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			got, err := idx.LoadPayloads(path, []string{target})
			if err != nil || len(got) != 1 {
				b.Fatalf("indexed load failed: len=%d err=%v", len(got), err)
			}
		}
	})
}

func BenchmarkRecursiveExtract_NestedPayloads(b *testing.B) {
	nested := `{"system":"You are a triage assistant.","messages":[{"role":"user","content":"Check latency"},{"role":"assistant","content":[{"type":"thinking","thinking":"Inspect p95"},{"type":"tool_use","name":"query_metrics","input":{"service":"checkout","window":"5m"}}]}]}`
	rawJSON := []byte(`{"span_id":"s1","trace_id":"t1","envelope":` + fmt.Sprintf("%q", nested) + `,"custom":{"meta":{"region":"us-east-1","err_msg":"timeout"}}}`)
	raw := RawPayload{SpanID: "s1", RawJSON: rawJSON}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sig := ExtractSignal(raw)
		if sig.Error == "" && sig.Input == "" {
			b.Fatalf("empty extraction")
		}
	}
}

func BenchmarkSlidingWindow_PrefetchHit(b *testing.B) {
	conn := &mockPayloadConnector{delay: 200 * time.Microsecond}
	refs := make([]model.PayloadRef, 10)
	headers := make([]model.SpanHeader, 10)
	base := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	for i := range refs {
		id := fmt.Sprintf("sw-%d", i)
		refs[i] = model.PayloadRef{Backend: "mock", TraceID: "tr-sw", SpanID: id}
		headers[i] = model.SpanHeader{
			SpanID:    id,
			TraceID:   "tr-sw",
			Name:      "step",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(time.Duration(i) * time.Second),
			EndTime:   base.Add(time.Duration(i+1) * time.Second),
			Status:    model.SpanStatusOK,
			Payload:   refs[i],
		}
	}

	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			cache := NewPayloadCache(0, 0)
			payloads, errs, _, _ := FetchPayloadWindow(context.Background(), conn, cache, refs, 6)
			w := SliceWindow(headers, payloads, errs, SliceOptions{})
			if len(w.Spans) != len(headers) {
				b.Fatalf("unexpected span count %d", len(w.Spans))
			}
			cache.Close()
		}
	})

	b.Run("prefetch_hit", func(b *testing.B) {
		cache := NewPayloadCache(0, 0)
		defer cache.Close()
		PrefetchAsync(conn, cache, refs)
		for cache.Stats().Entries < len(refs) {
			time.Sleep(time.Millisecond)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			payloads, errs, hits, _ := FetchPayloadWindow(context.Background(), conn, cache, refs, 6)
			if hits != len(refs) {
				b.Fatalf("expected %d hits, got %d", len(refs), hits)
			}
			w := SliceWindow(headers, payloads, errs, SliceOptions{})
			if len(w.Spans) != len(headers) {
				b.Fatalf("unexpected span count %d", len(w.Spans))
			}
		}
	})
}

func BenchmarkParallelAsyncMultiSite(b *testing.B) {
	conn := &mockPayloadConnector{delay: 50 * time.Microsecond}
	cache := NewPayloadCache(0, 0)
	defer cache.Close()

	sites := 4
	refsBySite := make([][]model.PayloadRef, sites)
	for s := 0; s < sites; s++ {
		refsBySite[s] = make([]model.PayloadRef, 5)
		for j := 0; j < 5; j++ {
			refsBySite[s][j] = model.PayloadRef{
				Backend: "mock",
				TraceID: "tr-multi",
				SpanID:  fmt.Sprintf("site-%d-sp-%d", s%2, j),
			}
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var wg sync.WaitGroup
		wg.Add(sites)
		for s := 0; s < sites; s++ {
			siteRefs := refsBySite[s]
			go func() {
				defer wg.Done()
				_, _, _, _ = FetchPayloadWindow(context.Background(), conn, cache, siteRefs, 4)
			}()
		}
		wg.Wait()
	}
}

func BenchmarkFormatCompactVsJSON_Tokens(b *testing.B) {
	base := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	headers := make([]model.SpanHeader, 10)
	payloads := make(map[string]RawPayload, 10)
	sysPrompt := "You are an expert SRE assistant analyzing distributed agent traces with strict safety constraints. " + strings.Repeat("Follow runbook rules carefully. ", 8)

	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("fmt-%02d", i)
		headers[i] = model.SpanHeader{
			SpanID:    id,
			TraceID:   "tr-fmt",
			Name:      "llm_reason",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(time.Duration(i) * time.Second),
			EndTime:   base.Add(time.Duration(i)*time.Second + 350*time.Millisecond),
			Status:    model.SpanStatusOK,
			Tokens:    model.TokenUsage{Input: 450, Output: 120},
		}
		payloads[id] = RawPayload{
			SpanID: id,
			Input:  fmt.Sprintf(`{"messages":[{"role":"system","content":%q},{"role":"user","content":"Inspect failure step %d"}]}`, sysPrompt, i),
			Output: fmt.Sprintf(`{"content":[{"type":"thinking","thinking":"Checking error code on step %d"},{"type":"text","text":"Step %d completed cleanly."}]}`, i, i),
		}
	}

	win := SliceWindow(headers, payloads, nil, SliceOptions{})
	win.AnchorSpanID = "fmt-05"
	win.PrevSpanID = "fmt-00"
	win.NextSpanID = "fmt-09"

	b.Run("compact", func(b *testing.B) {
		var lastBytes int
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := FormatWindowCompact(win)
			lastBytes = len(out)
		}
		b.ReportMetric(float64(lastBytes), "bytes/op")
		b.ReportMetric(float64((lastBytes+3)/4), "tokens/op")
	})

	b.Run("json", func(b *testing.B) {
		var lastBytes int
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out, err := json.Marshal(win)
			if err != nil {
				b.Fatalf("marshal: %v", err)
			}
			lastBytes = len(out)
		}
		b.ReportMetric(float64(lastBytes), "bytes/op")
		b.ReportMetric(float64((lastBytes+3)/4), "tokens/op")
	})
}
