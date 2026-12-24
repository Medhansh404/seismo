package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

var _ Connector = (*MemoryStore)(nil)

func TestMemoryStoreDefaultsAndBasicCRUD(t *testing.T) {
	store := NewMemoryStore(0, 0)
	if store.Name() != "memory" {
		t.Fatalf("expected name memory, got %q", store.Name())
	}

	base := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	headers := []model.SpanHeader{
		{
			SpanID:       "s2",
			TraceID:      "t1",
			ParentSpanID: "s1",
			Name:         "call_llm",
			Kind:         model.SpanKindLLM,
			StartTime:    base.Add(2 * time.Second),
			EndTime:      base.Add(3 * time.Second),
			CostUSD:      0.02,
			Status:       model.SpanStatusError,
			Attributes: map[string]string{
				"service.name": "demo-agent",
			},
		},
		{
			SpanID:    "s1",
			TraceID:   "t1",
			Name:      "agent_run",
			Kind:      model.SpanKindAgent,
			StartTime: base,
			EndTime:   base.Add(4 * time.Second),
			CostUSD:   0.01,
			Status:    model.SpanStatusOK,
		},
	}
	payloads := map[string]RawPayload{
		"s2": {SpanID: "s2", Input: "hello prompt", Output: "world reply"},
	}

	store.AddSpans("t1", headers, payloads)

	ctx := context.Background()
	metas, err := store.ListTraces(ctx, ListOptions{Project: "demo-agent"})
	if err != nil {
		t.Fatalf("ListTraces error: %v", err)
	}
	if len(metas) != 1 {
		t.Fatalf("expected 1 trace, got %d", len(metas))
	}
	if metas[0].Name != "agent_run" || metas[0].SpanCount != 2 || metas[0].ErrorCount != 1 {
		t.Fatalf("unexpected trace meta: %+v", metas[0])
	}

	gotHeaders, err := store.FetchHeaders(ctx, "t1")
	if err != nil {
		t.Fatalf("FetchHeaders error: %v", err)
	}
	if len(gotHeaders) != 2 || gotHeaders[0].SpanID != "s1" || gotHeaders[1].SpanID != "s2" {
		t.Fatalf("expected time-ordered headers [s1, s2], got %+v", gotHeaders)
	}

	gotPayload, err := store.FetchPayload(ctx, gotHeaders[1].Payload)
	if err != nil {
		t.Fatalf("FetchPayload error: %v", err)
	}
	if gotPayload.Input != "hello prompt" || gotPayload.Output != "world reply" {
		t.Fatalf("unexpected payload: %+v", gotPayload)
	}
}

func TestMemoryStoreTTLExpiry(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	store := NewMemoryStore(10, 5*time.Minute)
	store.now = func() time.Time { return now }

	store.AddSpans("t-exp", []model.SpanHeader{
		{
			SpanID:    "s1",
			TraceID:   "t-exp",
			Name:      "root",
			StartTime: now,
			EndTime:   now.Add(time.Second),
			Status:    model.SpanStatusOK,
		},
	}, map[string]RawPayload{
		"s1": {SpanID: "s1", Input: "prompt"},
	})

	now = now.Add(6 * time.Minute)
	ctx := context.Background()

	metas, err := store.ListTraces(ctx, ListOptions{})
	if err != nil {
		t.Fatalf("ListTraces error: %v", err)
	}
	if len(metas) != 0 {
		t.Fatalf("expected expired trace to be omitted, got %d", len(metas))
	}
	if _, err := store.FetchHeaders(ctx, "t-exp"); err == nil {
		t.Fatal("expected FetchHeaders error for expired trace")
	}
	if _, err := store.FetchPayload(ctx, model.PayloadRef{TraceID: "t-exp", SpanID: "s1"}); err == nil {
		t.Fatal("expected FetchPayload error for expired trace")
	}
}

func TestMemoryStoreMaxTracesEviction(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	store := NewMemoryStore(2, time.Hour)
	store.now = func() time.Time { return now }

	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("t%d", i)
		store.AddSpans(id, []model.SpanHeader{
			{
				SpanID:    "s1",
				TraceID:   id,
				Name:      "span",
				StartTime: now.Add(time.Duration(i) * time.Second),
				EndTime:   now.Add(time.Duration(i+1) * time.Second),
				Status:    model.SpanStatusOK,
			},
		}, nil)
	}

	ctx := context.Background()
	if _, err := store.FetchHeaders(ctx, "t1"); err == nil {
		t.Fatal("expected oldest trace t1 to be evicted")
	}
	if _, err := store.FetchHeaders(ctx, "t2"); err != nil {
		t.Fatalf("expected t2 to remain, got %v", err)
	}
	if _, err := store.FetchHeaders(ctx, "t3"); err != nil {
		t.Fatalf("expected t3 to remain, got %v", err)
	}
}

func TestMemoryStoreExportJSONL(t *testing.T) {
	store := NewMemoryStore(10, time.Hour)
	base := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	store.AddSpans("t-jsonl", []model.SpanHeader{
		{SpanID: "s2", TraceID: "t-jsonl", Name: "second", StartTime: base.Add(time.Second), EndTime: base.Add(2 * time.Second), Status: model.SpanStatusOK},
		{SpanID: "s1", TraceID: "t-jsonl", Name: "first", StartTime: base, EndTime: base.Add(time.Second), Status: model.SpanStatusOK},
	}, nil)

	var buf bytes.Buffer
	if err := store.ExportJSONL("t-jsonl", &buf); err != nil {
		t.Fatalf("ExportJSONL error: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines, got %d", len(lines))
	}
	var first model.SpanHeader
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("unmarshal line 0: %v", err)
	}
	if first.SpanID != "s1" {
		t.Fatalf("expected first line span s1, got %q", first.SpanID)
	}
	if err := store.ExportJSONL("missing", &buf); err == nil {
		t.Fatal("expected error exporting missing trace")
	}
}

func TestMemoryStoreConcurrentAccess(t *testing.T) {
	store := NewMemoryStore(50, time.Hour)
	ctx := context.Background()
	base := time.Now().UTC()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				traceID := fmt.Sprintf("trace-%d-%d", worker, i)
				spanID := fmt.Sprintf("span-%d", i)
				store.AddSpans(traceID, []model.SpanHeader{
					{
						SpanID:    spanID,
						TraceID:   traceID,
						Name:      "concurrent_span",
						StartTime: base,
						EndTime:   base.Add(time.Millisecond),
						Status:    model.SpanStatusOK,
						Attributes: map[string]string{
							"worker": fmt.Sprintf("%d", worker),
						},
					},
				}, map[string]RawPayload{
					spanID: {SpanID: spanID, Input: "in", Output: "out"},
				})

				headers, err := store.FetchHeaders(ctx, traceID)
				if err == nil && len(headers) > 0 {
					_, _ = store.FetchPayload(ctx, headers[0].Payload)
				}
				_, _ = store.ListTraces(ctx, ListOptions{Limit: 10})
			}
		}(g)
	}
	wg.Wait()
}

func TestMemoryStoreFetchPayloadsClonesFields(t *testing.T) {
	store := NewMemoryStore(10, time.Hour)
	raw := json.RawMessage(`{"k":"orig"}`)
	store.AddSpans("t-batch", nil, map[string]RawPayload{
		"s1": {SpanID: "s1", Input: "in1", StatusMessage: "err1", Metadata: map[string]string{"m": "1"}, RawJSON: raw},
		"s2": {SpanID: "s2", Output: "out2"},
	})

	got, err := store.FetchPayloads(context.Background(), []model.PayloadRef{
		{TraceID: "t-batch", SpanID: "s1"},
		{TraceID: "t-batch", SpanID: "s2"},
		{TraceID: "t-batch", SpanID: "missing"},
	})
	if err != nil {
		t.Fatalf("FetchPayloads: %v", err)
	}
	if len(got) != 2 || got["s1"].StatusMessage != "err1" || got["s2"].Output != "out2" {
		t.Fatalf("unexpected batch payloads: %+v", got)
	}

	got["s1"].Metadata["m"] = "mutated"
	got["s1"].RawJSON[2] = 'X'

	again, err := store.FetchPayloads(context.Background(), []model.PayloadRef{{TraceID: "t-batch", SpanID: "s1"}})
	if err != nil {
		t.Fatalf("second FetchPayloads: %v", err)
	}
	if again["s1"].Metadata["m"] != "1" || string(again["s1"].RawJSON) != `{"k":"orig"}` {
		t.Fatalf("store payload mutated through caller slice: %+v", again["s1"])
	}
}
