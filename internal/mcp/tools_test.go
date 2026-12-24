package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const (
	testMultidayTrace = "../../testdata/traces/multiday_agent.jsonl"
	testHealthyTrace  = "../../testdata/traces/healthy_baseline.jsonl"
)

func TestMCPToolSchemaTokenBudget(t *testing.T) {
	tools := ToolDefinitions()
	b, err := json.Marshal(map[string]any{"tools": tools})
	if err != nil {
		t.Fatalf("marshal tools list: %v", err)
	}
	tokens := profiler.EstimateTokens(string(b))
	t.Logf("MCP tools/list schema size: %d bytes, %d estimated tokens", len(b), tokens)
	if tokens >= 1000 {
		t.Fatalf("MCP tool schema budget exceeded: got %d tokens, want < 1000", tokens)
	}

	expected := []string{
		"triage", "profile", "hotspots", "errors", "episodes",
		"graph", "diff", "span", "slice", "sql",
	}
	if len(tools) != len(expected) {
		t.Fatalf("got %d tools, want %d", len(tools), len(expected))
	}
	seen := make(map[string]bool, len(tools))
	for _, tool := range tools {
		seen[tool.Name] = true
		var schema map[string]any
		if err := json.Unmarshal(tool.InputSchema, &schema); err != nil {
			t.Fatalf("tool %q has invalid inputSchema JSON: %v", tool.Name, err)
		}
		if schema["type"] != "object" {
			t.Fatalf("tool %q inputSchema type = %v, want object", tool.Name, schema["type"])
		}
	}
	for _, name := range expected {
		if !seen[name] {
			t.Fatalf("missing required ADR-0004 tool %q", name)
		}
	}
}

func TestMCPTriageTokenBudget(t *testing.T) {
	d := NewDispatcher(ServerConfig{DefaultFile: testMultidayTrace})
	res := d.Call(context.Background(), "triage", nil)
	if res.IsError {
		t.Fatalf("triage returned error: %v", res.Content)
	}
	if len(res.Content) != 1 {
		t.Fatalf("expected 1 content item, got %d", len(res.Content))
	}
	text := res.Content[0].Text
	tokens := profiler.EstimateTokens(text)
	t.Logf("MCP triage compact output: %d bytes, %d estimated tokens", len(text), tokens)
	if tokens > 300 {
		t.Fatalf("triage token budget exceeded: got %d tokens, want <= 300\n%s", tokens, text)
	}
	if strings.Contains(text, "input_slice") || strings.Contains(text, "output_slice") {
		t.Fatalf("triage output leaked payload slice fields: %s", text)
	}

	// Verify zero raw prompt leakage on a trace containing an inline raw prompt.
	sentinel := "UNIQUE_RAW_PROMPT_SENTINEL_NEVER_IN_TRIAGE"
	tmpFile := writeSyntheticPayloadTrace(t, sentinel, "response body")
	res2 := NewDispatcher(ServerConfig{}).Call(context.Background(), "triage", mustJSON(t, map[string]any{"file": tmpFile}))
	if res2.IsError {
		t.Fatalf("triage on synthetic trace failed: %s", res2.Content[0].Text)
	}
	if strings.Contains(res2.Content[0].Text, sentinel) {
		t.Fatalf("triage output leaked raw prompt text")
	}

	resJSON := d.Call(context.Background(), "triage", mustJSON(t, map[string]any{"format": "json"}))
	if resJSON.IsError {
		t.Fatalf("triage json failed: %s", resJSON.Content[0].Text)
	}
	var summary model.TraceSummary
	if err := json.Unmarshal([]byte(resJSON.Content[0].Text), &summary); err != nil {
		t.Fatalf("decode triage json: %v", err)
	}
	if summary.SpanCount == 0 {
		t.Fatalf("expected non-zero span_count in triage json")
	}
}

func TestMCPAllToolsAndDefaultInheritance(t *testing.T) {
	ctx := context.Background()
	d := NewDispatcher(ServerConfig{DefaultFile: testMultidayTrace})

	// 1. profile
	res := d.Call(ctx, "profile", nil)
	if res.IsError {
		t.Fatalf("profile failed: %s", res.Content[0].Text)
	}
	var report profiler.ProfileReport
	if err := json.Unmarshal([]byte(res.Content[0].Text), &report); err != nil {
		t.Fatalf("decode profile: %v", err)
	}
	if report.Summary.SpanCount == 0 {
		t.Fatalf("expected non-zero spans in profile")
	}

	// 2. hotspots
	res = d.Call(ctx, "hotspots", mustJSON(t, map[string]any{"by": "tokens", "limit": 3}))
	if res.IsError {
		t.Fatalf("hotspots failed: %s", res.Content[0].Text)
	}
	var hs []profiler.Hotspot
	if err := json.Unmarshal([]byte(res.Content[0].Text), &hs); err != nil {
		t.Fatalf("decode hotspots: %v", err)
	}
	if len(hs) == 0 || len(hs) > 3 {
		t.Fatalf("expected 1..3 hotspots, got %d", len(hs))
	}

	// 3. errors
	res = d.Call(ctx, "errors", nil)
	if res.IsError {
		t.Fatalf("errors failed: %s", res.Content[0].Text)
	}
	var errGroups []profiler.ErrorGroup
	if err := json.Unmarshal([]byte(res.Content[0].Text), &errGroups); err != nil {
		t.Fatalf("decode errors: %v", err)
	}
	if len(errGroups) == 0 {
		t.Fatalf("expected error groups in multiday trace")
	}

	// 4. episodes
	res = d.Call(ctx, "episodes", nil)
	if res.IsError {
		t.Fatalf("episodes failed: %s", res.Content[0].Text)
	}
	var eps []model.Episode
	if err := json.Unmarshal([]byte(res.Content[0].Text), &eps); err != nil {
		t.Fatalf("decode episodes: %v", err)
	}
	if len(eps) < 2 {
		t.Fatalf("expected multiple episodes in multiday trace, got %d", len(eps))
	}

	// 5. graph
	res = d.Call(ctx, "graph", nil)
	if res.IsError {
		t.Fatalf("graph failed: %s", res.Content[0].Text)
	}
	var edges []model.StateEdge
	if err := json.Unmarshal([]byte(res.Content[0].Text), &edges); err != nil {
		t.Fatalf("decode graph: %v", err)
	}
	if len(edges) == 0 {
		t.Fatalf("expected non-empty state graph")
	}

	// 6. diff (inherits DefaultFile as base when base omitted)
	res = d.Call(ctx, "diff", mustJSON(t, map[string]any{"base": testHealthyTrace, "head": testMultidayTrace}))
	if res.IsError {
		t.Fatalf("diff failed: %s", res.Content[0].Text)
	}
	var diff profiler.TraceDiff
	if err := json.Unmarshal([]byte(res.Content[0].Text), &diff); err != nil {
		t.Fatalf("decode diff: %v", err)
	}
	if diff.BaseTraceID == "" || diff.HeadTraceID == "" {
		t.Fatalf("expected populated trace IDs in diff: %+v", diff)
	}

	// 7. span
	res = d.Call(ctx, "span", mustJSON(t, map[string]any{"span_id": "span-002"}))
	if res.IsError {
		t.Fatalf("span failed: %s", res.Content[0].Text)
	}
	var detail profiler.SpanDetail
	if err := json.Unmarshal([]byte(res.Content[0].Text), &detail); err != nil {
		t.Fatalf("decode span: %v", err)
	}
	if detail.Header.SpanID != "span-002" {
		t.Fatalf("got span %q, want span-002", detail.Header.SpanID)
	}

	// 8. sql
	res = d.Call(ctx, "sql", mustJSON(t, map[string]any{"query": "SELECT span_id, kind FROM spans LIMIT 5"}))
	if res.IsError {
		t.Fatalf("sql failed: %s", res.Content[0].Text)
	}
	var sqlRes profiler.QueryResult
	if err := json.Unmarshal([]byte(res.Content[0].Text), &sqlRes); err != nil {
		t.Fatalf("decode sql result: %v", err)
	}
	if sqlRes.RowCount != 5 {
		t.Fatalf("got %d sql rows, want 5", sqlRes.RowCount)
	}

	// 9. slice via injected connector
	store := ingest.NewMemoryStore(8, time.Hour)
	now := time.Now().UTC()
	store.AddSpans("tr-mem", []model.SpanHeader{{
		SpanID:    "sp-1",
		TraceID:   "tr-mem",
		Name:      "llm_call",
		Kind:      model.SpanKindLLM,
		StartTime: now,
		EndTime:   now.Add(time.Second),
		Status:    model.SpanStatusOK,
	}}, map[string]ingest.RawPayload{
		"sp-1": {SpanID: "sp-1", Input: "hello input", Output: "hello output"},
	})
	dc := NewDispatcher(ServerConfig{Connector: store, DefaultTraceID: "tr-mem"})
	defer dc.Close()
	res = dc.Call(ctx, "slice", mustJSON(t, map[string]any{"span_id": "sp-1"}))
	if res.IsError {
		t.Fatalf("slice compact via connector failed: %s", res.Content[0].Text)
	}
	if !strings.Contains(res.Content[0].Text, "[sp-1]") || !strings.Contains(res.Content[0].Text, "hello input") {
		t.Fatalf("unexpected compact connector slice: %s", res.Content[0].Text)
	}
	res = dc.Call(ctx, "slice", mustJSON(t, map[string]any{"span_id": "sp-1", "format": "json"}))
	if res.IsError {
		t.Fatalf("slice json via connector failed: %s", res.Content[0].Text)
	}
	var sliced ingest.PayloadSlice
	if err := json.Unmarshal([]byte(res.Content[0].Text), &sliced); err != nil {
		t.Fatalf("decode slice: %v", err)
	}
	if sliced.InputSlice != "hello input" || !sliced.Redacted {
		t.Fatalf("unexpected connector slice: %+v", sliced)
	}
}

func TestMCPSliceDefaultRedaction(t *testing.T) {
	dummyKey := "sk-" + "proj-" + strings.Repeat("a", 24)
	dummyEmail := "alice" + "@" + "example.com"
	tmpFile := writeSyntheticPayloadTrace(t, "auth="+dummyKey+" user="+dummyEmail, "ok "+dummyKey)

	d := NewDispatcher(ServerConfig{DefaultFile: tmpFile})
	defer d.Close()

	// Default compact mode is readable and redacted.
	resCompact := d.Call(context.Background(), "slice", mustJSON(t, map[string]any{"span_id": "sp-payload"}))
	if resCompact.IsError {
		t.Fatalf("slice compact failed: %s", resCompact.Content[0].Text)
	}
	compactText := resCompact.Content[0].Text
	if !strings.Contains(compactText, "[sp-payload]") || !strings.Contains(compactText, "[REDACTED_API_KEY]") {
		t.Fatalf("expected compact redacted output, got: %s", compactText)
	}
	if strings.Contains(compactText, dummyKey) || strings.Contains(compactText, dummyEmail) {
		t.Fatalf("synthetic secret leaked in compact slice: %s", compactText)
	}

	// JSON mode returns structured PayloadSlice with redaction.
	res := d.Call(context.Background(), "slice", mustJSON(t, map[string]any{"span_id": "sp-payload", "format": "json"}))
	if res.IsError {
		t.Fatalf("slice json failed: %s", res.Content[0].Text)
	}
	var redacted ingest.PayloadSlice
	if err := json.Unmarshal([]byte(res.Content[0].Text), &redacted); err != nil {
		t.Fatalf("decode slice: %v", err)
	}
	if !redacted.Redacted || redacted.RedactedCount < 2 {
		t.Fatalf("expected default-on redaction, got redacted=%v count=%d", redacted.Redacted, redacted.RedactedCount)
	}
	if strings.Contains(redacted.InputSlice, dummyKey) || strings.Contains(redacted.OutputSlice, dummyKey) {
		t.Fatalf("synthetic key leaked in redacted slice")
	}
	if strings.Contains(redacted.InputSlice, dummyEmail) {
		t.Fatalf("synthetic email leaked in redacted slice")
	}

	// Explicit no_redact=true returns unredacted bounded slice.
	resRaw := d.Call(context.Background(), "slice", mustJSON(t, map[string]any{
		"span_id":   "sp-payload",
		"no_redact": true,
		"max_bytes": 64,
		"format":    "json",
	}))
	if resRaw.IsError {
		t.Fatalf("slice no_redact failed: %s", resRaw.Content[0].Text)
	}
	var rawSlice ingest.PayloadSlice
	if err := json.Unmarshal([]byte(resRaw.Content[0].Text), &rawSlice); err != nil {
		t.Fatalf("decode raw slice: %v", err)
	}
	if rawSlice.Redacted {
		t.Fatalf("expected Redacted=false when no_redact=true")
	}
	if !strings.Contains(rawSlice.InputSlice, dummyKey) {
		t.Fatalf("expected raw key present when no_redact=true")
	}
}

func TestMCPErrorHandling(t *testing.T) {
	ctx := context.Background()
	d := NewDispatcher(ServerConfig{DefaultFile: testMultidayTrace})

	cases := []struct {
		name string
		tool string
		args json.RawMessage
	}{
		{"unknown tool", "nonexistent", nil},
		{"malformed json", "triage", json.RawMessage(`{bad`)},
		{"missing span_id", "span", json.RawMessage(`{}`)},
		{"unknown span_id", "span", json.RawMessage(`{"span_id":"missing"}`)},
		{"missing slice span_id", "slice", json.RawMessage(`{}`)},
		{"missing sql query", "sql", json.RawMessage(`{}`)},
		{"mutating sql query", "sql", json.RawMessage(`{"query":"DELETE FROM spans"}`)},
		{"missing diff head", "diff", json.RawMessage(`{"base":"../../testdata/traces/healthy_baseline.jsonl"}`)},
		{"invalid hotspot metric", "hotspots", json.RawMessage(`{"by":"invalid_metric"}`)},
		{"invalid idle threshold", "triage", json.RawMessage(`{"idle_threshold":"notaduration"}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := d.Call(ctx, tc.tool, tc.args)
			if !res.IsError {
				t.Fatalf("expected IsError=true for %s, got: %+v", tc.name, res)
			}
		})
	}

	// Missing trace source on empty ServerConfig returns IsError=true.
	empty := NewDispatcher(ServerConfig{})
	if res := empty.Call(ctx, "triage", nil); !res.IsError {
		t.Fatalf("expected error when no trace source configured")
	}
}

func writeSyntheticPayloadTrace(t *testing.T, input, output string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.jsonl")
	rec := map[string]any{
		"span_id":    "sp-payload",
		"trace_id":   "tr-synth",
		"name":       "llm_step",
		"kind":       "llm",
		"start_time": "2026-03-01T08:00:00Z",
		"end_time":   "2026-03-01T08:00:01Z",
		"status":     "ok",
		"tokens":     map[string]any{"input": 100, "output": 20},
		"input":      input,
		"output":     output,
	}
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal synthetic trace: %v", err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o600); err != nil {
		t.Fatalf("write synthetic trace: %v", err)
	}
	return path
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return b
}

type countingConnector struct {
	store      *ingest.MemoryStore
	fetchCalls atomic.Int64
}

func (c *countingConnector) Name() string { return c.store.Name() }

func (c *countingConnector) ListTraces(ctx context.Context, opts ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return c.store.ListTraces(ctx, opts)
}

func (c *countingConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	return c.store.FetchHeaders(ctx, traceID)
}

func (c *countingConnector) FetchPayload(ctx context.Context, ref model.PayloadRef) (ingest.RawPayload, error) {
	c.fetchCalls.Add(1)
	return c.store.FetchPayload(ctx, ref)
}

func writeMultiSpanTrace(t *testing.T, secret string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "multi.jsonl")
	base := time.Date(2026, 3, 1, 8, 0, 0, 0, time.UTC)
	records := []map[string]any{
		{
			"span_id": "sp-root", "trace_id": "tr-win", "name": "workflow_root", "kind": "workflow",
			"start_time": base.Format(time.RFC3339), "end_time": base.Add(10 * time.Second).Format(time.RFC3339),
			"status": "ok",
		},
		{
			"span_id": "sp-1", "parent_span_id": "sp-root", "trace_id": "tr-win", "name": "step_1", "kind": "llm",
			"start_time": base.Add(1 * time.Second).Format(time.RFC3339), "end_time": base.Add(2 * time.Second).Format(time.RFC3339),
			"status": "ok", "tokens": map[string]any{"input": 50, "output": 10},
			"input": "prompt 1 " + secret, "output": "answer 1",
		},
		{
			"span_id": "sp-2", "parent_span_id": "sp-root", "trace_id": "tr-win", "name": "step_2", "kind": "tool",
			"start_time": base.Add(3 * time.Second).Format(time.RFC3339), "end_time": base.Add(4 * time.Second).Format(time.RFC3339),
			"status": "ok", "input": "tool query 2", "output": "tool result 2",
		},
		{
			"span_id": "sp-3", "parent_span_id": "sp-root", "trace_id": "tr-win", "name": "step_3", "kind": "llm",
			"start_time": base.Add(5 * time.Second).Format(time.RFC3339), "end_time": base.Add(6 * time.Second).Format(time.RFC3339),
			"status": "error", "error_signature": "rate_limit",
			"input": "prompt 3", "output": "error 3",
		},
		{
			"span_id": "sp-4", "parent_span_id": "sp-root", "trace_id": "tr-win", "name": "step_4", "kind": "llm",
			"start_time": base.Add(7 * time.Second).Format(time.RFC3339), "end_time": base.Add(8 * time.Second).Format(time.RFC3339),
			"status": "ok", "input": "prompt 4", "output": "answer 4",
		},
	}
	var lines []byte
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal record: %v", err)
		}
		lines = append(lines, b...)
		lines = append(lines, '\n')
	}
	if err := os.WriteFile(path, lines, 0o600); err != nil {
		t.Fatalf("write multi trace: %v", err)
	}
	return path
}

func TestMCPSliceWindowRangeAndDescent(t *testing.T) {
	ctx := context.Background()
	secret := "sk-" + "proj-" + strings.Repeat("m", 24)
	traceFile := writeMultiSpanTrace(t, secret)
	d := NewDispatcher(ServerConfig{DefaultFile: traceFile})
	defer d.Close()

	// Window around sp-2 (before=1, after=1) in compact and json modes.
	resCompact := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "sp-2", "before": 1, "after": 1,
	}))
	if resCompact.IsError {
		t.Fatalf("window compact failed: %s", resCompact.Content[0].Text)
	}
	out := resCompact.Content[0].Text
	if !strings.Contains(out, "window anchor=sp-2") || !strings.Contains(out, "[sp-1]") || !strings.Contains(out, "[sp-3]") {
		t.Fatalf("unexpected window compact output:\n%s", out)
	}
	if strings.Contains(out, secret) {
		t.Fatalf("secret leaked in compact window output")
	}

	resJSON := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "sp-1", "to_span": "sp-4", "max_spans": 2, "format": "json",
	}))
	if resJSON.IsError {
		t.Fatalf("range json failed: %s", resJSON.Content[0].Text)
	}
	var win ingest.PayloadWindow
	if err := json.Unmarshal([]byte(resJSON.Content[0].Text), &win); err != nil {
		t.Fatalf("decode window json: %v", err)
	}
	if win.AnchorSpanID != "sp-1" || win.ToSpanID != "sp-4" || !win.Truncated || len(win.Spans) != 2 {
		t.Fatalf("unexpected range window: %+v", win)
	}
	if win.NextSpanID != "sp-3" || win.PrevSpanID != "sp-root" {
		t.Fatalf("unexpected cursors prev=%q next=%q", win.PrevSpanID, win.NextSpanID)
	}
	if win.Timing.TokensEst <= 0 || win.RedactedCount < 1 {
		t.Fatalf("expected tokens_est>0 and redaction, got timing=%+v redacted=%d", win.Timing, win.RedactedCount)
	}

	// Single-span child descent on empty wrapper sp-root (default depth=3 vs depth=0).
	resDesc := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "sp-root", "format": "json",
	}))
	if resDesc.IsError {
		t.Fatalf("descent slice failed: %s", resDesc.Content[0].Text)
	}
	var rootSlice ingest.PayloadSlice
	if err := json.Unmarshal([]byte(resDesc.Content[0].Text), &rootSlice); err != nil {
		t.Fatalf("decode root slice: %v", err)
	}
	if len(rootSlice.Descendants) == 0 {
		t.Fatalf("expected substantive descendants attached for empty wrapper sp-root")
	}
	for _, desc := range rootSlice.Descendants {
		if strings.Contains(desc.InputSlice, secret) {
			t.Fatalf("secret leaked in descendant %s", desc.SpanID)
		}
	}

	zero := 0
	resNoDesc := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "sp-root", "depth": zero, "format": "json",
	}))
	if resNoDesc.IsError {
		t.Fatalf("depth=0 slice failed: %s", resNoDesc.Content[0].Text)
	}
	var rootNoDesc ingest.PayloadSlice
	if err := json.Unmarshal([]byte(resNoDesc.Content[0].Text), &rootNoDesc); err != nil {
		t.Fatalf("decode depth=0 slice: %v", err)
	}
	if len(rootNoDesc.Descendants) != 0 {
		t.Fatalf("expected 0 descendants when depth=0, got %d", len(rootNoDesc.Descendants))
	}
}

func TestMCPSliceSlidingWindowCacheAndConcurrency(t *testing.T) {
	ctx := context.Background()
	store := ingest.NewMemoryStore(8, time.Hour)
	base := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	var headers []model.SpanHeader
	payloads := make(map[string]ingest.RawPayload)
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("s-%02d", i)
		headers = append(headers, model.SpanHeader{
			SpanID:    id,
			TraceID:   "tr-slide",
			Name:      "step_" + id,
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(time.Duration(i) * time.Second),
			EndTime:   base.Add(time.Duration(i)*time.Second + 500*time.Millisecond),
			Status:    model.SpanStatusOK,
		})
		payloads[id] = ingest.RawPayload{
			SpanID: id,
			Input:  "input for " + id,
			Output: "output for " + id,
		}
	}
	store.AddSpans("tr-slide", headers, payloads)
	cc := &countingConnector{store: store}
	d := NewDispatcher(ServerConfig{Connector: cc, DefaultTraceID: "tr-slide"})
	defer d.Close()

	// First window fetches s-00..s-02 and triggers lookahead prefetch.
	res1 := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "s-01", "before": 1, "after": 1, "format": "json",
	}))
	if res1.IsError {
		t.Fatalf("first window failed: %s", res1.Content[0].Text)
	}
	var w1 ingest.PayloadWindow
	if err := json.Unmarshal([]byte(res1.Content[0].Text), &w1); err != nil {
		t.Fatalf("decode w1: %v", err)
	}
	if w1.Timing.CacheMisses != 3 {
		t.Fatalf("expected 3 cache misses on cold window, got %d", w1.Timing.CacheMisses)
	}

	// Overlapping slide s-01..s-03 should see cache hits from s-01/s-02 (and possibly prefetched s-03).
	res2 := d.Call(ctx, "slice", mustJSON(t, map[string]any{
		"span_id": "s-02", "before": 1, "after": 1, "format": "json",
	}))
	if res2.IsError {
		t.Fatalf("second window failed: %s", res2.Content[0].Text)
	}
	var w2 ingest.PayloadWindow
	if err := json.Unmarshal([]byte(res2.Content[0].Text), &w2); err != nil {
		t.Fatalf("decode w2: %v", err)
	}
	if w2.Timing.CacheHits < 2 {
		t.Fatalf("expected >= 2 cache hits on overlapping slide, got %+v", w2.Timing)
	}

	// Concurrent multi-site slice calls under -race.
	var wg sync.WaitGroup
	errCh := make(chan string, 16)
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("s-%02d", i)
		wg.Add(1)
		go func(spanID string) {
			defer wg.Done()
			r := d.Call(ctx, "slice", mustJSON(t, map[string]any{
				"span_id": spanID, "before": 1, "after": 1,
			}))
			if r.IsError {
				errCh <- fmt.Sprintf("span %s error: %s", spanID, r.Content[0].Text)
			}
		}(id)
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatal(msg)
	}
}
