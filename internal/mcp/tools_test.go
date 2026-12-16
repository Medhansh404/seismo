package mcp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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
	res = dc.Call(ctx, "slice", mustJSON(t, map[string]any{"span_id": "sp-1"}))
	if res.IsError {
		t.Fatalf("slice via connector failed: %s", res.Content[0].Text)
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
	res := d.Call(context.Background(), "slice", mustJSON(t, map[string]any{"span_id": "sp-payload"}))
	if res.IsError {
		t.Fatalf("slice failed: %s", res.Content[0].Text)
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
