package ingest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func TestSlicePayloadDefaultRedactionAndBypass(t *testing.T) {
	apiKey := "sk-" + "proj-" + strings.Repeat("a", 24)
	bearer := "Bearer " + "dummy_" + strings.Repeat("b", 16)
	email := "alice.ops" + "@" + "example.com"

	raw := RawPayload{
		SpanID: "span-1",
		Input:  "Authorization: " + bearer + "\nuser=" + email,
		Output: "using key " + apiKey,
	}

	t.Run("default_redaction_on", func(t *testing.T) {
		got := SlicePayload(raw, SliceOptions{})
		if !got.Redacted {
			t.Fatalf("Redacted = false, want true")
		}
		if got.RedactedCount != 3 {
			t.Fatalf("RedactedCount = %d, want 3", got.RedactedCount)
		}
		for _, secret := range []string{apiKey, bearer, email} {
			if strings.Contains(got.InputSlice, secret) || strings.Contains(got.OutputSlice, secret) {
				t.Fatalf("secret %q leaked into redacted slice: %+v", secret, got)
			}
		}
		if !strings.Contains(got.InputSlice, "[REDACTED_TOKEN]") || !strings.Contains(got.InputSlice, "[REDACTED_EMAIL]") {
			t.Fatalf("missing expected input redaction markers: %q", got.InputSlice)
		}
		if !strings.Contains(got.OutputSlice, "[REDACTED_API_KEY]") {
			t.Fatalf("missing expected output redaction marker: %q", got.OutputSlice)
		}
	})

	t.Run("no_redact_bypass", func(t *testing.T) {
		got := SlicePayload(raw, SliceOptions{NoRedact: true})
		if got.Redacted {
			t.Fatalf("Redacted = true, want false")
		}
		if got.RedactedCount != 0 {
			t.Fatalf("RedactedCount = %d, want 0", got.RedactedCount)
		}
		if got.InputSlice != raw.Input || got.OutputSlice != raw.Output {
			t.Fatalf("unredacted slices mismatch: got=%+v", got)
		}
	})
}

func TestSlicePayloadBoundsAndOffset(t *testing.T) {
	t.Run("byte_cap", func(t *testing.T) {
		raw := RawPayload{
			SpanID: "span-bytes",
			Input:  strings.Repeat("x", 100),
			Output: strings.Repeat("y", 20),
		}
		got := SlicePayload(raw, SliceOptions{MaxBytes: 32, NoRedact: true})
		if !got.InputTruncated || got.OutputTruncated {
			t.Fatalf("truncation flags = (in=%v, out=%v), want (true, false)", got.InputTruncated, got.OutputTruncated)
		}
		if len(got.InputSlice) != 32 || got.InputTotalBytes != 100 {
			t.Fatalf("input len=%d total=%d, want 32 / 100", len(got.InputSlice), got.InputTotalBytes)
		}
		if len(got.OutputSlice) != 20 || got.OutputTotalBytes != 20 {
			t.Fatalf("output len=%d total=%d, want 20 / 20", len(got.OutputSlice), got.OutputTotalBytes)
		}
	})

	t.Run("line_cap", func(t *testing.T) {
		var lines []string
		for i := 0; i < 10; i++ {
			lines = append(lines, fmt.Sprintf("line-%d", i))
		}
		raw := RawPayload{
			SpanID: "span-lines",
			Input:  strings.Join(lines, "\n"),
			Output: "single-line",
		}
		got := SlicePayload(raw, SliceOptions{MaxLines: 3, MaxBytes: 1024, NoRedact: true})
		if !got.InputTruncated || got.OutputTruncated {
			t.Fatalf("truncation flags = (in=%v, out=%v), want (true, false)", got.InputTruncated, got.OutputTruncated)
		}
		if got.InputSlice != "line-0\nline-1\nline-2" {
			t.Fatalf("InputSlice = %q, want first 3 lines", got.InputSlice)
		}
	})

	t.Run("offset_bytes", func(t *testing.T) {
		raw := RawPayload{
			SpanID: "span-offset",
			Input:  "0123456789abcdef",
			Output: "short",
		}
		got := SlicePayload(raw, SliceOptions{OffsetBytes: 10, MaxBytes: 4, NoRedact: true})
		if got.InputSlice != "abcd" || !got.InputTruncated {
			t.Fatalf("got InputSlice=%q truncated=%v, want \"abcd\" / true", got.InputSlice, got.InputTruncated)
		}
		if got.OutputSlice != "" || got.OutputTruncated {
			t.Fatalf("past-EOF output = %q truncated=%v, want \"\" / false", got.OutputSlice, got.OutputTruncated)
		}
	})
}

func TestLoadPayloadFromFileFormats(t *testing.T) {
	dir := t.TempDir()

	jsonlPath := filepath.Join(dir, "trace.jsonl")
	jsonlContent := `{"span_id":"s1","trace_id":"t1","input":"hello prompt","output":{"answer":42}}` + "\n" +
		`{"span_id":"s2","trace_id":"t1","attributes":{"gen_ai.prompt":"attr prompt","gen_ai.completion":"attr reply"}}` + "\n"
	if err := os.WriteFile(jsonlPath, []byte(jsonlContent), 0o600); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}

	p1, err := LoadPayloadFromFile(jsonlPath, "s1")
	if err != nil {
		t.Fatalf("LoadPayloadFromFile jsonl s1: %v", err)
	}
	if p1.Input != "hello prompt" || p1.Output != `{"answer":42}` {
		t.Fatalf("unexpected s1 payload: %+v", p1)
	}

	p2, err := LoadPayloadFromFile(jsonlPath, "s2")
	if err != nil {
		t.Fatalf("LoadPayloadFromFile jsonl s2: %v", err)
	}
	if p2.Input != "attr prompt" || p2.Output != "attr reply" {
		t.Fatalf("unexpected s2 payload: %+v", p2)
	}

	arrPath := filepath.Join(dir, "trace_arr.json")
	arrContent := `[{"span_id":"a1","input":{"role":"user"},"output":"ok"}]`
	if err := os.WriteFile(arrPath, []byte(arrContent), 0o600); err != nil {
		t.Fatalf("write array: %v", err)
	}
	pa, err := LoadPayloadFromFile(arrPath, "a1")
	if err != nil {
		t.Fatalf("LoadPayloadFromFile array: %v", err)
	}
	if pa.Input != `{"role":"user"}` || pa.Output != "ok" {
		t.Fatalf("unexpected array payload: %+v", pa)
	}

	wrappedPath := filepath.Join(dir, "trace_wrapped.json")
	wrappedContent := "{\n  \"trace_id\": \"t-wrap\",\n  \"spans\": [\n    {\"span_id\": \"w1\", \"input\": \"wrapped in\", \"output\": \"wrapped out\"}\n  ]\n}"
	if err := os.WriteFile(wrappedPath, []byte(wrappedContent), 0o600); err != nil {
		t.Fatalf("write wrapped: %v", err)
	}
	pw, err := LoadPayloadFromFile(wrappedPath, "w1")
	if err != nil {
		t.Fatalf("LoadPayloadFromFile wrapped: %v", err)
	}
	if pw.Input != "wrapped in" || pw.Output != "wrapped out" {
		t.Fatalf("unexpected wrapped payload: %+v", pw)
	}

	if _, err := LoadPayloadFromFile(jsonlPath, "missing-span"); err == nil {
		t.Fatalf("expected error for missing span_id")
	}
}

func TestSlicePayloadRedactsAllSlotsAndDetectsUnloadedRef(t *testing.T) {
	apiKey := "sk-" + "proj-" + strings.Repeat("c", 24)
	bearer := "Bearer " + "tok_" + strings.Repeat("d", 16)
	email := "ops.user" + "@" + "example.org"
	awsKey := "AKIA" + strings.Repeat("Z", 16)
	ssn := "123" + "-" + "45" + "-" + "6789"

	raw := RawPayload{
		SpanID:        "span-all-slots",
		Input:         `{"messages":[{"role":"user","content":"token ` + bearer + `"}]}`,
		Output:        `{"content":[{"type":"thinking","thinking":"contact ` + email + `"},{"type":"text","text":"key ` + apiKey + `"}]}`,
		StatusMessage: "failed for aws " + awsKey,
		Metadata:      map[string]string{"audit_note": "ssn " + ssn},
	}

	got := SlicePayload(raw, SliceOptions{})
	if !got.Redacted || got.RedactedCount < 5 {
		t.Fatalf("expected >= 5 redactions across all slots, got redacted=%v count=%d slice=%+v", got.Redacted, got.RedactedCount, got)
	}
	allText := strings.Join([]string{got.ThinkingSlice, got.InputSlice, got.OutputSlice, got.ErrorSlice, got.MetadataSlice}, "\n")
	for _, secret := range []string{apiKey, bearer, email, awsKey, ssn} {
		if strings.Contains(allText, secret) {
			t.Fatalf("secret %q leaked into slice slots: %q", secret, allText)
		}
	}
	if got.Timing == nil || got.Timing.TokensEst <= 0 {
		t.Fatalf("expected populated Timing with TokensEst > 0, got %+v", got.Timing)
	}
	if !got.HasContent() {
		t.Fatalf("expected HasContent() == true")
	}

	// Header-only unloaded remote PayloadRef should produce a helpful Note.
	headerOnly := RawPayload{
		SpanID:  "hdr-1",
		RawJSON: []byte(`{"span_id":"hdr-1","trace_id":"t1","payload":{"backend":"langfuse","loaded":false}}`),
	}
	hdrSlice := SlicePayload(headerOnly, SliceOptions{})
	if hdrSlice.HasContent() {
		t.Fatalf("expected empty content for header-only span, got %+v", hdrSlice)
	}
	if !strings.Contains(hdrSlice.Note, "langfuse") {
		t.Fatalf("expected unloaded remote payload note mentioning langfuse, got %q", hdrSlice.Note)
	}
}

func TestSliceWindowDedupBudgetAndErrors(t *testing.T) {
	base := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	sysPrompt := "You are an automated trace triage engine."
	email := "alert" + "@" + "example.com"

	headers := []model.SpanHeader{
		{
			SpanID:    "sp-2",
			TraceID:   "tr-1",
			Name:      "step_two",
			Kind:      model.SpanKindLLM,
			StartTime: base.Add(2 * time.Second),
			EndTime:   base.Add(3 * time.Second),
			Status:    model.SpanStatusOK,
			Tokens:    model.TokenUsage{Input: 100, Output: 50},
		},
		{
			SpanID:    "sp-1",
			TraceID:   "tr-1",
			Name:      "step_one",
			Kind:      model.SpanKindLLM,
			StartTime: base,
			EndTime:   base.Add(time.Second),
			Status:    model.SpanStatusOK,
			Tokens:    model.TokenUsage{Input: 120, Output: 40},
		},
		{
			SpanID:         "sp-3",
			TraceID:        "tr-1",
			Name:           "step_err",
			Kind:           model.SpanKindTool,
			StartTime:      base.Add(4 * time.Second),
			EndTime:        base.Add(5 * time.Second),
			Status:         model.SpanStatusError,
			ErrorSignature: "tool failed",
		},
	}

	payloads := map[string]RawPayload{
		"sp-1": {
			SpanID: "sp-1",
			Input:  fmt.Sprintf(`{"messages":[{"role":"system","content":%q},{"role":"user","content":"first turn for %s"}]}`, sysPrompt, email),
			Output: "first output",
		},
		"sp-2": {
			SpanID: "sp-2",
			Input:  fmt.Sprintf(`{"messages":[{"role":"system","content":%q},{"role":"user","content":"second turn"}]}`, sysPrompt),
			Output: "second output",
		},
	}
	fetchErrs := map[string]error{
		"sp-3": errors.New("backend timeout"),
	}

	win := SliceWindow(headers, payloads, fetchErrs, SliceOptions{MaxTotalBytes: 4096})
	if len(win.Spans) != 3 || win.TotalMatched != 3 {
		t.Fatalf("unexpected window span count: %d / %d", len(win.Spans), win.TotalMatched)
	}
	if win.Spans[0].SpanID != "sp-1" || win.Spans[1].SpanID != "sp-2" || win.Spans[2].SpanID != "sp-3" {
		t.Fatalf("expected chronological order sp-1, sp-2, sp-3; got %s, %s, %s", win.Spans[0].SpanID, win.Spans[1].SpanID, win.Spans[2].SpanID)
	}
	if !strings.Contains(win.Spans[1].InputSlice, "[same system prompt as sp-1,") {
		t.Fatalf("expected system prompt dedup on sp-2, got %q", win.Spans[1].InputSlice)
	}
	if win.Spans[2].FetchError != "backend timeout" {
		t.Fatalf("expected per-span FetchError on sp-3, got %q", win.Spans[2].FetchError)
	}
	if win.RedactedCount < 1 || strings.Contains(win.Spans[0].InputSlice, email) {
		t.Fatalf("expected email redacted in window: count=%d slice=%q", win.RedactedCount, win.Spans[0].InputSlice)
	}

	// Verify aggregate MaxTotalBytes enforcement.
	tight := SliceWindow(headers[:2], payloads, nil, SliceOptions{MaxTotalBytes: 40, NoRedact: true})
	if !tight.Truncated {
		t.Fatalf("expected tight MaxTotalBytes window to be marked Truncated")
	}
}

func TestFormatCompactSliceAndWindow(t *testing.T) {
	child := PayloadSlice{
		SpanID:      "child-1",
		SpanName:    "db_query",
		SpanKind:    "tool",
		Status:      "error",
		ErrorSlice:  "deadlock detected",
		DurationMs:  12.5,
		Depth:       1,
		Redacted:    true,
		InputSlice:  "SELECT 1",
		OutputSlice: "",
	}
	parent := PayloadSlice{
		SpanID:        "parent-1",
		SpanName:      "agent_step",
		SpanKind:      "llm",
		Status:        "ok",
		DurationMs:    250.0,
		Tokens:        300,
		ThinkingSlice: "Check database lock",
		InputSlice:    "user: fix deadlock",
		OutputSlice:   "Retrying query",
		Descendants:   []PayloadSlice{child},
		Timing:        &SliceTiming{ExtractUs: 120, RedactUs: 45, TokensEst: 40},
	}

	single := FormatSliceCompact(parent)
	for _, want := range []string{"[parent-1] agent_step", "thinking: Check database lock", "in: user: fix deadlock", "out: Retrying query", "  [child-1] db_query", "    err: deadlock detected"} {
		if !strings.Contains(single, want) {
			t.Fatalf("FormatSliceCompact missing %q in:\n%s", want, single)
		}
	}

	win := PayloadWindow{
		AnchorSpanID: "parent-1",
		PrevSpanID:   "prev-0",
		NextSpanID:   "next-2",
		Spans:        []PayloadSlice{parent},
		TotalMatched: 1,
		Timing:       SliceTiming{TotalMs: 5, FetchMs: 3, CacheHits: 1, CacheMisses: 0, TokensEst: 48},
	}
	formatted := FormatWindowCompact(win)
	for _, want := range []string{"window anchor=parent-1", "prev=prev-0", "next=next-2", "cache=1/1", "~48tok"} {
		if !strings.Contains(formatted, want) {
			t.Fatalf("FormatWindowCompact missing %q in:\n%s", want, formatted)
		}
	}
}

func TestLoadPayloadsFromFileOTLPLangfuseAndIndexInvalidation(t *testing.T) {
	dir := t.TempDir()

	// OTLP resourceSpans with OTLP attribute arrays and spanId.
	otlpPath := filepath.Join(dir, "otlp.json")
	otlpContent := `{
		"resourceSpans": [{
			"scopeSpans": [{
				"spans": [{
					"spanId": "otlp-1",
					"status": {"message": "rate limited"},
					"attributes": [
						{"key": "gcp.vertex.agent.llm_request", "value": {"stringValue": "adk prompt"}},
						{"key": "gcp.vertex.agent.llm_response", "value": {"stringValue": "adk reply"}}
					]
				}]
			}]
		}]
	}`
	if err := os.WriteFile(otlpPath, []byte(otlpContent), 0o600); err != nil {
		t.Fatalf("write otlp: %v", err)
	}
	otlpMap, err := LoadPayloadsFromFile(otlpPath, []string{"otlp-1"})
	if err != nil {
		t.Fatalf("LoadPayloadsFromFile otlp: %v", err)
	}
	if p := otlpMap["otlp-1"]; p.Input != "adk prompt" || p.Output != "adk reply" || p.StatusMessage != "rate limited" {
		t.Fatalf("unexpected otlp payload: %+v", p)
	}

	// Langfuse {"data": [...]} wrapper with id and inputs/outputs.
	lfPath := filepath.Join(dir, "langfuse.json")
	lfContent := `{"data":[{"id":"lf-1","inputs":"lf in","outputs":"lf out","statusMessage":"warn"}]}`
	if err := os.WriteFile(lfPath, []byte(lfContent), 0o600); err != nil {
		t.Fatalf("write langfuse: %v", err)
	}
	lfMap, err := LoadPayloadsFromFile(lfPath, []string{"lf-1"})
	if err != nil {
		t.Fatalf("LoadPayloadsFromFile langfuse: %v", err)
	}
	if p := lfMap["lf-1"]; p.Input != "lf in" || p.Output != "lf out" || p.StatusMessage != "warn" {
		t.Fatalf("unexpected langfuse payload: %+v", p)
	}

	// JSONL index invalidation when file is modified.
	jsonlPath := filepath.Join(dir, "mut.jsonl")
	if err := os.WriteFile(jsonlPath, []byte(`{"span_id":"m1","input":"v1"}`+"\n"), 0o600); err != nil {
		t.Fatalf("write jsonl v1: %v", err)
	}
	idx := NewPayloadFileIndex()
	m1, err := idx.LoadPayloads(jsonlPath, []string{"m1"})
	if err != nil || m1["m1"].Input != "v1" {
		t.Fatalf("v1 load failed: %+v err=%v", m1, err)
	}
	if err := os.WriteFile(jsonlPath, []byte(`{"span_id":"m1","input":"v2-updated"}`+"\n"), 0o600); err != nil {
		t.Fatalf("write jsonl v2: %v", err)
	}
	m2, err := idx.LoadPayloads(jsonlPath, []string{"m1"})
	if err != nil || m2["m1"].Input != "v2-updated" {
		t.Fatalf("v2 load after modification failed: %+v err=%v", m2, err)
	}

	// Compact single-line wrapped spans and data objects must not be misclassified as JSONL.
	compactSpansPath := filepath.Join(dir, "compact_spans.json")
	compactSpans := `{"trace_id":"t-c","spans":[{"span_id":"w1","input":"in-1"},{"span_id":"w2","input":"in-2"}]}`
	if err := os.WriteFile(compactSpansPath, []byte(compactSpans), 0o600); err != nil {
		t.Fatalf("write compact spans: %v", err)
	}
	csMap, err := LoadPayloadsFromFile(compactSpansPath, []string{"w1", "w2"})
	if err != nil || len(csMap) != 2 || csMap["w1"].Input != "in-1" || csMap["w2"].Input != "in-2" {
		t.Fatalf("compact single-line spans load failed: %+v err=%v", csMap, err)
	}

	compactDataPath := filepath.Join(dir, "compact_data.json")
	compactData := `{"data":[{"span_id":"d1","input":"din-1"},{"span_id":"d2","input":"din-2"}]}`
	if err := os.WriteFile(compactDataPath, []byte(compactData), 0o600); err != nil {
		t.Fatalf("write compact data: %v", err)
	}
	cdMap, err := LoadPayloadsFromFile(compactDataPath, []string{"d1", "d2"})
	if err != nil || len(cdMap) != 2 || cdMap["d1"].Input != "din-1" || cdMap["d2"].Input != "din-2" {
		t.Fatalf("compact single-line data load failed: %+v err=%v", cdMap, err)
	}
}

func TestSliceWindowMultiLineAnthropicAndGeminiSystemPromptDedup(t *testing.T) {
	base := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	multiLineSys := "Line one rule.\nLine two secret-free guidance.\nLine three constraint."
	headers := []model.SpanHeader{
		{SpanID: "a1", TraceID: "tr-ml", Name: "anth_1", Kind: model.SpanKindLLM, StartTime: base, EndTime: base.Add(time.Second), Status: model.SpanStatusOK},
		{SpanID: "a2", TraceID: "tr-ml", Name: "anth_2", Kind: model.SpanKindLLM, StartTime: base.Add(time.Second), EndTime: base.Add(2 * time.Second), Status: model.SpanStatusOK},
		{SpanID: "g1", TraceID: "tr-ml", Name: "gem_1", Kind: model.SpanKindLLM, StartTime: base.Add(2 * time.Second), EndTime: base.Add(3 * time.Second), Status: model.SpanStatusOK},
	}
	payloads := map[string]RawPayload{
		"a1": {SpanID: "a1", Input: fmt.Sprintf(`{"system":%q,"messages":[{"role":"user","content":"turn 1"}]}`, multiLineSys)},
		"a2": {SpanID: "a2", Input: fmt.Sprintf(`{"system":%q,"messages":[{"role":"user","content":"turn 2"}]}`, multiLineSys)},
		"g1": {SpanID: "g1", Input: fmt.Sprintf(`{"systemInstruction":{"parts":[{"text":%q}]},"contents":[{"role":"user","parts":[{"text":"turn 3"}]}]}`, multiLineSys)},
	}

	win := SliceWindow(headers, payloads, nil, SliceOptions{NoRedact: true})
	for _, idx := range []int{1, 2} {
		in := win.Spans[idx].InputSlice
		if !strings.Contains(in, "[same system prompt as a1,") {
			t.Fatalf("span %s missing dedup marker: %q", win.Spans[idx].SpanID, in)
		}
		if strings.Contains(in, "Line two") || strings.Contains(in, "Line three") {
			t.Fatalf("span %s leaked trailing lines of multi-line system prompt: %q", win.Spans[idx].SpanID, in)
		}
	}
}
