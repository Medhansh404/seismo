package ingest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
