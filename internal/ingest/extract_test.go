package ingest

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestExtractSignalPlainTextFidelity(t *testing.T) {
	raw := RawPayload{
		SpanID: "plain-1",
		Input:  "  line 0\n\n\n  line 3  ",
		Output: "exact\tspacing\nkept",
	}
	sig := ExtractSignal(raw)
	if sig.Input != raw.Input {
		t.Fatalf("plain Input altered: got %q, want %q", sig.Input, raw.Input)
	}
	if sig.Output != raw.Output {
		t.Fatalf("plain Output altered: got %q, want %q", sig.Output, raw.Output)
	}
	if sig.Thinking != "" || sig.Error != "" || sig.Extra != "" {
		t.Fatalf("unexpected extra slots for plain text: %+v", sig)
	}
}

func TestExtractSignalAnthropicPayload(t *testing.T) {
	raw := RawPayload{
		SpanID: "anth-1",
		Input: `{
			"system": "You are a precise SQL debugger.",
			"messages": [
				{"role": "user", "content": "Why is query slow?"},
				{"role": "assistant", "content": [{"type": "tool_use", "name": "explain_sql", "input": {"query": "SELECT * FROM logs", "limit": 10}}]},
				{"role": "user", "content": [{"type": "tool_result", "content": "seq scan 500k rows"}]}
			]
		}`,
		Output: `{
			"content": [
				{"type": "thinking", "thinking": "Missing index on created_at column."},
				{"type": "text", "text": "Add an index on logs(created_at)."}
			]
		}`,
	}

	sig := ExtractSignal(raw)
	if sig.SystemPromptHash == "" || sig.SystemPromptBytes != len("You are a precise SQL debugger.") {
		t.Fatalf("unexpected system prompt metadata: hash=%q bytes=%d", sig.SystemPromptHash, sig.SystemPromptBytes)
	}
	if !strings.Contains(sig.Thinking, "Missing index on created_at") {
		t.Fatalf("missing thinking block: %q", sig.Thinking)
	}
	if !strings.Contains(sig.Input, "call explain_sql(limit=10, query=SELECT * FROM logs)") {
		t.Fatalf("missing compact tool_use formatting: %q", sig.Input)
	}
	if !strings.Contains(sig.Input, "tool_result: seq scan 500k rows") {
		t.Fatalf("missing tool_result: %q", sig.Input)
	}
	if sig.Output != "Add an index on logs(created_at)." {
		t.Fatalf("unexpected output: %q", sig.Output)
	}
}

func TestExtractSignalGeminiPayload(t *testing.T) {
	raw := RawPayload{
		SpanID: "gem-1",
		Input: `{
			"systemInstruction": {"parts": [{"text": "Act as a triage engineer."}]},
			"contents": [
				{"role": "user", "parts": [{"text": "Check pod logs"}]},
				{"role": "model", "parts": [{"functionCall": {"name": "get_logs", "args": {"pod": "api-1"}}}]},
				{"role": "user", "parts": [{"functionResponse": {"name": "get_logs", "response": {"text": "OOMKilled"}}}]}
			]
		}`,
		Output: `{
			"candidates": [{
				"content": {
					"role": "model",
					"parts": [
						{"thought": true, "text": "Container exceeded memory limit."},
						{"text": "Increase memory limit for api-1."}
					]
				}
			}]
		}`,
	}

	sig := ExtractSignal(raw)
	if sig.SystemPromptHash == "" || sig.SystemPromptBytes != len("Act as a triage engineer.") {
		t.Fatalf("unexpected gemini systemInstruction metadata: hash=%q bytes=%d", sig.SystemPromptHash, sig.SystemPromptBytes)
	}
	if !strings.Contains(sig.Thinking, "Container exceeded memory limit.") {
		t.Fatalf("missing gemini thought: %q", sig.Thinking)
	}
	if !strings.Contains(sig.Input, "call get_logs(pod=api-1)") {
		t.Fatalf("missing gemini functionCall: %q", sig.Input)
	}
	if !strings.Contains(sig.Input, "tool_result get_logs: OOMKilled") {
		t.Fatalf("missing gemini functionResponse: %q", sig.Input)
	}
	if !strings.Contains(sig.Output, "Increase memory limit for api-1.") {
		t.Fatalf("missing gemini output text: %q", sig.Output)
	}
}

func TestExtractSignalOpenAIMessagesTailAndReasoning(t *testing.T) {
	var msgs []map[string]any
	msgs = append(msgs, map[string]any{"role": "system", "content": "You are a helpful coding assistant."})
	for i := 0; i < 8; i++ {
		msgs = append(msgs, map[string]any{"role": "user", "content": fmt.Sprintf("turn-%d", i)})
	}
	inBytes, _ := json.Marshal(map[string]any{"messages": msgs})

	raw := RawPayload{
		SpanID: "oai-1",
		Input:  string(inBytes),
		Output: `{
			"choices": [{
				"message": {
					"role": "assistant",
					"reasoning_content": "Let me check turn-7 carefully.",
					"content": "Resolved turn-7.",
					"tool_calls": [{"type": "function", "function": {"name": "run_test", "arguments": "{\"pkg\":\"./...\"}"}}]
				}
			}]
		}`,
	}

	sig := ExtractSignal(raw)
	if sig.SystemPromptHash == "" {
		t.Fatalf("expected non-empty SystemPromptHash")
	}
	if !strings.Contains(sig.Input, "[... 4 earlier messages omitted]") {
		t.Fatalf("expected tail truncation notice in input: %q", sig.Input)
	}
	if strings.Contains(sig.Input, "turn-0") || !strings.Contains(sig.Input, "turn-7") {
		t.Fatalf("expected tail turns only in input: %q", sig.Input)
	}
	if !strings.Contains(sig.Thinking, "Let me check turn-7 carefully.") {
		t.Fatalf("missing reasoning_content: %q", sig.Thinking)
	}
	if !strings.Contains(sig.Output, "call run_test(pkg=./...)") {
		t.Fatalf("missing formatted tool call in output: %q", sig.Output)
	}
}

func TestExtractSignalBoundedWalkCustomSchemaAndUnwrap(t *testing.T) {
	nestedInner := `{"custom_prompt":"find root cause","nested":{"internal_thought":"check cache","err_msg":"connection refused","note":"extra detail"}}`
	doc := map[string]any{
		"span_id":    "skip-me",
		"trace_id":   "skip-trace",
		"start_time": "2026-01-01T00:00:00Z",
		"empty_obj":  map[string]any{},
		"empty_str":  "",
		"envelope":   nestedInner,
	}
	rawBytes, _ := json.Marshal(doc)

	sig := ExtractSignal(RawPayload{
		SpanID:  "custom-1",
		RawJSON: rawBytes,
	})

	if !strings.Contains(sig.Input, "find root cause") {
		t.Fatalf("expected unwrapped input leaf, got %q", sig.Input)
	}
	if !strings.Contains(sig.Thinking, "check cache") {
		t.Fatalf("expected unwrapped thinking leaf, got %q", sig.Thinking)
	}
	if !strings.Contains(sig.Error, "connection refused") {
		t.Fatalf("expected unwrapped error leaf, got %q", sig.Error)
	}
	if !strings.Contains(sig.Extra, "envelope.nested.note: extra detail") {
		t.Fatalf("expected extra path line, got %q", sig.Extra)
	}
	if strings.Contains(sig.Extra, "skip-me") || strings.Contains(sig.Extra, "skip-trace") {
		t.Fatalf("structural header keys leaked into Extra: %q", sig.Extra)
	}
	if len(sig.Paths) == 0 {
		t.Fatalf("expected discovered Paths to be recorded")
	}
}

func TestExtractSignalBoundedWalkRespectsDepthAndNodeCaps(t *testing.T) {
	// Build a deeply nested map exceeding extractMaxDepth and wide fan-out exceeding extractMaxNodes.
	leaf := map[string]any{"answer": "too-deep"}
	cur := leaf
	for i := 0; i < extractMaxDepth+5; i++ {
		cur = map[string]any{"lvl": cur}
	}
	wide := make(map[string]any, extractMaxNodes+50)
	for i := 0; i < extractMaxNodes+50; i++ {
		wide[fmt.Sprintf("k%03d", i)] = fmt.Sprintf("v%03d", i)
	}
	wide["deep"] = cur

	rawBytes, _ := json.Marshal(wide)
	sig := ExtractSignal(RawPayload{SpanID: "bound-1", RawJSON: rawBytes})
	if strings.Contains(sig.Output, "too-deep") || strings.Contains(sig.Extra, "too-deep") {
		t.Fatalf("depth cap failed; extracted leaf beyond maxDepth: %+v", sig)
	}
	if len(sig.Paths) > extractMaxNodes {
		t.Fatalf("node cap failed; paths=%d > %d", len(sig.Paths), extractMaxNodes)
	}
}

func TestExtractSignalOTelExceptionEvents(t *testing.T) {
	rawBytes := []byte(`{
		"span_id": "otel-err",
		"events": [{
			"name": "exception",
			"attributes": [
				{"key": "exception.type", "value": {"stringValue": "TimeoutError"}},
				{"key": "exception.message", "value": {"stringValue": "deadline exceeded"}}
			]
		}]
	}`)
	sig := ExtractSignal(RawPayload{SpanID: "otel-err", RawJSON: rawBytes})
	if !strings.Contains(sig.Error, "TimeoutError: deadline exceeded") {
		t.Fatalf("expected OTel exception in Error, got %q", sig.Error)
	}
}
