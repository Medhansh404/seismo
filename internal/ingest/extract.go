package ingest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

const (
	extractMaxDepth     = 8
	extractMaxNodes     = 256
	extractTailMessages = 4
	extractMaxArgLen    = 120
)

// ExtractedSignal holds normalized, noise-free signal extracted from a raw span payload.
type ExtractedSignal struct {
	Thinking          string
	Input             string
	Output            string
	Error             string
	Extra             string
	Paths             []string
	SystemPromptHash  string
	SystemPromptBytes int
}

var extractSkipKeys = map[string]struct{}{
	"span_id":                  {},
	"spanid":                   {},
	"id":                       {},
	"trace_id":                 {},
	"traceid":                  {},
	"parent_span_id":           {},
	"parentspanid":             {},
	"parent_id":                {},
	"start_time":               {},
	"starttime":                {},
	"end_time":                 {},
	"endtime":                  {},
	"start_time_unix_nano":     {},
	"end_time_unix_nano":       {},
	"starttimeunixnano":        {},
	"endtimeunixnano":          {},
	"duration":                 {},
	"duration_ms":              {},
	"timestamp":                {},
	"created_at":               {},
	"updated_at":               {},
	"tokens":                   {},
	"token_usage":              {},
	"usage":                    {},
	"cost":                     {},
	"cost_usd":                 {},
	"total_cost":               {},
	"payload":                  {},
	"kind":                     {},
	"span_kind":                {},
	"type":                     {},
	"status":                   {},
	"status_code":              {},
	"model":                    {},
	"provider":                 {},
	"name":                     {},
	"workflow_node":            {},
	"ttft_ms":                  {},
	"loaded":                   {},
	"backend":                  {},
	"flags":                    {},
	"trace_state":              {},
	"scope":                    {},
	"resource":                 {},
	"schema_url":               {},
	"dropped_attributes_count": {},
	"dropped_events_count":     {},
	"dropped_links_count":      {},
	"links":                    {},
}

type signalAcc struct {
	thinking []string
	input    []string
	output   []string
	errMsgs  []string
	extra    []string
	paths    []string
	pathSeen map[string]struct{}
	sysHash  string
	sysBytes int
}

func (a *signalAcc) addPath(p string) {
	if p == "" {
		return
	}
	if a.pathSeen == nil {
		a.pathSeen = make(map[string]struct{})
	}
	if _, ok := a.pathSeen[p]; ok {
		return
	}
	a.pathSeen[p] = struct{}{}
	a.paths = append(a.paths, p)
}

func (a *signalAcc) addThinking(s string) {
	if s = collapseNoise(s); s != "" {
		a.thinking = append(a.thinking, s)
	}
}

func (a *signalAcc) addInput(s string) {
	if s = collapseNoise(s); s != "" {
		a.input = append(a.input, s)
	}
}

func (a *signalAcc) addOutput(s string) {
	if s = collapseNoise(s); s != "" {
		a.output = append(a.output, s)
	}
}

func (a *signalAcc) addError(s string) {
	if s = collapseNoise(s); s != "" {
		a.errMsgs = append(a.errMsgs, s)
	}
}

func (a *signalAcc) addExtra(path, val string) {
	if val = collapseNoise(val); val != "" {
		a.extra = append(a.extra, path+": "+val)
		a.addPath(path)
	}
}

func (a *signalAcc) recordSystemPrompt(text string) {
	text = strings.TrimSpace(text)
	if text == "" || a.sysHash != "" {
		return
	}
	sum := sha256.Sum256([]byte(text))
	a.sysHash = hex.EncodeToString(sum[:8])
	a.sysBytes = len(text)
}

// ExtractSignal extracts clean thinking, input, output, error, and fallback signal from raw.
func ExtractSignal(raw RawPayload) ExtractedSignal {
	var acc signalAcc
	plainInput := ""
	plainOutput := ""

	if raw.Input != "" {
		if looksLikeJSON(raw.Input) {
			var parsed any
			if err := json.Unmarshal([]byte(raw.Input), &parsed); err == nil {
				extractStructuredSlot(parsed, true, &acc)
			} else {
				plainInput = raw.Input
			}
		} else {
			plainInput = raw.Input
		}
	}

	if raw.Output != "" {
		if looksLikeJSON(raw.Output) {
			var parsed any
			if err := json.Unmarshal([]byte(raw.Output), &parsed); err == nil {
				extractStructuredSlot(parsed, false, &acc)
			} else {
				plainOutput = raw.Output
			}
		} else {
			plainOutput = raw.Output
		}
	}

	if raw.StatusMessage != "" {
		acc.addError(raw.StatusMessage)
	}

	if len(raw.Metadata) > 0 {
		extractMetadata(raw.Metadata, &acc)
	}

	if len(raw.RawJSON) > 0 {
		var obj map[string]any
		if err := json.Unmarshal(raw.RawJSON, &obj); err == nil {
			extractFromRawObject(obj, plainInput == "" && len(acc.input) == 0, plainOutput == "" && len(acc.output) == 0, &acc)
		}
	}

	inText := plainInput
	if inText == "" {
		inText = joinUnique(acc.input)
	}
	outText := plainOutput
	if outText == "" {
		outText = joinUnique(acc.output)
	}

	return ExtractedSignal{
		Thinking:          joinUnique(acc.thinking),
		Input:             inText,
		Output:            outText,
		Error:             joinUnique(acc.errMsgs),
		Extra:             joinUnique(acc.extra),
		Paths:             acc.paths,
		SystemPromptHash:  acc.sysHash,
		SystemPromptBytes: acc.sysBytes,
	}
}

func looksLikeJSON(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) < 2 {
		return false
	}
	return (s[0] == '{' && s[len(s)-1] == '}') || (s[0] == '[' && s[len(s)-1] == ']')
}

func extractStructuredSlot(v any, isInput bool, acc *signalAcc) {
	switch val := v.(type) {
	case []any:
		if isMessageSlice(val) {
			text := formatMessages(val, acc)
			if isInput {
				acc.addInput(text)
			} else {
				acc.addOutput(text)
			}
			return
		}
		if isContentBlockSlice(val) {
			text := formatContentBlocks(val, acc)
			if isInput {
				acc.addInput(text)
			} else {
				acc.addOutput(text)
			}
			return
		}
		walkBounded(val, slotPrefix(isInput), isInput, acc)
	case map[string]any:
		if extractKnownLLMObject(val, isInput, acc) {
			return
		}
		walkBounded(val, slotPrefix(isInput), isInput, acc)
	}
}

func slotPrefix(isInput bool) string {
	if isInput {
		return "input"
	}
	return "output"
}

func extractKnownLLMObject(m map[string]any, isInput bool, acc *signalAcc) bool {
	matched := false

	// Anthropic or OpenAI system prompt at top level.
	if sys, ok := m["system"]; ok {
		if sysText := extractTextValue(sys, acc); sysText != "" {
			acc.recordSystemPrompt(sysText)
			if isInput {
				acc.addInput("system: " + collapseSingleLine(sysText))
			}
			matched = true
		}
	}
	if sysInstr, ok := firstMapValue(m, "systemInstruction", "system_instruction"); ok {
		if sysText := extractTextValue(sysInstr, acc); sysText != "" {
			acc.recordSystemPrompt(sysText)
			if isInput {
				acc.addInput("system: " + collapseSingleLine(sysText))
			}
			matched = true
		}
	}

	// OpenAI / Anthropic chat messages array.
	if msgsRaw, ok := m["messages"].([]any); ok && len(msgsRaw) > 0 {
		if formatted := formatMessages(msgsRaw, acc); formatted != "" {
			if isInput {
				acc.addInput(formatted)
			} else {
				acc.addOutput(formatted)
			}
			matched = true
		}
	}

	// Gemini contents array.
	if contentsRaw, ok := m["contents"].([]any); ok && len(contentsRaw) > 0 {
		if formatted := formatGeminiContents(contentsRaw, acc); formatted != "" {
			if isInput {
				acc.addInput(formatted)
			} else {
				acc.addOutput(formatted)
			}
			matched = true
		}
	}

	// Gemini candidates array.
	if candsRaw, ok := m["candidates"].([]any); ok && len(candsRaw) > 0 {
		var parts []string
		for _, c := range candsRaw {
			cm, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if content, ok := cm["content"]; ok {
				if txt := formatGeminiContent(content, acc); txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		if len(parts) > 0 {
			acc.addOutput(strings.Join(parts, "\n"))
			matched = true
		}
	}

	// OpenAI chat completions choices array.
	if choicesRaw, ok := m["choices"].([]any); ok && len(choicesRaw) > 0 {
		var parts []string
		for _, c := range choicesRaw {
			cm, ok := c.(map[string]any)
			if !ok {
				continue
			}
			if msg, ok := cm["message"].(map[string]any); ok {
				if txt := formatSingleMessage(msg, acc); txt != "" {
					parts = append(parts, txt)
				}
			} else if txt, ok := cm["text"].(string); ok && strings.TrimSpace(txt) != "" {
				parts = append(parts, txt)
			}
		}
		if len(parts) > 0 {
			acc.addOutput(strings.Join(parts, "\n"))
			matched = true
		}
	}

	// OpenAI Responses API output array.
	if respOut, ok := m["output"].([]any); ok && len(respOut) > 0 && !isInput {
		if txt := formatResponsesOutput(respOut, acc); txt != "" {
			acc.addOutput(txt)
			matched = true
		}
	}

	// Single message object ({role, content, ...}).
	if _, hasRole := m["role"]; hasRole {
		if txt := formatSingleMessage(m, acc); txt != "" {
			if isInput {
				acc.addInput(txt)
			} else {
				acc.addOutput(txt)
			}
			matched = true
		}
	}

	// Anthropic response content blocks at top level.
	if !matched {
		if blocks, ok := m["content"].([]any); ok && isContentBlockSlice(blocks) {
			if txt := formatContentBlocks(blocks, acc); txt != "" {
				if isInput {
					acc.addInput(txt)
				} else {
					acc.addOutput(txt)
				}
				matched = true
			}
		}
	}

	// Top-level thinking / reasoning fields.
	for _, k := range []string{"thinking", "thought", "reasoning", "reasoning_content"} {
		if rv, ok := m[k]; ok {
			if txt := extractTextValue(rv, acc); txt != "" {
				acc.addThinking(txt)
				matched = true
			}
		}
	}

	// Top-level tool calls.
	if tcs, ok := m["tool_calls"].([]any); ok && len(tcs) > 0 {
		if formatted := formatToolCalls(tcs); formatted != "" {
			if isInput {
				acc.addInput(formatted)
			} else {
				acc.addOutput(formatted)
			}
			matched = true
		}
	}

	// Top-level error field.
	if ev, ok := m["error"]; ok {
		if txt := extractErrorValue(ev); txt != "" {
			acc.addError(txt)
			matched = true
		}
	}

	return matched
}

func isMessageSlice(arr []any) bool {
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if _, hasRole := m["role"]; hasRole {
			return true
		}
		if _, hasParts := m["parts"]; hasParts {
			return true
		}
	}
	return false
}

func isContentBlockSlice(arr []any) bool {
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		t, _ := m["type"].(string)
		switch t {
		case "text", "thinking", "redacted_thinking", "tool_use", "tool_result", "output_text", "input_text", "reasoning":
			return true
		}
		if _, hasThought := m["thought"]; hasThought {
			return true
		}
		if _, hasFC := m["functionCall"]; hasFC {
			return true
		}
	}
	return false
}

func formatMessages(msgs []any, acc *signalAcc) string {
	var sysLines []string
	var turns []string

	for _, item := range msgs {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := m["role"].(string)
		role = strings.ToLower(strings.TrimSpace(role))

		if role == "system" || role == "developer" {
			sysText := extractMessageBody(m, acc)
			if sysText != "" {
				acc.recordSystemPrompt(sysText)
				sysLines = append(sysLines, "system: "+collapseSingleLine(sysText))
			}
			continue
		}

		if line := formatSingleMessage(m, acc); line != "" {
			turns = append(turns, line)
		}
	}

	var out []string
	if len(sysLines) > 0 {
		out = append(out, sysLines[0])
	}
	if len(turns) > extractTailMessages {
		omitted := len(turns) - extractTailMessages
		out = append(out, fmt.Sprintf("[... %d earlier messages omitted]", omitted))
		turns = turns[len(turns)-extractTailMessages:]
	}
	out = append(out, turns...)
	return strings.Join(out, "\n")
}

func formatSingleMessage(m map[string]any, acc *signalAcc) string {
	role, _ := m["role"].(string)
	role = strings.TrimSpace(role)

	// Extract reasoning/thinking attached to a message.
	for _, k := range []string{"reasoning_content", "reasoning", "thinking", "thought"} {
		if rv, ok := m[k]; ok {
			if txt := extractTextValue(rv, acc); txt != "" {
				acc.addThinking(txt)
			}
		}
	}

	var parts []string
	if body := extractMessageBody(m, acc); body != "" {
		parts = append(parts, body)
	}
	if tcs, ok := m["tool_calls"].([]any); ok && len(tcs) > 0 {
		if formatted := formatToolCalls(tcs); formatted != "" {
			parts = append(parts, formatted)
		}
	}
	if fc, ok := m["function_call"].(map[string]any); ok {
		name, _ := fc["name"].(string)
		parts = append(parts, formatToolCallCompact(name, fc["arguments"]))
	}

	if len(parts) == 0 {
		return ""
	}
	joined := strings.Join(parts, "\n")
	if role != "" {
		return role + ": " + joined
	}
	return joined
}

func extractMessageBody(m map[string]any, acc *signalAcc) string {
	if content, ok := m["content"]; ok {
		return extractTextValue(content, acc)
	}
	if parts, ok := m["parts"].([]any); ok {
		return formatGeminiParts(parts, acc)
	}
	if text, ok := m["text"].(string); ok {
		return collapseNoise(text)
	}
	return ""
}

func extractTextValue(v any, acc *signalAcc) string {
	switch val := v.(type) {
	case string:
		return collapseNoise(val)
	case []any:
		return formatContentBlocks(val, acc)
	case map[string]any:
		if parts, ok := val["parts"].([]any); ok {
			return formatGeminiParts(parts, acc)
		}
		if text, ok := val["text"].(string); ok {
			return collapseNoise(text)
		}
		if content, ok := val["content"]; ok {
			return extractTextValue(content, acc)
		}
		if summary, ok := val["summary"].([]any); ok {
			return formatContentBlocks(summary, acc)
		}
		return compactJSONInline(val)
	default:
		return ""
	}
}

func formatContentBlocks(blocks []any, acc *signalAcc) string {
	var out []string
	for _, b := range blocks {
		switch blk := b.(type) {
		case string:
			if s := collapseNoise(blk); s != "" {
				out = append(out, s)
			}
		case map[string]any:
			btype, _ := blk["type"].(string)
			switch btype {
			case "thinking", "reasoning":
				if txt, ok := blk["thinking"].(string); ok && txt != "" {
					acc.addThinking(txt)
				} else if txt, ok := blk["text"].(string); ok && txt != "" {
					acc.addThinking(txt)
				} else if sum, ok := blk["summary"].([]any); ok {
					if st := formatContentBlocks(sum, acc); st != "" {
						acc.addThinking(st)
					}
				}
			case "redacted_thinking":
				acc.addThinking("[redacted_thinking]")
			case "tool_use", "function_call":
				name, _ := blk["name"].(string)
				args := blk["input"]
				if args == nil {
					args = blk["arguments"]
				}
				out = append(out, formatToolCallCompact(name, args))
			case "tool_result":
				res := extractTextValue(blk["content"], acc)
				if res != "" {
					out = append(out, "tool_result: "+res)
				}
			case "text", "output_text", "input_text":
				if txt, ok := blk["text"].(string); ok && strings.TrimSpace(txt) != "" {
					out = append(out, collapseNoise(txt))
				}
			default:
				// Gemini part shape inside generic slice.
				if isThought, ok := blk["thought"].(bool); ok && isThought {
					if txt, ok := blk["text"].(string); ok {
						acc.addThinking(txt)
					}
					continue
				}
				if thoughtStr, ok := blk["thought"].(string); ok && strings.TrimSpace(thoughtStr) != "" {
					acc.addThinking(thoughtStr)
					continue
				}
				if fc, ok := blk["functionCall"].(map[string]any); ok {
					name, _ := fc["name"].(string)
					out = append(out, formatToolCallCompact(name, fc["args"]))
					continue
				}
				if fr, ok := blk["functionResponse"].(map[string]any); ok {
					name, _ := fr["name"].(string)
					resp := extractTextValue(fr["response"], acc)
					out = append(out, fmt.Sprintf("tool_result %s: %s", name, resp))
					continue
				}
				if txt, ok := blk["text"].(string); ok && strings.TrimSpace(txt) != "" {
					out = append(out, collapseNoise(txt))
				}
			}
		}
	}
	return strings.Join(out, "\n")
}

func formatGeminiContents(contents []any, acc *signalAcc) string {
	var turns []string
	for _, c := range contents {
		if txt := formatGeminiContent(c, acc); txt != "" {
			turns = append(turns, txt)
		}
	}
	if len(turns) > extractTailMessages {
		omitted := len(turns) - extractTailMessages
		turns = append([]string{fmt.Sprintf("[... %d earlier messages omitted]", omitted)}, turns[len(turns)-extractTailMessages:]...)
	}
	return strings.Join(turns, "\n")
}

func formatGeminiContent(c any, acc *signalAcc) string {
	m, ok := c.(map[string]any)
	if !ok {
		return ""
	}
	role, _ := m["role"].(string)
	parts, _ := m["parts"].([]any)
	body := formatGeminiParts(parts, acc)
	if body == "" {
		return ""
	}
	if role != "" {
		return role + ": " + body
	}
	return body
}

func formatGeminiParts(parts []any, acc *signalAcc) string {
	return formatContentBlocks(parts, acc)
}

func formatResponsesOutput(items []any, acc *signalAcc) string {
	var out []string
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		t, _ := m["type"].(string)
		switch t {
		case "reasoning":
			if sum, ok := m["summary"].([]any); ok {
				if txt := formatContentBlocks(sum, acc); txt != "" {
					acc.addThinking(txt)
				}
			} else if content, ok := m["content"]; ok {
				if txt := extractTextValue(content, acc); txt != "" {
					acc.addThinking(txt)
				}
			}
		case "message":
			if txt := extractTextValue(m["content"], acc); txt != "" {
				out = append(out, txt)
			}
		case "function_call":
			name, _ := m["name"].(string)
			out = append(out, formatToolCallCompact(name, m["arguments"]))
		}
	}
	return strings.Join(out, "\n")
}

func formatToolCalls(tcs []any) string {
	var out []string
	for _, tc := range tcs {
		m, ok := tc.(map[string]any)
		if !ok {
			continue
		}
		name, _ := m["name"].(string)
		args := m["arguments"]
		if fn, ok := m["function"].(map[string]any); ok {
			if n, ok := fn["name"].(string); ok && n != "" {
				name = n
			}
			if a, ok := fn["arguments"]; ok {
				args = a
			}
		}
		if args == nil {
			args = m["input"]
		}
		if name != "" {
			out = append(out, formatToolCallCompact(name, args))
		}
	}
	return strings.Join(out, "\n")
}

func formatToolCallCompact(name string, rawArgs any) string {
	if name == "" {
		name = "tool"
	}
	if rawArgs == nil {
		return fmt.Sprintf("call %s()", name)
	}
	if s, ok := rawArgs.(string); ok {
		s = strings.TrimSpace(s)
		if looksLikeJSON(s) {
			var parsed map[string]any
			if err := json.Unmarshal([]byte(s), &parsed); err == nil {
				rawArgs = parsed
			} else {
				return fmt.Sprintf("call %s(%s)", name, truncateInline(s, extractMaxArgLen))
			}
		} else {
			return fmt.Sprintf("call %s(%s)", name, truncateInline(s, extractMaxArgLen))
		}
	}
	if m, ok := rawArgs.(map[string]any); ok {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			val := compactScalar(m[k])
			parts = append(parts, k+"="+truncateInline(val, extractMaxArgLen))
		}
		return fmt.Sprintf("call %s(%s)", name, strings.Join(parts, ", "))
	}
	return fmt.Sprintf("call %s(%s)", name, truncateInline(compactScalar(rawArgs), extractMaxArgLen))
}

func extractErrorValue(v any) string {
	switch val := v.(type) {
	case string:
		return collapseNoise(val)
	case map[string]any:
		var parts []string
		for _, k := range []string{"type", "code", "message", "detail", "stacktrace", "traceback"} {
			if sv, ok := val[k].(string); ok && strings.TrimSpace(sv) != "" {
				parts = append(parts, sv)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, ": ")
		}
		return compactJSONInline(val)
	default:
		return ""
	}
}

func extractMetadata(meta map[string]string, acc *signalAcc) {
	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := strings.TrimSpace(meta[k])
		if v == "" {
			continue
		}
		lower := strings.ToLower(k)
		if _, skip := extractSkipKeys[lower]; skip {
			continue
		}
		classifyLeaf("metadata."+k, k, v, false, acc)
	}
}

func extractFromRawObject(obj map[string]any, needInput, needOutput bool, acc *signalAcc) {
	// Extract OTel exception events.
	if events, ok := obj["events"].([]any); ok {
		for _, ev := range events {
			em, ok := ev.(map[string]any)
			if !ok {
				continue
			}
			evName, _ := em["name"].(string)
			attrs := flattenAnyAttributes(em["attributes"])
			if strings.Contains(strings.ToLower(evName), "exception") || attrs["exception.message"] != "" {
				var parts []string
				if t := attrs["exception.type"]; t != "" {
					parts = append(parts, t)
				}
				if m := attrs["exception.message"]; m != "" {
					parts = append(parts, m)
				}
				if st := attrs["exception.stacktrace"]; st != "" {
					parts = append(parts, st)
				}
				if len(parts) > 0 {
					acc.addError(strings.Join(parts, ": "))
					acc.addPath("events.exception")
				}
			}
		}
	}

	// Only run the bounded fallback walk when canonical slots are still empty.
	if needInput && needOutput && len(acc.thinking) == 0 && len(acc.errMsgs) == 0 {
		walkBounded(obj, "", false, acc)
	}
}

type walkItem struct {
	path      string
	key       string
	val       any
	depth     int
	unwrapped bool
}

// walkBounded performs a strictly iterative, bounded BFS/DFS walk over unknown schemas.
func walkBounded(root any, prefix string, isInput bool, acc *signalAcc) {
	worklist := []walkItem{{path: prefix, key: prefix, val: root, depth: 0}}
	visited := 0

	for len(worklist) > 0 && visited < extractMaxNodes {
		item := worklist[0]
		worklist = worklist[1:]
		visited++

		if item.depth > extractMaxDepth || item.val == nil {
			continue
		}

		switch v := item.val.(type) {
		case map[string]any:
			if len(v) == 0 {
				continue
			}
			keys := make([]string, 0, len(v))
			for k := range v {
				if _, skip := extractSkipKeys[strings.ToLower(k)]; skip {
					continue
				}
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				childPath := k
				if item.path != "" {
					childPath = item.path + "." + k
				}
				if len(worklist) >= extractMaxNodes {
					break
				}
				worklist = append(worklist, walkItem{
					path:      childPath,
					key:       k,
					val:       v[k],
					depth:     item.depth + 1,
					unwrapped: item.unwrapped,
				})
			}
		case []any:
			if len(v) == 0 {
				continue
			}
			// Check if slice is a chat messages or content blocks array nested inside custom schema.
			if isMessageSlice(v) {
				if txt := formatMessages(v, acc); txt != "" {
					classifyLeaf(item.path, item.key, txt, isInput, acc)
					continue
				}
			}
			if isContentBlockSlice(v) {
				if txt := formatContentBlocks(v, acc); txt != "" {
					classifyLeaf(item.path, item.key, txt, isInput, acc)
					continue
				}
			}
			for i, elem := range v {
				if len(worklist) >= extractMaxNodes {
					break
				}
				childPath := fmt.Sprintf("%s[%d]", item.path, i)
				worklist = append(worklist, walkItem{
					path:      childPath,
					key:       item.key,
					val:       elem,
					depth:     item.depth + 1,
					unwrapped: item.unwrapped,
				})
			}
		case string:
			trimmed := strings.TrimSpace(v)
			if trimmed == "" || trimmed == "null" || trimmed == "{}" || trimmed == "[]" {
				continue
			}
			// 1-level JSON-string unwrap.
			if !item.unwrapped && item.depth < extractMaxDepth && looksLikeJSON(trimmed) {
				var parsed any
				if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
					worklist = append(worklist, walkItem{
						path:      item.path,
						key:       item.key,
						val:       parsed,
						depth:     item.depth + 1,
						unwrapped: true,
					})
					continue
				}
			}
			classifyLeaf(item.path, item.key, trimmed, isInput, acc)
		case float64:
			classifyLeaf(item.path, item.key, strconv.FormatFloat(v, 'f', -1, 64), isInput, acc)
		case bool:
			classifyLeaf(item.path, item.key, strconv.FormatBool(v), isInput, acc)
		}
	}
}

func classifyLeaf(path, key, val string, defaultInput bool, acc *signalAcc) {
	if val == "" {
		return
	}
	lower := strings.ToLower(key)
	lowerPath := strings.ToLower(path)

	switch {
	case hasAnyHint(lower, "thinking", "thought", "reasoning", "scratchpad", "chain_of_thought", "cot"):
		acc.addThinking(val)
		acc.addPath(path)
	case hasAnyHint(lower, "error", "exception", "traceback", "stacktrace", "stack_trace", "failure", "err_msg", "status_message"):
		acc.addError(val)
		acc.addPath(path)
	case hasAnyHint(lower, "input", "prompt", "query", "question", "request", "instruction", "args", "arguments", "params"):
		acc.addInput(val)
		acc.addPath(path)
	case hasAnyHint(lower, "output", "response", "completion", "answer", "result", "reply", "prediction", "generation"):
		acc.addOutput(val)
		acc.addPath(path)
	case defaultInput && hasAnyHint(lowerPath, "input"):
		acc.addInput(val)
		acc.addPath(path)
	default:
		acc.addExtra(path, val)
	}
}

func hasAnyHint(s string, hints ...string) bool {
	for _, h := range hints {
		if strings.Contains(s, h) {
			return true
		}
	}
	return false
}

func firstMapValue(m map[string]any, keys ...string) (any, bool) {
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			return v, true
		}
	}
	return nil, false
}

func flattenAnyAttributes(raw any) map[string]string {
	out := make(map[string]string)
	switch v := raw.(type) {
	case map[string]any:
		for k, val := range v {
			if s := compactScalar(val); s != "" {
				out[k] = s
			}
		}
	case []any:
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			k, _ := m["key"].(string)
			if k == "" {
				continue
			}
			if val := extractOTLPAttrValue(m["value"]); val != "" {
				out[k] = val
			}
		}
	}
	return out
}

func extractOTLPAttrValue(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return compactScalar(v)
	}
	if s, ok := m["stringValue"].(string); ok {
		return s
	}
	if iv, ok := m["intValue"]; ok {
		return compactScalar(iv)
	}
	if dv, ok := m["doubleValue"]; ok {
		return compactScalar(dv)
	}
	if bv, ok := m["boolValue"]; ok {
		return compactScalar(bv)
	}
	if arr, ok := m["arrayValue"].(map[string]any); ok {
		if vals, ok := arr["values"].([]any); ok {
			parts := make([]string, 0, len(vals))
			for _, elem := range vals {
				if s := extractOTLPAttrValue(elem); s != "" {
					parts = append(parts, s)
				}
			}
			return "[" + strings.Join(parts, ", ") + "]"
		}
	}
	if kv, ok := m["kvlistValue"].(map[string]any); ok {
		if vals, ok := kv["values"].([]any); ok {
			flat := flattenAnyAttributes(vals)
			return compactJSONInline(flat)
		}
	}
	return compactJSONInline(m)
}

func compactScalar(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(val)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(val)
	default:
		return compactJSONInline(val)
	}
}

func compactJSONInline(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	s := string(b)
	if s == "null" || s == "{}" || s == "[]" {
		return ""
	}
	return s
}

func truncateInline(s string, max int) string {
	s = collapseSingleLine(s)
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func collapseSingleLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func collapseNoise(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	blankRun := 0
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			blankRun++
			if blankRun <= 1 && len(out) > 0 {
				out = append(out, "")
			}
			continue
		}
		blankRun = 0
		out = append(out, trimmed)
	}
	for len(out) > 0 && out[len(out)-1] == "" {
		out = out[:len(out)-1]
	}
	return strings.Join(out, "\n")
}

func joinUnique(items []string) string {
	if len(items) == 0 {
		return ""
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return strings.Join(out, "\n")
}

func replaceSystemPromptInInput(input, firstSpanID string, sysBytes int) string {
	placeholder := fmt.Sprintf("[same system prompt as %s, %dB omitted]", firstSpanID, sysBytes)
	if !strings.HasPrefix(input, "system: ") {
		return placeholder + "\n" + input
	}
	idx := strings.IndexByte(input, '\n')
	if idx < 0 {
		return placeholder
	}
	return placeholder + input[idx:]
}
