package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Medhansh404/seismo/internal/profiler"
)

const (
	defaultLiveMaxTurns = 6
	defaultOpenAIBase   = "https://api.openai.com"
	defaultAnthropicURL = "https://api.anthropic.com"
	defaultGeminiBase   = "https://generativelanguage.googleapis.com"
	anthropicVersion    = "2023-06-01"
)

// LiveLLMConfig configures a live multi-turn LLM evaluation run.
type LiveLLMConfig struct {
	Provider   string
	Model      string
	BaseURL    string
	APIKey     string
	MaxTurns   int
	HTTPClient *http.Client
}

// RunLiveScenario executes a multi-turn tool-calling diagnosis loop against a live LLM provider.
func RunLiveScenario(ctx context.Context, s Scenario, harness ToolHarness, cfg LiveLLMConfig) (RunResult, error) {
	if harness == nil {
		return RunResult{}, errors.New("tool harness is required")
	}
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider != "openai" && provider != "anthropic" && provider != "gemini" {
		return RunResult{}, fmt.Errorf("unsupported llm provider: %q", cfg.Provider)
	}
	if strings.TrimSpace(cfg.APIKey) == "" {
		return RunResult{}, fmt.Errorf("missing API key for provider %q", provider)
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return RunResult{}, fmt.Errorf("missing model for provider %q", provider)
	}
	maxTurns := cfg.MaxTurns
	if maxTurns <= 0 {
		maxTurns = defaultLiveMaxTurns
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 90 * time.Second}
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = defaultProviderBaseURL(provider)
	}

	start := time.Now()
	var (
		finalText   string
		totalTokens int
		turns       int
		loopErr     error
	)
	switch provider {
	case "openai":
		finalText, totalTokens, turns, loopErr = runOpenAILoop(ctx, client, baseURL, cfg.APIKey, model, maxTurns, s, harness)
	case "anthropic":
		finalText, totalTokens, turns, loopErr = runAnthropicLoop(ctx, client, baseURL, cfg.APIKey, model, maxTurns, s, harness)
	case "gemini":
		finalText, totalTokens, turns, loopErr = runGeminiLoop(ctx, client, baseURL, cfg.APIKey, model, maxTurns, s, harness)
	}

	wallMs := float64(time.Since(start).Microseconds()) / 1000.0
	res := RunResult{
		ScenarioID:           s.ID,
		Category:             s.Category,
		ToolConfig:           harness.Name(),
		AgentProfile:         provider + ":" + model,
		TokensToDiagnosis:    totalTokens,
		SchemaOverheadTokens: harness.SchemaTokens(),
		TurnsToDiagnosis:     turns,
		WallTimeMs:           wallMs,
	}
	if loopErr != nil {
		safeErr := sanitizeSecret(loopErr.Error(), cfg.APIKey)
		res.Error = safeErr
		return res, errors.New(safeErr)
	}

	diag, parseErr := extractDiagnosis(finalText)
	if parseErr != nil {
		res.Diagnosis = Diagnosis{Explanation: strings.TrimSpace(finalText)}
		res.Error = parseErr.Error()
	} else {
		res.Diagnosis = diag
	}
	acc, spanMatch, modeMatch := ScoreDiagnosis(s, res.Diagnosis)
	baseline := s.MaxAcceptableTokens
	if baseline <= 0 {
		baseline = totalTokens
	}
	res.RootCauseAccuracy = acc
	res.SpanMatch = spanMatch
	res.FailureModeMatch = modeMatch
	res.AgentNativenessScore = ComputeANS(acc, totalTokens, baseline, turns, harness.SchemaTokens())
	return res, nil
}

func defaultProviderBaseURL(provider string) string {
	switch provider {
	case "openai":
		return defaultOpenAIBase
	case "anthropic":
		return defaultAnthropicURL
	case "gemini":
		return defaultGeminiBase
	default:
		return ""
	}
}

func liveSystemPrompt() string {
	return "You are a trace debugging agent. Use the provided tools to locate the root-cause span and failure mode. " +
		"When finished, reply with ONLY a JSON object matching: " +
		`{"culprit_span_id":"...","episode_id":"...","failure_mode":"...","explanation":"...","evidence":["..."]}.`
}

func sanitizeSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[REDACTED]")
}

func invokeHarnessTool(ctx context.Context, harness ToolHarness, name string, args map[string]any) string {
	if args == nil {
		args = map[string]any{}
	}
	out, _, err := harness.Call(ctx, name, args)
	if err != nil {
		b, _ := json.Marshal(map[string]string{"error": err.Error()})
		return string(b)
	}
	return out
}

func doJSONPost(ctx context.Context, client *http.Client, url string, headers map[string]string, payload any, apiKey string) ([]byte, int, error) {
	reqBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBytes))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, len(reqBytes), errors.New(sanitizeSecret(err.Error(), apiKey))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, len(reqBytes), err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := sanitizeSecret(strings.TrimSpace(string(body)), apiKey)
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return nil, len(reqBytes), fmt.Errorf("provider HTTP %d: %s", resp.StatusCode, snippet)
	}
	return body, len(reqBytes), nil
}

func openAITools(names []string) []map[string]any {
	props := map[string]any{
		"span_id":    map[string]any{"type": "string"},
		"episode_id": map[string]any{"type": "string"},
		"query":      map[string]any{"type": "string"},
		"metric":     map[string]any{"type": "string"},
		"limit":      map[string]any{"type": "integer"},
		"max_lines":  map[string]any{"type": "integer"},
		"max_bytes":  map[string]any{"type": "integer"},
	}
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		out = append(out, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        n,
				"description": "Invoke " + n + " trace tool",
				"parameters": map[string]any{
					"type":                 "object",
					"properties":           props,
					"additionalProperties": true,
				},
			},
		})
	}
	return out
}

func runOpenAILoop(ctx context.Context, client *http.Client, baseURL, apiKey, model string, maxTurns int, s Scenario, harness ToolHarness) (string, int, int, error) {
	url := baseURL + "/v1/chat/completions"
	headers := map[string]string{"Authorization": "Bearer " + apiKey}
	tools := openAITools(harness.ToolNames())
	messages := []map[string]any{
		{"role": "system", "content": liveSystemPrompt()},
		{"role": "user", "content": s.Prompt},
	}

	type openAIToolCall struct {
		ID       string `json:"id"`
		Type     string `json:"type"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	}
	type openAIResp struct {
		Choices []struct {
			Message struct {
				Role      string           `json:"role"`
				Content   string           `json:"content"`
				ToolCalls []openAIToolCall `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}

	totalTokens := 0
	for turn := 1; turn <= maxTurns; turn++ {
		payload := map[string]any{
			"model":    model,
			"messages": messages,
			"tools":    tools,
		}
		raw, reqLen, err := doJSONPost(ctx, client, url, headers, payload, apiKey)
		if err != nil {
			return "", totalTokens, turn, err
		}
		var resp openAIResp
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", totalTokens, turn, fmt.Errorf("decode openai response: %w", err)
		}
		totalTokens += turnTokens(resp.Usage.PromptTokens, resp.Usage.CompletionTokens, resp.Usage.TotalTokens, reqLen, raw)
		if len(resp.Choices) == 0 {
			return "", totalTokens, turn, errors.New("openai returned no choices")
		}
		msg := resp.Choices[0].Message
		if len(msg.ToolCalls) == 0 {
			return msg.Content, totalTokens, turn, nil
		}
		messages = append(messages, map[string]any{
			"role":       "assistant",
			"content":    msg.Content,
			"tool_calls": msg.ToolCalls,
		})
		for _, tc := range msg.ToolCalls {
			var args map[string]any
			if strings.TrimSpace(tc.Function.Arguments) != "" {
				_ = json.Unmarshal([]byte(tc.Function.Arguments), &args)
			}
			out := invokeHarnessTool(ctx, harness, tc.Function.Name, args)
			messages = append(messages, map[string]any{
				"role":         "tool",
				"tool_call_id": tc.ID,
				"content":      out,
			})
		}
	}
	return "", totalTokens, maxTurns, fmt.Errorf("exceeded max turns (%d) without final diagnosis", maxTurns)
}

func anthropicTools(names []string) []map[string]any {
	props := map[string]any{
		"span_id":    map[string]any{"type": "string"},
		"episode_id": map[string]any{"type": "string"},
		"query":      map[string]any{"type": "string"},
		"metric":     map[string]any{"type": "string"},
		"limit":      map[string]any{"type": "integer"},
		"max_lines":  map[string]any{"type": "integer"},
		"max_bytes":  map[string]any{"type": "integer"},
	}
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		out = append(out, map[string]any{
			"name":        n,
			"description": "Invoke " + n + " trace tool",
			"input_schema": map[string]any{
				"type":                 "object",
				"properties":           props,
				"additionalProperties": true,
			},
		})
	}
	return out
}

func runAnthropicLoop(ctx context.Context, client *http.Client, baseURL, apiKey, model string, maxTurns int, s Scenario, harness ToolHarness) (string, int, int, error) {
	url := baseURL + "/v1/messages"
	headers := map[string]string{
		"x-api-key":         apiKey,
		"anthropic-version": anthropicVersion,
	}
	tools := anthropicTools(harness.ToolNames())
	messages := []map[string]any{
		{"role": "user", "content": s.Prompt},
	}

	type anthropicBlock struct {
		Type  string         `json:"type"`
		Text  string         `json:"text,omitempty"`
		ID    string         `json:"id,omitempty"`
		Name  string         `json:"name,omitempty"`
		Input map[string]any `json:"input,omitempty"`
	}
	type anthropicResp struct {
		Content []anthropicBlock `json:"content"`
		Usage   struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}

	totalTokens := 0
	for turn := 1; turn <= maxTurns; turn++ {
		payload := map[string]any{
			"model":      model,
			"max_tokens": 1024,
			"system":     liveSystemPrompt(),
			"messages":   messages,
			"tools":      tools,
		}
		raw, reqLen, err := doJSONPost(ctx, client, url, headers, payload, apiKey)
		if err != nil {
			return "", totalTokens, turn, err
		}
		var resp anthropicResp
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", totalTokens, turn, fmt.Errorf("decode anthropic response: %w", err)
		}
		totalTokens += turnTokens(resp.Usage.InputTokens, resp.Usage.OutputTokens, 0, reqLen, raw)

		var (
			toolUses  []anthropicBlock
			textParts []string
		)
		for _, blk := range resp.Content {
			switch blk.Type {
			case "tool_use":
				toolUses = append(toolUses, blk)
			case "text":
				if blk.Text != "" {
					textParts = append(textParts, blk.Text)
				}
			}
		}
		if len(toolUses) == 0 {
			return strings.Join(textParts, "\n"), totalTokens, turn, nil
		}
		messages = append(messages, map[string]any{
			"role":    "assistant",
			"content": resp.Content,
		})
		results := make([]map[string]any, 0, len(toolUses))
		for _, tu := range toolUses {
			out := invokeHarnessTool(ctx, harness, tu.Name, tu.Input)
			results = append(results, map[string]any{
				"type":        "tool_result",
				"tool_use_id": tu.ID,
				"content":     out,
			})
		}
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": results,
		})
	}
	return "", totalTokens, maxTurns, fmt.Errorf("exceeded max turns (%d) without final diagnosis", maxTurns)
}

func geminiFunctionDecls(names []string) []map[string]any {
	props := map[string]any{
		"span_id":    map[string]any{"type": "STRING"},
		"episode_id": map[string]any{"type": "STRING"},
		"query":      map[string]any{"type": "STRING"},
		"metric":     map[string]any{"type": "STRING"},
		"limit":      map[string]any{"type": "INTEGER"},
		"max_lines":  map[string]any{"type": "INTEGER"},
		"max_bytes":  map[string]any{"type": "INTEGER"},
	}
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		out = append(out, map[string]any{
			"name":        n,
			"description": "Invoke " + n + " trace tool",
			"parameters": map[string]any{
				"type":       "OBJECT",
				"properties": props,
			},
		})
	}
	return out
}

func runGeminiLoop(ctx context.Context, client *http.Client, baseURL, apiKey, model string, maxTurns int, s Scenario, harness ToolHarness) (string, int, int, error) {
	url := fmt.Sprintf("%s/v1beta/models/%s:generateContent", baseURL, model)
	headers := map[string]string{"x-goog-api-key": apiKey}
	tools := []map[string]any{{"functionDeclarations": geminiFunctionDecls(harness.ToolNames())}}
	contents := []map[string]any{
		{"role": "user", "parts": []map[string]any{{"text": s.Prompt}}},
	}

	type geminiCall struct {
		Name string         `json:"name"`
		Args map[string]any `json:"args,omitempty"`
	}
	type geminiPart struct {
		Text         string      `json:"text,omitempty"`
		FunctionCall *geminiCall `json:"functionCall,omitempty"`
	}
	type geminiResp struct {
		Candidates []struct {
			Content struct {
				Role  string       `json:"role"`
				Parts []geminiPart `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
		UsageMetadata struct {
			PromptTokenCount     int `json:"promptTokenCount"`
			CandidatesTokenCount int `json:"candidatesTokenCount"`
			TotalTokenCount      int `json:"totalTokenCount"`
		} `json:"usageMetadata"`
	}

	totalTokens := 0
	for turn := 1; turn <= maxTurns; turn++ {
		payload := map[string]any{
			"systemInstruction": map[string]any{
				"parts": []map[string]any{{"text": liveSystemPrompt()}},
			},
			"contents": contents,
			"tools":    tools,
		}
		raw, reqLen, err := doJSONPost(ctx, client, url, headers, payload, apiKey)
		if err != nil {
			return "", totalTokens, turn, err
		}
		var resp geminiResp
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", totalTokens, turn, fmt.Errorf("decode gemini response: %w", err)
		}
		totalTokens += turnTokens(
			resp.UsageMetadata.PromptTokenCount,
			resp.UsageMetadata.CandidatesTokenCount,
			resp.UsageMetadata.TotalTokenCount,
			reqLen,
			raw,
		)
		if len(resp.Candidates) == 0 {
			return "", totalTokens, turn, errors.New("gemini returned no candidates")
		}
		parts := resp.Candidates[0].Content.Parts
		var (
			calls     []geminiCall
			textParts []string
		)
		for _, p := range parts {
			if p.FunctionCall != nil {
				calls = append(calls, *p.FunctionCall)
			}
			if p.Text != "" {
				textParts = append(textParts, p.Text)
			}
		}
		if len(calls) == 0 {
			return strings.Join(textParts, "\n"), totalTokens, turn, nil
		}
		contents = append(contents, map[string]any{
			"role":  "model",
			"parts": parts,
		})
		respParts := make([]map[string]any, 0, len(calls))
		for _, fc := range calls {
			out := invokeHarnessTool(ctx, harness, fc.Name, fc.Args)
			respParts = append(respParts, map[string]any{
				"functionResponse": map[string]any{
					"name":     fc.Name,
					"response": map[string]any{"output": out},
				},
			})
		}
		contents = append(contents, map[string]any{
			"role":  "user",
			"parts": respParts,
		})
	}
	return "", totalTokens, maxTurns, fmt.Errorf("exceeded max turns (%d) without final diagnosis", maxTurns)
}

func turnTokens(prompt, completion, total, reqBytes int, rawResp []byte) int {
	if prompt+completion > 0 {
		return prompt + completion
	}
	if total > 0 {
		return total
	}
	return profiler.EstimateTokens(strings.Repeat("x", reqBytes)) + profiler.EstimateTokens(string(rawResp))
}

func extractDiagnosis(text string) (Diagnosis, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return Diagnosis{}, errors.New("empty assistant diagnosis")
	}
	candidates := []string{trimmed}
	if start := strings.Index(trimmed, "```"); start >= 0 {
		rest := trimmed[start+3:]
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			rest = rest[nl+1:]
		}
		if end := strings.Index(rest, "```"); end >= 0 {
			candidates = append([]string{strings.TrimSpace(rest[:end])}, candidates...)
		}
	}
	if first, last := strings.IndexByte(trimmed, '{'), strings.LastIndexByte(trimmed, '}'); first >= 0 && last > first {
		candidates = append(candidates, strings.TrimSpace(trimmed[first:last+1]))
	}
	for _, c := range candidates {
		var d Diagnosis
		if err := json.Unmarshal([]byte(c), &d); err == nil {
			if d.CulpritSpanID != "" || d.FailureMode != "" || d.Explanation != "" {
				return d, nil
			}
		}
	}
	return Diagnosis{}, errors.New("failed to parse JSON diagnosis from assistant response")
}
