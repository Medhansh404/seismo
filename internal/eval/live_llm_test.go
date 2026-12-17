package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type stubHarness struct {
	name         string
	schemaTokens int
	tools        []string
	calls        []string
	reply        string
}

func (h *stubHarness) Name() string        { return h.name }
func (h *stubHarness) SchemaTokens() int   { return h.schemaTokens }
func (h *stubHarness) ToolNames() []string { return h.tools }

func (h *stubHarness) Call(_ context.Context, tool string, _ map[string]any) (string, int, error) {
	h.calls = append(h.calls, tool)
	return h.reply, 42, nil
}

func jsonHTTPResponse(status int, body any) *http.Response {
	b, _ := json.Marshal(body)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func testLiveScenario() Scenario {
	return Scenario{
		ID:                  "scn-01",
		Category:            "deep_tool_loop",
		Title:               "Runaway retry loop",
		Prompt:              "Identify the culprit span and failure mode.",
		ExpectedSpanID:      "span-loop-42",
		ExpectedEpisodeID:   "ep-2",
		ExpectedFailureMode: "deep_tool_loop",
		RequiredKeywords:    []string{"retry", "loop"},
		MaxAcceptableTokens: 4000,
	}
}

func TestRunLiveScenarioOpenAI(t *testing.T) {
	dummyKey := "dummy_" + strings.Repeat("k", 20)
	harness := &stubHarness{
		name:         ConfigSeismoFullRedacted,
		schemaTokens: 680,
		tools:        []string{"triage", "slice"},
		reply:        `{"bookmark":"span-loop-42","note":"retry loop"}`,
	}

	turn := 0
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			turn++
			if req.URL.Path != "/v1/chat/completions" {
				t.Fatalf("unexpected path: %s", req.URL.Path)
			}
			if got := req.Header.Get("Authorization"); got != "Bearer "+dummyKey {
				t.Fatalf("unexpected Authorization header")
			}
			if turn == 1 {
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"choices": []map[string]any{{
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []map[string]any{{
								"id":   "call_1",
								"type": "function",
								"function": map[string]any{
									"name":      "triage",
									"arguments": `{}`,
								},
							}},
						},
					}},
					"usage": map[string]any{"prompt_tokens": 300, "completion_tokens": 40, "total_tokens": 340},
				}), nil
			}
			var body map[string]any
			_ = json.NewDecoder(req.Body).Decode(&body)
			msgs, _ := body["messages"].([]any)
			if len(msgs) < 4 {
				t.Fatalf("expected tool message in turn 2, got %d messages", len(msgs))
			}
			return jsonHTTPResponse(http.StatusOK, map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role":    "assistant",
						"content": "```json\n{\"culprit_span_id\":\"span-loop-42\",\"episode_id\":\"ep-2\",\"failure_mode\":\"deep_tool_loop\",\"explanation\":\"Detected runaway retry loop on span-loop-42.\"}\n```",
					},
				}},
				"usage": map[string]any{"prompt_tokens": 420, "completion_tokens": 60, "total_tokens": 480},
			}), nil
		}),
	}

	res, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider:   "openai",
		Model:      "gpt-test",
		BaseURL:    "https://mock.openai.local",
		APIKey:     dummyKey,
		MaxTurns:   4,
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("RunLiveScenario openai error: %v", err)
	}
	if res.TurnsToDiagnosis != 2 {
		t.Fatalf("turns = %d, want 2", res.TurnsToDiagnosis)
	}
	if res.TokensToDiagnosis != 820 {
		t.Fatalf("tokens = %d, want 820", res.TokensToDiagnosis)
	}
	if len(harness.calls) != 1 || harness.calls[0] != "triage" {
		t.Fatalf("unexpected tool calls: %v", harness.calls)
	}
	if !res.SpanMatch || !res.FailureModeMatch || res.RootCauseAccuracy < 0.99 {
		t.Fatalf("unexpected grading: span=%v mode=%v acc=%.2f", res.SpanMatch, res.FailureModeMatch, res.RootCauseAccuracy)
	}
	if res.AgentNativenessScore <= 0 {
		t.Fatalf("expected positive ANS, got %.2f", res.AgentNativenessScore)
	}
}

func TestRunLiveScenarioAnthropic(t *testing.T) {
	dummyKey := "dummy_" + strings.Repeat("k", 20)
	harness := &stubHarness{
		name:         ConfigSeismoFullRedacted,
		schemaTokens: 680,
		tools:        []string{"triage", "slice"},
		reply:        `{"span_id":"span-loop-42","error":"retry loop"}`,
	}

	turn := 0
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			turn++
			if req.URL.Path != "/v1/messages" {
				t.Fatalf("unexpected path: %s", req.URL.Path)
			}
			if got := req.Header.Get("x-api-key"); got != dummyKey {
				t.Fatalf("missing or wrong x-api-key header")
			}
			if got := req.Header.Get("anthropic-version"); got != "2023-06-01" {
				t.Fatalf("anthropic-version = %q, want 2023-06-01", got)
			}
			if turn == 1 {
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"content": []map[string]any{{
						"type":  "tool_use",
						"id":    "tu_1",
						"name":  "slice",
						"input": map[string]any{"span_id": "span-loop-42"},
					}},
					"usage": map[string]any{"input_tokens": 250, "output_tokens": 50},
				}), nil
			}
			return jsonHTTPResponse(http.StatusOK, map[string]any{
				"content": []map[string]any{{
					"type": "text",
					"text": `{"culprit_span_id":"span-loop-42","episode_id":"ep-2","failure_mode":"deep_tool_loop","explanation":"Confirmed retry loop."}`,
				}},
				"usage": map[string]any{"input_tokens": 350, "output_tokens": 70},
			}), nil
		}),
	}

	res, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider:   "anthropic",
		Model:      "claude-test",
		BaseURL:    "https://mock.anthropic.local",
		APIKey:     dummyKey,
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("RunLiveScenario anthropic error: %v", err)
	}
	if res.TurnsToDiagnosis != 2 {
		t.Fatalf("turns = %d, want 2", res.TurnsToDiagnosis)
	}
	if res.TokensToDiagnosis != 720 {
		t.Fatalf("tokens = %d, want 720", res.TokensToDiagnosis)
	}
	if len(harness.calls) != 1 || harness.calls[0] != "slice" {
		t.Fatalf("unexpected tool calls: %v", harness.calls)
	}
	if !res.SpanMatch || !res.FailureModeMatch {
		t.Fatalf("expected span and failure mode match")
	}
}

func TestRunLiveScenarioGeminiFallbackTokens(t *testing.T) {
	dummyKey := "dummy_" + strings.Repeat("k", 20)
	harness := &stubHarness{
		name:         ConfigSeismoFullRedacted,
		schemaTokens: 680,
		tools:        []string{"triage"},
		reply:        `{"span_id":"span-loop-42"}`,
	}

	turn := 0
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			turn++
			if req.URL.Path != "/v1beta/models/gemini-test:generateContent" {
				t.Fatalf("unexpected path: %s", req.URL.Path)
			}
			if got := req.Header.Get("x-goog-api-key"); got != dummyKey {
				t.Fatalf("missing or wrong x-goog-api-key header")
			}
			if turn == 1 {
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"candidates": []map[string]any{{
						"content": map[string]any{
							"role": "model",
							"parts": []map[string]any{{
								"functionCall": map[string]any{
									"name": "triage",
									"args": map[string]any{},
								},
							}},
						},
					}},
				}), nil
			}
			return jsonHTTPResponse(http.StatusOK, map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{
						"role": "model",
						"parts": []map[string]any{{
							"text": `{"culprit_span_id":"span-loop-42","failure_mode":"deep_tool_loop","explanation":"Retry loop found."}`,
						}},
					},
				}},
			}), nil
		}),
	}

	res, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider:   "gemini",
		Model:      "gemini-test",
		BaseURL:    "https://mock.gemini.local",
		APIKey:     dummyKey,
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("RunLiveScenario gemini error: %v", err)
	}
	if res.TurnsToDiagnosis != 2 {
		t.Fatalf("turns = %d, want 2", res.TurnsToDiagnosis)
	}
	if res.TokensToDiagnosis <= 0 {
		t.Fatalf("expected fallback estimated tokens > 0, got %d", res.TokensToDiagnosis)
	}
	if !res.SpanMatch || !res.FailureModeMatch {
		t.Fatalf("expected span and failure mode match")
	}
}

func TestRunLiveScenarioGuardsAndErrors(t *testing.T) {
	dummyKey := "dummy_" + strings.Repeat("k", 20)
	harness := &stubHarness{
		name:         ConfigSeismoFullRedacted,
		schemaTokens: 680,
		tools:        []string{"triage"},
		reply:        `{"ok":true}`,
	}

	if _, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider: "openai",
		Model:    "gpt-test",
		APIKey:   "",
	}); err == nil {
		t.Fatal("expected error for missing API key")
	}

	if _, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider: "unknown-llm",
		Model:    "m",
		APIKey:   dummyKey,
	}); err == nil {
		t.Fatal("expected error for unknown provider")
	}

	loopClient := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return jsonHTTPResponse(http.StatusOK, map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "call_loop",
							"type": "function",
							"function": map[string]any{
								"name":      "triage",
								"arguments": `{}`,
							},
						}},
					},
				}},
			}), nil
		}),
	}
	res, err := RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider:   "openai",
		Model:      "gpt-test",
		BaseURL:    "https://mock.openai.local",
		APIKey:     dummyKey,
		MaxTurns:   2,
		HTTPClient: loopClient,
	})
	if err == nil || !strings.Contains(err.Error(), "max turns (2)") {
		t.Fatalf("expected max turns error, got %v", err)
	}
	if res.TurnsToDiagnosis != 2 {
		t.Fatalf("turns = %d, want 2", res.TurnsToDiagnosis)
	}

	leakClient := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Body:       io.NopCloser(strings.NewReader("rejected key " + dummyKey)),
			}, nil
		}),
	}
	res, err = RunLiveScenario(context.Background(), testLiveScenario(), harness, LiveLLMConfig{
		Provider:   "openai",
		Model:      "gpt-test",
		BaseURL:    "https://mock.openai.local",
		APIKey:     dummyKey,
		HTTPClient: leakClient,
	})
	if err == nil {
		t.Fatal("expected HTTP 401 error")
	}
	if strings.Contains(err.Error(), dummyKey) || strings.Contains(res.Error, dummyKey) {
		t.Fatal("API key leaked in error output")
	}
}
