package ingest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Medhansh404/seismo/internal/model"
)

func TestTempoConnectorOTLPAndJaegerJSON(t *testing.T) {
	t.Parallel()

	dummyToken := "dummy_" + strings.Repeat("t", 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("expected GET, got %s", r.Method)
		}
		if r.Header.Get("Authorization") != "Bearer "+dummyToken {
			t.Errorf("missing bearer auth header")
		}
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/search":
			_, _ = w.Write([]byte(`{
				"traces": [
					{
						"traceID": "trace-otlp",
						"rootServiceName": "adk-svc",
						"rootTraceName": "invoke_agent",
						"startTimeUnixNano": "1735689600000000000"
					}
				]
			}`))
		case "/api/traces/trace-otlp":
			_, _ = w.Write([]byte(`{
				"batches": [
					{
						"resource": {
							"attributes": [{"key": "service.name", "value": {"stringValue": "adk-svc"}}]
						},
						"scopeSpans": [
							{
								"spans": [
									{
										"traceId": "trace-otlp",
										"spanId": "sp-otlp-1",
										"name": "generate_content",
										"startTimeUnixNano": "1735689600000000000",
										"endTimeUnixNano": "1735689601200000000",
										"status": {"code": "STATUS_CODE_OK"},
										"attributes": [
											{"key": "gen_ai.operation.name", "value": {"stringValue": "generate_content"}},
											{"key": "gen_ai.request.model", "value": {"stringValue": "gemini-2.5-pro"}},
											{"key": "gen_ai.provider.name", "value": {"stringValue": "gcp.vertex_ai"}},
											{"key": "gen_ai.usage.input_tokens", "value": {"intValue": "500"}},
											{"key": "gen_ai.usage.output_tokens", "value": {"intValue": "120"}},
											{"key": "gen_ai.prompt", "value": {"stringValue": "user prompt body"}},
											{"key": "gen_ai.completion", "value": {"stringValue": "model response body"}}
										]
									}
								]
							}
						]
					}
				]
			}`))
		case "/api/traces/trace-jaeger":
			_, _ = w.Write([]byte(`{
				"data": [
					{
						"traceID": "trace-jaeger",
						"processes": {
							"p1": {"serviceName": "claude-agent", "tags": []}
						},
						"spans": [
							{
								"traceID": "trace-jaeger",
								"spanID": "sp-j-1",
								"operationName": "anthropic.messages",
								"startTime": 1735689600000000,
								"duration": 850000,
								"processID": "p1",
								"tags": [
									{"key": "gen_ai.system", "value": "anthropic"},
									{"key": "gen_ai.request.model", "value": "claude-3-7-sonnet"},
									{"key": "gen_ai.usage.input_tokens", "value": 300},
									{"key": "gen_ai.usage.output_tokens", "value": 90},
									{"key": "error", "value": true},
									{"key": "error.type", "value": "RateLimitError"},
									{"key": "input.value", "value": "jaeger input"},
									{"key": "output.value", "value": "jaeger output"}
								]
							}
						]
					}
				]
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	conn, err := NewTempoConnector(TempoConfig{
		BaseURL:    srv.URL,
		Token:      dummyToken,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewTempoConnector: %v", err)
	}

	ctx := context.Background()
	metas, err := conn.ListTraces(ctx, ListOptions{Limit: 5, Project: "adk-svc"})
	if err != nil || len(metas) != 1 || metas[0].TraceID != "trace-otlp" {
		t.Fatalf("unexpected ListTraces result: %+v err=%v", metas, err)
	}

	otlpHeaders, err := conn.FetchHeaders(ctx, "trace-otlp")
	if err != nil || len(otlpHeaders) != 1 {
		t.Fatalf("FetchHeaders OTLP failed: %+v err=%v", otlpHeaders, err)
	}
	if otlpHeaders[0].Kind != model.SpanKindLLM || otlpHeaders[0].Model != "gemini-2.5-pro" || otlpHeaders[0].Tokens.Input != 500 {
		t.Fatalf("unexpected OTLP header: %+v", otlpHeaders[0])
	}
	if _, hasPrompt := otlpHeaders[0].Attributes["gen_ai.prompt"]; hasPrompt {
		t.Fatalf("FetchHeaders must strip gen_ai.prompt from Attributes")
	}

	otlpPayload, err := conn.FetchPayload(ctx, otlpHeaders[0].Payload)
	if err != nil || otlpPayload.Input != "user prompt body" || otlpPayload.Output != "model response body" {
		t.Fatalf("unexpected OTLP payload: %+v err=%v", otlpPayload, err)
	}

	jaegerHeaders, err := conn.FetchHeaders(ctx, "trace-jaeger")
	if err != nil || len(jaegerHeaders) != 1 {
		t.Fatalf("FetchHeaders Jaeger failed: %+v err=%v", jaegerHeaders, err)
	}
	jh := jaegerHeaders[0]
	if jh.Kind != model.SpanKindLLM || jh.Provider != "anthropic" || jh.Status != model.SpanStatusError || jh.ErrorSignature != "RateLimitError" {
		t.Fatalf("unexpected Jaeger header: %+v", jh)
	}

	jaegerPayload, err := conn.FetchPayload(ctx, jh.Payload)
	if err != nil || jaegerPayload.Input != "jaeger input" || jaegerPayload.Output != "jaeger output" {
		t.Fatalf("unexpected Jaeger payload: %+v err=%v", jaegerPayload, err)
	}
}

func TestClickHouseConnectorReadOnlyAndSQLInjectionGuard(t *testing.T) {
	t.Parallel()

	dummyPass := "dummy_" + strings.Repeat("p", 16)
	var seenQueries []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		if r.URL.Query().Get("readonly") != "1" {
			t.Errorf("clickhouse query missing readonly=1: %q", r.URL.RawQuery)
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "reader" || pass != dummyPass {
			t.Errorf("unexpected basic auth: ok=%v user=%q", ok, user)
		}
		bodyBytes, _ := io.ReadAll(r.Body)
		sql := string(bodyBytes)
		seenQueries = append(seenQueries, sql)
		if !strings.Contains(sql, "FORMAT JSONEachRow") {
			t.Errorf("expected FORMAT JSONEachRow in query: %s", sql)
		}

		switch {
		case strings.Contains(sql, "GROUP BY TraceId"):
			_, _ = w.Write([]byte(`{"TraceId":"ch-tr-1","Name":"agent.run","StartTime":"2026-01-01 00:00:00.000000000","SpanCount":"3","ErrorCount":"1"}` + "\n"))
		case strings.Contains(sql, "AS HeaderAttributes"):
			_, _ = w.Write([]byte(`{"TraceId":"ch-tr-1","SpanId":"ch-sp-1","ParentSpanId":"","SpanName":"chat","Timestamp":"2026-01-01 00:00:00.000000000","Duration":"1500000000","StatusCode":"STATUS_CODE_OK","StatusMessage":"","ServiceName":"crew-svc","HeaderAttributes":{"gen_ai.request.model":"gpt-4.1","gen_ai.system":"openai","gen_ai.usage.input_tokens":"220","gen_ai.usage.output_tokens":"80","crewai.agent.role":"researcher"},"InputBytes":"18","OutputBytes":"21"}` + "\n"))
		case strings.Contains(sql, "AS PayloadAttributes"):
			_, _ = w.Write([]byte(`{"SpanId":"ch-sp-1","PayloadAttributes":{"gen_ai.prompt":"clickhouse prompt","gen_ai.completion":"clickhouse completion"}}` + "\n"))
		default:
			t.Errorf("unexpected query: %s", sql)
		}
	}))
	defer srv.Close()

	if _, err := NewClickHouseConnector(ClickHouseConfig{BaseURL: srv.URL, Table: "otel_traces; DROP TABLE x"}); err == nil {
		t.Fatalf("expected SQL-injection table name to be rejected")
	}
	if _, err := NewClickHouseConnector(ClickHouseConfig{BaseURL: srv.URL, Database: "default OR 1=1"}); err == nil {
		t.Fatalf("expected SQL-injection database name to be rejected")
	}

	conn, err := NewClickHouseConnector(ClickHouseConfig{
		BaseURL:    srv.URL,
		User:       "reader",
		Password:   dummyPass,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewClickHouseConnector: %v", err)
	}

	ctx := context.Background()
	if _, err := conn.FetchHeaders(ctx, "tr-1' OR '1'='1"); err == nil {
		t.Fatalf("expected SQL-injection traceID to be rejected in FetchHeaders")
	}
	if _, err := conn.FetchPayload(ctx, model.PayloadRef{TraceID: "ch-tr-1", SpanID: "sp-1; SELECT 1"}); err == nil {
		t.Fatalf("expected SQL-injection spanID to be rejected in FetchPayload")
	}

	metas, err := conn.ListTraces(ctx, ListOptions{Limit: 10})
	if err != nil || len(metas) != 1 || metas[0].TraceID != "ch-tr-1" || metas[0].SpanCount != 3 || metas[0].ErrorCount != 1 {
		t.Fatalf("unexpected ClickHouse ListTraces: %+v err=%v", metas, err)
	}

	headers, err := conn.FetchHeaders(ctx, "ch-tr-1")
	if err != nil || len(headers) != 1 {
		t.Fatalf("unexpected ClickHouse FetchHeaders: %+v err=%v", headers, err)
	}
	h := headers[0]
	if h.Kind != model.SpanKindLLM || h.Model != "gpt-4.1" || h.WorkflowNode != "researcher" || h.Payload.InputBytes != 18 {
		t.Fatalf("unexpected ClickHouse header: %+v", h)
	}

	payload, err := conn.FetchPayload(ctx, h.Payload)
	if err != nil || payload.Input != "clickhouse prompt" || payload.Output != "clickhouse completion" {
		t.Fatalf("unexpected ClickHouse payload: %+v err=%v", payload, err)
	}
	if len(seenQueries) != 3 {
		t.Fatalf("expected 3 ClickHouse queries, got %d", len(seenQueries))
	}
}

func TestNormalizeOTelAttributesAcrossAgentFrameworks(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		spanName     string
		attrs        map[string]string
		wantKind     model.SpanKind
		wantModel    string
		wantProvider string
		wantNode     string
		wantIn       int64
		wantOut      int64
		wantCached   int64
	}{
		{
			name:     "google_adk",
			spanName: "call_llm",
			attrs: map[string]string{
				"gen_ai.operation.name":      "generate_content",
				"gen_ai.provider.name":       "gcp.vertex_ai",
				"gen_ai.request.model":       "gemini-2.5-pro",
				"gen_ai.agent.name":          "planner_agent",
				"gen_ai.usage.input_tokens":  "1000",
				"gen_ai.usage.output_tokens": "250",
			},
			wantKind:     model.SpanKindLLM,
			wantModel:    "gemini-2.5-pro",
			wantProvider: "gcp.vertex_ai",
			wantNode:     "planner_agent",
			wantIn:       1000,
			wantOut:      250,
		},
		{
			name:     "claude_sdk",
			spanName: "anthropic.messages.create",
			attrs: map[string]string{
				"gen_ai.system":                        "anthropic",
				"gen_ai.request.model":                 "claude-3-7-sonnet",
				"gen_ai.usage.input_tokens":            "800",
				"gen_ai.usage.output_tokens":           "190",
				"gen_ai.usage.cache_read.input_tokens": "600",
			},
			wantKind:     model.SpanKindLLM,
			wantModel:    "claude-3-7-sonnet",
			wantProvider: "anthropic",
			wantIn:       800,
			wantOut:      190,
			wantCached:   600,
		},
		{
			name:     "openai_sdk",
			spanName: "openai.chat.completions",
			attrs: map[string]string{
				"gen_ai.system":                    "openai",
				"gen_ai.operation.name":            "chat",
				"gen_ai.response.model":            "gpt-4o-mini",
				"gen_ai.usage.prompt_tokens":       "420",
				"gen_ai.usage.completion_tokens":   "110",
				"gen_ai.usage.cached_input_tokens": "200",
			},
			wantKind:     model.SpanKindLLM,
			wantModel:    "gpt-4o-mini",
			wantProvider: "openai",
			wantIn:       420,
			wantOut:      110,
			wantCached:   200,
		},
		{
			name:     "langchain_openinference",
			spanName: "ChatOpenAI",
			attrs: map[string]string{
				"openinference.span.kind":    "CHAIN",
				"langgraph.node":             "synthesize_answer",
				"llm.token_count.prompt":     "310",
				"llm.token_count.completion": "75",
			},
			wantKind: model.SpanKindWorkflow,
			wantNode: "synthesize_answer",
			wantIn:   310,
			wantOut:  75,
		},
		{
			name:     "crewai",
			spanName: "execute_tool",
			attrs: map[string]string{
				"openinference.span.kind": "TOOL",
				"crewai.agent.role":       "senior_researcher",
			},
			wantKind: model.SpanKindTool,
			wantNode: "senior_researcher",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kind, modelName, provider, node, tokens, _, _ := NormalizeOTelAttributes(tc.attrs, tc.spanName)
			if kind != tc.wantKind {
				t.Errorf("kind: got %q, want %q", kind, tc.wantKind)
			}
			if modelName != tc.wantModel {
				t.Errorf("model: got %q, want %q", modelName, tc.wantModel)
			}
			if provider != tc.wantProvider {
				t.Errorf("provider: got %q, want %q", provider, tc.wantProvider)
			}
			if node != tc.wantNode {
				t.Errorf("workflowNode: got %q, want %q", node, tc.wantNode)
			}
			if tokens.Input != tc.wantIn || tokens.Output != tc.wantOut || tokens.CachedInput != tc.wantCached {
				t.Errorf("tokens: got %+v, want in=%d out=%d cached=%d", tokens, tc.wantIn, tc.wantOut, tc.wantCached)
			}
		})
	}
}

func TestTempoAndClickHouseFetchPayloadsBatch(t *testing.T) {
	t.Parallel()

	var tempoHits int
	tempoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tempoHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"batches": [{
				"scopeSpans": [{
					"spans": [
						{
							"traceId": "t-1",
							"spanId": "s-1",
							"name": "llm",
							"status": {"code": "STATUS_CODE_ERROR", "message": "quota exceeded"},
							"attributes": [
								{"key": "gen_ai.prompt", "value": {"stringValue": "p1"}},
								{"key": "gen_ai.completion", "value": {"stringValue": "o1"}}
							]
						},
						{
							"traceId": "t-1",
							"spanId": "s-2",
							"name": "tool",
							"status": {"code": "STATUS_CODE_OK"},
							"attributes": [
								{"key": "input.value", "value": {"stringValue": "p2"}},
								{"key": "output.value", "value": {"stringValue": "o2"}}
							]
						}
					]
				}]
			}]
		}`))
	}))
	defer tempoSrv.Close()

	tc, err := NewTempoConnector(TempoConfig{BaseURL: tempoSrv.URL, HTTPClient: tempoSrv.Client()})
	if err != nil {
		t.Fatalf("NewTempoConnector: %v", err)
	}
	tGot, err := tc.FetchPayloads(context.Background(), []model.PayloadRef{
		{TraceID: "t-1", SpanID: "s-1"},
		{TraceID: "t-1", SpanID: "s-2"},
	})
	if err != nil {
		t.Fatalf("Tempo FetchPayloads: %v", err)
	}
	if tempoHits != 1 {
		t.Fatalf("expected 1 tempo fetch for trace, got %d", tempoHits)
	}
	if tGot["s-1"].StatusMessage != "quota exceeded" || tGot["s-2"].Input != "p2" {
		t.Fatalf("unexpected tempo batch payloads: %+v", tGot)
	}

	var chHits int
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chHits++
		sqlBytes, _ := io.ReadAll(r.Body)
		sql := string(sqlBytes)
		if !strings.Contains(sql, "SpanId IN ('s-1','s-2')") || !strings.Contains(sql, "StatusMessage") || !strings.Contains(sql, "exception.stacktrace") {
			t.Errorf("unexpected CH batch SQL: %s", sql)
		}
		_, _ = w.Write([]byte(strings.Join([]string{
			`{"SpanId":"s-1","StatusMessage":"boom","PayloadAttributes":{"tool.input":"ti1","exception.message":"bad"}}`,
			`{"SpanId":"s-2","StatusMessage":"","PayloadAttributes":{"gen_ai.prompt":"cp2","tool.output":"to2"}}`,
		}, "\n") + "\n"))
	}))
	defer chSrv.Close()

	cc, err := NewClickHouseConnector(ClickHouseConfig{BaseURL: chSrv.URL, HTTPClient: chSrv.Client()})
	if err != nil {
		t.Fatalf("NewClickHouseConnector: %v", err)
	}
	if _, err := cc.FetchPayloads(context.Background(), []model.PayloadRef{{TraceID: "t-1", SpanID: "s1'; DROP TABLE x"}}); err == nil {
		t.Fatal("expected SQL injection span_id to be rejected")
	}
	cGot, err := cc.FetchPayloads(context.Background(), []model.PayloadRef{
		{TraceID: "t-1", SpanID: "s-1"},
		{TraceID: "t-1", SpanID: "s-2"},
	})
	if err != nil {
		t.Fatalf("ClickHouse FetchPayloads: %v", err)
	}
	if chHits != 1 {
		t.Fatalf("expected 1 clickhouse query per trace, got %d", chHits)
	}
	if cGot["s-1"].StatusMessage != "boom" || cGot["s-1"].Input != "ti1" || cGot["s-1"].Metadata["exception.message"] != "bad" {
		t.Fatalf("unexpected CH s-1 payload: %+v", cGot["s-1"])
	}
	if cGot["s-2"].Input != "cp2" || cGot["s-2"].Output != "to2" {
		t.Fatalf("unexpected CH s-2 payload: %+v", cGot["s-2"])
	}
}
