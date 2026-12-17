package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func lsTestAPIKey() string {
	return "lsv2_" + strings.Repeat("c", 20)
}

func TestNewLangSmithConnectorValidation(t *testing.T) {
	key := lsTestAPIKey()
	if _, err := NewLangSmithConnector(LangSmithConfig{}); err == nil {
		t.Fatal("expected error for missing API key")
	}
	if _, err := NewLangSmithConnector(LangSmithConfig{BaseURL: "://bad", APIKey: key}); err == nil {
		t.Fatal("expected error for invalid base URL")
	}
}

func TestLangSmithConnectorListFetchAndPayload(t *testing.T) {
	apiKey := lsTestAPIKey()
	var queryCount int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != apiKey {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/runs/query":
			var req lsQueryRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode query request: %v", err)
			}
			if slices.Contains(req.Select, "inputs") || slices.Contains(req.Select, "outputs") {
				t.Fatalf("header query must not request inputs/outputs: %v", req.Select)
			}
			queryCount++

			if req.IsRoot != nil && *req.IsRoot {
				if req.Limit != 10 || req.ProjectName != "prod-agent" || req.StartTime == "" {
					t.Fatalf("unexpected list query params: %+v", req)
				}
				_, _ = w.Write([]byte(`{
					"runs": [{
						"id": "run-root",
						"trace_id": "ls-trace-1",
						"name": "research-graph",
						"start_time": "2026-01-03T12:00:00Z",
						"total_cost": 0.085,
						"child_run_ids": ["run-llm", "run-tool", "run-ret"]
					}]
				}`))
				return
			}

			if req.Trace != "ls-trace-1" {
				t.Fatalf("expected trace=ls-trace-1, got %q", req.Trace)
			}
			if req.Cursor == "" {
				_, _ = w.Write([]byte(`{
					"runs": [
						{
							"id": "run-root",
							"trace_id": "ls-trace-1",
							"name": "research-graph",
							"run_type": "chain",
							"start_time": "2026-01-03T12:00:00Z",
							"end_time": "2026-01-03T12:00:05Z",
							"extra": {"metadata": {"langgraph_node": "coordinator"}}
						},
						{
							"id": "run-llm",
							"trace_id": "ls-trace-1",
							"parent_run_id": "run-root",
							"name": "anthropic-chat",
							"run_type": "llm",
							"start_time": "2026-01-03T12:00:00.100Z",
							"first_token_time": "2026-01-03T12:00:00.450Z",
							"end_time": "2026-01-03T12:00:02.100Z",
							"prompt_tokens": 1200,
							"completion_tokens": 300,
							"prompt_token_details": {"cache_read": 500},
							"completion_token_details": {"reasoning": 80},
							"total_cost": 0.032,
							"extra": {"metadata": {"ls_model_name": "claude-3-7-sonnet", "ls_provider": "anthropic"}}
						}
					],
					"cursors": {"next": "page-2"}
				}`))
				return
			}

			_, _ = w.Write([]byte(`{
				"runs": [
					{
						"id": "run-tool",
						"trace_id": "ls-trace-1",
						"parent_run_id": "run-root",
						"name": "sql_query",
						"run_type": "tool",
						"start_time": "2026-01-03T12:00:02.200Z",
						"end_time": "2026-01-03T12:00:03.000Z",
						"error": "connection refused"
					},
					{
						"id": "run-ret",
						"trace_id": "ls-trace-1",
						"parent_run_id": "run-root",
						"name": "vector_search",
						"run_type": "retriever",
						"start_time": "2026-01-03T12:00:03.100Z",
						"end_time": "2026-01-03T12:00:03.500Z"
					}
				]
			}`))

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/runs/run-llm":
			_, _ = w.Write([]byte(`{
				"id": "run-llm",
				"inputs": {"messages": [{"role": "user", "content": "hello"}]},
				"outputs": {"generations": [{"text": "world"}]},
				"extra": {"metadata": {"ls_provider": "anthropic"}}
			}`))

		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn, err := NewLangSmithConnector(LangSmithConfig{
		BaseURL:    srv.URL,
		APIKey:     apiKey,
		Project:    "prod-agent",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangSmithConnector: %v", err)
	}
	if conn.Name() != "langsmith" {
		t.Fatalf("expected name langsmith, got %q", conn.Name())
	}

	ctx := context.Background()
	since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	traces, err := conn.ListTraces(ctx, ListOptions{Limit: 10, Since: since})
	if err != nil {
		t.Fatalf("ListTraces: %v", err)
	}
	if len(traces) != 1 || traces[0].TraceID != "ls-trace-1" || traces[0].SpanCount != 4 || traces[0].CostUSD != 0.085 {
		t.Fatalf("unexpected traces: %+v", traces)
	}

	headers, err := conn.FetchHeaders(ctx, "ls-trace-1")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != 4 {
		t.Fatalf("expected 4 headers across 2 cursor pages, got %d", len(headers))
	}
	for _, h := range headers {
		if err := h.Validate(); err != nil {
			t.Fatalf("header %s failed Validate: %v", h.SpanID, err)
		}
	}

	if headers[0].Kind != model.SpanKindWorkflow || headers[0].WorkflowNode != "coordinator" {
		t.Fatalf("unexpected root header: %+v", headers[0])
	}
	llm := headers[1]
	if llm.Kind != model.SpanKindLLM || llm.Model != "claude-3-7-sonnet" || llm.Provider != "anthropic" {
		t.Fatalf("unexpected llm header: %+v", llm)
	}
	if llm.TTFTMs != 350 {
		t.Fatalf("expected TTFTMs=350, got %v", llm.TTFTMs)
	}
	if llm.Tokens.Input != 1200 || llm.Tokens.Output != 300 || llm.Tokens.CachedInput != 500 || llm.Tokens.UncachedInput != 700 || llm.Tokens.Reasoning != 80 {
		t.Fatalf("unexpected llm tokens: %+v", llm.Tokens)
	}
	if llm.CostUSD != 0.032 || llm.Payload.Backend != "langsmith" || llm.Payload.Loaded {
		t.Fatalf("unexpected llm cost/payload: %+v", llm)
	}
	if headers[2].Kind != model.SpanKindTool || headers[2].Status != model.SpanStatusError || headers[2].ErrorSignature != "connection refused" {
		t.Fatalf("unexpected tool header: %+v", headers[2])
	}
	if headers[3].Kind != model.SpanKindRetrieval {
		t.Fatalf("expected retrieval kind, got %s", headers[3].Kind)
	}

	payload, err := conn.FetchPayload(ctx, llm.Payload)
	if err != nil {
		t.Fatalf("FetchPayload: %v", err)
	}
	if payload.SpanID != "run-llm" || !strings.Contains(payload.Input, "hello") || !strings.Contains(payload.Output, "world") {
		t.Fatalf("unexpected payload: %+v", payload)
	}
	if payload.Metadata["ls_provider"] != "anthropic" {
		t.Fatalf("unexpected payload metadata: %+v", payload.Metadata)
	}
	if queryCount != 3 {
		t.Fatalf("expected 3 query POSTs (1 list + 2 header pages), got %d", queryCount)
	}
}

func TestLangSmithConnectorHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("invalid api key"))
	}))
	defer srv.Close()

	conn, err := NewLangSmithConnector(LangSmithConfig{
		BaseURL:    srv.URL,
		APIKey:     lsTestAPIKey(),
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangSmithConnector: %v", err)
	}
	if _, err := conn.ListTraces(context.Background(), ListOptions{}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected HTTP 403 error, got %v", err)
	}
	if _, err := conn.FetchHeaders(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty traceID")
	}
	if _, err := conn.FetchPayload(context.Background(), model.PayloadRef{}); err == nil {
		t.Fatal("expected error for empty spanID")
	}
}

func TestLangSmithConnectorOversizedResponseError(t *testing.T) {
	oversizedBody := `{"runs":[{"id":"run-1","trace_id":"t-1","name":"` + strings.Repeat("x", 5000) + `"}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(oversizedBody))
	}))
	defer srv.Close()

	conn, err := NewLangSmithConnector(LangSmithConfig{
		BaseURL:      srv.URL,
		APIKey:       lsTestAPIKey(),
		HTTPClient:   srv.Client(),
		MaxBodyBytes: 4096,
	})
	if err != nil {
		t.Fatalf("NewLangSmithConnector: %v", err)
	}

	_, err = conn.FetchHeaders(context.Background(), "t-1")
	if err == nil {
		t.Fatal("expected error for oversized response")
	}
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
	if strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("error must not report truncated JSON: %v", err)
	}
}
