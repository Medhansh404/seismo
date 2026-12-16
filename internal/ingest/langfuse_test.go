package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func lfTestKeys() (string, string) {
	return "pk-lf-" + strings.Repeat("a", 16), "sk-lf-" + strings.Repeat("b", 16)
}

func TestNewLangfuseConnectorValidation(t *testing.T) {
	pub, sec := lfTestKeys()
	if _, err := NewLangfuseConnector(LangfuseConfig{SecretKey: sec}); err == nil {
		t.Fatal("expected error for missing public key")
	}
	if _, err := NewLangfuseConnector(LangfuseConfig{PublicKey: pub}); err == nil {
		t.Fatal("expected error for missing secret key")
	}
	if _, err := NewLangfuseConnector(LangfuseConfig{BaseURL: "://bad", PublicKey: pub, SecretKey: sec}); err == nil {
		t.Fatal("expected error for invalid base URL")
	}
}

func TestLangfuseConnectorListFetchAndPayload(t *testing.T) {
	pub, sec := lfTestKeys()
	var methods []string
	var pages []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		if r.Method != http.MethodGet {
			t.Errorf("expected GET only, got %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		gotPub, gotSec, ok := r.BasicAuth()
		if !ok || gotPub != pub || gotSec != sec {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/traces":
			if r.URL.Query().Get("limit") != "5" {
				t.Errorf("expected limit=5, got %q", r.URL.Query().Get("limit"))
			}
			if r.URL.Query().Get("fromTimestamp") == "" {
				t.Error("expected fromTimestamp query param")
			}
			_, _ = w.Write([]byte(`{
				"data": [{
					"id": "tr-1",
					"name": "agent-run",
					"timestamp": "2026-01-02T10:00:00Z",
					"totalCost": 0.042,
					"observations": ["obs-1", "obs-2", "obs-3"]
				}]
			}`))
		case "/api/public/observations":
			if r.URL.Query().Get("traceId") != "tr-1" {
				t.Errorf("expected traceId=tr-1, got %q", r.URL.Query().Get("traceId"))
			}
			if r.URL.Query().Get("limit") != "100" {
				t.Errorf("expected limit=100, got %q", r.URL.Query().Get("limit"))
			}
			page := r.URL.Query().Get("page")
			pages = append(pages, page)
			if page == "1" {
				_, _ = w.Write([]byte(`{
					"data": [
						{
							"id": "obs-llm",
							"traceId": "tr-1",
							"type": "GENERATION",
							"name": "chat-completion",
							"model": "gpt-4o",
							"startTime": "2026-01-02T10:00:00Z",
							"completionStartTime": "2026-01-02T10:00:00.250Z",
							"endTime": "2026-01-02T10:00:01.500Z",
							"calculatedTotalCost": 0.015,
							"usageDetails": {
								"input": 1000,
								"output": 200,
								"input_cache_read": 400,
								"output_reasoning": 50
							},
							"metadata": {"provider": "openai"},
							"input": {"prompt": "SENSITIVE_PROMPT_TEXT"},
							"output": {"text": "SENSITIVE_OUTPUT_TEXT"}
						},
						{
							"id": "obs-wf",
							"traceId": "tr-1",
							"parentObservationId": "obs-llm",
							"type": "SPAN",
							"name": "planner-workflow",
							"startTime": "2026-01-02T10:00:01.500Z",
							"endTime": "2026-01-02T10:00:02.000Z"
						}
					],
					"meta": {"page": 1, "limit": 100, "totalItems": 4, "totalPages": 2}
				}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"data": [
					{
						"id": "obs-tool",
						"traceId": "tr-1",
						"parentObservationId": "obs-wf",
						"type": "SPAN",
						"name": "search_docs",
						"startTime": "2026-01-02T10:00:02.000Z",
						"endTime": "2026-01-02T10:00:02.400Z",
						"level": "ERROR",
						"statusMessage": "timeout after 400ms",
						"usage": {"input": 50, "output": 10}
					},
					{
						"id": "obs-evt",
						"traceId": "tr-1",
						"type": "EVENT",
						"name": "checkpoint",
						"startTime": "2026-01-02T10:00:02.500Z"
					}
				],
				"meta": {"page": 2, "limit": 100, "totalItems": 4, "totalPages": 2}
			}`))
		case "/api/public/observations/obs-llm":
			_, _ = w.Write([]byte(`{
				"id": "obs-llm",
				"input": {"prompt": "SENSITIVE_PROMPT_TEXT"},
				"output": {"text": "SENSITIVE_OUTPUT_TEXT"},
				"metadata": {"provider": "openai", "attempt": 1}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	if conn.Name() != "langfuse" {
		t.Fatalf("expected name langfuse, got %q", conn.Name())
	}

	ctx := context.Background()
	since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	traces, err := conn.ListTraces(ctx, ListOptions{Limit: 5, Since: since})
	if err != nil {
		t.Fatalf("ListTraces: %v", err)
	}
	if len(traces) != 1 || traces[0].TraceID != "tr-1" || traces[0].SpanCount != 3 || traces[0].CostUSD != 0.042 {
		t.Fatalf("unexpected traces: %+v", traces)
	}

	headers, err := conn.FetchHeaders(ctx, "tr-1")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(pages) != 2 || pages[0] != "1" || pages[1] != "2" {
		t.Fatalf("expected pagination across pages 1 and 2, got %v", pages)
	}
	if len(headers) != 4 {
		t.Fatalf("expected 4 headers, got %d", len(headers))
	}

	for _, h := range headers {
		if err := h.Validate(); err != nil {
			t.Fatalf("header %s failed Validate: %v", h.SpanID, err)
		}
		rawHeader, _ := json.Marshal(h)
		if strings.Contains(string(rawHeader), "SENSITIVE_PROMPT_TEXT") || strings.Contains(string(rawHeader), "SENSITIVE_OUTPUT_TEXT") {
			t.Fatalf("raw payload leaked into SpanHeader: %s", string(rawHeader))
		}
	}

	llm := headers[0]
	if llm.Kind != model.SpanKindLLM || llm.Model != "gpt-4o" || llm.Provider != "openai" {
		t.Fatalf("unexpected llm header: %+v", llm)
	}
	if llm.TTFTMs != 250 {
		t.Fatalf("expected TTFTMs=250, got %v", llm.TTFTMs)
	}
	if llm.Tokens.Input != 1000 || llm.Tokens.Output != 200 || llm.Tokens.CachedInput != 400 || llm.Tokens.UncachedInput != 600 || llm.Tokens.Reasoning != 50 {
		t.Fatalf("unexpected llm tokens: %+v", llm.Tokens)
	}
	if llm.CostUSD != 0.015 {
		t.Fatalf("expected cost 0.015, got %v", llm.CostUSD)
	}
	if llm.Payload.Backend != "langfuse" || llm.Payload.InputBytes == 0 || llm.Payload.OutputBytes == 0 || llm.Payload.Loaded {
		t.Fatalf("unexpected payload ref: %+v", llm.Payload)
	}

	if headers[1].Kind != model.SpanKindWorkflow {
		t.Fatalf("expected workflow kind, got %s", headers[1].Kind)
	}
	if headers[2].Kind != model.SpanKindTool || headers[2].Status != model.SpanStatusError || headers[2].ErrorSignature != "timeout after 400ms" {
		t.Fatalf("unexpected tool error header: %+v", headers[2])
	}
	if headers[2].Tokens.Input != 50 || headers[2].Tokens.Output != 10 {
		t.Fatalf("expected fallback usage tokens, got %+v", headers[2].Tokens)
	}
	if headers[3].Kind != model.SpanKindUnknown {
		t.Fatalf("expected unknown kind for EVENT, got %s", headers[3].Kind)
	}

	payload, err := conn.FetchPayload(ctx, llm.Payload)
	if err != nil {
		t.Fatalf("FetchPayload: %v", err)
	}
	if payload.SpanID != "obs-llm" || !strings.Contains(payload.Input, "SENSITIVE_PROMPT_TEXT") || !strings.Contains(payload.Output, "SENSITIVE_OUTPUT_TEXT") {
		t.Fatalf("unexpected payload: %+v", payload)
	}
	if payload.Metadata["provider"] != "openai" || payload.Metadata["attempt"] != "1" {
		t.Fatalf("unexpected payload metadata: %+v", payload.Metadata)
	}

	if len(methods) != 4 {
		t.Fatalf("expected 4 GET requests, got %d", len(methods))
	}
}

func TestLangfuseConnectorHTTPError(t *testing.T) {
	pub, sec := lfTestKeys()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("upstream failure"))
	}))
	defer srv.Close()

	conn, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector: %v", err)
	}
	if _, err := conn.ListTraces(context.Background(), ListOptions{}); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected HTTP 500 error, got %v", err)
	}
	if _, err := conn.FetchHeaders(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty traceID")
	}
	if _, err := conn.FetchPayload(context.Background(), model.PayloadRef{}); err == nil {
		t.Fatal("expected error for empty spanID")
	}
}
