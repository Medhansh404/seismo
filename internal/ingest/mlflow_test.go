package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func TestMLflowConnectorListHeadersAndLazyPayload(t *testing.T) {
	t.Parallel()

	dummyToken := "dummy_" + strings.Repeat("x", 16)
	var gotAuth []string
	var gotMethods []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotMethods = append(gotMethods, r.Method)
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.URL.Path == "/api/2.0/mlflow/traces":
			if r.URL.Query().Get("experiment_ids") != "exp-7" {
				t.Errorf("unexpected experiment_ids: %q", r.URL.Query().Get("experiment_ids"))
			}
			_, _ = w.Write([]byte(`{
				"traces": [
					{
						"request_id": "tr-mlf-1",
						"timestamp_ms": 1735689600000,
						"status": "OK",
						"tags": {"mlflow.traceName": "research-agent"}
					},
					{
						"request_id": "tr-mlf-2",
						"timestamp_ms": 1735689660000,
						"status": "ERROR",
						"request_metadata": {"mlflow.traceName": "failed-run"}
					}
				]
			}`))
		case r.URL.Path == "/api/2.0/mlflow/traces/tr-mlf-1":
			_, _ = w.Write([]byte(`{
				"trace": {
					"data": {
						"spans": [
							{
								"name": "chat_completion",
								"context": {"trace_id": "tr-mlf-1", "span_id": "sp-1"},
								"span_type": "CHAT_MODEL",
								"start_time_unix_nano": 1735689600000000000,
								"end_time_unix_nano": 1735689601500000000,
								"status": {"code": "STATUS_CODE_OK"},
								"attributes": {
									"mlflow.spanType": "\"CHAT_MODEL\"",
									"gen_ai.request.model": "\"gpt-4o\"",
									"gen_ai.system": "\"openai\"",
									"gen_ai.usage.input_tokens": 120,
									"gen_ai.usage.output_tokens": 45,
									"gen_ai.usage.cost": 0.0042,
									"mlflow.spanInputs": "{\"prompt\":\"summarize\"}",
									"mlflow.spanOutputs": "{\"answer\":\"done\"}"
								}
							},
							{
								"name": "search_tool",
								"context": {"trace_id": "tr-mlf-1", "span_id": "sp-2"},
								"parent_id": "sp-1",
								"span_type": "TOOL",
								"start_time_unix_nano": "1735689601500000000",
								"end_time_unix_nano": "1735689602000000000",
								"status": {"code": "STATUS_CODE_ERROR", "message": "timeout"},
								"attributes": {
									"mlflow.spanInputs": "{\"q\":\"seismo\"}",
									"mlflow.spanOutputs": "{\"err\":\"timeout\"}"
								}
							}
						]
					}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	conn, err := NewMLflowConnector(MLflowConfig{
		BaseURL:      srv.URL,
		Token:        dummyToken,
		ExperimentID: "exp-7",
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewMLflowConnector: %v", err)
	}
	if conn.Name() != "mlflow" {
		t.Fatalf("unexpected Name(): %q", conn.Name())
	}

	ctx := context.Background()
	metas, err := conn.ListTraces(ctx, ListOptions{Limit: 10, Since: time.UnixMilli(1735689500000).UTC()})
	if err != nil {
		t.Fatalf("ListTraces: %v", err)
	}
	if len(metas) != 2 || metas[0].TraceID != "tr-mlf-1" || metas[0].Name != "research-agent" || metas[1].ErrorCount != 1 {
		t.Fatalf("unexpected metas: %+v", metas)
	}

	headers, err := conn.FetchHeaders(ctx, "tr-mlf-1")
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != 2 {
		t.Fatalf("expected 2 headers, got %d", len(headers))
	}

	h0 := headers[0]
	if h0.Kind != model.SpanKindLLM || h0.Model != "gpt-4o" || h0.Provider != "openai" {
		t.Fatalf("unexpected normalized header: %+v", h0)
	}
	if h0.Tokens.Input != 120 || h0.Tokens.Output != 45 || h0.Status != model.SpanStatusOK {
		t.Fatalf("unexpected tokens/status: %+v", h0)
	}
	if _, hasIn := h0.Attributes["mlflow.spanInputs"]; hasIn {
		t.Fatalf("FetchHeaders must not retain mlflow.spanInputs in Attributes")
	}
	if _, hasOut := h0.Attributes["mlflow.spanOutputs"]; hasOut {
		t.Fatalf("FetchHeaders must not retain mlflow.spanOutputs in Attributes")
	}
	if h0.Payload.Loaded || h0.Payload.InputBytes == 0 || h0.Payload.OutputBytes == 0 {
		t.Fatalf("expected lazy PayloadRef with byte sizes: %+v", h0.Payload)
	}

	h1 := headers[1]
	if h1.Kind != model.SpanKindTool || h1.ParentSpanID != "sp-1" || h1.Status != model.SpanStatusError || h1.ErrorSignature != "timeout" {
		t.Fatalf("unexpected tool span header: %+v", h1)
	}

	payload, err := conn.FetchPayload(ctx, h0.Payload)
	if err != nil {
		t.Fatalf("FetchPayload: %v", err)
	}
	if payload.SpanID != "sp-1" || !strings.Contains(payload.Input, "summarize") || !strings.Contains(payload.Output, "done") {
		t.Fatalf("unexpected payload: %+v", payload)
	}

	for _, auth := range gotAuth {
		if auth != "Bearer "+dummyToken {
			t.Fatalf("expected Bearer auth header, got %q", auth)
		}
	}
	for _, m := range gotMethods {
		if m != http.MethodGet {
			t.Fatalf("expected strictly GET requests, got %q", m)
		}
	}
}

func TestMLflowConnectorHTTPErrors(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()

	conn, err := NewMLflowConnector(MLflowConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewMLflowConnector: %v", err)
	}

	if _, err := conn.ListTraces(context.Background(), ListOptions{}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 error from ListTraces, got %v", err)
	}
	if _, err := conn.FetchHeaders(context.Background(), "tr-1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 error from FetchHeaders, got %v", err)
	}
	if _, err := NewMLflowConnector(MLflowConfig{BaseURL: "ftp://invalid"}); err == nil {
		t.Fatalf("expected error for invalid base URL scheme")
	}
}

func TestMLflowFetchPayloadsSingleTraceFetch(t *testing.T) {
	t.Parallel()

	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"trace": {"data": {"spans": [
				{"context": {"trace_id": "tr-1", "span_id": "sp-1"}, "attributes": {"mlflow.spanInputs": "in-1", "mlflow.spanOutputs": "out-1"}},
				{"context": {"trace_id": "tr-1", "span_id": "sp-2"}, "attributes": {"input.value": "in-2", "output.value": "out-2"}}
			]}}
		}`))
	}))
	defer srv.Close()

	conn, err := NewMLflowConnector(MLflowConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewMLflowConnector: %v", err)
	}
	got, err := conn.FetchPayloads(context.Background(), []model.PayloadRef{
		{TraceID: "tr-1", SpanID: "sp-1"},
		{TraceID: "tr-1", SpanID: "sp-2"},
	})
	if err != nil {
		t.Fatalf("FetchPayloads: %v", err)
	}
	if hits != 1 {
		t.Fatalf("expected 1 fetch per trace, got %d", hits)
	}
	if got["sp-1"].Input != "in-1" || got["sp-2"].Output != "out-2" {
		t.Fatalf("unexpected batch payloads: %+v", got)
	}
}
