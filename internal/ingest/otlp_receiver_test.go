package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func TestOTLPReceiverSecurityInitGuards(t *testing.T) {
	rec, err := NewOTLPReceiver(OTLPConfig{})
	if err != nil {
		t.Fatalf("expected default loopback config to succeed, got %v", err)
	}
	if rec.Addr() != "127.0.0.1:4318" {
		t.Fatalf("expected default addr 127.0.0.1:4318, got %q", rec.Addr())
	}

	if _, err := NewOTLPReceiver(OTLPConfig{Addr: "0.0.0.0:4318"}); err == nil {
		t.Fatal("expected non-loopback config without auth or behind-proxy to fail")
	}

	dummyToken := "dummy_" + strings.Repeat("k", 16)
	if _, err := NewOTLPReceiver(OTLPConfig{Addr: "0.0.0.0:4318", AuthToken: dummyToken}); err != nil {
		t.Fatalf("expected non-loopback with auth token to succeed, got %v", err)
	}
	if _, err := NewOTLPReceiver(OTLPConfig{Addr: "0.0.0.0:4318", BehindProxy: true}); err != nil {
		t.Fatalf("expected non-loopback with behind-proxy to succeed, got %v", err)
	}
}

func TestOTLPReceiverHostAuthAndMediaGuards(t *testing.T) {
	dummyToken := "dummy_" + strings.Repeat("k", 16)
	rec, err := NewOTLPReceiver(OTLPConfig{
		Addr:        "127.0.0.1:4318",
		AuthToken:   dummyToken,
		AllowedHost: "telemetry.internal",
	})
	if err != nil {
		t.Fatalf("NewOTLPReceiver error: %v", err)
	}

	// DNS rebinding Host must return 403.
	req := httptest.NewRequest(http.MethodGet, "http://evil.example.com:4318/healthz", nil)
	req.Host = "evil.example.com:4318"
	req.Header.Set("Authorization", "Bearer "+dummyToken)
	w := httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for untrusted host, got %d", w.Code)
	}

	// AllowedHost passes host check, but missing auth returns 401.
	req = httptest.NewRequest(http.MethodGet, "http://telemetry.internal/healthz", nil)
	req.Host = "telemetry.internal"
	w = httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth token, got %d", w.Code)
	}

	// Valid loopback host + Bearer token succeeds on /healthz.
	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:4318/healthz", nil)
	req.Host = "127.0.0.1:4318"
	req.Header.Set("Authorization", "Bearer "+dummyToken)
	w = httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"status":"ok"}` {
		t.Fatalf("expected 200 ok json, got %d %q", w.Code, w.Body.String())
	}

	// Protobuf content-type returns 415 with OTEL_EXPORTER_OTLP_PROTOCOL hint.
	req = httptest.NewRequest(http.MethodPost, "http://localhost:4318/v1/traces", bytes.NewReader([]byte("proto")))
	req.Host = "localhost:4318"
	req.Header.Set("Authorization", "Bearer "+dummyToken)
	req.Header.Set("Content-Type", "application/x-protobuf")
	w = httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for protobuf, got %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "set OTEL_EXPORTER_OTLP_PROTOCOL=http/json") {
		t.Fatalf("expected protocol hint in 415 body, got %q", w.Body.String())
	}
}

func TestOTLPReceiverGzipIngestionAndLazyPayloads(t *testing.T) {
	store := NewMemoryStore(20, time.Hour)
	rec, err := NewOTLPReceiver(OTLPConfig{
		Addr:  "127.0.0.1:4318",
		Store: store,
	})
	if err != nil {
		t.Fatalf("NewOTLPReceiver error: %v", err)
	}

	otlpBody := `{
  "resourceSpans": [
    {
      "resource": {
        "attributes": [
          {"key": "service.name", "value": {"stringValue": "multi-framework-suite"}}
        ]
      },
      "scopeSpans": [
        {
          "scope": {"name": "google.adk"},
          "spans": [
            {
              "traceId": "trace-multi",
              "spanId": "span-adk",
              "name": "invoke_agent",
              "startTimeUnixNano": "1700000000000000000",
              "endTimeUnixNano": "1700000001000000000",
              "attributes": [
                {"key": "gen_ai.operation.name", "value": {"stringValue": "invoke_agent"}},
                {"key": "gen_ai.agent.name", "value": {"stringValue": "planner_adk"}},
                {"key": "gen_ai.system", "value": {"stringValue": "google"}},
                {"key": "input.value", "value": {"stringValue": "plan the trip"}},
                {"key": "output.value", "value": {"stringValue": "step 1: book flight"}}
              ],
              "status": {"code": 1}
            },
            {
              "traceId": "trace-multi",
              "spanId": "span-claude",
              "parentSpanId": "span-adk",
              "name": "claude.messages",
              "startTimeUnixNano": "1700000001000000000",
              "endTimeUnixNano": "1700000002000000000",
              "attributes": [
                {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
                {"key": "gen_ai.system", "value": {"stringValue": "anthropic"}},
                {"key": "gen_ai.request.model", "value": {"stringValue": "claude-3-7-sonnet"}},
                {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "500"}},
                {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "120"}},
                {"key": "gen_ai.usage.cache_read.input_tokens", "value": {"intValue": "300"}},
                {"key": "gen_ai.prompt", "value": {"stringValue": "summarize docs"}},
                {"key": "gen_ai.completion", "value": {"stringValue": "summary text"}}
              ],
              "status": {"code": "STATUS_CODE_OK"}
            },
            {
              "traceId": "trace-multi",
              "spanId": "span-openai",
              "parentSpanId": "span-adk",
              "name": "openai.chat",
              "startTimeUnixNano": 1700000002000000000,
              "endTimeUnixNano": 1700000003000000000,
              "attributes": [
                {"key": "gen_ai.system", "value": {"stringValue": "openai"}},
                {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
                {"key": "gen_ai.usage.prompt_tokens", "value": {"intValue": 200}},
                {"key": "gen_ai.usage.completion_tokens", "value": {"intValue": 50}},
                {"key": "gen_ai.usage.cost", "value": {"doubleValue": 0.015}}
              ],
              "status": {"code": 2, "message": "rate_limit_exceeded"}
            },
            {
              "traceId": "trace-multi",
              "spanId": "span-langchain",
              "parentSpanId": "span-adk",
              "name": "RetrieverChain",
              "startTimeUnixNano": "1700000003000000000",
              "endTimeUnixNano": "1700000004000000000",
              "attributes": [
                {"key": "openinference.span.kind", "value": {"stringValue": "CHAIN"}},
                {"key": "langgraph.node", "value": {"stringValue": "rag_node"}},
                {"key": "llm.prompts", "value": {"stringValue": "query vector db"}},
                {"key": "llm.completions", "value": {"stringValue": "top 3 chunks"}}
              ],
              "status": {"code": 1}
            },
            {
              "traceId": "trace-multi",
              "spanId": "span-crewai",
              "parentSpanId": "span-adk",
              "name": "research_tool",
              "startTimeUnixNano": "1700000004000000000",
              "endTimeUnixNano": "1700000005000000000",
              "attributes": [
                {"key": "openinference.span.kind", "value": {"stringValue": "TOOL"}},
                {"key": "crewai.agent.role", "value": {"stringValue": "researcher"}}
              ],
              "status": {"code": 1}
            }
          ]
        }
      ]
    }
  ]
}`

	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write([]byte(otlpBody)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:4318/v1/traces", &gzBuf)
	req.Host = "127.0.0.1:4318"
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	ctx := context.Background()
	headers, err := store.FetchHeaders(ctx, "trace-multi")
	if err != nil {
		t.Fatalf("FetchHeaders error: %v", err)
	}
	if len(headers) != 5 {
		t.Fatalf("expected 5 spans, got %d", len(headers))
	}

	byID := make(map[string]model.SpanHeader, len(headers))
	for _, h := range headers {
		byID[h.SpanID] = h
	}

	// Verify framework normalization.
	if byID["span-adk"].Kind != model.SpanKindAgent || byID["span-adk"].WorkflowNode != "planner_adk" {
		t.Fatalf("unexpected ADK span: %+v", byID["span-adk"])
	}
	if byID["span-claude"].Kind != model.SpanKindLLM || byID["span-claude"].Model != "claude-3-7-sonnet" || byID["span-claude"].Tokens.CachedInput != 300 {
		t.Fatalf("unexpected Claude span: %+v", byID["span-claude"])
	}
	if byID["span-openai"].Status != model.SpanStatusError || byID["span-openai"].ErrorSignature != "rate_limit_exceeded" || byID["span-openai"].CostUSD != 0.015 {
		t.Fatalf("unexpected OpenAI span: %+v", byID["span-openai"])
	}
	if byID["span-langchain"].Kind != model.SpanKindWorkflow || byID["span-langchain"].WorkflowNode != "rag_node" {
		t.Fatalf("unexpected LangChain span: %+v", byID["span-langchain"])
	}
	if byID["span-crewai"].Kind != model.SpanKindTool || byID["span-crewai"].WorkflowNode != "researcher" {
		t.Fatalf("unexpected CrewAI span: %+v", byID["span-crewai"])
	}

	// Verify lazy payload separation stripped prompt/completion attrs from headers.
	for _, id := range []string{"span-adk", "span-claude", "span-langchain"} {
		h := byID[id]
		if h.Payload.Loaded {
			t.Fatalf("expected Loaded=false for %s", id)
		}
		if h.Payload.InputBytes == 0 || h.Payload.OutputBytes == 0 {
			t.Fatalf("expected non-zero payload byte counts for %s: %+v", id, h.Payload)
		}
		for _, forbidden := range []string{"gen_ai.prompt", "gen_ai.completion", "input.value", "output.value", "llm.prompts", "llm.completions"} {
			if _, exists := h.Attributes[forbidden]; exists {
				t.Fatalf("payload attr %q leaked into SpanHeader.Attributes for %s", forbidden, id)
			}
		}
		raw, err := store.FetchPayload(ctx, h.Payload)
		if err != nil {
			t.Fatalf("FetchPayload(%s) error: %v", id, err)
		}
		if raw.Input == "" || raw.Output == "" {
			t.Fatalf("expected populated RawPayload for %s, got %+v", id, raw)
		}
	}
}

func TestOTLPReceiverBodySizeLimit(t *testing.T) {
	rec, err := NewOTLPReceiver(OTLPConfig{
		Addr:         "127.0.0.1:4318",
		MaxBodyBytes: 32,
	})
	if err != nil {
		t.Fatalf("NewOTLPReceiver error: %v", err)
	}

	bigBody := strings.Repeat("a", 64)
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:4318/v1/traces", strings.NewReader(bigBody))
	req.Host = "127.0.0.1:4318"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", w.Code)
	}
}

func TestOTLPReceiverStartGracefulShutdown(t *testing.T) {
	rec, err := NewOTLPReceiver(OTLPConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewOTLPReceiver error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- rec.Start(ctx)
	}()

	var boundAddr string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		addr := rec.Addr()
		if addr != "127.0.0.1:0" {
			boundAddr = addr
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if boundAddr == "" {
		cancel()
		t.Fatal("receiver did not bind ephemeral port in time")
	}
	host, port, err := net.SplitHostPort(boundAddr)
	if err != nil || host != "127.0.0.1" || port == "" || port == "0" {
		cancel()
		t.Fatalf("unexpected bound address: %q (err=%v)", boundAddr, err)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start did not shut down cleanly")
	}
}
