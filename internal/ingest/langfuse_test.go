package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	var mu sync.Mutex
	var methods []string
	var pages []string
	var v2Probes int

	allObs := make([]map[string]any, 0, 102)
	allObs = append(allObs,
		map[string]any{
			"id":                  "obs-llm",
			"traceId":             "tr-1",
			"type":                "GENERATION",
			"name":                "chat-completion",
			"model":               "gpt-4o",
			"startTime":           "2026-01-02T10:00:00Z",
			"completionStartTime": "2026-01-02T10:00:00.250Z",
			"endTime":             "2026-01-02T10:00:01.500Z",
			"calculatedTotalCost": 0.015,
			"usageDetails": map[string]any{
				"input":            1000,
				"output":           200,
				"input_cache_read": 400,
				"output_reasoning": 50,
			},
			"metadata": map[string]any{"provider": "openai"},
			"input":    map[string]any{"prompt": "SENSITIVE_PROMPT_TEXT"},
			"output":   map[string]any{"text": "SENSITIVE_OUTPUT_TEXT"},
		},
		map[string]any{
			"id":                  "obs-wf",
			"traceId":             "tr-1",
			"parentObservationId": "obs-llm",
			"type":                "SPAN",
			"name":                "planner-workflow",
			"startTime":           "2026-01-02T10:00:01.500Z",
			"endTime":             "2026-01-02T10:00:02.000Z",
		},
	)
	for i := 0; i < 98; i++ {
		t0 := time.Date(2026, 1, 2, 10, 0, 1, 600_000_000, time.UTC).Add(time.Duration(i) * time.Millisecond)
		allObs = append(allObs, map[string]any{
			"id":        fmt.Sprintf("obs-pad-%03d", i),
			"traceId":   "tr-1",
			"type":      "SPAN",
			"name":      "pad-span",
			"startTime": t0.Format(time.RFC3339Nano),
			"endTime":   t0.Add(time.Millisecond).Format(time.RFC3339Nano),
		})
	}
	allObs = append(allObs,
		map[string]any{
			"id":                  "obs-tool",
			"traceId":             "tr-1",
			"parentObservationId": "obs-wf",
			"type":                "SPAN",
			"name":                "search_docs",
			"startTime":           "2026-01-02T10:00:02.000Z",
			"endTime":             "2026-01-02T10:00:02.400Z",
			"level":               "ERROR",
			"statusMessage":       "timeout after 400ms",
			"usage":               map[string]any{"input": 50, "output": 10},
		},
		map[string]any{
			"id":        "obs-evt",
			"traceId":   "tr-1",
			"type":      "EVENT",
			"name":      "checkpoint",
			"startTime": "2026-01-02T10:00:02.500Z",
		},
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		methods = append(methods, r.Method)
		mu.Unlock()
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
		case "/api/public/v2/observations":
			mu.Lock()
			v2Probes++
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"not found"}`))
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
			mu.Lock()
			pages = append(pages, page)
			mu.Unlock()
			pageNum, _ := strconv.Atoi(page)
			limitNum, _ := strconv.Atoi(r.URL.Query().Get("limit"))
			if limitNum <= 0 {
				limitNum = lfPageLimit
			}
			writeV1PagedSlice(w, allObs, pageNum, limitNum, len(allObs))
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
	mu.Lock()
	gotPages := append([]string(nil), pages...)
	gotProbes := v2Probes
	mu.Unlock()
	if gotProbes != 1 {
		t.Fatalf("expected 1 v2 probe on first FetchHeaders, got %d", gotProbes)
	}
	if len(gotPages) != 2 || gotPages[0] != "1" || gotPages[1] != "2" {
		t.Fatalf("expected pagination across pages 1 and 2, got %v", gotPages)
	}
	if len(headers) != 102 {
		t.Fatalf("expected 102 headers, got %d", len(headers))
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
	if headers[100].Kind != model.SpanKindTool || headers[100].Status != model.SpanStatusError || headers[100].ErrorSignature != "timeout after 400ms" {
		t.Fatalf("unexpected tool error header: %+v", headers[100])
	}
	if headers[100].Tokens.Input != 50 || headers[100].Tokens.Output != 10 {
		t.Fatalf("expected fallback usage tokens, got %+v", headers[100].Tokens)
	}
	if headers[101].Kind != model.SpanKindUnknown {
		t.Fatalf("expected unknown kind for EVENT, got %s", headers[101].Kind)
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

	// Second FetchHeaders must reuse cached v1 mode with zero additional v2 probes.
	headers2, err := conn.FetchHeaders(ctx, "tr-1")
	if err != nil {
		t.Fatalf("second FetchHeaders: %v", err)
	}
	if len(headers2) != 102 {
		t.Fatalf("expected 102 headers on second FetchHeaders, got %d", len(headers2))
	}
	mu.Lock()
	gotProbes = v2Probes
	gotMethods := len(methods)
	mu.Unlock()
	if gotProbes != 1 {
		t.Fatalf("expected cached v1 mode with 0 additional v2 probes, total probes=%d", gotProbes)
	}
	if gotMethods != 7 {
		t.Fatalf("expected 7 total GET requests (1 traces + 1 v2 probe + 2 v1 pages + 1 payload + 2 v1 pages), got %d", gotMethods)
	}
}

func TestLangfuseConnectorV2CursorAndFields(t *testing.T) {
	pub, sec := lfTestKeys()
	var mu sync.Mutex
	var fieldRequests []string
	var v1Calls int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/traces":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"v1 traces removed"}`))
		case "/api/public/observations":
			mu.Lock()
			v1Calls++
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
		case "/api/public/observations/obs-gen":
			w.WriteHeader(http.StatusNotFound)
		case "/api/public/v2/observations":
			q := r.URL.Query()
			fields := q.Get("fields")
			mu.Lock()
			fieldRequests = append(fieldRequests, fields)
			mu.Unlock()

			// V2 ListTraces fallback (no traceId, has trace_context).
			if q.Get("traceId") == "" && strings.Contains(fields, "trace_context") {
				if q.Get("fromStartTime") == "" {
					t.Error("expected fromStartTime on v2 ListTraces fallback")
				}
				_, _ = w.Write([]byte(`{
					"data": [
						{
							"id": "o-old-1",
							"traceId": "tr-old",
							"traceName": "old-workflow",
							"name": "step-1",
							"startTime": "2026-01-01T09:00:05Z",
							"costDetails": {"total": 0.01}
						},
						{
							"id": "o-old-2",
							"traceId": "tr-old",
							"name": "root-old",
							"startTime": "2026-01-01T09:00:00Z",
							"costDetails": {"input": 0.002, "output": 0.003}
						},
						{
							"id": "o-new-1",
							"traceId": "tr-new",
							"name": "root-new",
							"startTime": "2026-01-02T12:00:00Z",
							"costDetails": {"total": 0.05}
						},
						{
							"id": "o-new-2",
							"traceId": "tr-new",
							"parentObservationId": "o-new-1",
							"name": "child-new",
							"startTime": "2026-01-02T12:00:01Z",
							"level": "ERROR",
							"costDetails": {"input": 0.01, "output": 0.02}
						},
						{
							"id": "o-mid-1",
							"traceId": "tr-mid",
							"traceName": "mid-run",
							"name": "mid-step",
							"startTime": "2026-01-02T06:00:00Z",
							"costDetails": {"total": 0.02}
						}
					]
				}`))
				return
			}

			// V2 FetchPayload fallback (filter by id + io field group).
			if q.Get("filter") != "" {
				if fields != "core,io,metadata" {
					t.Errorf("expected fields=core,io,metadata for payload fallback, got %q", fields)
				}
				if q.Get("limit") != "1" || q.Get("traceId") != "tr-v2" {
					t.Errorf("unexpected payload fallback params: %s", r.URL.RawQuery)
				}
				var filters []lfV2Filter
				if err := json.Unmarshal([]byte(q.Get("filter")), &filters); err != nil || len(filters) != 1 || filters[0].Column != "id" || filters[0].Value != "obs-gen" {
					t.Errorf("unexpected v2 filter: %q", q.Get("filter"))
				}
				_, _ = w.Write([]byte(`{
					"data": [{
						"id": "obs-gen",
						"traceId": "tr-v2",
						"input": {"messages": ["hello"]},
						"output": "world",
						"metadata": {"provider": "anthropic"}
					}]
				}`))
				return
			}

			// V2 FetchHeaders must never request the io field group.
			for _, f := range strings.Split(fields, ",") {
				if strings.TrimSpace(f) == "io" {
					t.Errorf("FetchHeaders must not request io field group, got %q", fields)
				}
			}
			// Simulate first call rejecting metadata with HTTP 400 to exercise retry without metadata.
			if strings.Contains(fields, "metadata") {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"message":"unsupported field group metadata"}`))
				return
			}
			cursor := q.Get("cursor")
			if cursor == "" {
				_, _ = w.Write([]byte(`{
					"data": [
						{
							"id": "obs-gen",
							"traceId": "tr-v2",
							"type": "GENERATION",
							"name": "call-claude",
							"providedModelName": "claude-3-7-sonnet",
							"model": "internal-model-id",
							"startTime": "2026-01-02T10:00:00Z",
							"endTime": "2026-01-02T10:00:01Z",
							"costDetails": {"total": 0.025},
							"usageDetails": {"input": 500, "output": 100}
						},
						{
							"id": "obs-agent",
							"traceId": "tr-v2",
							"type": "AGENT",
							"name": "planner",
							"startTime": "2026-01-02T10:00:01Z",
							"endTime": "2026-01-02T10:00:02Z",
							"costDetails": {"input": 0.004, "output": 0.006}
						},
						{
							"id": "obs-tool",
							"traceId": "tr-v2",
							"type": "TOOL",
							"name": "web_search",
							"startTime": "2026-01-02T10:00:02Z",
							"endTime": "2026-01-02T10:00:03Z"
						}
					],
					"meta": {"cursor": "cur-page-2"}
				}`))
				return
			}
			if cursor == "cur-page-2" {
				_, _ = w.Write([]byte(`{
					"data": [
						{
							"id": "obs-chain",
							"traceId": "tr-v2",
							"type": "CHAIN",
							"name": "rag-pipe",
							"startTime": "2026-01-02T10:00:03Z",
							"endTime": "2026-01-02T10:00:04Z"
						},
						{
							"id": "obs-wf",
							"traceId": "tr-v2",
							"type": "WORKFLOW",
							"name": "orchestrator",
							"startTime": "2026-01-02T10:00:04Z",
							"endTime": "2026-01-02T10:00:05Z"
						},
						{
							"id": "obs-ret",
							"traceId": "tr-v2",
							"type": "RETRIEVER",
							"name": "vector-lookup",
							"startTime": "2026-01-02T10:00:05Z",
							"endTime": "2026-01-02T10:00:06Z"
						},
						{
							"id": "obs-emb",
							"traceId": "tr-v2",
							"type": "EMBEDDING",
							"name": "embed-query",
							"startTime": "2026-01-02T10:00:06Z",
							"endTime": "2026-01-02T10:00:07Z"
						},
						{
							"id": "obs-span",
							"traceId": "tr-v2",
							"type": "SPAN",
							"name": "sub-agent-step",
							"startTime": "2026-01-02T10:00:07Z",
							"endTime": "2026-01-02T10:00:08Z"
						}
					],
					"meta": {"cursor": ""}
				}`))
				return
			}
			t.Errorf("unexpected cursor %q", cursor)
			w.WriteHeader(http.StatusBadRequest)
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

	ctx := context.Background()

	// 1. V2 cursor pagination, HTTP 400 retry without metadata, v2 fields & kinds.
	headers, err := conn.FetchHeaders(ctx, "tr-v2")
	if err != nil {
		t.Fatalf("FetchHeaders v2: %v", err)
	}
	if v1Calls != 0 {
		t.Fatalf("expected 0 v1 calls, got %d", v1Calls)
	}
	if len(headers) != 8 {
		t.Fatalf("expected 8 headers across 2 cursor pages, got %d", len(headers))
	}
	if headers[0].Model != "claude-3-7-sonnet" || headers[0].Kind != model.SpanKindLLM || math.Abs(headers[0].CostUSD-0.025) > 1e-9 {
		t.Fatalf("unexpected generation header: %+v", headers[0])
	}
	if headers[1].Kind != model.SpanKindAgent || math.Abs(headers[1].CostUSD-0.01) > 1e-9 {
		t.Fatalf("unexpected agent header: %+v", headers[1])
	}
	wantKinds := []model.SpanKind{
		model.SpanKindLLM,
		model.SpanKindAgent,
		model.SpanKindTool,
		model.SpanKindWorkflow,
		model.SpanKindWorkflow,
		model.SpanKindRetrieval,
		model.SpanKindRetrieval,
		model.SpanKindAgent,
	}
	for i, want := range wantKinds {
		if headers[i].Kind != want {
			t.Fatalf("header[%d] (%s): expected kind %s, got %s", i, headers[i].SpanID, want, headers[i].Kind)
		}
	}

	// 2. V2-only ListTraces fallback: newest-first, earliest startTime, traceName/root name, summed cost, limit truncation.
	since := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	traces, err := conn.ListTraces(ctx, ListOptions{Limit: 2, Since: since})
	if err != nil {
		t.Fatalf("ListTraces v2 fallback: %v", err)
	}
	if len(traces) != 2 {
		t.Fatalf("expected 2 traces after limit truncation, got %d", len(traces))
	}
	if traces[0].TraceID != "tr-new" || traces[0].Name != "root-new" || traces[0].SpanCount != 2 || traces[0].ErrorCount != 1 || math.Abs(traces[0].CostUSD-0.08) > 1e-9 {
		t.Fatalf("unexpected newest trace: %+v", traces[0])
	}
	if traces[1].TraceID != "tr-mid" || traces[1].Name != "mid-run" || traces[1].SpanCount != 1 {
		t.Fatalf("unexpected second trace: %+v", traces[1])
	}

	// 3. V2-only FetchPayload fallback.
	payload, err := conn.FetchPayload(ctx, model.PayloadRef{TraceID: "tr-v2", SpanID: "obs-gen"})
	if err != nil {
		t.Fatalf("FetchPayload v2 fallback: %v", err)
	}
	if payload.SpanID != "obs-gen" || !strings.Contains(payload.Input, "hello") || payload.Output != "world" || payload.Metadata["provider"] != "anthropic" {
		t.Fatalf("unexpected v2 payload: %+v", payload)
	}
}

func TestLangfuseConnectorLargePageAndExplicitSizeError(t *testing.T) {
	pub, sec := lfTestKeys()

	// Build a valid ~20 MiB v1 observation page with large input payloads that streaming discards.
	const obsCount = 20
	blob := strings.Repeat("x", 1<<20)
	var sb strings.Builder
	sb.Grow((obsCount + 1) << 20)
	sb.WriteString(`{"data":[`)
	for i := 0; i < obsCount; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"id":"obs-%d","traceId":"tr-big","type":"GENERATION","name":"gen-%d","model":"gpt-4o","startTime":"2026-01-02T10:00:%02dZ","endTime":"2026-01-02T10:00:%02dZ","input":"%s","output":"ok"}`,
			i, i, i, i+1, blob)
	}
	sb.WriteString(`],"meta":{"page":1,"limit":100,"totalItems":20,"totalPages":1}}`)
	largePage := []byte(sb.String())
	if len(largePage) < 20<<20 {
		t.Fatalf("expected test page >= 20 MiB, got %d bytes", len(largePage))
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/v2/observations":
			w.WriteHeader(http.StatusNotFound)
		case "/api/public/observations":
			_, _ = w.Write(largePage)
		case "/api/public/observations/obs-big":
			_, _ = w.Write([]byte(`{"id":"obs-big","input":"` + strings.Repeat("y", 80<<10) + `"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Default 128 MiB limit must stream-decode the 20 MiB page cleanly.
	connDefault, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:    srv.URL,
		PublicKey:  pub,
		SecretKey:  sec,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector default: %v", err)
	}
	headers, err := connDefault.FetchHeaders(context.Background(), "tr-big")
	if err != nil {
		t.Fatalf("expected 20 MiB v1 page to succeed, got: %v", err)
	}
	if len(headers) != obsCount {
		t.Fatalf("expected %d headers, got %d", obsCount, len(headers))
	}
	if headers[0].Payload.InputBytes != int64(len(blob)+2) {
		t.Fatalf("expected InputBytes=%d, got %d", len(blob)+2, headers[0].Payload.InputBytes)
	}

	// Custom 64 KiB limit must return explicit ErrResponseTooLarge and never "unexpected end of JSON input".
	connSmall, err := NewLangfuseConnector(LangfuseConfig{
		BaseURL:      srv.URL,
		PublicKey:    pub,
		SecretKey:    sec,
		HTTPClient:   srv.Client(),
		MaxBodyBytes: 64 << 10,
	})
	if err != nil {
		t.Fatalf("NewLangfuseConnector small: %v", err)
	}
	_, err = connSmall.FetchHeaders(context.Background(), "tr-big")
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge from FetchHeaders, got %v", err)
	}
	if strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("error must not mask size limit as JSON truncation: %v", err)
	}

	_, err = connSmall.FetchPayload(context.Background(), model.PayloadRef{SpanID: "obs-big"})
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge from FetchPayload, got %v", err)
	}
	if strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("error must not mask size limit as JSON truncation: %v", err)
	}
}

func TestLangfuseConnectorConcurrentPaginationAndCancel(t *testing.T) {
	pub, sec := lfTestKeys()
	const (
		totalSpans = 1200
		totalPages = 12
	)
	all12 := makeV1MockObs(totalSpans, "tr-12", 0, 0)
	allCancel := makeV1MockObs(totalSpans, "tr-cancel", 0, 0)
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var retried429 atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/public/v2/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/public/observations" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = lfPageLimit
		}
		traceID := r.URL.Query().Get("traceId")

		// Exercise bounded 429 retry once on page 2.
		if traceID == "tr-12" && page == 2 && !retried429.Swap(true) {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"message":"rate limited"}`))
			return
		}

		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		if traceID == "tr-cancel" && page >= 2 {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(2 * time.Second):
			}
		}

		// Reverse-stagger delays so later pages finish before earlier ones.
		if page > 1 {
			time.Sleep(time.Duration(totalPages-page+1) * 2 * time.Millisecond)
		}
		dataset := all12
		if traceID == "tr-cancel" {
			dataset = allCancel
		}
		writeV1PagedSlice(w, dataset, page, limit, totalSpans)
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

	headers, err := conn.FetchHeaders(context.Background(), "tr-12")
	if err != nil {
		t.Fatalf("FetchHeaders 12 pages: %v", err)
	}
	if len(headers) != totalSpans {
		t.Fatalf("expected %d headers, got %d", totalSpans, len(headers))
	}
	for i := 0; i < totalSpans; i++ {
		wantID := fmt.Sprintf("sp-%05d", i)
		if headers[i].SpanID != wantID {
			t.Fatalf("out-of-order header at index %d: want %s, got %s", i, wantID, headers[i].SpanID)
		}
	}
	if maxInFlight.Load() > lfMaxConcurrentPages {
		t.Fatalf("concurrency exceeded bound %d: maxInFlight=%d", lfMaxConcurrentPages, maxInFlight.Load())
	}

	cancelCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = conn.FetchHeaders(cancelCtx, "tr-cancel")
	if err == nil {
		t.Fatal("expected error when context is canceled during concurrent pagination")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation error, got %v", err)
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

func TestLangfuseFetchPayloadNestedMetadataAndRawJSON(t *testing.T) {
	pub, sec := lfTestKeys()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/observations/obs-nested":
			_, _ = w.Write([]byte(`{
				"id": "obs-nested",
				"statusMessage": "rate limit hit",
				"metadata": {
					"attributes": {
						"gen_ai.input.messages": [{"role":"user","content":"hello"}],
						"gcp.vertex.agent.tool_response": {"ok":true,"rows":3}
					},
					"tags": ["prod", "v2"]
				},
				"events": [{"name":"exception","attributes":{"exception.message":"boom"}}]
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
	got, err := conn.FetchPayload(context.Background(), model.PayloadRef{SpanID: "obs-nested"})
	if err != nil {
		t.Fatalf("FetchPayload: %v", err)
	}
	if got.StatusMessage != "rate limit hit" {
		t.Fatalf("StatusMessage = %q, want rate limit hit", got.StatusMessage)
	}
	if !strings.Contains(got.Input, "hello") {
		t.Fatalf("expected nested metadata.attributes input fallback, got %q", got.Input)
	}
	if !strings.Contains(got.Output, `"rows":3`) {
		t.Fatalf("expected nested metadata.attributes output fallback, got %q", got.Output)
	}
	if got.Metadata["attributes"] == "" || got.Metadata["tags"] != `["prod","v2"]` {
		t.Fatalf("expected nested objects/arrays preserved in Metadata, got %+v", got.Metadata)
	}
	if !strings.Contains(string(got.RawJSON), `"exception.message":"boom"`) {
		t.Fatalf("expected RawJSON to retain raw observation fields, got %s", string(got.RawJSON))
	}
}
