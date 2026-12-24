package ingest

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/model"
)

func lfchDescribeRows() string {
	return strings.Join([]string{
		`{"name":"id","type":"String"}`,
		`{"name":"trace_id","type":"String"}`,
		`{"name":"project_id","type":"String"}`,
		`{"name":"type","type":"LowCardinality(String)"}`,
		`{"name":"start_time","type":"DateTime64(3)"}`,
	}, "\n") + "\n"
}

func lfchTestCreds() (string, string) {
	user := strings.Join([]string{"ch", "ro", strconv.Itoa(7)}, "_")
	pass := strings.Join([]string{"test", "pass", strconv.Itoa(91)}, "-")
	return user, pass
}

func TestLangfuseCHConnectorValidation(t *testing.T) {
	if _, err := NewLangfuseCHConnector(LangfuseCHConfig{BaseURL: "ftp://bad", ProjectID: "proj-1"}); err == nil {
		t.Fatal("expected error for invalid base URL")
	}
	for _, badDB := range []string{"default; DROP TABLE observations", "bad/db", "db name", "db'quote"} {
		if _, err := NewLangfuseCHConnector(LangfuseCHConfig{
			BaseURL:   "http://127.0.0.1:8123",
			Database:  badDB,
			ProjectID: "proj-1",
		}); err == nil {
			t.Fatalf("expected error for invalid database %q", badDB)
		}
	}
	if _, err := NewLangfuseCHConnector(LangfuseCHConfig{BaseURL: "http://127.0.0.1:8123"}); err == nil {
		t.Fatal("expected error for empty project_id")
	}

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:   "http://127.0.0.1:8123/",
		ProjectID: "proj-1",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if conn.Name() != "langfuse-ch" {
		t.Fatalf("Name() = %q, want langfuse-ch", conn.Name())
	}
	if conn.database != "default" {
		t.Fatalf("database = %q, want default", conn.database)
	}
	if conn.maxBodyBytes != 256<<20 {
		t.Fatalf("maxBodyBytes = %d, want %d", conn.maxBodyBytes, 256<<20)
	}
}

func TestLangfuseCHSchemaProbeFailClosed(t *testing.T) {
	var describeCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sql := string(body)
		if !strings.HasPrefix(sql, "DESCRIBE TABLE") {
			t.Errorf("unexpected data query before valid schema probe: %s", sql)
			http.Error(w, "unexpected query", http.StatusBadRequest)
			return
		}
		describeCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{\"name\":\"id\"}\n{\"name\":\"trace_id\"}\n{\"name\":\"project_id\"}\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		Database:   "langfuse",
		ProjectID:  "proj-1",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	ctx := context.Background()
	if _, err := conn.ListTraces(ctx, ListOptions{}); err == nil || !strings.Contains(err.Error(), "missing required columns") {
		t.Fatalf("ListTraces err = %v, want missing required columns", err)
	}
	if _, err := conn.FetchHeaders(ctx, "tr-1"); err == nil || !strings.Contains(err.Error(), "missing required columns") {
		t.Fatalf("FetchHeaders err = %v, want missing required columns", err)
	}
	if _, err := conn.TriageRemote(ctx, "tr-1", RemoteTriageOptions{}); err == nil || !strings.Contains(err.Error(), "missing required columns") {
		t.Fatalf("TriageRemote err = %v, want missing required columns", err)
	}
	if _, err := conn.FetchPayload(ctx, model.PayloadRef{TraceID: "tr-1", SpanID: "sp-1"}); err == nil || !strings.Contains(err.Error(), "missing required columns") {
		t.Fatalf("FetchPayload err = %v, want missing required columns", err)
	}
	if got := describeCalls.Load(); got != 1 {
		t.Fatalf("DESCRIBE TABLE called %d times, want 1 (sync.Once)", got)
	}
}

func TestLangfuseCHListTraces(t *testing.T) {
	wantUser, wantPass := lfchTestCreds()
	wantPID := "proj-alpha-99"
	since := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("readonly") != "1" {
			t.Errorf("readonly = %q, want 1", r.URL.Query().Get("readonly"))
		}
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			t.Errorf("Accept-Encoding = %q, want gzip", r.Header.Get("Accept-Encoding"))
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantPass {
			t.Errorf("basic auth mismatch: ok=%v user=%q", ok, u)
		}

		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if strings.Contains(sql, wantPID) {
			t.Errorf("project_id interpolated into SQL: %s", sql)
		}
		if r.URL.Query().Get("param_pid") != wantPID {
			t.Errorf("param_pid = %q, want %q", r.URL.Query().Get("param_pid"), wantPID)
		}
		if r.URL.Query().Get("param_limit") != "10" {
			t.Errorf("param_limit = %q, want 10", r.URL.Query().Get("param_limit"))
		}
		if r.URL.Query().Get("param_since") != lfchFormatTime(since) {
			t.Errorf("param_since = %q, want %q", r.URL.Query().Get("param_since"), lfchFormatTime(since))
		}
		if !strings.Contains(sql, "ORDER BY id, event_ts DESC LIMIT 1 BY id") {
			t.Errorf("SQL missing LIMIT 1 BY id dedup: %s", sql)
		}

		_, _ = io.WriteString(w, strings.Join([]string{
			`{"id":"tr-old","name":"older","timestamp":"2026-03-01 11:00:00.000","event_ts":"2026-03-01 11:00:01.000","is_deleted":0}`,
			`{"id":"tr-del","name":"deleted","timestamp":"2026-03-01 12:00:00.000","event_ts":"2026-03-01 12:00:01.000","is_deleted":1}`,
			`{"id":"tr-new","name":"newer","timestamp":"2026-03-01 13:00:00.000","event_ts":"2026-03-01 13:00:01.000","is_deleted":0}`,
		}, "\n")+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		Database:   "langfuse",
		ProjectID:  wantPID,
		User:       wantUser,
		Password:   wantPass,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	traces, err := conn.ListTraces(context.Background(), ListOptions{Limit: 10, Since: since})
	if err != nil {
		t.Fatalf("ListTraces: %v", err)
	}
	if len(traces) != 2 {
		t.Fatalf("len(traces) = %d, want 2 (deleted trace dropped)", len(traces))
	}
	if traces[0].TraceID != "tr-new" || traces[1].TraceID != "tr-old" {
		t.Fatalf("unexpected trace order: %+v", traces)
	}
	if traces[0].Source != "langfuse-ch" {
		t.Fatalf("Source = %q, want langfuse-ch", traces[0].Source)
	}
}

func TestLangfuseCHFetchHeadersAndDedup(t *testing.T) {
	wantPID := "proj-hdr-1"
	wantTID := "trace-hdr-99"
	traceTS := time.Date(2026, 3, 5, 12, 0, 0, 0, time.UTC)
	wantPruneSince := lfchFormatTime(traceTS.Add(-48 * time.Hour))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if strings.Contains(sql, "FROM default.traces") {
			if r.URL.Query().Get("param_pid") != wantPID || r.URL.Query().Get("param_tid") != wantTID {
				t.Errorf("traces lookup missing bound params: %v", r.URL.Query())
			}
			_, _ = io.WriteString(w, `{"timestamp":"2026-03-05 12:00:00.000"}`+"\n")
			return
		}

		lowerSQL := strings.ToLower(sql)
		for _, forbidden := range []string{"input", "output", "metadata"} {
			if strings.Contains(lowerSQL, forbidden) {
				t.Errorf("observations header SQL must never reference %q: %s", forbidden, sql)
			}
		}
		if strings.Contains(sql, wantPID) || strings.Contains(sql, wantTID) {
			t.Errorf("user values interpolated into SQL: %s", sql)
		}
		if r.URL.Query().Get("param_pid") != wantPID {
			t.Errorf("param_pid = %q, want %q", r.URL.Query().Get("param_pid"), wantPID)
		}
		if r.URL.Query().Get("param_tid") != wantTID {
			t.Errorf("param_tid = %q, want %q", r.URL.Query().Get("param_tid"), wantTID)
		}
		if r.URL.Query().Get("param_since") != wantPruneSince {
			t.Errorf("param_since = %q, want %q (48h pruning)", r.URL.Query().Get("param_since"), wantPruneSince)
		}

		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		defer gz.Close()
		_, _ = io.WriteString(gz, strings.Join([]string{
			// Older version of sp-1 (should be superseded by newer event_ts)
			`{"id":"sp-1","trace_id":"trace-hdr-99","parent_observation_id":"","type":"GENERATION","name":"plan","level":"DEFAULT","status_message":"","start_time":"2026-03-05 12:00:01.000","end_time":"2026-03-05 12:00:02.000","completion_start_time":"2026-03-05 12:00:01.250","provided_model_name":"gpt-4o","usage_details":{"input":"10","output":"5"},"cost_details":{"total":"0.001"},"total_cost":"0.001","event_ts":"2026-03-05 12:00:02.100","is_deleted":0}`,
			// Newer version of sp-1
			`{"id":"sp-1","trace_id":"trace-hdr-99","parent_observation_id":"","type":"GENERATION","name":"plan","level":"DEFAULT","status_message":"","start_time":"2026-03-05 12:00:01.000","end_time":"2026-03-05 12:00:03.000","completion_start_time":"2026-03-05 12:00:01.250","provided_model_name":"gpt-4o","usage_details":{"input":"100","output":"40","input_cache_read":"20"},"cost_details":{"total":"0.015"},"total_cost":"0.015","event_ts":"2026-03-05 12:00:04.000","is_deleted":0}`,
			// sp-2 live then deleted at a newer event_ts (must be dropped)
			`{"id":"sp-2","trace_id":"trace-hdr-99","parent_observation_id":"sp-1","type":"TOOL","name":"stale_tool","level":"DEFAULT","status_message":"","start_time":"2026-03-05 12:00:03.500","end_time":"2026-03-05 12:00:04.000","completion_start_time":null,"provided_model_name":"","usage_details":{},"cost_details":{},"total_cost":null,"event_ts":"2026-03-05 12:00:04.100","is_deleted":0}`,
			`{"id":"sp-2","trace_id":"trace-hdr-99","parent_observation_id":"sp-1","type":"TOOL","name":"stale_tool","level":"DEFAULT","status_message":"","start_time":"2026-03-05 12:00:03.500","end_time":"2026-03-05 12:00:04.000","completion_start_time":null,"provided_model_name":"","usage_details":{},"cost_details":{},"total_cost":null,"event_ts":"2026-03-05 12:00:05.000","is_deleted":1}`,
			// sp-3 error span
			`{"id":"sp-3","trace_id":"trace-hdr-99","parent_observation_id":"sp-1","type":"TOOL","name":"search","level":"ERROR","status_message":"timeout","start_time":"2026-03-05 12:00:04.000","end_time":"2026-03-05 12:00:04.500","completion_start_time":null,"provided_model_name":"","usage_details":{},"cost_details":{},"total_cost":0,"event_ts":"2026-03-05 12:00:05.000","is_deleted":0}`,
		}, "\n")+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		ProjectID:  wantPID,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	headers, err := conn.FetchHeaders(context.Background(), wantTID)
	if err != nil {
		t.Fatalf("FetchHeaders: %v", err)
	}
	if len(headers) != 2 {
		t.Fatalf("len(headers) = %d, want 2 (deduped + deleted dropped)", len(headers))
	}
	h1 := headers[0]
	if h1.SpanID != "sp-1" || h1.Tokens.Input != 100 || h1.Tokens.Output != 40 || h1.Tokens.CachedInput != 20 {
		t.Fatalf("unexpected deduped sp-1: %+v", h1)
	}
	if h1.CostUSD != 0.015 || h1.TTFTMs != 250 || h1.Model != "gpt-4o" || h1.Kind != model.SpanKindLLM {
		t.Fatalf("unexpected sp-1 fields: %+v", h1)
	}
	if h1.Payload.Backend != "langfuse-ch" || h1.Payload.Loaded {
		t.Fatalf("unexpected sp-1 payload ref: %+v", h1.Payload)
	}
	h3 := headers[1]
	if h3.SpanID != "sp-3" || h3.Status != model.SpanStatusError || h3.ErrorSignature != "timeout" {
		t.Fatalf("unexpected sp-3: %+v", h3)
	}
}

func TestLangfuseCHFetchHeadersMaxBodyBytes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if strings.Contains(sql, "FROM default.traces") {
			return
		}
		for i := 0; i < 20; i++ {
			_, _ = fmt.Fprintf(w, `{"id":"sp-%d","trace_id":"tr-big","type":"SPAN","name":"%s","start_time":"2026-03-05 12:00:01.000","end_time":"2026-03-05 12:00:02.000","event_ts":"2026-03-05 12:00:02.000","is_deleted":0}`+"\n", i, strings.Repeat("x", 64))
		}
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:      srv.URL,
		ProjectID:    "proj-1",
		HTTPClient:   srv.Client(),
		MaxBodyBytes: 512,
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	_, err = conn.FetchHeaders(context.Background(), "tr-big")
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("err = %v, want ErrResponseTooLarge", err)
	}
}

func TestLangfuseCHFetchHeadersWindow(t *testing.T) {
	from := time.Date(2026, 3, 5, 12, 10, 0, 0, time.UTC)
	to := time.Date(2026, 3, 5, 12, 20, 0, 0, time.UTC)
	var tracesQueried atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if strings.Contains(sql, ".traces") {
			tracesQueried.Store(true)
			return
		}
		if r.URL.Query().Get("param_since") != lfchFormatTime(from) {
			t.Errorf("param_since = %q, want %q", r.URL.Query().Get("param_since"), lfchFormatTime(from))
		}
		if r.URL.Query().Get("param_until") != lfchFormatTime(to) {
			t.Errorf("param_until = %q, want %q", r.URL.Query().Get("param_until"), lfchFormatTime(to))
		}
		_, _ = io.WriteString(w, `{"id":"sp-win","trace_id":"tr-win","type":"TOOL","name":"fetch","level":"DEFAULT","start_time":"2026-03-05 12:12:00.000","end_time":"2026-03-05 12:12:01.000","event_ts":"2026-03-05 12:12:01.000","is_deleted":0}`+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		ProjectID:  "proj-1",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	headers, err := conn.FetchHeadersWindow(context.Background(), "tr-win", from, to)
	if err != nil {
		t.Fatalf("FetchHeadersWindow: %v", err)
	}
	if tracesQueried.Load() {
		t.Fatal("traces table should not be queried when explicit from bound is given")
	}
	if len(headers) != 1 || headers[0].SpanID != "sp-win" {
		t.Fatalf("unexpected headers: %+v", headers)
	}
}

func TestLangfuseCHTriageRemote(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if r.URL.Query().Get("param_pid") != "proj-1" || r.URL.Query().Get("param_tid") != "tr-agg" {
			t.Errorf("missing bound params: %v", r.URL.Query())
		}
		for _, wantExpr := range []string{
			"count()",
			"min(start_time)",
			"max(end_time)",
			"sum(total_cost)",
			"sum(usage_details['input'])",
			"sum(usage_details['output'])",
			"countIf(level='ERROR')",
			"quantile(0.95)(dateDiff('millisecond', start_time, end_time))",
		} {
			if !strings.Contains(sql, wantExpr) {
				t.Errorf("triage SQL missing %q: %s", wantExpr, sql)
			}
		}
		_, _ = io.WriteString(w, `{"span_count":"150000","min_start":"2026-03-05 12:00:00.000","max_end":"2026-03-05 12:05:00.000","total_cost":"4.25","input_tokens":"500000","output_tokens":"120000","error_count":"7","p95_ms":842.5}`+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		ProjectID:  "proj-1",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	summary, err := conn.TriageRemote(context.Background(), "tr-agg", RemoteTriageOptions{})
	if err != nil {
		t.Fatalf("TriageRemote: %v", err)
	}
	if !summary.Approximate {
		t.Fatal("Approximate = false, want true")
	}
	if summary.Source != "langfuse-ch" || summary.TraceID != "tr-agg" {
		t.Fatalf("unexpected identity: %+v", summary)
	}
	if summary.SpanCount != 150000 || summary.ErrorCount != 7 {
		t.Fatalf("unexpected counts: %+v", summary)
	}
	if summary.Tokens.Input != 500000 || summary.Tokens.Output != 120000 {
		t.Fatalf("unexpected tokens: %+v", summary.Tokens)
	}
	if summary.CostUSD != 4.25 || summary.WallDuration != 5*time.Minute {
		t.Fatalf("unexpected cost/duration: cost=%v dur=%v", summary.CostUSD, summary.WallDuration)
	}
}

func TestLangfuseCHFetchPayloadAndGrantError(t *testing.T) {
	var denyGrant atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows())
			return
		}
		if r.URL.Query().Get("param_pid") != "proj-1" ||
			r.URL.Query().Get("param_tid") != "tr-1" ||
			r.URL.Query().Get("param_sid") != "sp-1" {
			t.Errorf("missing bound params: %v", r.URL.Query())
		}
		if !strings.Contains(sql, "SELECT input, output, metadata") || !strings.Contains(sql, "LIMIT 1") {
			t.Errorf("unexpected payload SQL: %s", sql)
		}
		if denyGrant.Load() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "Code: 497. DB::Exception: seismo_ro: Not enough privileges. (ACCESS_DENIED)")
			return
		}
		_, _ = io.WriteString(w, `{"input":"prompt text","output":{"answer":"ok"},"metadata":{"env":"prod"}}`+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		ProjectID:  "proj-1",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	payload, err := conn.FetchPayload(context.Background(), model.PayloadRef{TraceID: "tr-1", SpanID: "sp-1"})
	if err != nil {
		t.Fatalf("FetchPayload: %v", err)
	}
	if payload.SpanID != "sp-1" || payload.Input != "prompt text" || payload.Output != `{"answer":"ok"}` || payload.Metadata["env"] != "prod" {
		t.Fatalf("unexpected payload: %+v", payload)
	}

	denyGrant.Store(true)
	_, err = conn.FetchPayload(context.Background(), model.PayloadRef{TraceID: "tr-1", SpanID: "sp-1"})
	if err == nil || !strings.Contains(err.Error(), "column-level GRANT") {
		t.Fatalf("err = %v, want clear column-level GRANT error", err)
	}
}

func TestLangfuseCHFetchPayloadsBatchAndStatusMessage(t *testing.T) {
	var dataQueries atomic.Int32
	var denyGrant atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawSQL, _ := io.ReadAll(r.Body)
		sql := string(rawSQL)
		if strings.HasPrefix(sql, "DESCRIBE TABLE") {
			_, _ = io.WriteString(w, lfchDescribeRows()+`{"name":"status_message","type":"String"}`+"\n")
			return
		}
		dataQueries.Add(1)
		if denyGrant.Load() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "ACCESS_DENIED: Not enough privileges")
			return
		}
		if !strings.Contains(sql, "status_message") || !strings.Contains(sql, "id IN (") {
			t.Errorf("unexpected batch SQL: %s", sql)
		}
		if r.URL.Query().Get("param_tid") != "tr-b" || r.URL.Query().Get("param_sid_0") != "sp-1" || r.URL.Query().Get("param_sid_1") != "sp-2" {
			t.Errorf("unexpected bound params: %v", r.URL.Query())
		}
		_, _ = io.WriteString(w, strings.Join([]string{
			`{"id":"sp-1","input":"old-in","output":"old-out","metadata":{"v":1},"status_message":"","event_ts":"2026-03-01 00:00:01.000"}`,
			`{"id":"sp-1","input":"new-in","output":"new-out","metadata":{"v":2,"nested":{"k":"val"}},"status_message":"ok","event_ts":"2026-03-01 00:00:02.000"}`,
			`{"id":"sp-2","input":"p2","output":"o2","metadata":{},"status_message":"timeout","event_ts":"2026-03-01 00:00:03.000"}`,
		}, "\n")+"\n")
	}))
	defer srv.Close()

	conn, err := NewLangfuseCHConnector(LangfuseCHConfig{
		BaseURL:    srv.URL,
		ProjectID:  "proj-b",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewLangfuseCHConnector: %v", err)
	}

	got, err := conn.FetchPayloads(context.Background(), []model.PayloadRef{
		{TraceID: "tr-b", SpanID: "sp-1"},
		{TraceID: "tr-b", SpanID: "sp-2"},
		{TraceID: "tr-b", SpanID: "sp-1"},
	})
	if err != nil {
		t.Fatalf("FetchPayloads: %v", err)
	}
	if dataQueries.Load() != 1 {
		t.Fatalf("expected 1 batch query per trace, got %d", dataQueries.Load())
	}
	if got["sp-1"].Input != "new-in" || got["sp-1"].Metadata["nested"] != `{"k":"val"}` || got["sp-1"].StatusMessage != "ok" {
		t.Fatalf("unexpected sp-1 payload: %+v", got["sp-1"])
	}
	if got["sp-2"].StatusMessage != "timeout" || !strings.Contains(string(got["sp-2"].RawJSON), `"status_message":"timeout"`) {
		t.Fatalf("unexpected sp-2 payload: %+v", got["sp-2"])
	}

	denyGrant.Store(true)
	_, err = conn.FetchPayloads(context.Background(), []model.PayloadRef{{TraceID: "tr-b", SpanID: "sp-1"}})
	if err == nil || !strings.Contains(err.Error(), "column-level GRANT") {
		t.Fatalf("err = %v, want column-level GRANT error", err)
	}
}
