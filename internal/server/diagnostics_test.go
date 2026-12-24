package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/diagnostics"
	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
)

type diagMockConnector struct {
	name          string
	listErr       error
	listPanicMsg  string
	fetchHeaders  []model.SpanHeader
	fetchErr      error
	payloadResult ingest.RawPayload
	payloadErr    error
}

func (m *diagMockConnector) Name() string {
	if m.name != "" {
		return m.name
	}
	return "langfuse"
}

func (m *diagMockConnector) ListTraces(_ context.Context, _ ingest.ListOptions) ([]ingest.TraceMeta, error) {
	if m.listPanicMsg != "" {
		panic(m.listPanicMsg)
	}
	if m.listErr != nil {
		return nil, m.listErr
	}
	return []ingest.TraceMeta{}, nil
}

func (m *diagMockConnector) FetchHeaders(_ context.Context, _ string) ([]model.SpanHeader, error) {
	if m.fetchErr != nil {
		return nil, m.fetchErr
	}
	return m.fetchHeaders, nil
}

func (m *diagMockConnector) FetchPayload(_ context.Context, _ model.PayloadRef) (ingest.RawPayload, error) {
	if m.payloadErr != nil {
		return ingest.RawPayload{}, m.payloadErr
	}
	return m.payloadResult, nil
}

func synthDiagSecret() string {
	return "sk-" + strings.Repeat("Ab9", 10)
}

func TestDiagnosticsEndpoints_SecurityAndMethods(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: t.TempDir(),
	})

	endpoints := []struct {
		method    string
		wrongMeth string
		path      string
		body      []byte
	}{
		{http.MethodGet, http.MethodPost, "/api/diagnostics/bundle", nil},
		{http.MethodPost, http.MethodGet, "/api/diagnostics/event", []byte(`{"kind":"manual","message":"hi"}`)},
		{http.MethodPost, http.MethodGet, "/api/diagnostics/clear", nil},
	}

	for _, ep := range endpoints {
		rec := doReq(srv, ep.method, ep.path, "", "", "", ep.body)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without token = %d, want 401", ep.method, ep.path, rec.Code)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
			t.Fatalf("%s %s CSP = %q, want default-src 'self'", ep.method, ep.path, got)
		}

		rec = doReq(srv, ep.method, ep.path, "evil.example.com:8787", "", tok, ep.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s evil host = %d, want 403", ep.method, ep.path, rec.Code)
		}

		rec = doReq(srv, ep.method, ep.path, "", "https://evil.example.com", tok, ep.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s evil origin = %d, want 403", ep.method, ep.path, rec.Code)
		}

		req := httptest.NewRequest(ep.method, ep.path, strings.NewReader(string(ep.body)))
		req.Host = "127.0.0.1:8787"
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Sec-Fetch-Site", "cross-site")
		if len(ep.body) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		fsRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(fsRec, req)
		if fsRec.Code != http.StatusForbidden {
			t.Fatalf("%s %s cross-site fetch = %d, want 403", ep.method, ep.path, fsRec.Code)
		}

		rec = doReq(srv, ep.wrongMeth, ep.path, "", "", tok, nil)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s wrong method = %d, want 405", ep.wrongMeth, ep.path, rec.Code)
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s %s Cache-Control = %q, want no-store", ep.wrongMeth, ep.path, got)
		}

		rec = doReq(srv, ep.method, ep.path, "", "", tok, ep.body)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s authorized = %d, want 200 (body=%s)", ep.method, ep.path, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s %s Cache-Control = %q, want no-store", ep.method, ep.path, got)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
			t.Fatalf("%s %s CSP = %q, want default-src 'self'", ep.method, ep.path, got)
		}
	}
}

func TestDiagnosticsRecoveryMiddleware_ScrubsAndSavesCrash(t *testing.T) {
	cfgDir := t.TempDir()
	tok := testToken()
	secret := synthDiagSecret()
	panicMsg := "boom at /Users/alice/private/trace.jsonl with Bearer " + secret + " on https://alice:pw@internal.local/x?api_key=" + secret

	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: cfgDir,
		Connector: &diagMockConnector{name: "langfuse", listPanicMsg: panicMsg},
	})

	req := httptest.NewRequest(http.MethodGet, "/api/traces?project=secret-proj&token="+secret, nil)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
		t.Fatalf("panic CSP = %q, want default-src 'self'", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("panic Cache-Control = %q, want no-store", got)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("panic Content-Encoding = %q, want empty", got)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("panic Content-Type = %q, want application/json", rec.Header().Get("Content-Type"))
	}

	var errResp struct {
		Error           string `json:"error"`
		ReportAvailable bool   `json:"report_available"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 500 JSON: %v (raw=%q)", err, rec.Body.String())
	}
	if errResp.Error != "internal server error" || !errResp.ReportAvailable {
		t.Fatalf("unexpected 500 response: %+v", errResp)
	}
	if strings.Contains(rec.Body.String(), secret) || strings.Contains(rec.Body.String(), "/Users/alice") {
		t.Fatalf("500 body leaked panic details: %s", rec.Body.String())
	}

	bRec := doReq(srv, http.MethodGet, "/api/diagnostics/bundle", "", "", tok, nil)
	if bRec.Code != http.StatusOK {
		t.Fatalf("bundle status = %d, want 200", bRec.Code)
	}
	if strings.Contains(bRec.Body.String(), secret) || strings.Contains(bRec.Body.String(), "/Users/alice") || strings.Contains(bRec.Body.String(), "secret-proj") {
		t.Fatalf("bundle leaked sensitive data: %s", bRec.Body.String())
	}

	var bundle diagnostics.ReportBundle
	if err := json.Unmarshal(bRec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("decode bundle: %v", err)
	}
	if len(bundle.Events) != 1 {
		t.Fatalf("bundle events = %d, want 1", len(bundle.Events))
	}
	ev := bundle.Events[0]
	if ev.Surface != "ui-server" || ev.Kind != "panic" || ev.RouteOrCmd != "/api/traces" {
		t.Fatalf("unexpected panic event metadata: %+v", ev)
	}
	if ev.Context.HTTPStatus != http.StatusInternalServerError || ev.Context.BackendKind != "langfuse" {
		t.Fatalf("unexpected panic event context: %+v", ev.Context)
	}
	if bundle.CrashCount != 1 || bundle.LatestCrash == nil {
		t.Fatalf("expected 1 saved crash, got count=%d latest=%+v", bundle.CrashCount, bundle.LatestCrash)
	}
	if bundle.LatestCrash.Surface != "ui-server" || bundle.LatestCrash.Command != "/api/traces" {
		t.Fatalf("unexpected crash report metadata: %+v", bundle.LatestCrash)
	}

	// Clearing removes both ring events and crash files on disk.
	cRec := doReq(srv, http.MethodPost, "/api/diagnostics/clear", "", "", tok, nil)
	if cRec.Code != http.StatusOK {
		t.Fatalf("clear status = %d, want 200", cRec.Code)
	}
	bRec2 := doReq(srv, http.MethodGet, "/api/diagnostics/bundle", "", "", tok, nil)
	var bundle2 diagnostics.ReportBundle
	if err := json.Unmarshal(bRec2.Body.Bytes(), &bundle2); err != nil {
		t.Fatalf("decode cleared bundle: %v", err)
	}
	if len(bundle2.Events) != 0 || bundle2.CrashCount != 0 || bundle2.LatestCrash != nil {
		t.Fatalf("expected cleared bundle, got events=%d crashes=%d latest=%+v", len(bundle2.Events), bundle2.CrashCount, bundle2.LatestCrash)
	}
}

func TestDiagnosticsSharedMode_NoDiskCrashReadWriteOrDelete(t *testing.T) {
	cfgDir := t.TempDir()
	if _, _, err := diagnostics.SaveCrash(cfgDir, "cli", "triage", "preexisting crash", []byte("goroutine 1 [running]:\n")); err != nil {
		t.Fatalf("seed crash: %v", err)
	}

	srv := newFixtureServer(t, Config{
		BehindProxy: true,
		ConfigDir:   cfgDir,
		Connector:   &diagMockConnector{name: "langfuse", listPanicMsg: "shared mode panic"},
	})

	rec := doReq(srv, http.MethodGet, "/api/traces", "", "", "", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("shared panic status = %d, want 500", rec.Code)
	}

	// Bundle in shared mode exposes ring buffer events but must not expose local disk crash files.
	bRec := doReq(srv, http.MethodGet, "/api/diagnostics/bundle", "", "", "", nil)
	if bRec.Code != http.StatusOK {
		t.Fatalf("shared bundle status = %d, want 200", bRec.Code)
	}
	var bundle diagnostics.ReportBundle
	if err := json.Unmarshal(bRec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("decode shared bundle: %v", err)
	}
	if len(bundle.Events) != 1 || bundle.CrashCount != 0 || bundle.LatestCrash != nil {
		t.Fatalf("shared mode bundle unexpected: events=%d crashes=%d latest=%+v", len(bundle.Events), bundle.CrashCount, bundle.LatestCrash)
	}

	// Clear in shared mode clears ring buffer without deleting local crash files.
	cRec := doReq(srv, http.MethodPost, "/api/diagnostics/clear", "", "", "", nil)
	if cRec.Code != http.StatusOK {
		t.Fatalf("shared clear status = %d, want 200", cRec.Code)
	}
	crash, count, err := diagnostics.LatestCrash(cfgDir)
	if err != nil || count != 1 || crash == nil {
		t.Fatalf("expected pre-existing crash file untouched in shared mode, got count=%d err=%v", count, err)
	}
}

func TestDiagnosticsEventEndpoint_ValidationScrubbingAndCap(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: t.TempDir(),
	})

	// Missing Content-Type -> 415.
	reqNoCT := httptest.NewRequest(http.MethodPost, "/api/diagnostics/event", strings.NewReader(`{"kind":"js_error","message":"x"}`))
	reqNoCT.Host = "127.0.0.1:8787"
	reqNoCT.Header.Set("Authorization", "Bearer "+tok)
	recNoCT := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recNoCT, reqNoCT)
	if recNoCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("missing Content-Type status = %d, want 415", recNoCT.Code)
	}

	// Invalid JSON -> 400.
	recBadJSON := doReq(srv, http.MethodPost, "/api/diagnostics/event", "", "", tok, []byte(`{bad`))
	if recBadJSON.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON status = %d, want 400", recBadJSON.Code)
	}

	// Oversized body (>32KiB) -> 413.
	oversized := `{"kind":"js_error","message":"` + strings.Repeat("a", maxDiagEventBodyBytes+64) + `"}`
	recBig := doReq(srv, http.MethodPost, "/api/diagnostics/event", "", "", tok, []byte(oversized))
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized event status = %d, want 413", recBig.Code)
	}

	// Valid event with secrets, paths, query strings, and unknown kind fallback to "manual".
	secret := synthDiagSecret()
	payload := map[string]any{
		"kind":         "untrusted_custom_kind",
		"route_or_cmd": "https://user:pass@localhost:8787/api/span?id=trace-secret-1#frag",
		"message":      "failed loading /Users/bob/project/secret.jsonl with token=" + secret,
		"stack":        "Error: boom\n    at render (/Users/bob/seismo/app.js:12:4)\n    at Bearer " + secret,
		"context": map[string]any{
			"backend_kind":      "langfuse",
			"span_count_bucket": "101-1k",
			"active_tab":        "flamegraph",
			"http_status":       502,
		},
	}
	raw, _ := json.Marshal(payload)
	recOK := doReq(srv, http.MethodPost, "/api/diagnostics/event", "", "", tok, raw)
	if recOK.Code != http.StatusOK {
		t.Fatalf("valid event status = %d, want 200 (body=%s)", recOK.Code, recOK.Body.String())
	}
	var postResp struct {
		OK         bool `json:"ok"`
		EventCount int  `json:"event_count"`
	}
	if err := json.Unmarshal(recOK.Body.Bytes(), &postResp); err != nil {
		t.Fatalf("decode event resp: %v", err)
	}
	if !postResp.OK || postResp.EventCount != 1 {
		t.Fatalf("unexpected post event response: %+v", postResp)
	}

	// Allowlisted kind is preserved.
	recKind := doReq(srv, http.MethodPost, "/api/diagnostics/event", "", "", tok, []byte(`{"kind":"canvas_error","route_or_cmd":"mri_strip","message":"ctx lost"}`))
	if recKind.Code != http.StatusOK {
		t.Fatalf("canvas_error status = %d, want 200", recKind.Code)
	}

	bRec := doReq(srv, http.MethodGet, "/api/diagnostics/bundle", "", "", tok, nil)
	if strings.Contains(bRec.Body.String(), secret) || strings.Contains(bRec.Body.String(), "/Users/bob") || strings.Contains(bRec.Body.String(), "trace-secret-1") || strings.Contains(bRec.Body.String(), "user:pass") {
		t.Fatalf("bundle leaked client event secrets/paths/query: %s", bRec.Body.String())
	}

	var bundle diagnostics.ReportBundle
	if err := json.Unmarshal(bRec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("decode bundle: %v", err)
	}
	if len(bundle.Events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(bundle.Events))
	}
	if bundle.Events[0].Surface != "ui-client" || bundle.Events[0].Kind != "manual" || bundle.Events[0].RouteOrCmd != "/api/span" {
		t.Fatalf("unexpected sanitized first event: %+v", bundle.Events[0])
	}
	if bundle.Events[1].Kind != "canvas_error" || bundle.Events[1].RouteOrCmd != "mri_strip" {
		t.Fatalf("unexpected second event: %+v", bundle.Events[1])
	}
}

func TestDiagnosticsStatusMiddleware_Records5xxAndPartialLoadOnly(t *testing.T) {
	tok := testToken()
	now := time.Now().UTC().Truncate(time.Second)
	partialSpans := []model.SpanHeader{
		{
			SpanID:    "sp-1",
			TraceID:   "tr-secret-id-999",
			Name:      "root",
			Kind:      model.SpanKindAgent,
			Status:    model.SpanStatusOK,
			StartTime: now,
			EndTime:   now.Add(100 * time.Millisecond),
		},
	}

	conn := &diagMockConnector{
		name:    "langfuse",
		listErr: errors.New("upstream 503 unavailable"),
		fetchErr: &ingest.PartialFetchError{
			Fetched:    len(partialSpans),
			Headers:    partialSpans,
			TotalSpans: 50,
			Cause:      errors.New("deadline exceeded"),
		},
	}
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: t.TempDir(),
		Connector: conn,
	})

	// 4xx error must NOT be recorded.
	rec400 := doReq(srv, http.MethodGet, "/api/span", "", "", tok, nil)
	if rec400.Code != http.StatusBadRequest {
		t.Fatalf("missing id status = %d, want 400", rec400.Code)
	}
	if got := len(srv.diagRing.List()); got != 0 {
		t.Fatalf("expected 0 events after 400, got %d", got)
	}

	// 502 error MUST be recorded without query string or secrets.
	rec502 := doReq(srv, http.MethodGet, "/api/traces?project=sensitive-proj", "", "", tok, nil)
	if rec502.Code != http.StatusBadGateway {
		t.Fatalf("upstream fail status = %d, want 502", rec502.Code)
	}

	// Partial trace load MUST be recorded with coarse bucket and without trace_id.
	recPartial := doReq(srv, http.MethodPost, "/api/traces/load", "", "", tok, []byte(`{"trace_id":"tr-secret-id-999"}`))
	if recPartial.Code != http.StatusOK {
		t.Fatalf("partial load status = %d, want 200 (body=%s)", recPartial.Code, recPartial.Body.String())
	}

	events := srv.diagRing.List()
	if len(events) != 2 {
		t.Fatalf("expected 2 events (502 + partial_load), got %d: %+v", len(events), events)
	}
	if events[0].Kind != "api_error" || events[0].RouteOrCmd != "/api/traces" || events[0].Context.HTTPStatus != http.StatusBadGateway || events[0].Context.BackendKind != "langfuse" {
		t.Fatalf("unexpected 502 event: %+v", events[0])
	}
	if events[1].Kind != "partial_load" || events[1].RouteOrCmd != "/api/traces/load" || !events[1].Context.Partial || events[1].Context.SpanCountBucket != "1-100" {
		t.Fatalf("unexpected partial_load event: %+v", events[1])
	}
	rawEvents, _ := json.Marshal(events)
	if strings.Contains(string(rawEvents), "tr-secret-id-999") || strings.Contains(string(rawEvents), "sensitive-proj") {
		t.Fatalf("diagnostics events leaked trace ID or query param: %s", string(rawEvents))
	}
}

func TestDiagnosticsConcurrency(t *testing.T) {
	cfgDir := t.TempDir()
	tok := testToken()
	srv := newFixtureServer(t, Config{
		AuthToken: tok,
		ConfigDir: cfgDir,
		Connector: &diagMockConnector{name: "langfuse", listPanicMsg: "concurrent panic"},
	})

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_ = doReq(srv, http.MethodPost, "/api/diagnostics/event", "", "", tok, []byte(`{"kind":"js_error","message":"err"}`))
				_ = doReq(srv, http.MethodGet, "/api/diagnostics/bundle", "", "", tok, nil)
				_ = doReq(srv, http.MethodGet, "/api/traces", "", "", tok, nil)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 5; j++ {
			_ = doReq(srv, http.MethodPost, "/api/diagnostics/clear", "", "", tok, nil)
		}
	}()
	wg.Wait()

	// Ensure crash directory never retains temp files after concurrent panic writes/clears.
	crashDir := filepath.Join(cfgDir, "crashes")
	if entries, err := os.ReadDir(crashDir); err == nil {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".crash-") {
				t.Fatalf("leftover temp crash file %q", e.Name())
			}
		}
	}
}
