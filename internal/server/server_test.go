package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
	"github.com/Medhansh404/seismo/internal/profiler"
)

const multidayFixture = "../../testdata/traces/multiday_agent.jsonl"

func testToken() string {
	return "tok_" + strings.Repeat("a", 24)
}

func newFixtureServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	if cfg.TraceFile == "" && cfg.Trace == nil {
		cfg.TraceFile = multidayFixture
	}
	if cfg.AuthToken == "" && !cfg.BehindProxy {
		cfg.AuthToken = testToken()
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	return srv
}

func doReq(srv *Server, method, target, host, origin, token string, body []byte) *httptest.ResponseRecorder {
	var rBody *bytes.Reader
	if body != nil {
		rBody = bytes.NewReader(body)
	} else {
		rBody = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, target, rBody)
	if host != "" {
		req.Host = host
	} else {
		req.Host = "127.0.0.1:8787"
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if method == http.MethodPost && len(body) > 0 && target != "/api/upload" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestNew_NonLoopbackGuardsAndTokenGeneration(t *testing.T) {
	if _, err := New(Config{Addr: "0.0.0.0:8787"}); err == nil {
		t.Fatal("expected error binding 0.0.0.0 without auth-token or behind-proxy")
	}

	tok := testToken()
	srvAuth, err := New(Config{Addr: "0.0.0.0:8787", AuthToken: tok})
	if err != nil {
		t.Fatalf("expected 0.0.0.0 with AuthToken to succeed: %v", err)
	}
	if srvAuth.Token() != tok {
		t.Fatalf("Token() = %q, want %q", srvAuth.Token(), tok)
	}

	srvProxy, err := New(Config{Addr: "0.0.0.0:8787", BehindProxy: true})
	if err != nil {
		t.Fatalf("expected 0.0.0.0 with BehindProxy to succeed: %v", err)
	}
	if srvProxy.Token() != "" {
		t.Fatalf("expected empty token behind proxy, got %q", srvProxy.Token())
	}
	if got := srvProxy.LaunchURL(); got != "http://0.0.0.0:8787/" {
		t.Fatalf("LaunchURL() = %q, want http://0.0.0.0:8787/", got)
	}

	srvAuto, err := New(Config{})
	if err != nil {
		t.Fatalf("New(default) failed: %v", err)
	}
	if srvAuto.Addr() != defaultAddr {
		t.Fatalf("Addr() = %q, want %q", srvAuto.Addr(), defaultAddr)
	}
	if len(srvAuto.Token()) != 64 {
		t.Fatalf("expected 64-char hex auto token, got len=%d", len(srvAuto.Token()))
	}
	if !strings.Contains(srvAuto.LaunchURL(), "?token="+srvAuto.Token()) {
		t.Fatalf("LaunchURL() = %q missing token param", srvAuto.LaunchURL())
	}
}

func TestSecurityMiddleware_HostOriginHeadersAndAuth(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok, AllowedHost: "seismo.internal"})

	// DNS rebinding Host rejection.
	rec := doReq(srv, http.MethodGet, "/api/health", "evil.example.com:8787", "", "", nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("evil host status = %d, want 403", rec.Code)
	}
	assertSecurityHeaders(t, rec)

	// AllowedHost passes Host check.
	rec = doReq(srv, http.MethodGet, "/api/health", "seismo.internal:8787", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed host status = %d, want 200", rec.Code)
	}

	// Loopback IPv6 host passes.
	rec = doReq(srv, http.MethodGet, "/api/health", "[::1]:8787", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("ipv6 loopback host status = %d, want 200", rec.Code)
	}

	// Foreign Origin rejection on /api/*.
	rec = doReq(srv, http.MethodGet, "/api/triage", "127.0.0.1:8787", "https://attacker.invalid", tok, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("foreign origin status = %d, want 403", rec.Code)
	}

	// Same-host loopback Origin passes.
	rec = doReq(srv, http.MethodGet, "/api/triage", "localhost:8787", "http://localhost:8787", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("loopback origin status = %d, want 200", rec.Code)
	}

	// Unauthenticated API request returns 401.
	rec = doReq(srv, http.MethodGet, "/api/profile", "127.0.0.1:8787", "", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/profile status = %d, want 401", rec.Code)
	}
	assertSecurityHeaders(t, rec)

	// X-Seismo-Token header authorizes API requests.
	req := httptest.NewRequest(http.MethodGet, "/api/errors", nil)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("X-Seismo-Token", tok)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("X-Seismo-Token status = %d, want 200", rec.Code)
	}

	// Token bootstrap on / sets HttpOnly SameSite=Strict cookie and 302 redirects to /.
	rec = doReq(srv, http.MethodGet, "/?token="+tok, "127.0.0.1:8787", "", "", nil)
	if rec.Code != http.StatusFound {
		t.Fatalf("token bootstrap status = %d, want 302", rec.Code)
	}
	if loc := rec.Header().Get("Location"); loc != "/" {
		t.Fatalf("Location = %q, want /", loc)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != sessionCookieName || cookies[0].Value != tok {
		t.Fatalf("unexpected session cookies: %+v", cookies)
	}
	if !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode || cookies[0].Path != "/" {
		t.Fatalf("cookie flags mismatch: %+v", cookies[0])
	}

	// Session cookie authorizes subsequent /api/* calls.
	req = httptest.NewRequest(http.MethodGet, "/api/triage", nil)
	req.Host = "127.0.0.1:8787"
	req.AddCookie(cookies[0])
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cookie-authenticated /api/triage status = %d, want 200", rec.Code)
	}

	// Static root serves embedded UI with security headers.
	rec = doReq(srv, http.MethodGet, "/", "127.0.0.1:8787", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	assertSecurityHeaders(t, rec)
}

func TestSecurityMiddleware_BehindProxyWithoutToken(t *testing.T) {
	srv := newFixtureServer(t, Config{BehindProxy: true})
	rec := doReq(srv, http.MethodGet, "/api/triage", "127.0.0.1:8787", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("behind-proxy unauthenticated /api/triage status = %d, want 200", rec.Code)
	}
}

func TestAPIEndpoints_MultidayFixture(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok})

	// /api/health
	rec := doReq(srv, http.MethodGet, "/api/health", "", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/health status = %d", rec.Code)
	}
	var health map[string]string
	mustDecode(t, rec.Body.Bytes(), &health)
	if health["status"] != "ok" {
		t.Fatalf("health = %+v", health)
	}

	// /api/triage
	rec = doReq(srv, http.MethodGet, "/api/triage", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/triage status = %d: %s", rec.Code, rec.Body.String())
	}
	var triage triageResponse
	mustDecode(t, rec.Body.Bytes(), &triage)
	if triage.Summary.SpanCount == 0 || triage.Compact == "" || triage.Tokens <= 0 {
		t.Fatalf("unexpected triage response: %+v", triage)
	}

	// /api/profile
	rec = doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/profile status = %d", rec.Code)
	}
	var prof profiler.ProfileReport
	mustDecode(t, rec.Body.Bytes(), &prof)
	if len(prof.Strips) == 0 || len(prof.ByModel) == 0 {
		t.Fatalf("expected non-empty strips and by_model in profile")
	}

	// /api/hotspots
	rec = doReq(srv, http.MethodGet, "/api/hotspots?by=tokens&limit=5", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/hotspots status = %d", rec.Code)
	}
	var hotspots []profiler.Hotspot
	mustDecode(t, rec.Body.Bytes(), &hotspots)
	if len(hotspots) == 0 || len(hotspots) > 5 {
		t.Fatalf("unexpected hotspots len=%d", len(hotspots))
	}

	// /api/errors
	rec = doReq(srv, http.MethodGet, "/api/errors", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/errors status = %d", rec.Code)
	}
	var errGroups []profiler.ErrorGroup
	mustDecode(t, rec.Body.Bytes(), &errGroups)
	if len(errGroups) == 0 {
		t.Fatalf("expected error groups in multiday fixture")
	}

	// /api/episodes
	rec = doReq(srv, http.MethodGet, "/api/episodes", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/episodes status = %d", rec.Code)
	}
	var episodes []model.Episode
	mustDecode(t, rec.Body.Bytes(), &episodes)
	if len(episodes) == 0 {
		t.Fatalf("expected episodes in multiday fixture")
	}

	// /api/graph
	rec = doReq(srv, http.MethodGet, "/api/graph", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/graph status = %d", rec.Code)
	}
	var edges []model.StateEdge
	mustDecode(t, rec.Body.Bytes(), &edges)
	if len(edges) == 0 {
		t.Fatalf("expected state graph edges")
	}

	// /api/flamegraph (full and episode-scoped)
	rec = doReq(srv, http.MethodGet, "/api/flamegraph", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flamegraph status = %d", rec.Code)
	}
	var nodes []profiler.FlameNode
	mustDecode(t, rec.Body.Bytes(), &nodes)
	if len(nodes) == 0 {
		t.Fatalf("expected flamegraph nodes")
	}
	rec = doReq(srv, http.MethodGet, "/api/flamegraph?episode_id="+episodes[0].ID, "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flamegraph?episode_id status = %d", rec.Code)
	}

	// /api/span
	rec = doReq(srv, http.MethodGet, "/api/span", "", "", tok, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("/api/span missing id status = %d, want 400", rec.Code)
	}
	rec = doReq(srv, http.MethodGet, "/api/span?id=does-not-exist", "", "", tok, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("/api/span unknown id status = %d, want 404", rec.Code)
	}
	rec = doReq(srv, http.MethodGet, "/api/span?id=span-002", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/span?id=span-002 status = %d", rec.Code)
	}
	var detail profiler.SpanDetail
	mustDecode(t, rec.Body.Bytes(), &detail)
	if detail.Header.SpanID != "span-002" {
		t.Fatalf("detail.Header.SpanID = %q, want span-002", detail.Header.SpanID)
	}

	// /api/slice fallback when fixture has no raw payload body
	rec = doReq(srv, http.MethodGet, "/api/slice?id=span-002", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/slice status = %d", rec.Code)
	}
	var sl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &sl)
	if sl.SpanID != "span-002" || !sl.Redacted {
		t.Fatalf("unexpected slice response: %+v", sl)
	}

	// /api/sql valid SELECT and read-only DELETE rejection
	sqlBody := []byte(`{"query":"SELECT span_id, kind FROM spans LIMIT 5","limit":5}`)
	rec = doReq(srv, http.MethodPost, "/api/sql", "", "", tok, sqlBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/sql SELECT status = %d: %s", rec.Code, rec.Body.String())
	}
	var qres profiler.QueryResult
	mustDecode(t, rec.Body.Bytes(), &qres)
	if qres.RowCount != 5 {
		t.Fatalf("qres.RowCount = %d, want 5", qres.RowCount)
	}

	delBody := []byte(`{"query":"DELETE FROM spans"}`)
	rec = doReq(srv, http.MethodPost, "/api/sql", "", "", tok, delBody)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("/api/sql DELETE status = %d, want 400", rec.Code)
	}
}

func TestAPISlice_DefaultRedaction(t *testing.T) {
	fakeKey := "sk-" + strings.Repeat("x", 28)
	fakeEmail := "alice" + "@" + "example.com"
	line := `{"span_id":"span-sec","trace_id":"trace-sec","name":"llm_call","kind":"llm","start_time":"2026-03-01T08:00:00Z","end_time":"2026-03-01T08:00:01Z","status":"ok","input":"key=` + fakeKey + ` email=` + fakeEmail + `","output":"done"}`

	path := filepath.Join(t.TempDir(), "secret_trace.jsonl")
	if err := os.WriteFile(path, []byte(line+"\n"), 0o600); err != nil {
		t.Fatalf("write temp trace: %v", err)
	}

	tok := testToken()
	srv := newFixtureServer(t, Config{TraceFile: path, AuthToken: tok})

	rec := doReq(srv, http.MethodGet, "/api/slice?id=span-sec", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/slice status = %d: %s", rec.Code, rec.Body.String())
	}
	var sl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &sl)
	if !sl.Redacted || sl.RedactedCount < 2 {
		t.Fatalf("expected redaction on default slice, got %+v", sl)
	}
	if strings.Contains(sl.InputSlice, fakeKey) || strings.Contains(sl.InputSlice, fakeEmail) {
		t.Fatalf("secret leaked in redacted slice: %q", sl.InputSlice)
	}

	rec = doReq(srv, http.MethodGet, "/api/slice?id=span-sec&no_redact=true", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/slice no_redact status = %d", rec.Code)
	}
	var rawSl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &rawSl)
	if rawSl.Redacted || !strings.Contains(rawSl.InputSlice, fakeKey) {
		t.Fatalf("expected unredacted slice when no_redact=true, got %+v", rawSl)
	}
}

func TestAPIUpload_SwapsActiveTrace(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok})

	uploadBody := []byte(`{"span_id":"up-1","trace_id":"trace-uploaded-99","name":"upload_root","kind":"agent","start_time":"2026-03-02T10:00:00Z","end_time":"2026-03-02T10:00:02Z","tokens":{"input":100,"output":50},"cost_usd":0.01,"status":"ok"}` + "\n")
	rec := doReq(srv, http.MethodPost, "/api/upload", "", "", tok, uploadBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/upload status = %d: %s", rec.Code, rec.Body.String())
	}
	var summary model.TraceSummary
	mustDecode(t, rec.Body.Bytes(), &summary)
	if summary.TraceID != "trace-uploaded-99" || summary.SpanCount != 1 {
		t.Fatalf("unexpected upload summary: %+v", summary)
	}

	rec = doReq(srv, http.MethodGet, "/api/triage", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/triage after upload status = %d", rec.Code)
	}
	var triage triageResponse
	mustDecode(t, rec.Body.Bytes(), &triage)
	if triage.Summary.TraceID != "trace-uploaded-99" {
		t.Fatalf("active trace not swapped: got %q", triage.Summary.TraceID)
	}

	rec = doReq(srv, http.MethodPost, "/api/upload", "", "", tok, []byte("not-valid-json"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid upload status = %d, want 400", rec.Code)
	}
}

func TestAPIFlow_Endpoint(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok})

	rec := doReq(srv, http.MethodGet, "/api/flow?fold=true&limit=100", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flow status = %d: %s", rec.Code, rec.Body.String())
	}
	var flow profiler.ContextFlow
	mustDecode(t, rec.Body.Bytes(), &flow)
	if flow.TotalSpans == 0 || len(flow.Nodes) == 0 {
		t.Fatalf("expected non-empty context flow, got %+v", flow)
	}

	// Verify limit truncation and bad query parameter handling.
	rec = doReq(srv, http.MethodGet, "/api/flow?fold=false&limit=2", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flow limit=2 status = %d", rec.Code)
	}
	var capped profiler.ContextFlow
	mustDecode(t, rec.Body.Bytes(), &capped)
	if len(capped.Nodes) != 2 || !capped.Truncated {
		t.Fatalf("expected 2 nodes and truncated=true, got len=%d truncated=%v", len(capped.Nodes), capped.Truncated)
	}

	rec = doReq(srv, http.MethodGet, "/api/flow?fold=notabool", "", "", tok, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid fold status = %d, want 400", rec.Code)
	}
}

func TestGzipMiddleware_CompressesWhenAccepted(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok})

	req := httptest.NewRequest(http.MethodGet, "/api/profile", nil)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("gzip /api/profile status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", got)
	}
	if !strings.Contains(rec.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("Vary = %q, want Accept-Encoding", rec.Header().Get("Vary"))
	}

	gzr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	defer gzr.Close()
	raw, err := io.ReadAll(gzr)
	if err != nil {
		t.Fatalf("read gzip body failed: %v", err)
	}
	var prof profiler.ProfileReport
	mustDecode(t, raw, &prof)
	if len(prof.Strips) == 0 {
		t.Fatalf("expected strips in decompressed profile")
	}

	// Without Accept-Encoding, response remains uncompressed.
	plain := doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	if got := plain.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("unexpected Content-Encoding %q without Accept-Encoding", got)
	}
}

func TestTraceCache_PopulatesAndInvalidatesOnUpload(t *testing.T) {
	tok := testToken()
	srv := newFixtureServer(t, Config{AuthToken: tok})

	for _, ep := range []string{"/api/profile", "/api/episodes", "/api/graph", "/api/errors"} {
		rec := doReq(srv, http.MethodGet, ep, "", "", tok, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", ep, rec.Code)
		}
	}

	srv.mu.RLock()
	rev1 := srv.traceRev
	hasCache := srv.cachedProfile != nil && srv.cachedProfileRev == rev1 &&
		srv.cachedEpisodesRev == rev1 && srv.cachedGraphRev == rev1 && srv.cachedErrorsRev == rev1
	srv.mu.RUnlock()
	if !hasCache {
		t.Fatalf("expected all trace caches populated for rev=%d", rev1)
	}

	// Upload a new trace and confirm cache invalidation and updated responses.
	uploadBody := []byte(
		`{"span_id":"u-1","trace_id":"trace-cache-new","name":"new_root","kind":"agent","start_time":"2026-03-03T10:00:00Z","end_time":"2026-03-03T10:00:02Z","tokens":{"input":300,"output":100},"cost_usd":0.02,"status":"error","error_signature":"boom"}` + "\n",
	)
	rec := doReq(srv, http.MethodPost, "/api/upload", "", "", tok, uploadBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/upload status = %d: %s", rec.Code, rec.Body.String())
	}

	srv.mu.RLock()
	rev2 := srv.traceRev
	cleared := srv.cachedProfile == nil && srv.cachedProfileRev == 0 &&
		srv.cachedEpisodesRev == 0 && srv.cachedGraphRev == 0 && srv.cachedErrorsRev == 0
	srv.mu.RUnlock()
	if rev2 <= rev1 || !cleared {
		t.Fatalf("expected cache invalidation on upload: rev1=%d rev2=%d cleared=%v", rev1, rev2, cleared)
	}

	rec = doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/profile after upload status = %d", rec.Code)
	}
	var prof profiler.ProfileReport
	mustDecode(t, rec.Body.Bytes(), &prof)
	if prof.Summary.TraceID != "trace-cache-new" || prof.Summary.SpanCount != 1 {
		t.Fatalf("stale profile served after upload: %+v", prof.Summary)
	}

	rec = doReq(srv, http.MethodGet, "/api/errors", "", "", tok, nil)
	var errs []profiler.ErrorGroup
	mustDecode(t, rec.Body.Bytes(), &errs)
	if len(errs) != 1 || errs[0].Signature != "boom" {
		t.Fatalf("stale errors served after upload: %+v", errs)
	}
}

func TestAPIFlamegraph_LODDecimationAndHeaders(t *testing.T) {
	base := time.Date(2026, 3, 1, 14, 0, 0, 0, time.UTC)
	spans := make([]model.SpanHeader, 0, 40)
	spans = append(spans, model.SpanHeader{
		SpanID:    "root",
		TraceID:   "trace-lod",
		Name:      "root",
		Kind:      model.SpanKindAgent,
		StartTime: base,
		EndTime:   base.Add(time.Minute),
		Status:    model.SpanStatusOK,
	})
	spans = append(spans, model.SpanHeader{
		SpanID:       "mid",
		TraceID:      "trace-lod",
		ParentSpanID: "root",
		Name:         "mid",
		Kind:         model.SpanKindWorkflow,
		StartTime:    base.Add(time.Second),
		EndTime:      base.Add(50 * time.Second),
		Status:       model.SpanStatusOK,
	})
	for i := 0; i < 38; i++ {
		status := model.SpanStatusOK
		tokens := int64(10 + i)
		if i == 5 {
			status = model.SpanStatusError
			tokens = 5
		}
		if i == 30 {
			tokens = 99999
		}
		spans = append(spans, model.SpanHeader{
			SpanID:       fmt.Sprintf("leaf-%02d", i),
			TraceID:      "trace-lod",
			ParentSpanID: "mid",
			Name:         "leaf",
			Kind:         model.SpanKindLLM,
			StartTime:    base.Add(time.Duration(i+2) * time.Second),
			EndTime:      base.Add(time.Duration(i+3) * time.Second),
			Tokens:       model.TokenUsage{Input: tokens},
			Status:       status,
		})
	}
	tr, err := profiler.NewTrace("trace-lod", "test", spans)
	if err != nil {
		t.Fatalf("NewTrace failed: %v", err)
	}

	tok := testToken()
	srv := newFixtureServer(t, Config{Trace: tr, AuthToken: tok})

	// Capped request sets LOD headers and preserves root, depth-1, error, and top-token span.
	rec := doReq(srv, http.MethodGet, "/api/flamegraph?max_nodes=6", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flamegraph?max_nodes=6 status = %d", rec.Code)
	}
	if got := rec.Header().Get("X-Seismo-Total-Spans"); got != strconv.Itoa(len(spans)) {
		t.Fatalf("X-Seismo-Total-Spans = %q, want %d", got, len(spans))
	}
	if got := rec.Header().Get("X-Seismo-Truncated"); got != "true" {
		t.Fatalf("X-Seismo-Truncated = %q, want true", got)
	}
	var capped []profiler.FlameNode
	mustDecode(t, rec.Body.Bytes(), &capped)
	if len(capped) != 6 {
		t.Fatalf("len(capped) = %d, want 6", len(capped))
	}
	kept := make(map[string]bool, len(capped))
	for _, n := range capped {
		kept[n.SpanID] = true
	}
	for _, mustKeep := range []string{"root", "mid", "leaf-05", "leaf-30"} {
		if !kept[mustKeep] {
			t.Fatalf("LOD decimation dropped priority span %q; kept=%v", mustKeep, kept)
		}
	}

	// Uncapped (max_nodes=0) returns all spans with X-Seismo-Truncated=false.
	rec = doReq(srv, http.MethodGet, "/api/flamegraph?max_nodes=0", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/flamegraph?max_nodes=0 status = %d", rec.Code)
	}
	if got := rec.Header().Get("X-Seismo-Truncated"); got != "false" {
		t.Fatalf("X-Seismo-Truncated = %q, want false", got)
	}
	var all []profiler.FlameNode
	mustDecode(t, rec.Body.Bytes(), &all)
	if len(all) != len(spans) {
		t.Fatalf("len(all) = %d, want %d", len(all), len(spans))
	}

	// Negative max_nodes returns 400.
	rec = doReq(srv, http.MethodGet, "/api/flamegraph?max_nodes=-1", "", "", tok, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("negative max_nodes status = %d, want 400", rec.Code)
	}
}

func assertSecurityHeaders(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if got := rec.Header().Get("Content-Security-Policy"); got != "default-src 'self'" {
		t.Fatalf("CSP = %q, want default-src 'self'", got)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
		t.Fatalf("X-Frame-Options = %q, want DENY", got)
	}
	if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q, want no-referrer", got)
	}
}

func mustDecode(t *testing.T, data []byte, dst any) {
	t.Helper()
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatalf("json.Unmarshal failed: %v (body=%s)", err, string(data))
	}
}

func TestPartialStatusPersistsAcrossProfileTriageAndClears(t *testing.T) {
	now := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	hdrs := []model.SpanHeader{
		{SpanID: "sp-1", TraceID: "tr-persist", Name: "step_1", Kind: model.SpanKindLLM, StartTime: now, EndTime: now.Add(time.Second), Status: model.SpanStatusOK},
		{SpanID: "sp-2", TraceID: "tr-persist", Name: "step_2", Kind: model.SpanKindTool, StartTime: now.Add(time.Second), EndTime: now.Add(2 * time.Second), Status: model.SpanStatusOK},
	}
	conn := &stubPartialModeConnector{headers: hdrs, partial: true, expectedTotal: 10}
	tok := testToken()
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		Connector: conn,
		AuthToken: tok,
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	body, _ := json.Marshal(loadTraceRequest{TraceID: "tr-persist"})
	rec := doReq(srv, http.MethodPost, "/api/traces/load", "", "", tok, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("partial load status=%d body=%s", rec.Code, rec.Body.String())
	}

	// /api/profile retains partial=true and expected_spans=10.
	profRec := doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	if profRec.Code != http.StatusOK {
		t.Fatalf("/api/profile status=%d", profRec.Code)
	}
	var prof profiler.ProfileReport
	mustDecode(t, profRec.Body.Bytes(), &prof)
	if !prof.Summary.Partial || prof.Summary.ExpectedSpans != 10 {
		t.Fatalf("/api/profile summary partial=%v expected_spans=%d, want true/10", prof.Summary.Partial, prof.Summary.ExpectedSpans)
	}

	// /api/triage retains partial=true and expected_spans=10.
	triRec := doReq(srv, http.MethodGet, "/api/triage", "", "", tok, nil)
	if triRec.Code != http.StatusOK {
		t.Fatalf("/api/triage status=%d", triRec.Code)
	}
	var tri triageResponse
	mustDecode(t, triRec.Body.Bytes(), &tri)
	if !tri.Summary.Partial || tri.Summary.ExpectedSpans != 10 {
		t.Fatalf("/api/triage summary partial=%v expected_spans=%d, want true/10", tri.Summary.Partial, tri.Summary.ExpectedSpans)
	}

	// Complete load clears partial status in both /api/profile and /api/triage.
	conn.partial = false
	rec = doReq(srv, http.MethodPost, "/api/traces/load", "", "", tok, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete load status=%d body=%s", rec.Code, rec.Body.String())
	}
	profRec = doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	var profAfterComplete profiler.ProfileReport
	mustDecode(t, profRec.Body.Bytes(), &profAfterComplete)
	if profAfterComplete.Summary.Partial || profAfterComplete.Summary.ExpectedSpans != 0 {
		t.Fatalf("complete load did not clear /api/profile partial=%v expected_spans=%d", profAfterComplete.Summary.Partial, profAfterComplete.Summary.ExpectedSpans)
	}
	triRec = doReq(srv, http.MethodGet, "/api/triage", "", "", tok, nil)
	var triAfterComplete triageResponse
	mustDecode(t, triRec.Body.Bytes(), &triAfterComplete)
	if triAfterComplete.Summary.Partial || triAfterComplete.Summary.ExpectedSpans != 0 {
		t.Fatalf("complete load did not clear /api/triage partial=%v expected_spans=%d", triAfterComplete.Summary.Partial, triAfterComplete.Summary.ExpectedSpans)
	}

	// Load partial again, then verify /api/upload clears partial status.
	conn.partial = true
	rec = doReq(srv, http.MethodPost, "/api/traces/load", "", "", tok, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("re-partial load status=%d", rec.Code)
	}
	fixtureBytes, err := os.ReadFile(multidayFixture)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	upRec := doReq(srv, http.MethodPost, "/api/upload", "", "", tok, fixtureBytes)
	if upRec.Code != http.StatusOK {
		t.Fatalf("/api/upload status=%d body=%s", upRec.Code, upRec.Body.String())
	}
	profRec = doReq(srv, http.MethodGet, "/api/profile", "", "", tok, nil)
	var profAfterUpload profiler.ProfileReport
	mustDecode(t, profRec.Body.Bytes(), &profAfterUpload)
	if profAfterUpload.Summary.Partial || profAfterUpload.Summary.ExpectedSpans != 0 {
		t.Fatalf("/api/upload did not clear /api/profile partial=%v expected_spans=%d", profAfterUpload.Summary.Partial, profAfterUpload.Summary.ExpectedSpans)
	}
	triRec = doReq(srv, http.MethodGet, "/api/triage", "", "", tok, nil)
	var triAfterUpload triageResponse
	mustDecode(t, triRec.Body.Bytes(), &triAfterUpload)
	if triAfterUpload.Summary.Partial || triAfterUpload.Summary.ExpectedSpans != 0 {
		t.Fatalf("/api/upload did not clear /api/triage partial=%v expected_spans=%d", triAfterUpload.Summary.Partial, triAfterUpload.Summary.ExpectedSpans)
	}
}

func TestEmbeddedWebPartialBannerAndBadgeAssets(t *testing.T) {
	srv := newFixtureServer(t, Config{AuthToken: testToken()})

	cssRec := doReq(srv, http.MethodGet, "/styles.css", "", "", "", nil)
	if cssRec.Code != http.StatusOK {
		t.Fatalf("GET /styles.css status=%d", cssRec.Code)
	}
	css := cssRec.Body.String()
	for _, want := range []string{".status-banner.warning", "var(--amber)", ".partial-pill"} {
		if !strings.Contains(css, want) {
			t.Fatalf("styles.css missing %q", want)
		}
	}

	jsRec := doReq(srv, http.MethodGet, "/app.js", "", "", "", nil)
	if jsRec.Code != http.StatusOK {
		t.Fatalf("GET /app.js status=%d", jsRec.Code)
	}
	js := jsRec.Body.String()
	for _, want := range []string{
		"function showPartialTraceBanner(traceId, spanCount, expectedSpans = 0)",
		"clearTimeout(state.bannerTimer)",
		"dom.statusBanner.classList.remove('hidden', 'error', 'success')",
		"dom.statusBanner.classList.add('warning')",
		"Continue Loading",
		"'PARTIAL'",
		"expected_spans",
		"Stopped loading trace ${id} — fetched pages remain checkpointed on disk.`, 'warning'",
	} {
		if !strings.Contains(js, want) {
			t.Fatalf("app.js missing %q", want)
		}
	}
}

type stubSliceConnector struct {
	name     string
	payloads map[string]ingest.RawPayload
	errs     map[string]error
}

func (c *stubSliceConnector) Name() string { return c.name }

func (c *stubSliceConnector) ListTraces(context.Context, ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return nil, nil
}

func (c *stubSliceConnector) FetchHeaders(context.Context, string) ([]model.SpanHeader, error) {
	return nil, nil
}

func (c *stubSliceConnector) FetchPayload(_ context.Context, ref model.PayloadRef) (ingest.RawPayload, error) {
	if err := c.errs[ref.SpanID]; err != nil {
		return ingest.RawPayload{}, err
	}
	if p, ok := c.payloads[ref.SpanID]; ok {
		return p, nil
	}
	return ingest.RawPayload{SpanID: ref.SpanID}, nil
}

func TestAPISlice_SingleSpanSurfacesRemoteErrorAndPreservesHeaderOnly(t *testing.T) {
	base := time.Date(2026, 3, 12, 9, 0, 0, 0, time.UTC)
	tr, err := profiler.NewTrace("tr-err", "remote", []model.SpanHeader{
		{
			SpanID:    "sp-fail",
			TraceID:   "tr-err",
			Name:      "remote_call",
			Kind:      model.SpanKindLLM,
			StartTime: base,
			EndTime:   base.Add(time.Second),
			Status:    model.SpanStatusOK,
			Payload:   model.PayloadRef{Backend: "remote", TraceID: "tr-err", SpanID: "sp-fail"},
		},
	})
	if err != nil {
		t.Fatalf("NewTrace: %v", err)
	}
	conn := &stubSliceConnector{
		name: "remote",
		errs: map[string]error{"sp-fail": errors.New("backend timeout")},
	}
	tok := testToken()
	srv := newFixtureServer(t, Config{Trace: tr, Connector: conn, TraceID: "tr-err", AuthToken: tok})
	defer srv.payloadCache.Close()

	rec := doReq(srv, http.MethodGet, "/api/slice?id=sp-fail", "", "", tok, nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("remote fetch error status = %d, want 502 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "backend timeout") {
		t.Fatalf("expected error message in body, got %s", rec.Body.String())
	}

	// Header-only local JSONL fixture returns HTTP 200 with payload note.
	headerLine := `{"span_id":"sp-hdr","trace_id":"tr-hdr","name":"header_only","kind":"llm","start_time":"2026-03-12T09:00:00Z","end_time":"2026-03-12T09:00:01Z","status":"ok","payload":{"loaded":false,"backend":"langfuse"}}`
	path := filepath.Join(t.TempDir(), "header_only.jsonl")
	if err := os.WriteFile(path, []byte(headerLine+"\n"), 0o600); err != nil {
		t.Fatalf("write temp trace: %v", err)
	}
	fileSrv := newFixtureServer(t, Config{TraceFile: path, AuthToken: tok})
	defer fileSrv.payloadCache.Close()

	rec = doReq(fileSrv, http.MethodGet, "/api/slice?id=sp-hdr", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("header-only status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var sl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &sl)
	if sl.SpanID != "sp-hdr" || !strings.Contains(sl.Note, "header-only") {
		t.Fatalf("expected header-only note in slice, got %+v", sl)
	}
	if sl.Timing == nil {
		t.Fatal("expected Timing to be populated on single-span slice")
	}
}

func TestAPISlice_WindowRangeDescentAndRedaction(t *testing.T) {
	fakeKey := "sk-" + strings.Repeat("z", 28)
	fakeEmail := "bob" + "@" + "example.com"
	base := time.Date(2026, 3, 12, 10, 0, 0, 0, time.UTC)

	lines := []string{
		`{"span_id":"s0","trace_id":"tr-win","name":"wrap_root","kind":"agent","start_time":"` + base.Format(time.RFC3339) + `","end_time":"` + base.Add(6*time.Second).Format(time.RFC3339) + `","status":"ok"}`,
		`{"span_id":"s1","parent_span_id":"s0","trace_id":"tr-win","name":"child_llm","kind":"llm","start_time":"` + base.Add(time.Second).Format(time.RFC3339) + `","end_time":"` + base.Add(2*time.Second).Format(time.RFC3339) + `","status":"ok","input":"key=` + fakeKey + `","output":"step 1 ok"}`,
		`{"span_id":"s2","parent_span_id":"s0","trace_id":"tr-win","name":"child_tool","kind":"tool","start_time":"` + base.Add(2*time.Second).Format(time.RFC3339) + `","end_time":"` + base.Add(3*time.Second).Format(time.RFC3339) + `","status":"ok","input":"email=` + fakeEmail + `","output":"step 2 ok"}`,
		`{"span_id":"s3","parent_span_id":"s0","trace_id":"tr-win","name":"child_err","kind":"llm","start_time":"` + base.Add(3*time.Second).Format(time.RFC3339) + `","end_time":"` + base.Add(4*time.Second).Format(time.RFC3339) + `","status":"error","error_signature":"timeout","input":"retry","output":"failed"}`,
		`{"span_id":"s4","parent_span_id":"s0","trace_id":"tr-win","name":"child_done","kind":"llm","start_time":"` + base.Add(4*time.Second).Format(time.RFC3339) + `","end_time":"` + base.Add(5*time.Second).Format(time.RFC3339) + `","status":"ok","input":"final","output":"complete"}`,
	}
	path := filepath.Join(t.TempDir(), "window_trace.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write temp trace: %v", err)
	}

	tok := testToken()
	srv := newFixtureServer(t, Config{TraceFile: path, AuthToken: tok})
	defer srv.payloadCache.Close()

	// Negative query parameters are rejected with 400.
	for _, q := range []string{"before=-1", "after=-1", "max_spans=-1", "max_total_bytes=-1", "depth=-1"} {
		rec := doReq(srv, http.MethodGet, "/api/slice?id=s0&"+q, "", "", tok, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("query %s status = %d, want 400", q, rec.Code)
		}
	}

	// Single-span wrapper descends into redacted substantive children by default.
	rec := doReq(srv, http.MethodGet, "/api/slice?id=s0", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("wrapper slice status = %d: %s", rec.Code, rec.Body.String())
	}
	var wrapSl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &wrapSl)
	if len(wrapSl.Descendants) == 0 {
		t.Fatalf("expected descendants for empty wrapper span s0, got %+v", wrapSl)
	}
	if strings.Contains(rec.Body.String(), fakeKey) || strings.Contains(rec.Body.String(), fakeEmail) {
		t.Fatalf("secret leaked in descended wrapper slice: %s", rec.Body.String())
	}

	// Explicit depth=0 disables child descent.
	rec = doReq(srv, http.MethodGet, "/api/slice?id=s0&depth=0", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("depth=0 status = %d", rec.Code)
	}
	var noDescSl ingest.PayloadSlice
	mustDecode(t, rec.Body.Bytes(), &noDescSl)
	if len(noDescSl.Descendants) != 0 {
		t.Fatalf("expected no descendants with depth=0, got %d", len(noDescSl.Descendants))
	}

	// Range query with to_id returns PayloadWindow with redaction.
	rec = doReq(srv, http.MethodGet, "/api/slice?id=s1&to_id=s2", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("to_id window status = %d: %s", rec.Code, rec.Body.String())
	}
	var rangeWin ingest.PayloadWindow
	mustDecode(t, rec.Body.Bytes(), &rangeWin)
	if rangeWin.AnchorSpanID != "s1" || rangeWin.ToSpanID != "s2" || len(rangeWin.Spans) != 2 {
		t.Fatalf("unexpected range window: %+v", rangeWin)
	}
	if !rangeWin.Redacted || rangeWin.RedactedCount < 2 {
		t.Fatalf("expected redaction in range window, got redacted=%v count=%d", rangeWin.Redacted, rangeWin.RedactedCount)
	}
	if strings.Contains(rec.Body.String(), fakeKey) || strings.Contains(rec.Body.String(), fakeEmail) {
		t.Fatalf("secret leaked in range window: %s", rec.Body.String())
	}

	// Unknown to_id returns 404.
	rec = doReq(srv, http.MethodGet, "/api/slice?id=s1&to_id=missing", "", "", tok, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown to_id status = %d, want 404", rec.Code)
	}

	// Before/after/max_spans windowing sets cursors and truncates cleanly.
	rec = doReq(srv, http.MethodGet, "/api/slice?id=s2&before=2&after=2&max_spans=3", "", "", tok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("before/after window status = %d: %s", rec.Code, rec.Body.String())
	}
	var win ingest.PayloadWindow
	mustDecode(t, rec.Body.Bytes(), &win)
	if len(win.Spans) != 3 || !win.Truncated || win.NextSpanID != "s3" {
		t.Fatalf("unexpected bounded window: len=%d truncated=%v next=%q", len(win.Spans), win.Truncated, win.NextSpanID)
	}
	if win.Spans[0].SpanID != "s0" {
		t.Fatalf("expected wrapper s0 first, got %q", win.Spans[0].SpanID)
	}
	// Descendants of s0 must exclude s1 and s2 because they are already in the window.
	for _, d := range win.Spans[0].Descendants {
		if d.SpanID == "s1" || d.SpanID == "s2" {
			t.Fatalf("window span %q duplicated in wrapper descendants", d.SpanID)
		}
	}
}
