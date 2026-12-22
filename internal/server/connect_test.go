package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Medhansh404/seismo/internal/ingest"
	"github.com/Medhansh404/seismo/internal/model"
)

func synthCred(prefix, suffix string) string {
	return prefix + "-" + strings.Repeat("x", 12) + "-" + suffix
}

func TestConfigStorePermissionsAndRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "seismo-cfg")
	lfPub := synthCred("pub", "1001")
	lfSec := synthCred("sec", "9001")
	lsKey := synthCred("ls", "2002")
	chPass := synthCred("pw", "5005")

	sc := &SavedConnections{
		ActiveBackend: "langfuse",
		Langfuse: &SavedLangfuseConfig{
			BaseURL:   "https://cloud.langfuse.com",
			PublicKey: lfPub,
			SecretKey: lfSec,
		},
		LangSmith: &SavedLangSmithConfig{
			BaseURL: "https://api.smith.langchain.com",
			APIKey:  lsKey,
			Project: "prod-agents",
		},
		ClickHouse: &SavedClickHouseConfig{
			BaseURL:  "http://127.0.0.1:8123",
			Database: "telemetry",
			Table:    "otel_traces",
			User:     "readonly",
			Password: chPass,
		},
	}

	if err := SaveConnections(dir, sc); err != nil {
		t.Fatalf("SaveConnections: %v", err)
	}

	path := filepath.Join(dir, connectionsFileName)
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat dir: %v", err)
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Fatalf("dir perm = %o, want 0700", perm)
		}
		fileInfo, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat file: %v", err)
		}
		if perm := fileInfo.Mode().Perm(); perm != 0o600 {
			t.Fatalf("file perm = %o, want 0600", perm)
		}
	}

	loaded, err := LoadSavedConnections(dir)
	if err != nil {
		t.Fatalf("LoadSavedConnections: %v", err)
	}
	if loaded.ActiveBackend != "langfuse" || loaded.Langfuse == nil || loaded.Langfuse.SecretKey != lfSec {
		t.Fatalf("loaded langfuse mismatch: %+v", loaded.Langfuse)
	}
	if loaded.LangSmith == nil || loaded.LangSmith.Project != "prod-agents" {
		t.Fatalf("loaded langsmith mismatch: %+v", loaded.LangSmith)
	}

	summaries := loaded.Summaries()
	rawSummaries, _ := json.Marshal(summaries)
	for _, secret := range []string{lfSec, lsKey, chPass} {
		if strings.Contains(string(rawSummaries), secret) {
			t.Fatalf("Summaries leaked secret %q", secret)
		}
	}
	if len(summaries) != 3 {
		t.Fatalf("len(summaries) = %d, want 3", len(summaries))
	}

	conn, base, hint, err := BuildConnectorFromSaved(loaded, "")
	if err != nil {
		t.Fatalf("BuildConnectorFromSaved: %v", err)
	}
	if conn.Name() != "langfuse" || base != "https://cloud.langfuse.com" || hint != "****1001" {
		t.Fatalf("unexpected hydrated connector: name=%q base=%q hint=%q", conn.Name(), base, hint)
	}

	if err := DeleteSavedBackend(dir, "langfuse"); err != nil {
		t.Fatalf("DeleteSavedBackend langfuse: %v", err)
	}
	afterDel, err := LoadSavedConnections(dir)
	if err != nil {
		t.Fatalf("LoadSavedConnections after delete: %v", err)
	}
	if afterDel.Langfuse != nil || afterDel.ActiveBackend != "langsmith" {
		t.Fatalf("expected langfuse deleted and active fallback to langsmith, got %+v", afterDel)
	}

	if err := DeleteSavedBackend(dir, "all"); err != nil {
		t.Fatalf("DeleteSavedBackend all: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected connections file removed when empty, err=%v", err)
	}
}

func newMockBackendsServer(t *testing.T, expectedLFPub, expectedLFSec, expectedLSKey, expectedMLTok, expectedTempoTok, expectedCHUser, expectedCHPass string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/public/traces":
			u, p, ok := r.BasicAuth()
			if !ok || u != expectedLFPub || p != expectedLFSec {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"data":[{"id":"tr-lf-1","name":"langfuse-agent","timestamp":"2026-03-10T10:00:00Z","observations":["obs-1"],"totalCost":0.12}]}`))

		case r.URL.Path == "/api/public/observations":
			_, _ = w.Write([]byte(`{"data":[{"id":"obs-1","traceId":"tr-lf-1","name":"planner_llm","type":"GENERATION","startTime":"2026-03-10T10:00:00Z","endTime":"2026-03-10T10:00:02Z","model":"gpt-4o","usage":{"input":100,"output":50},"calculatedTotalCost":0.01}],"meta":{"totalPages":1}}`))

		case r.URL.Path == "/api/public/observations/obs-1":
			_, _ = w.Write([]byte(`{"id":"obs-1","input":"email user@example.com","output":"done"}`))

		case r.URL.Path == "/api/v1/runs/query":
			if r.Header.Get("x-api-key") != expectedLSKey {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"runs":[{"id":"run-1","trace_id":"tr-ls-1","name":"ls_agent","run_type":"chain","start_time":"2026-03-10T10:00:00Z","end_time":"2026-03-10T10:00:03Z","prompt_tokens":80,"completion_tokens":20,"total_cost":0.02}]}`))

		case r.URL.Path == "/api/2.0/mlflow/traces":
			if r.Header.Get("Authorization") != "Bearer "+expectedMLTok {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"traces":[{"request_id":"tr-mlf-1","timestamp_ms":1773136800000,"execution_time_ms":1200,"status":"OK"}]}`))

		case r.URL.Path == "/api/search":
			if r.Header.Get("Authorization") != "Bearer "+expectedTempoTok {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"traces":[{"traceID":"tr-tempo-1","rootServiceName":"agent-svc","rootTraceName":"run_agent","startTimeUnixNano":"1773136800000000000"}]}`))

		case r.URL.Path == "/" && r.URL.Query().Get("readonly") == "1":
			u, p, ok := r.BasicAuth()
			if !ok || u != expectedCHUser || p != expectedCHPass {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte("{\"TraceId\":\"tr-ch-1\",\"Name\":\"ch_agent\",\"StartTime\":\"2026-03-10 10:00:00\",\"SpanCount\":4,\"ErrorCount\":0}\n"))

		default:
			http.NotFound(w, r)
		}
	}))
}

func TestInAppConnectAllFiveBackendsAndSecurity(t *testing.T) {
	lfPub := synthCred("pub", "4411")
	lfSec := synthCred("sec", "8899")
	lsKey := synthCred("ls", "3322")
	mlTok := synthCred("ml", "5544")
	tpTok := synthCred("tp", "6677")
	chUser := "ch_reader"
	chPass := synthCred("ch", "7788")

	mock := newMockBackendsServer(t, lfPub, lfSec, lsKey, mlTok, tpTok, chUser, chPass)
	defer mock.Close()

	cfgDir := filepath.Join(t.TempDir(), "seismo")
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: cfgDir,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	authedReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, "http://127.0.0.1:8787"+path, rdr)
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Auth guard: missing token must return 401.
	unauthReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/connect", bytes.NewReader([]byte(`{"backend":"langfuse"}`)))
	unauthRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth /api/connect status = %d, want 401", unauthRec.Code)
	}

	// Origin guard: cross-origin POST must return 403.
	badOriginReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/connect", bytes.NewReader([]byte(`{"backend":"langfuse"}`)))
	badOriginReq.Header.Set("Origin", "https://evil.example")
	badOriginReq.Header.Set("X-Seismo-Token", srv.Token())
	badOriginRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(badOriginRec, badOriginReq)
	if badOriginRec.Code != http.StatusForbidden {
		t.Fatalf("bad origin /api/connect status = %d, want 403", badOriginRec.Code)
	}

	// Initial connection state: disconnected, no trace.
	initRec := authedReq(http.MethodGet, "/api/connection", nil)
	if initRec.Code != http.StatusOK || initRec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("initial /api/connection code=%d cc=%q", initRec.Code, initRec.Header().Get("Cache-Control"))
	}
	var initState connectionResponse
	if err := json.Unmarshal(initRec.Body.Bytes(), &initState); err != nil {
		t.Fatalf("decode initial connection: %v", err)
	}
	if initState.Connected || initState.HasTrace {
		t.Fatalf("expected disconnected/no-trace initially: %+v", initState)
	}

	cases := []struct {
		name      string
		payload   connectRequest
		secret    string
		wantTrace string
	}{
		{
			name: "langfuse",
			payload: connectRequest{
				Backend:   "langfuse",
				BaseURL:   mock.URL,
				PublicKey: lfPub,
				SecretKey: lfSec,
				Remember:  true,
			},
			secret:    lfSec,
			wantTrace: "tr-lf-1",
		},
		{
			name: "langsmith",
			payload: connectRequest{
				Backend: "langsmith",
				BaseURL: mock.URL,
				APIKey:  lsKey,
				Project: "agents",
			},
			secret:    lsKey,
			wantTrace: "tr-ls-1",
		},
		{
			name: "mlflow",
			payload: connectRequest{
				Backend:      "mlflow",
				BaseURL:      mock.URL,
				Token:        mlTok,
				ExperimentID: "7",
			},
			secret:    mlTok,
			wantTrace: "tr-mlf-1",
		},
		{
			name: "tempo",
			payload: connectRequest{
				Backend: "tempo",
				BaseURL: mock.URL,
				Token:   tpTok,
			},
			secret:    tpTok,
			wantTrace: "tr-tempo-1",
		},
		{
			name: "clickhouse",
			payload: connectRequest{
				Backend:  "clickhouse",
				BaseURL:  mock.URL,
				Database: "default",
				Table:    "otel_traces",
				User:     chUser,
				Password: chPass,
			},
			secret:    chPass,
			wantTrace: "tr-ch-1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := authedReq(http.MethodPost, "/api/connect", tc.payload)
			if rec.Code != http.StatusOK {
				t.Fatalf("connect %s status=%d body=%s", tc.name, rec.Code, rec.Body.String())
			}
			if rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("expected Cache-Control: no-store")
			}
			if strings.Contains(rec.Body.String(), tc.secret) {
				t.Fatalf("connect response leaked secret for %s", tc.name)
			}
			var resp connectionResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode connect response: %v", err)
			}
			if !resp.Connected || resp.Backend != tc.name || len(resp.Traces) == 0 || resp.Traces[0].TraceID != tc.wantTrace {
				t.Fatalf("unexpected connect response for %s: %+v", tc.name, resp)
			}
		})
	}

	// Reconnect Langfuse using saved 0600 config with blank secret key.
	reconnRec := authedReq(http.MethodPost, "/api/connect", connectRequest{
		Backend: "langfuse",
		BaseURL: mock.URL,
	})
	if reconnRec.Code != http.StatusOK {
		t.Fatalf("saved langfuse reconnect status=%d body=%s", reconnRec.Code, reconnRec.Body.String())
	}
	if strings.Contains(reconnRec.Body.String(), lfSec) {
		t.Fatalf("reconnect response leaked saved secret")
	}

	// Load trace headers from Langfuse and verify profile + lazy redacted slice.
	loadRec := authedReq(http.MethodPost, "/api/traces/load", loadTraceRequest{TraceID: "tr-lf-1"})
	if loadRec.Code != http.StatusOK {
		t.Fatalf("load trace status=%d body=%s", loadRec.Code, loadRec.Body.String())
	}
	profRec := authedReq(http.MethodGet, "/api/profile", nil)
	if profRec.Code != http.StatusOK || !strings.Contains(profRec.Body.String(), "tr-lf-1") {
		t.Fatalf("profile after load failed: code=%d body=%s", profRec.Code, profRec.Body.String())
	}
	sliceRec := authedReq(http.MethodGet, "/api/slice?id=obs-1", nil)
	if sliceRec.Code != http.StatusOK {
		t.Fatalf("slice after load failed: code=%d body=%s", sliceRec.Code, sliceRec.Body.String())
	}
	if strings.Contains(sliceRec.Body.String(), "user@example.com") {
		t.Fatalf("expected default PII redaction on fetched slice: %s", sliceRec.Body.String())
	}

	// Disconnect and forget saved credentials.
	discRec := authedReq(http.MethodPost, "/api/disconnect", disconnectRequest{Forget: true, Backend: "langfuse"})
	if discRec.Code != http.StatusOK {
		t.Fatalf("disconnect status=%d body=%s", discRec.Code, discRec.Body.String())
	}
	var discResp connectionResponse
	if err := json.Unmarshal(discRec.Body.Bytes(), &discResp); err != nil {
		t.Fatalf("decode disconnect response: %v", err)
	}
	if discResp.Connected || len(discResp.SavedBackends) != 0 {
		t.Fatalf("expected disconnected with 0 saved backends, got %+v", discResp)
	}
}

func TestSecurityHardening_Regressions(t *testing.T) {
	cfgDir := filepath.Join(t.TempDir(), "seismo")
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: cfgDir,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Cross-port loopback Origin must be rejected with 403.
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/connection", nil)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("Origin", "http://127.0.0.1:9999")
	req.Header.Set("X-Seismo-Token", srv.Token())
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-port origin status = %d, want 403", rec.Code)
	}

	// Sec-Fetch-Site: cross-site must be rejected with 403; same-origin and none pass.
	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/connection", nil)
	req.Host = "127.0.0.1:8787"
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	req.Header.Set("X-Seismo-Token", srv.Token())
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("Sec-Fetch-Site cross-site status = %d, want 403", rec.Code)
	}
	for _, allowedSite := range []string{"same-origin", "Same-Origin", "none", "None"} {
		req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/connection", nil)
		req.Host = "127.0.0.1:8787"
		req.Header.Set("Sec-Fetch-Site", allowedSite)
		req.Header.Set("X-Seismo-Token", srv.Token())
		rec = httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Sec-Fetch-Site %q status = %d, want 200", allowedSite, rec.Code)
		}
	}

	// Content-Type: text/plain must be rejected with 415 on JSON POST endpoints.
	for _, ep := range []string{"/api/connect", "/api/sql", "/api/traces/load", "/api/disconnect"} {
		req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+ep, bytes.NewReader([]byte(`{}`)))
		req.Host = "127.0.0.1:8787"
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("X-Seismo-Token", srv.Token())
		rec = httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("%s with text/plain status = %d, want 415", ep, rec.Code)
		}
	}

	// Token bootstrap redirect must set Cache-Control: no-store.
	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/?token="+srv.Token(), nil)
	req.Host = "127.0.0.1:8787"
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("/?token= status = %d, want 302", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("/?token= Cache-Control = %q, want no-store", cc)
	}

	// Saved Langfuse secret must NOT be reused when base_url changes (400 + 0 hits to second server).
	lfPub := synthCred("pub", "1122")
	lfSec := synthCred("sec", "3344")
	firstSrv := newMockBackendsServer(t, lfPub, lfSec, "", "", "", "", "")
	defer firstSrv.Close()

	var secondHits atomic.Int32
	secondSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondHits.Add(1)
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	defer secondSrv.Close()

	postJSON := func(targetSrv *Server, path string, payload any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		r := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, bytes.NewReader(b))
		r.Host = "127.0.0.1:8787"
		r.Header.Set("Content-Type", "application/json")
		if targetSrv.Token() != "" {
			r.Header.Set("X-Seismo-Token", targetSrv.Token())
		}
		rr := httptest.NewRecorder()
		targetSrv.Handler().ServeHTTP(rr, r)
		return rr
	}

	rec = postJSON(srv, "/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   firstSrv.URL,
		PublicKey: lfPub,
		SecretKey: lfSec,
		Remember:  true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("initial remember langfuse status = %d body=%s", rec.Code, rec.Body.String())
	}

	rec = postJSON(srv, "/api/connect", connectRequest{
		Backend: "langfuse",
		BaseURL: secondSrv.URL,
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("changed base_url without creds status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := secondHits.Load(); got != 0 {
		t.Fatalf("second server received %d hits, want 0", got)
	}

	// Query parameters in base_url must be rejected with 400.
	rec = postJSON(srv, "/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   firstSrv.URL + "?foo=bar",
		PublicKey: lfPub,
		SecretKey: lfSec,
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("query base_url status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}

	// Link-local metadata IP base_url must be blocked (non-200).
	rec = postJSON(srv, "/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   "http://169.254.169.254",
		PublicKey: lfPub,
		SecretKey: lfSec,
	})
	if rec.Code != http.StatusBadGateway && rec.Code != http.StatusBadRequest {
		t.Fatalf("metadata IP base_url status = %d, want 400 or 502 (body=%s)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(strings.ToLower(rec.Body.String()), "blocked") && !strings.Contains(strings.ToLower(rec.Body.String()), "disallowed") {
		t.Fatalf("metadata IP error did not report blocked dial: %s", rec.Body.String())
	}

	// Shared/BehindProxy mode must reject remember:true and forget:true with 400 and hide saved_backends.
	sharedSrv, err := New(Config{
		Addr:        "127.0.0.1:0",
		BehindProxy: true,
		ConfigDir:   cfgDir,
	})
	if err != nil {
		t.Fatalf("New(BehindProxy): %v", err)
	}
	rec = postJSON(sharedSrv, "/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   firstSrv.URL,
		PublicKey: lfPub,
		SecretKey: lfSec,
		Remember:  true,
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("BehindProxy remember:true status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	rec = postJSON(sharedSrv, "/api/disconnect", disconnectRequest{
		Forget:  true,
		Backend: "langfuse",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("BehindProxy forget:true status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/connection", nil)
	req.Host = "127.0.0.1:8787"
	rec = httptest.NewRecorder()
	sharedSrv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("BehindProxy /api/connection status = %d, want 200", rec.Code)
	}
	var sharedSnap connectionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &sharedSnap); err != nil {
		t.Fatalf("decode shared snapshot: %v", err)
	}
	if len(sharedSnap.SavedBackends) != 0 {
		t.Fatalf("BehindProxy exposed saved_backends: %+v", sharedSnap.SavedBackends)
	}
}

func TestConfigStore_RejectsSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires elevated privileges on windows")
	}
	base := t.TempDir()
	target := filepath.Join(base, "target.json")
	if err := os.WriteFile(target, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}

	dir := filepath.Join(base, "cfg")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir cfg: %v", err)
	}
	linkPath := filepath.Join(dir, connectionsFileName)
	if err := os.Symlink(target, linkPath); err != nil {
		t.Fatalf("symlink file: %v", err)
	}
	if _, err := LoadSavedConnections(dir); err == nil {
		t.Fatal("expected LoadSavedConnections to reject symlinked file")
	}
	if err := SaveConnections(dir, &SavedConnections{}); err == nil {
		t.Fatal("expected SaveConnections to reject symlinked file")
	}

	realDir := filepath.Join(base, "real-dir")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("mkdir realDir: %v", err)
	}
	linkDir := filepath.Join(base, "link-dir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	if _, err := LoadSavedConnections(linkDir); err == nil {
		t.Fatal("expected LoadSavedConnections to reject symlinked dir")
	}
	if err := SaveConnections(linkDir, &SavedConnections{}); err == nil {
		t.Fatal("expected SaveConnections to reject symlinked dir")
	}
}

type mockObservation struct {
	ID        string `json:"id"`
	TraceID   string `json:"traceId"`
	Name      string `json:"name"`
	Type      string `json:"type"`
	StartTime string `json:"startTime"`
	EndTime   string `json:"endTime"`
}

func buildMockObservations(traceID string, count int) []mockObservation {
	base := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	out := make([]mockObservation, count)
	for i := 0; i < count; i++ {
		obsType := "SPAN"
		if i%2 == 0 {
			obsType = "GENERATION"
		}
		start := base.Add(time.Duration(i) * time.Second)
		out[i] = mockObservation{
			ID:        fmt.Sprintf("obs-%d", i+1),
			TraceID:   traceID,
			Name:      fmt.Sprintf("step_%d", i+1),
			Type:      obsType,
			StartTime: start.Format(time.RFC3339),
			EndTime:   start.Add(time.Second).Format(time.RFC3339),
		}
	}
	return out
}

func parsePageAndLimit(r *http.Request) (int, int) {
	page, err := strconv.Atoi(r.URL.Query().Get("page"))
	if err != nil || page < 1 {
		page = 1
	}
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit < 1 {
		limit = 100
	}
	return page, limit
}

func writeSlicedObservations(w http.ResponseWriter, rows []mockObservation, page, limit int) {
	total := len(rows)
	totalPages := (total + limit - 1) / limit
	start := (page - 1) * limit
	if start > total {
		start = total
	}
	end := page * limit
	if end > total {
		end = total
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": rows[start:end],
		"meta": map[string]int{
			"page":       page,
			"limit":      limit,
			"totalItems": total,
			"totalPages": totalPages,
		},
	})
}

func TestHandleLoadTraceMultiPagePagination(t *testing.T) {
	lfPub := synthCred("pub", "2211")
	lfSec := synthCred("sec", "6655")
	dataset := buildMockObservations("tr-multi-1", 250)

	var pageHits atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/traces":
			u, p, ok := r.BasicAuth()
			if !ok || u != lfPub || p != lfSec {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"data":[{"id":"tr-multi-1","name":"multi-page-agent","timestamp":"2026-03-10T10:00:00Z"}]}`))
		case "/api/public/observations":
			page, limit := parsePageAndLimit(r)
			pageHits.Add(1)
			writeSlicedObservations(w, dataset, page, limit)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mock.Close()

	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	connRec := postJSON("/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   mock.URL,
		PublicKey: lfPub,
		SecretKey: lfSec,
	})
	if connRec.Code != http.StatusOK {
		t.Fatalf("connect status=%d body=%s", connRec.Code, connRec.Body.String())
	}

	loadRec := postJSON("/api/traces/load", loadTraceRequest{TraceID: "tr-multi-1"})
	if loadRec.Code != http.StatusOK {
		t.Fatalf("load trace status=%d body=%s", loadRec.Code, loadRec.Body.String())
	}

	var summary struct {
		TraceID   string `json:"trace_id"`
		SpanCount int    `json:"span_count"`
	}
	if err := json.Unmarshal(loadRec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.TraceID != "tr-multi-1" || summary.SpanCount != 250 {
		t.Fatalf("summary = %+v, want trace_id=tr-multi-1 span_count=250", summary)
	}
	if got := pageHits.Load(); got != 3 {
		t.Fatalf("observation page requests = %d, want 3", got)
	}
}

func TestConnectLangfuseCHAndSecurityNonLeakage(t *testing.T) {
	chUser := synthCred("chuser", "11")
	chPass := synthCred("chpass", "9988")

	makeMock := func(wantUser, wantPass string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			u, p, ok := r.BasicAuth()
			if !ok || u != wantUser || p != wantPass {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			rawSQL, _ := io.ReadAll(r.Body)
			sql := string(rawSQL)
			if strings.HasPrefix(sql, "DESCRIBE TABLE") {
				_, _ = io.WriteString(w, strings.Join([]string{
					`{"name":"id","type":"String"}`,
					`{"name":"trace_id","type":"String"}`,
					`{"name":"project_id","type":"String"}`,
					`{"name":"type","type":"LowCardinality(String)"}`,
					`{"name":"start_time","type":"DateTime64(3)"}`,
				}, "\n")+"\n")
				return
			}
			_, _ = io.WriteString(w, `{"id":"tr-ch-1","name":"ch-agent","timestamp":"2026-03-10 10:00:00.000","event_ts":"2026-03-10 10:00:01.000","is_deleted":0}`+"\n")
		}))
	}

	mockA := makeMock(chUser, chPass)
	defer mockA.Close()
	mockB := makeMock(chUser, chPass)
	defer mockB.Close()

	cfgDir := filepath.Join(t.TempDir(), "seismo")
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: cfgDir,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	rec := postJSON("/api/connect", connectRequest{
		Backend:   "langfuse-ch",
		BaseURL:   mockA.URL,
		ProjectID: "proj-ch-42",
		Database:  "default",
		User:      chUser,
		Password:  chPass,
		Remember:  true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("connect langfuse-ch status=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), chPass) {
		t.Fatalf("connect response leaked password")
	}

	// Verify GET /api/connection returns saved summary without leaking password.
	getReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/connection", nil)
	getReq.Header.Set("X-Seismo-Token", srv.Token())
	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /api/connection status=%d", getRec.Code)
	}
	if strings.Contains(getRec.Body.String(), chPass) {
		t.Fatalf("GET /api/connection leaked password")
	}
	var snap connectionResponse
	if err := json.Unmarshal(getRec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode connection response: %v", err)
	}
	if snap.Backend != "langfuse-ch" || len(snap.SavedBackends) != 1 || snap.SavedBackends[0].ProjectID != "proj-ch-42" {
		t.Fatalf("unexpected connection snapshot: %+v", snap)
	}

	// Reconnecting to same URL with blank password reuses saved credentials.
	reuseRec := postJSON("/api/connect", connectRequest{
		Backend: "langfuse-ch",
		BaseURL: mockA.URL,
	})
	if reuseRec.Code != http.StatusOK {
		t.Fatalf("same-URL saved reuse failed: status=%d body=%s", reuseRec.Code, reuseRec.Body.String())
	}

	// Connecting to a different URL with blank password MUST NOT reuse saved credentials.
	otherRec := postJSON("/api/connect", connectRequest{
		Backend:   "langfuse-ch",
		BaseURL:   mockB.URL,
		ProjectID: "proj-ch-42",
	})
	if otherRec.Code == http.StatusOK {
		t.Fatalf("expected different-URL connect without password to fail auth, got 200")
	}

	// Forget saved backend cleanly removes it.
	forgetRec := postJSON("/api/disconnect", disconnectRequest{Backend: "langfuse-ch", Forget: true})
	if forgetRec.Code != http.StatusOK {
		t.Fatalf("disconnect+forget status=%d body=%s", forgetRec.Code, forgetRec.Body.String())
	}
}

func TestHandleLoadProgressEndpoint(t *testing.T) {
	lfPub := synthCred("pub", "3011")
	lfSec := synthCred("sec", "3022")
	dataset := buildMockObservations("tr-prog-ui", 200)
	page2Entered := make(chan struct{})
	releasePage2 := make(chan struct{})
	var page2Once sync.Once

	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/public/traces":
			_, _ = w.Write([]byte(`{"data":[{"id":"tr-prog-ui","name":"prog","timestamp":"2026-03-10T10:00:00Z"}]}`))
		case "/api/public/v2/observations":
			w.WriteHeader(http.StatusNotFound)
		case "/api/public/observations":
			page, limit := parsePageAndLimit(r)
			if page >= 2 {
				page2Once.Do(func() { close(page2Entered) })
				<-releasePage2
			}
			writeSlicedObservations(w, dataset, page, limit)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mock.Close()

	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Unauthenticated request to /api/traces/progress must return 401.
	unauthRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/traces/progress", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth /api/traces/progress = %d, want 401", unauthRec.Code)
	}

	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	connRec := postJSON("/api/connect", connectRequest{
		Backend:   "langfuse",
		BaseURL:   mock.URL,
		PublicKey: lfPub,
		SecretKey: lfSec,
	})
	if connRec.Code != http.StatusOK {
		t.Fatalf("connect status=%d body=%s", connRec.Code, connRec.Body.String())
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- postJSON("/api/traces/load", loadTraceRequest{TraceID: "tr-prog-ui"})
	}()

	<-page2Entered
	progReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/traces/progress", nil)
	progReq.Header.Set("X-Seismo-Token", srv.Token())
	progRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(progRec, progReq)
	if progRec.Code != http.StatusOK || progRec.Header().Get("Cache-Control") != "no-store" {
		close(releasePage2)
		t.Fatalf("progress code=%d cc=%q", progRec.Code, progRec.Header().Get("Cache-Control"))
	}
	var snap loadProgressState
	if err := json.Unmarshal(progRec.Body.Bytes(), &snap); err != nil {
		close(releasePage2)
		t.Fatalf("decode progress: %v", err)
	}
	if !snap.Active || snap.TraceID != "tr-prog-ui" || snap.PagesFetched < 1 || snap.TotalPages != 2 || snap.Percent <= 0 {
		close(releasePage2)
		t.Fatalf("expected active in-flight progress snapshot, got %+v", snap)
	}

	close(releasePage2)
	loadRec := <-done
	if loadRec.Code != http.StatusOK {
		t.Fatalf("load status=%d body=%s", loadRec.Code, loadRec.Body.String())
	}
	var summary struct {
		TraceID   string `json:"trace_id"`
		SpanCount int    `json:"span_count"`
	}
	if err := json.Unmarshal(loadRec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.TraceID != "tr-prog-ui" || summary.SpanCount != 200 {
		t.Fatalf("summary = %+v, want trace_id=tr-prog-ui span_count=200", summary)
	}

	afterRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(afterRec, progReq)
	var after loadProgressState
	if err := json.Unmarshal(afterRec.Body.Bytes(), &after); err != nil {
		t.Fatalf("decode final progress: %v", err)
	}
	if after.Active || after.Phase != "done" || after.Percent != 100 || after.SpansFetched != 200 || after.TotalSpans != 200 {
		t.Fatalf("expected completed progress snapshot, got %+v", after)
	}
}

type stubPartialFastConnector struct {
	partialHeaders []model.SpanHeader
	fastCalls      int
}

func (s *stubPartialFastConnector) Name() string { return "langfuse" }
func (s *stubPartialFastConnector) ListTraces(context.Context, ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return nil, nil
}
func (s *stubPartialFastConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	ingest.ReportProgress(ctx, ingest.FetchProgress{
		Phase:        "fetching",
		TraceID:      traceID,
		Backend:      "langfuse",
		SpansFetched: len(s.partialHeaders),
		TotalSpans:   10,
		PagesFetched: 1,
		TotalPages:   5,
		Percent:      20,
		ETASeconds:   42,
	})
	return nil, &ingest.PartialFetchError{
		Fetched:    len(s.partialHeaders),
		TotalSpans: 10,
		Headers:    s.partialHeaders,
		Cause:      errors.New("upstream 504"),
	}
}
func (s *stubPartialFastConnector) FetchPayload(context.Context, model.PayloadRef) (ingest.RawPayload, error) {
	return ingest.RawPayload{}, nil
}
func (s *stubPartialFastConnector) TriageRemote(_ context.Context, traceID string, _ ingest.RemoteTriageOptions) (model.TraceSummary, error) {
	s.fastCalls++
	return model.TraceSummary{
		TraceID:     traceID,
		Source:      "langfuse",
		SpanCount:   33736,
		ErrorCount:  2,
		Approximate: true,
	}, nil
}

func TestLoadTracePartialAndFastAndETA(t *testing.T) {
	now := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	conn := &stubPartialFastConnector{
		partialHeaders: []model.SpanHeader{
			{SpanID: "sp-1", TraceID: "tr-part", Name: "step_1", Kind: model.SpanKindLLM, StartTime: now, EndTime: now.Add(time.Second), Status: model.SpanStatusOK},
			{SpanID: "sp-2", TraceID: "tr-part", Name: "step_2", Kind: model.SpanKindTool, StartTime: now.Add(time.Second), EndTime: now.Add(2 * time.Second), Status: model.SpanStatusOK},
		},
	}
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		Connector: conn,
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	postJSON := func(path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787"+path, bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	// Partial fetch preserves spans and returns HTTP 200 with partial=true.
	partRec := postJSON("/api/traces/load", loadTraceRequest{TraceID: "tr-part"})
	if partRec.Code != http.StatusOK {
		t.Fatalf("partial load code=%d want 200 body=%s", partRec.Code, partRec.Body.String())
	}
	var partSum model.TraceSummary
	if err := json.Unmarshal(partRec.Body.Bytes(), &partSum); err != nil {
		t.Fatalf("decode partial summary: %v", err)
	}
	if !partSum.Partial || partSum.SpanCount != 2 || partSum.ExpectedSpans != 10 {
		t.Fatalf("expected partial=true span_count=2 expected_spans=10, got %+v", partSum)
	}

	// Progress snapshot carries eta_seconds from the fetch callback and never reports 100% on partial load.
	progReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/traces/progress", nil)
	progReq.Header.Set("X-Seismo-Token", srv.Token())
	progRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(progRec, progReq)
	var prog loadProgressState
	if err := json.Unmarshal(progRec.Body.Bytes(), &prog); err != nil {
		t.Fatalf("decode progress: %v", err)
	}
	if prog.ETASeconds != 42 || prog.Phase != "partial" || prog.Percent != 20 || prog.TotalSpans != 10 {
		t.Fatalf("expected eta_seconds=42 phase=partial percent=20 total_spans=10, got %+v", prog)
	}

	// Fast triage delegates to RemoteTriager without full header fetch.
	fastRec := postJSON("/api/traces/load", loadTraceRequest{TraceID: "tr-part", Fast: true})
	if fastRec.Code != http.StatusOK {
		t.Fatalf("fast load code=%d want 200 body=%s", fastRec.Code, fastRec.Body.String())
	}
	var fastSum model.TraceSummary
	if err := json.Unmarshal(fastRec.Body.Bytes(), &fastSum); err != nil {
		t.Fatalf("decode fast summary: %v", err)
	}
	if !fastSum.Approximate || fastSum.SpanCount != 33736 || conn.fastCalls != 1 {
		t.Fatalf("unexpected fast summary=%+v fastCalls=%d", fastSum, conn.fastCalls)
	}
}

func TestUpdateLoadProgressMonotonicDuringFetching(t *testing.T) {
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	srv.startLoadProgress("tr-mono", "langfuse")
	srv.updateLoadProgress(ingest.FetchProgress{
		Phase:        "fetching",
		SpansFetched: 25370,
		TotalSpans:   33736,
		PagesFetched: 254,
		TotalPages:   338,
		Percent:      75,
	})
	// Out-of-order worker reporting lower counts must not regress progress during fetching.
	srv.updateLoadProgress(ingest.FetchProgress{
		Phase:        "fetching",
		SpansFetched: 25092,
		TotalSpans:   33000,
		PagesFetched: 251,
		TotalPages:   330,
		Percent:      74,
	})

	srv.loadMu.RLock()
	snap := srv.loadProg
	srv.loadMu.RUnlock()
	if snap.SpansFetched != 25370 || snap.PagesFetched != 254 || snap.TotalSpans != 33736 || snap.Percent != 75 {
		t.Fatalf("fetching progress regressed: %+v", snap)
	}

	// Indexing phase may set final deduplicated count and partial percent (including -1 when unknown).
	srv.updateLoadProgress(ingest.FetchProgress{
		Phase:        "indexing",
		SpansFetched: 22871,
		TotalSpans:   33736,
		Percent:      67,
	})
	srv.loadMu.RLock()
	snap = srv.loadProg
	srv.loadMu.RUnlock()
	if snap.Phase != "indexing" || snap.SpansFetched != 22871 || snap.TotalSpans != 33736 || snap.Percent != 67 {
		t.Fatalf("indexing progress mismatch: %+v", snap)
	}

	srv.updateLoadProgress(ingest.FetchProgress{
		Phase:        "indexing",
		SpansFetched: 22871,
		Percent:      -1,
	})
	srv.loadMu.RLock()
	snap = srv.loadProg
	srv.loadMu.RUnlock()
	if snap.Percent != -1 {
		t.Fatalf("expected indeterminate indexing percent=-1, got %d", snap.Percent)
	}
}

type stubPartialModeConnector struct {
	headers       []model.SpanHeader
	partial       bool
	expectedTotal int
	onFetch       func(ctx context.Context, traceID string)
}

func (s *stubPartialModeConnector) Name() string { return "langfuse" }
func (s *stubPartialModeConnector) ListTraces(context.Context, ingest.ListOptions) ([]ingest.TraceMeta, error) {
	return nil, nil
}
func (s *stubPartialModeConnector) FetchHeaders(ctx context.Context, traceID string) ([]model.SpanHeader, error) {
	if s.onFetch != nil {
		s.onFetch(ctx, traceID)
	}
	if s.partial {
		return nil, &ingest.PartialFetchError{
			Fetched:    len(s.headers),
			TotalSpans: s.expectedTotal,
			Headers:    s.headers,
			Cause:      errors.New("incomplete fetch"),
		}
	}
	return s.headers, nil
}
func (s *stubPartialModeConnector) FetchPayload(context.Context, model.PayloadRef) (ingest.RawPayload, error) {
	return ingest.RawPayload{}, nil
}

func TestLoadTracePartialUnknownTotalAndClamp(t *testing.T) {
	now := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	hdrs := []model.SpanHeader{
		{SpanID: "sp-1", TraceID: "tr-unk", Name: "step_1", Kind: model.SpanKindLLM, StartTime: now, EndTime: now.Add(time.Second), Status: model.SpanStatusOK},
		{SpanID: "sp-2", TraceID: "tr-unk", Name: "step_2", Kind: model.SpanKindTool, StartTime: now.Add(time.Second), EndTime: now.Add(2 * time.Second), Status: model.SpanStatusOK},
	}

	conn := &stubPartialModeConnector{headers: hdrs, partial: true, expectedTotal: 0}
	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		Connector: conn,
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	postLoad := func(traceID string) *httptest.ResponseRecorder {
		b, _ := json.Marshal(loadTraceRequest{TraceID: traceID})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/traces/load", bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	rec := postLoad("tr-unk")
	if rec.Code != http.StatusOK {
		t.Fatalf("partial unknown-total load code=%d body=%s", rec.Code, rec.Body.String())
	}
	var sum model.TraceSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if !sum.Partial || sum.ExpectedSpans != 0 {
		t.Fatalf("expected partial=true expected_spans=0, got %+v", sum)
	}

	progReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/traces/progress", nil)
	progReq.Header.Set("X-Seismo-Token", srv.Token())
	progRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(progRec, progReq)
	var prog loadProgressState
	if err := json.Unmarshal(progRec.Body.Bytes(), &prog); err != nil {
		t.Fatalf("decode progress: %v", err)
	}
	if prog.Phase != "partial" || prog.Percent != -1 {
		t.Fatalf("expected phase=partial percent=-1 for unknown total, got %+v", prog)
	}

	// Even when fetched == expectedTotal on a partial error, percent must clamp to 99 (never 100).
	if got := partialLoadPercent(2, 2); got != 99 {
		t.Fatalf("partialLoadPercent(2, 2) = %d, want 99", got)
	}
	if got := partialLoadPercent(1, 1000); got != 1 {
		t.Fatalf("partialLoadPercent(1, 1000) = %d, want 1", got)
	}
	if got := partialLoadPercent(5, 0); got != -1 {
		t.Fatalf("partialLoadPercent(5, 0) = %d, want -1", got)
	}
}

func TestHandleLoadTraceSerializesConcurrentLoads(t *testing.T) {
	now := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	hdrs := []model.SpanHeader{
		{SpanID: "sp-1", TraceID: "tr-ser", Name: "step_1", Kind: model.SpanKindLLM, StartTime: now, EndTime: now.Add(time.Second), Status: model.SpanStatusOK},
	}

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var callNum atomic.Int32

	conn := &stubPartialModeConnector{
		headers: hdrs,
		onFetch: func(_ context.Context, _ string) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)
			if callNum.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
			}
		},
	}

	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		Connector: conn,
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	doLoad := func() int {
		b, _ := json.Marshal(loadTraceRequest{TraceID: "tr-ser"})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/traces/load", bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}

	var wg sync.WaitGroup
	codes := make([]int, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		codes[0] = doLoad()
	}()

	<-firstEntered
	wg.Add(1)
	go func() {
		defer wg.Done()
		codes[1] = doLoad()
	}()

	time.Sleep(25 * time.Millisecond)
	close(releaseFirst)
	wg.Wait()

	if codes[0] != http.StatusOK || codes[1] != http.StatusOK {
		t.Fatalf("expected both serialized loads to succeed, got codes=%v", codes)
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent FetchHeaders = %d, want 1", got)
	}
}

func TestHandleLoadTraceCanceledQueuedLoadPreservesDoneProgress(t *testing.T) {
	now := time.Date(2026, 3, 10, 10, 0, 0, 0, time.UTC)
	hdrs := []model.SpanHeader{
		{SpanID: "sp-1", TraceID: "tr-done", Name: "step_1", Kind: model.SpanKindLLM, StartTime: now, EndTime: now.Add(time.Second), Status: model.SpanStatusOK},
	}

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var fetchCalls atomic.Int32
	conn := &stubPartialModeConnector{
		headers: hdrs,
		onFetch: func(_ context.Context, _ string) {
			if fetchCalls.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
			}
		},
	}

	srv, err := New(Config{
		Addr:      "127.0.0.1:0",
		Connector: conn,
		ConfigDir: filepath.Join(t.TempDir(), "seismo"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var wg sync.WaitGroup
	firstCode := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		b, _ := json.Marshal(loadTraceRequest{TraceID: "tr-done"})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/traces/load", bytes.NewReader(b))
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		firstCode = rec.Code
	}()

	<-firstEntered

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	queuedCode := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		b, _ := json.Marshal(loadTraceRequest{TraceID: "tr-queued"})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8787/api/traces/load", bytes.NewReader(b)).WithContext(queuedCtx)
		req.Header.Set("X-Seismo-Token", srv.Token())
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		queuedCode = rec.Code
	}()

	time.Sleep(25 * time.Millisecond)
	cancelQueued()
	close(releaseFirst)
	wg.Wait()

	if firstCode != http.StatusOK {
		t.Fatalf("first load status = %d, want 200", firstCode)
	}
	if queuedCode == http.StatusOK {
		t.Fatalf("canceled queued load unexpectedly returned 200")
	}
	if got := fetchCalls.Load(); got != 1 {
		t.Fatalf("FetchHeaders calls = %d, want 1", got)
	}

	progReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8787/api/traces/progress", nil)
	progReq.Header.Set("X-Seismo-Token", srv.Token())
	progRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(progRec, progReq)
	var prog loadProgressState
	if err := json.Unmarshal(progRec.Body.Bytes(), &prog); err != nil {
		t.Fatalf("decode progress: %v", err)
	}
	if prog.Phase != "done" || prog.Percent != 100 || prog.TraceID != "tr-done" {
		t.Fatalf("canceled queued load clobbered done progress: %+v", prog)
	}
}
